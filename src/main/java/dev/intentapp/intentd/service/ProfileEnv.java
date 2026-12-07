package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;

/**
 * intent-acp's {@code ProfileEnv}: the resolved environment of one provider
 * profile, or of a Default configuration with saved overrides (PROTOCOL §5.54).
 * Every launch applies it with the same precedence: the inherited daemon
 * environment and captured login-shell credentials, then this overlay ({@code
 * set} replaces, {@code unset} removes), then Intent's own launch wiring, which
 * a profile never overrides. Values are secrets: no value-bearing {@code
 * toString}.
 */
public final class ProfileEnv {
    private static final Logger LOG = Logger.getLogger(ProfileEnv.class.getName());

    /** One entry: {@code value} null for an unset. */
    record Entry(String key, String value) {}

    /**
     * A profile's account folder does not exist on the machine that would run
     * the provider.
     */
    static final class AccountDirMissing extends Exception {
        final String key;

        AccountDirMissing(String key) {
            super("The selected provider profile sets "
                    + key
                    + " to a folder that does not exist on this node. "
                    + "Create it and sign in on this node with "
                    + key
                    + " pointing at it, or change the profile; "
                    + "no other account was used.");
            this.key = key;
        }
    }

    private final String providerRef;
    private final String fingerprint;
    private final List<Entry> entries;

    ProfileEnv(String providerRef, String fingerprint, List<Entry> entries) {
        this.providerRef = providerRef;
        this.fingerprint = fingerprint;
        this.entries = List.copyOf(entries);
    }

    String providerRef() {
        return providerRef;
    }

    String fingerprint() {
        return fingerprint;
    }

    List<Entry> entries() {
        return entries;
    }

    /** Whether the overlay sets or unsets {@code key}. */
    boolean controls(String key) {
        return entries.stream().anyMatch(e -> e.key().equals(key));
    }

    @Override
    public String toString() {
        return "ProfileEnv[" + providerRef + ", " + entries.size() + " entries]";
    }

    /** {@code apply_to_map}: set replaces, unset removes. */
    void applyTo(Map<String, String> env) {
        for (Entry e : entries) {
            if (e.value() == null) {
                env.remove(e.key());
            } else {
                env.put(e.key(), e.value());
            }
        }
    }

    /**
     * {@code expand_account_dir}: a leading {@code ~} or {@code ~/} of an
     * account folder.
     */
    static String expandAccountDir(String key, String value, Path home) {
        if (home == null || !ProviderService.isFolderKey(key)) {
            return value;
        }
        String h = home.toString();
        if (value.equals("~")) {
            return h;
        }
        if (value.startsWith("~/")) {
            return h.replaceAll("/+$", "") + value.substring(1);
        }
        return value;
    }

    /** {@code to_node_wire}: the backend → machine form (secret; never logged). */
    Map<String, Object> toNodeWire() {
        var m = new LinkedHashMap<String, Object>();
        m.put("providerRef", providerRef);
        m.put("fingerprint", fingerprint);
        var env = new ArrayList<Object>();
        for (Entry e : entries) {
            var row = new LinkedHashMap<String, Object>();
            row.put("key", e.key());
            row.put("value", e.value());
            env.add(row);
        }
        m.put("env", env);
        return m;
    }

    /**
     * {@code from_node_wire}: strict; any unknown, missing or mistyped field
     * rejects it.
     */
    static ProfileEnv fromNodeWire(Object wire) {
        if (!(wire instanceof Map<?, ?> m)
                || m.size() != 3
                || !(m.get("providerRef") instanceof String ref)
                || !(m.get("fingerprint") instanceof String fp)
                || !(m.get("env") instanceof List<?> list)) {
            return null;
        }
        var out = new ArrayList<Entry>();
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> e)
                    || e.size() != 2
                    || !e.containsKey("value")
                    || !(e.get("key") instanceof String key)
                    || key.isEmpty()) {
                return null;
            }
            Object v = e.get("value");
            if (v != null && !(v instanceof String)) {
                return null;
            }
            out.add(new Entry(key, (String) v));
        }
        return new ProfileEnv(ref, fp, out);
    }

    /**
     * {@code for_node}: expand account folders against this machine's home and
     * require each to be an existing absolute folder; nothing falls back to
     * another account.
     */
    ProfileEnv forNode(Path home) throws AccountDirMissing {
        var out = new ArrayList<Entry>();
        for (Entry e : entries) {
            if (e.value() == null || !ProviderService.isFolderKey(e.key())) {
                out.add(e);
                continue;
            }
            String expanded = expandAccountDir(e.key(), e.value(), home);
            Path p = Path.of(expanded);
            if (!p.isAbsolute() || !Files.isDirectory(p)) {
                throw new AccountDirMissing(e.key());
            }
            out.add(new Entry(e.key(), expanded));
        }
        return new ProfileEnv(providerRef, fingerprint, out);
    }

    private String setValueIgnoringCase(String key) {
        return entries.stream()
                      .filter(e -> e.key().equalsIgnoreCase(key) && e.value() != null && !e.value().isEmpty())
                      .map(Entry::value)
                      .findFirst()
                      .orElse(null);
    }

    /**
     * {@code with_api_key_home}: a profile (not a Default) whose base has an
     * API key home and that sets a non-empty key but not the home variable gets
     * its own home under {@code <home>/.intent/<dir>/<id>-<key digest>} plus
     * the base's launch variables, so the CLI never uses the user's own saved
     * login. A profile setting one of its base's credentials first gets the
     * base's credential launch variables. Launch-only: never saved.
     */
    @SuppressWarnings("unchecked")
    ProfileEnv withApiKeyHome(Path home) {
        int at = providerRef.indexOf('@');
        if (at < 0) {
            return this;
        }
        Map<String, Object> spec = ProviderService.profileSpec(providerRef.substring(0, at));
        if (spec == null) {
            return this;
        }
        var next = new ArrayList<>(entries);
        boolean setsCredential = ((List<String>) spec.get("credentialKeys"))
                .stream()
                .anyMatch(k -> setValueIgnoringCase(k) != null);
        if (setsCredential) {
            for (Object o : (List<Object>) spec.get("credentialLaunchEnv")) {
                var pair = (List<String>) o;
                if (next.stream().noneMatch(e -> e.key().equals(pair.get(0)) && pair.get(1).equals(e.value()))) {
                    next.add(new Entry(pair.get(0), pair.get(1)));
                }
            }
        }
        if (!(spec.get("apiKeyHome") instanceof Map<?, ?> keyHome) || home == null) {
            return new ProfileEnv(providerRef, fingerprint, next);
        }
        String key = setValueIgnoringCase((String) keyHome.get("key"));
        String homeKey = (String) keyHome.get("homeKey");
        if (key == null || entries.stream().anyMatch(e -> e.key().equalsIgnoreCase(homeKey))) {
            return new ProfileEnv(providerRef, fingerprint, next);
        }
        String digest;
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            var hex = new StringBuilder();
            for (int i = 0; i < 8; i++) {
                hex.append(String.format("%02x", d[i]));
            }
            digest = hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        var id = new StringBuilder();
        providerRef.substring(at + 1)
                   .chars()
                   .forEach(c ->
                           id.append(Character.isLetterOrDigit(c) && c < 128
                                           || c == '-'
                                           || c == '_'
                                   ? (char) c
                                   : '-'));
        Path dir = home.resolve(".intent")
                       .resolve((String) keyHome.get("dirName"))
                       .resolve(id + "-" + digest);
        try {
            Files.createDirectories(dir);
            Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
            if ("INTENTD_ANTIGRAVITY_GEMINI_DIR".equals(homeKey)) {
                Path appDir = dir.resolve("antigravity-cli");
                Files.createDirectories(appDir);
                Path settingsFile = appDir.resolve("settings.json");
                Path tmp = appDir.resolve(".settings.json.tmp");
                Files.writeString(tmp, "{\"modelProvider\":\"gemini\"}\n", StandardCharsets.UTF_8);
                Files.move(tmp, settingsFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            }
        } catch (IOException | UnsupportedOperationException e) {
            LOG.warning("could not create the home of an API key profile (" + homeKey + "): " + e.getMessage());
        }
        next.add(new Entry(homeKey, dir.toString()));
        for (Object o : (List<Object>) keyHome.get("launchEnv")) {
            var pair = (List<String>) o;
            next.add(new Entry(pair.get(0), pair.get(1)));
        }
        return new ProfileEnv(providerRef, fingerprint, next);
    }
}
