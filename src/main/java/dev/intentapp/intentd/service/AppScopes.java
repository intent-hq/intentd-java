package dev.intentapp.intentd.service;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Predicate;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppPaths.Policy;

/**
 * Permission scopes of the privileged app capabilities ({@code
 * app_ops/scopes.rs}, PROTOCOL §5.60 "Permission scopes", "Risk tiers",
 * "Approving scopes"): the manifest's {@code permissions.scopes} with its
 * defaults, the {@code app.approve} grant check (fs entries canonical), the
 * execution policy and {@code App.risk}.
 */
final class AppScopes {
    static final String USER_PICK = "$USER_PICK";
    static final String SHELL_BINDING = "$SHELL";
    static final int MAX_PICKS = 8;
    static final List<String> HTTP_METHODS = List.of("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE",
            "OPTIONS");
    static final List<String> CWD_MODES = List.of("temp", "approved-dirs", "any");

    private AppScopes() {}

    // ---- model ---------------------------------------------------------------------------

    record Network(List<String> origins, List<String> methods, boolean allowPrivateNet) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("origins", origins);
            m.put("methods", methods);
            m.put("allowPrivateNet", allowPrivateNet);
            return m;
        }
    }

    record Exec(List<String> commands, boolean allowShell, String cwdMode) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("commands", commands);
            m.put("allowShell", allowShell);
            m.put("cwdMode", cwdMode);
            return m;
        }
    }

    record Fs(List<String> read, List<String> write) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            if (read != null) {
                m.put("read", read);
            }
            if (write != null) {
                m.put("write", write);
            }
            return m;
        }
    }

    record Binding(List<String> origins, List<String> commands) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("origins", origins);
            m.put("commands", commands);
            return m;
        }
    }

    record Secrets(List<String> names, TreeMap<String, Binding> bindings) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("names", names);
            var b = new LinkedHashMap<String, Object>();
            bindings.forEach((k, v) -> b.put(k, v.wire()));
            m.put("bindings", b);
            return m;
        }
    }

    record OpenExternal(List<String> schemes) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("schemes", schemes);
            return m;
        }
    }

    record Scopes(Network network, Exec exec, Fs fs,
                  Secrets secrets, OpenExternal openExternal) {
        static final Scopes EMPTY = new Scopes(null, null, null, null, null);

        boolean isEmpty() {
            return network == null
                    && exec == null
                    && fs == null
                    && secrets == null
                    && openExternal == null;
        }

        Scopes withNetwork(Network n) {
            return new Scopes(n, exec, fs, secrets, openExternal);
        }

        Scopes withExec(Exec e) {
            return new Scopes(network, e, fs, secrets, openExternal);
        }

        Scopes withFs(Fs f) {
            return new Scopes(network, exec, f, secrets, openExternal);
        }

        Scopes withSecrets(Secrets s) {
            return new Scopes(network, exec, fs, s, openExternal);
        }

        Scopes withOpenExternal(OpenExternal o) {
            return new Scopes(network, exec, fs, secrets, o);
        }

        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            if (network != null) {
                m.put("network", network.wire());
            }
            if (exec != null) {
                m.put("exec", exec.wire());
            }
            if (fs != null) {
                m.put("fs", fs.wire());
            }
            if (secrets != null) {
                m.put("secrets", secrets.wire());
            }
            if (openExternal != null) {
                m.put("openExternal", openExternal.wire());
            }
            return m;
        }

        /** The stored form back (a record written by {@link #wire}). */
        @SuppressWarnings("unchecked")
        static Scopes fromWire(Object raw) {
            if (!(raw instanceof Map<?, ?> m)) {
                return null;
            }
            Network n = null;
            if (m.get("network") instanceof Map<?, ?> x) {
                n = new Network(strings(x.get("origins")), strings(x.get("methods")), Boolean.TRUE.equals(x.get("allowPrivateNet")));
            }
            Exec e = null;
            if (m.get("exec") instanceof Map<?, ?> x) {
                e = new Exec(strings(x.get("commands")), Boolean.TRUE.equals(x.get("allowShell")),
                        x.get("cwdMode") instanceof String s ? s : "temp");
            }
            Fs f = null;
            if (m.get("fs") instanceof Map<?, ?> x) {
                f = new Fs(x.get("read") == null ? null : strings(x.get("read")),
                        x.get("write") == null ? null : strings(x.get("write")));
            }
            Secrets s = null;
            if (m.get("secrets") instanceof Map<?, ?> x) {
                var b = new TreeMap<String, Binding>(AppBundle::compareBytes);
                if (x.get("bindings") instanceof Map<?, ?> bm) {
                    for (var be : ((Map<String, Object>) bm).entrySet()) {
                        if (be.getValue() instanceof Map<?, ?> bv) {
                            b.put(be.getKey(),
                                    new Binding(strings(bv.get("origins")), strings(bv.get("commands"))));
                        }
                    }
                }
                s = new Secrets(strings(x.get("names")), b);
            }
            OpenExternal o = null;
            if (m.get("openExternal") instanceof Map<?, ?> x) {
                o = new OpenExternal(strings(x.get("schemes")));
            }
            return new Scopes(n, e, f, s, o);
        }
    }

    static List<String> strings(Object raw) {
        var out = new ArrayList<String>();
        if (raw instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String s) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    /** {@code executionPolicy}. */
    record ExecutionPolicy(String exec) {
        boolean prompts() {
            return exec.equals("prompt-each-time");
        }

        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("exec", exec);
            return m;
        }
    }

    record Risk(String tier, List<String> flags) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("tier", tier);
            m.put("flags", flags);
            return m;
        }
    }

    // ---- syntax --------------------------------------------------------------------------

    static RpcException invalidManifest(String detail, String field) {
        return AppBundle.invalidManifest(detail, field);
    }

    private static String pointer(String key) {
        return key.replace("~", "~0").replace("/", "~1");
    }

    private static void keys(Map<?, ?> obj, List<String> allowed,
            String at) {
        for (Object k : obj.keySet()) {
            if (!allowed.contains(k)) {
                throw invalidManifest("unknown key " + Toml.rustDebug((String) k), at + "/" + pointer((String) k));
            }
        }
    }

    private static Map<?, ?> object(Object v, String field) {
        if (v instanceof Map<?, ?> m) {
            return m;
        }
        throw invalidManifest("must be an object", field);
    }

    /**
     * A list of unique strings, {@code min..max} entries, each checked by
     * {@code item}.
     */
    private static List<String> stringList(
            Map<?, ?> obj,
            String key,
            String at,
            int min,
            int max,
            Predicate<String> item) {
        String field = at + "/" + key;
        if (!obj.containsKey(key)) {
            return null;
        }
        if (!(obj.get(key) instanceof List<?> items)) {
            throw invalidManifest(key + " must be an array", field);
        }
        if (items.size() < min || items.size() > max) {
            throw invalidManifest(key + " needs " + min + "–" + max + " entries", field);
        }
        var out = new ArrayList<String>();
        for (int i = 0; i < items.size(); i++) {
            String atI = field + "/" + i;
            if (!(items.get(i) instanceof String s)) {
                throw invalidManifest("an entry must be a string", atI);
            }
            if (!item.test(s)) {
                throw invalidManifest("invalid entry " + Toml.rustDebug(s), atI);
            }
            if (out.contains(s)) {
                throw invalidManifest("duplicate entry " + Toml.rustDebug(s), atI);
            }
            out.add(s);
        }
        return out;
    }

    private static boolean boolKey(Map<?, ?> obj, String key,
            String at) {
        Object v = obj.get(key);
        if (v == null && !obj.containsKey(key)) {
            return false;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        throw invalidManifest(key + " must be a boolean", at + "/" + key);
    }

    /** {@code is_absolute_syntax}: {@code /…} or a drive form. */
    static boolean isAbsoluteSyntax(String s) {
        return s.startsWith("/")
                || (s.length() >= 3
                        && s.charAt(0) < 0x80
                        && Character.isLetter(s.charAt(0))
                        && s.charAt(1) == ':'
                        && (s.charAt(2) == '\\' || s.charAt(2) == '/'));
    }

    /** A parsed origin; {@code port} is -1 when not written. */
    record Origin(String scheme, String host, int port) {}

    /**
     * Rust's {@code Ipv4Addr::from_str}: four decimal octets without leading
     * zeros.
     */
    static int[] parseIpv4(String s) {
        String[] parts = s.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        int[] out = new int[4];
        for (int i = 0; i < 4; i++) {
            String p = parts[i];
            if (p.isEmpty()
                    || p.length() > 3
                    || (p.length() > 1 && p.charAt(0) == '0')
                    || !p.chars().allMatch(c -> c >= '0' && c <= '9')) {
                return null;
            }
            int v = Integer.parseInt(p);
            if (v > 255) {
                return null;
            }
            out[i] = v;
        }
        return out;
    }

    private static int hexGroup(String g) {
        if (g.isEmpty() || g.length() > 4) {
            return -1;
        }
        for (int i = 0; i < g.length(); i++) {
            if (Character.digit(g.charAt(i), 16) < 0 || g.charAt(i) > 0x7f) {
                return -1;
            }
        }
        return Integer.parseInt(g, 16);
    }

    /** Groups of one side of {@code ::}, an embedded IPv4 allowed last. */
    private static List<Integer> groups(String s, boolean allowV4) {
        var out = new ArrayList<Integer>();
        if (s.isEmpty()) {
            return out;
        }
        String[] parts = s.split(":", -1);
        for (int i = 0; i < parts.length; i++) {
            String p = parts[i];
            if (allowV4 && i == parts.length - 1 && p.contains(".")) {
                int[] v4 = parseIpv4(p);
                if (v4 == null) {
                    return null;
                }
                out.add(v4[0] << 8 | v4[1]);
                out.add(v4[2] << 8 | v4[3]);
                continue;
            }
            int g = hexGroup(p);
            if (g < 0) {
                return null;
            }
            out.add(g);
        }
        return out;
    }

    /** Rust's {@code Ipv6Addr::from_str}: the eight 16-bit pieces, or null. */
    static int[] parseIpv6(String s) {
        int dbl = s.indexOf("::");
        List<Integer> head;
        List<Integer> tail;
        if (dbl < 0) {
            head = groups(s, true);
            if (head == null || head.size() != 8) {
                return null;
            }
            tail = List.of();
        } else {
            if (s.indexOf("::", dbl + 1) >= 0) {
                return null;
            }
            String h = s.substring(0, dbl);
            String t = s.substring(dbl + 2);
            head = groups(h, false);
            tail = groups(t, true);
            if (head == null || tail == null || head.size() + tail.size() > 7) {
                return null;
            }
        }
        int[] out = new int[8];
        for (int i = 0; i < head.size(); i++) {
            out[i] = head.get(i);
        }
        for (int i = 0; i < tail.size(); i++) {
            out[8 - tail.size() + i] = tail.get(i);
        }
        return out;
    }

    /**
     * The WHATWG IPv6 serializer (lower-case, the first longest zero run
     * compressed).
     */
    static String serializeIpv6(int[] pieces) {
        int best = -1;
        int bestLen = 1;
        for (int i = 0; i < 8; ) {
            if (pieces[i] != 0) {
                i++;
                continue;
            }
            int j = i;
            while (j < 8 && pieces[j] == 0) {
                j++;
            }
            if (j - i > bestLen) {
                best = i;
                bestLen = j - i;
            }
            i = j;
        }
        var sb = new StringBuilder();
        for (int i = 0; i < 8; i++) {
            if (i == best) {
                sb.append(i == 0 ? "::" : ":");
                i += bestLen - 1;
                continue;
            }
            sb.append(Integer.toHexString(pieces[i]));
            if (i < 7) {
                sb.append(':');
            }
        }
        return sb.toString();
    }

    /**
     * {@code parse_origin}: {@code scheme://host[:port]}; {@code wildcard}
     * allows a leading {@code *.}.
     */
    static Origin parseOrigin(String s, boolean wildcard) {
        int sep = s.indexOf("://");
        if (sep < 0) {
            return null;
        }
        String scheme = s.substring(0, sep);
        String rest = s.substring(sep + 3);
        if (!scheme.equals("https") && !scheme.equals("http")) {
            return null;
        }
        if (rest.isEmpty() || rest.chars().anyMatch(c ->
                c == '/'
                        || c == '?'
                        || c == '#'
                        || c == '@'
                        || c == '\\')) {
            return null;
        }
        String host;
        String port;
        if (rest.startsWith("[")) {
            int close = rest.indexOf(']');
            if (close < 0) {
                return null;
            }
            String inner = rest.substring(1, close);
            if (parseIpv6(inner) == null) {
                return null;
            }
            String after = rest.substring(close + 1);
            if (after.isEmpty()) {
                port = null;
            } else if (after.startsWith(":")) {
                port = after.substring(1);
            } else {
                return null;
            }
            host = rest.substring(0, close + 1);
        } else {
            int colon = rest.lastIndexOf(':');
            if (colon >= 0) {
                host = rest.substring(0, colon);
                port = rest.substring(colon + 1);
            } else {
                host = rest;
                port = null;
            }
        }
        int portNum = -1;
        if (port != null) {
            if (port.isEmpty()
                    || port.startsWith("0")
                    || !port.chars().allMatch(c -> c >= '0' && c <= '9')
                    || port.length() > 5) {
                return null;
            }
            int n = Integer.parseInt(port);
            if (n == 0
                    || n > 65535
                    || (scheme.equals("https") && n == 443)
                    || (scheme.equals("http") && n == 80)) {
                return null;
            }
            portNum = n;
        }
        if (host.isEmpty() || host.length() > 253) {
            return null;
        }
        if (!host.startsWith("[") && parseIpv4(host) == null) {
            String name = host;
            if (host.startsWith("*.") && wildcard) {
                name = host.substring(2);
                if (!name.contains(".")) {
                    return null;
                }
            }
            for (String l : name.split("\\.", -1)) {
                if (l.isEmpty()
                        || l.length() > 63
                        || l.startsWith("-")
                        || l.endsWith("-")
                        || !l.chars().allMatch(c ->
                                (c >= 'a' && c <= 'z')
                                        || (c >= '0' && c <= '9')
                                        || c == '-')) {
                    return null;
                }
            }
            String last = name.substring(name.lastIndexOf('.') + 1);
            if (last.chars().allMatch(c -> c >= '0' && c <= '9')) {
                return null;
            }
        }
        return new Origin(scheme, host, portNum);
    }

    /**
     * {@code is_origin_pattern}: a parsable origin whose written form is its
     * WHATWG origin serialization (no IPv4 look-alike last label, canonical
     * IPv6, decodable punycode labels).
     */
    static boolean isOriginPattern(String s) {
        Origin o = parseOrigin(s, true);
        if (o == null) {
            return false;
        }
        String host = o.host();
        if (host.startsWith("[")) {
            int[] pieces = parseIpv6(host.substring(1, host.length() - 1));
            return pieces != null && ("[" + serializeIpv6(pieces) + "]").equals(host);
        }
        if (parseIpv4(host) != null) {
            return true;
        }
        String name = host.startsWith("*.") ? "x." + host.substring(2) : host;
        String last = name.substring(name.lastIndexOf('.') + 1);
        if (last.startsWith("0x") && last.substring(2)
                .chars()
                .allMatch(c -> Character.digit(c, 16) >= 0)) {
            return false;
        }
        for (String label : name.split("\\.", -1)) {
            if (label.startsWith("xn--") && !Punycode.decodes(label.substring(4))) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code origin_matches}: whether pattern {@code pattern} (or {@code "*"})
     * matches {@code url}'s origin.
     */
    static boolean originMatches(String pattern, URI url) {
        if (pattern.equals("*")) {
            return true;
        }
        Origin o = parseOrigin(pattern, true);
        if (o == null || url.getScheme() == null || !url.getScheme().equals(o.scheme())) {
            return false;
        }
        int urlPort = url.getPort();
        int defaultPort = url.getScheme().equals("https") ? 443 : 80;
        if (urlPort == defaultPort) {
            urlPort = -1;
        }
        if (urlPort != o.port()) {
            return false;
        }
        String urlHost = url.getHost();
        if (urlHost == null) {
            return false;
        }
        urlHost = urlHost.toLowerCase(Locale.ROOT);
        String host = o.host();
        if (host.startsWith("*.")) {
            String suffix = host.substring(1);
            return urlHost.endsWith(suffix) && urlHost.length() - suffix.length() > 0;
        }
        if (host.startsWith("[")) {
            int[] a = parseIpv6(host.substring(1, host.length() - 1));
            String u = urlHost.startsWith("[") ? urlHost.substring(1, urlHost.length() - 1) : urlHost;
            int[] b = parseIpv6(u);
            return a != null && b != null && Arrays.equals(a, b);
        }
        return urlHost.equals(host);
    }

    /** One {@code exec.commands} entry, {@code "*"} excluded. */
    static boolean isCommandEntry(String s) {
        if (s.contains("\0")) {
            return false;
        }
        if (isAbsoluteSyntax(s)) {
            return s.getBytes(StandardCharsets.UTF_8).length <= AppPaths.MAX_PATH_BYTES;
        }
        return isProgramName(s);
    }

    static boolean isProgramName(String s) {
        return !s.isEmpty()
                && s.codePointCount(0, s.length()) <= 255
                && !s.equals(".")
                && !s.equals("..")
                && s.chars().allMatch(c ->
                        c < 0x80
                                && (Character.isLetterOrDigit(c)
                                        || c == '.'
                                        || c == '_'
                                        || c == '+'
                                        || c == '-'));
    }

    static boolean isFsEntry(String s) {
        if (s.getBytes(StandardCharsets.UTF_8).length > AppPaths.MAX_PATH_BYTES || s.contains("\0")) {
            return false;
        }
        if (!s.startsWith("~/") && !isAbsoluteSyntax(s)) {
            return false;
        }
        for (String seg : s.split("[/\\\\]", -1)) {
            if (seg.equals("..")) {
                return false;
            }
        }
        return true;
    }

    private static void starAlone(List<String> list, String field) {
        if (list.size() > 1 && list.contains("*")) {
            throw invalidManifest("\"*\" must be the only entry", field);
        }
    }

    static boolean validSecretName(String n) {
        try {
            SecretRequests.validateName(n);
            return true;
        } catch (RpcException e) {
            return false;
        }
    }

    // ---- manifest ------------------------------------------------------------------------

    /**
     * {@code parse_manifest_scopes}: {@code permissions.scopes} with its
     * defaults.
     */
    static Scopes parseManifest(Map<?, ?> perms, long level,
            List<String> features) {
        final String at0 = "/permissions/scopes";
        Map<?, ?> obj = perms.containsKey("scopes") ? object(perms.get("scopes"), at0) : Map.of();
        keys(obj, List.of("network", "exec", "fs", "secrets", "openExternal"), at0);
        if (level < 3) {
            for (Object k : obj.keySet()) {
                if (!k.equals("openExternal")) {
                    throw invalidManifest("a level 1 or 2 app may have only the openExternal scope", at0 + "/" + k);
                }
            }
        }
        for (String[] fk : new String[][] {{"network", "network"}, {"exec", "exec"}, {"secrets", "secrets"}}) {
            boolean has = features.contains(fk[0]);
            boolean scoped = obj.containsKey(fk[1]);
            if (has && !scoped) {
                throw invalidManifest("the " + fk[0] + " feature needs scopes." + fk[1], at0);
            }
            if (!has && scoped) {
                throw invalidManifest("scopes." + fk[1] + " needs the " + fk[0] + " feature", at0 + "/" + fk[1]);
            }
        }
        if (obj.containsKey("openExternal") && !features.contains("openExternal")) {
            throw invalidManifest("scopes.openExternal needs the openExternal feature", at0 + "/openExternal");
        }
        boolean fsRead = features.contains("fsRead");
        boolean fsWrite = features.contains("fsWrite");
        boolean hasFs = obj.containsKey("fs");
        if ((fsRead || fsWrite) != hasFs) {
            throw invalidManifest(hasFs ? "scopes.fs needs the fsRead or fsWrite feature" : "the fsRead and fsWrite features need scopes.fs",
                    hasFs ? at0 + "/fs" : at0);
        }
        Scopes scopes = Scopes.EMPTY;
        if (obj.containsKey("network")) {
            String at = at0 + "/network";
            Map<?, ?> n = object(obj.get("network"), at);
            keys(n, List.of("origins", "methods", "allowPrivateNet"), at);
            List<String> origins = stringList(n, "origins", at, 1, 64,
                    s -> s.equals("*") || isOriginPattern(s));
            if (origins == null) {
                throw invalidManifest("origins is required", at + "/origins");
            }
            starAlone(origins, at + "/origins");
            List<String> methods = stringList(n, "methods", at, 1, HTTP_METHODS.size(),
                    HTTP_METHODS::contains);
            if (methods == null) {
                methods = List.of("GET", "HEAD");
            }
            scopes = scopes.withNetwork(new Network(origins, methods, boolKey(n, "allowPrivateNet", at)));
        }
        if (obj.containsKey("exec")) {
            String at = at0 + "/exec";
            Map<?, ?> e = object(obj.get("exec"), at);
            keys(e, List.of("commands", "allowShell", "cwdMode"), at);
            List<String> commands = stringList(e, "commands", at, 1, 64,
                    s -> s.equals("*") || isCommandEntry(s));
            if (commands == null) {
                throw invalidManifest("commands is required", at + "/commands");
            }
            starAlone(commands, at + "/commands");
            String cwdMode;
            if (!e.containsKey("cwdMode")) {
                cwdMode = "temp";
            } else if (e.get("cwdMode") instanceof String m && CWD_MODES.contains(m)) {
                cwdMode = m;
            } else {
                throw invalidManifest("cwdMode must be temp, approved-dirs or any", at + "/cwdMode");
            }
            scopes = scopes.withExec(new Exec(commands, boolKey(e, "allowShell", at), cwdMode));
        }
        if (hasFs) {
            String at = at0 + "/fs";
            Map<?, ?> f = object(obj.get("fs"), at);
            keys(f, List.of("read", "write"), at);
            List<String> read = null;
            List<String> write = null;
            for (String key : List.of("read", "write")) {
                boolean needed = key.equals("read") ? fsRead : fsWrite;
                String field = at + "/" + key;
                List<String> list = stringList(f, key, at, 1, 32,
                        s -> s.equals(USER_PICK) || isFsEntry(s));
                if (list == null && needed) {
                    throw invalidManifest("fs." + key + " is required", field);
                }
                if (list != null && !needed) {
                    throw invalidManifest("fs."
                            + key
                            + " needs the "
                            + (key.equals("read") ? "fsRead" : "fsWrite")
                            + " feature",
                            field);
                }
                if (key.equals("read")) {
                    read = list;
                } else {
                    write = list;
                }
            }
            scopes = scopes.withFs(new Fs(read, write));
        }
        if (obj.containsKey("secrets")) {
            String at = at0 + "/secrets";
            Map<?, ?> s = object(obj.get("secrets"), at);
            keys(s, List.of("names", "bindings"), at);
            List<String> names = stringList(s, "names", at, 1, 16,
                    AppScopes::validSecretName);
            if (names == null) {
                throw invalidManifest("names is required", at + "/names");
            }
            var bindings = new TreeMap<String, Binding>(AppBundle::compareBytes);
            if (s.containsKey("bindings")) {
                String bat = at + "/bindings";
                for (var be : object(s.get("bindings"), bat).entrySet()) {
                    String name = (String) be.getKey();
                    String nat = bat + "/" + name;
                    if (!names.contains(name)) {
                        throw invalidManifest("a binding key must be in names", nat);
                    }
                    Map<?, ?> spec = object(be.getValue(), nat);
                    keys(spec, List.of("origins", "commands"), nat);
                    Network net = scopes.network();
                    Exec exe = scopes.exec();
                    List<String> origins = stringList(spec, "origins", nat, 0, 64,
                            o -> net != null && net.origins().contains(o));
                    List<String> commands = stringList(spec, "commands", nat, 0, 65,
                            c -> c.equals(SHELL_BINDING) || (exe != null && exe.commands().contains(c)));
                    bindings.put(
                            name,
                            new Binding(origins == null ? List.of() : origins,
                                    commands == null ? List.of() : commands));
                }
            }
            scopes = scopes.withSecrets(new Secrets(names, bindings));
        }
        if (obj.containsKey("openExternal")) {
            String at = at0 + "/openExternal";
            Map<?, ?> o = object(obj.get("openExternal"), at);
            keys(o, List.of("schemes"), at);
            List<String> schemes = stringList(o, "schemes", at, 1, 2,
                    x -> x.equals("https") || x.equals("mailto"));
            if (schemes == null) {
                throw invalidManifest("schemes is required", at + "/schemes");
            }
            scopes = scopes.withOpenExternal(new OpenExternal(schemes));
        } else if (features.contains("openExternal")) {
            scopes = scopes.withOpenExternal(new OpenExternal(List.of("https")));
        }
        return scopes;
    }

    // ---- risk ----------------------------------------------------------------------------

    /** {@code critical_flags}, sorted. */
    static List<String> criticalFlags(Scopes scopes, Policy policy) {
        var flags = new ArrayList<String>();
        if (scopes.network() != null) {
            if (scopes.network()
                      .origins()
                      .equals(List.of("*"))) {
                flags.add("network-any-origin");
            }
            if (scopes.network().allowPrivateNet()) {
                flags.add("network-private");
            }
        }
        if (scopes.exec() != null) {
            if (scopes.exec()
                      .commands()
                      .equals(List.of("*"))) {
                flags.add("exec-any-command");
            }
            if (scopes.exec().allowShell()) {
                flags.add("exec-shell");
            }
            if (scopes.exec()
                      .cwdMode()
                      .equals("any")) {
                flags.add("exec-cwd-any");
            }
        }
        if (scopes.fs() != null) {
            List<Path> read = expanded(scopes.fs().read(), policy);
            List<Path> write = expanded(scopes.fs().write(), policy);
            boolean broad = write.stream().anyMatch(p ->
                    isRootOrEmpty(p) || (policy.home() != null && AppPaths.within(policy.home(), p)));
            if (broad) {
                flags.add("fs-write-broad");
            }
            if (read.stream().anyMatch(policy::isSensitive) || write.stream().anyMatch(policy::isSensitive)) {
                flags.add("fs-sensitive");
            }
        }
        flags.sort(AppBundle::compareBytes);
        return flags;
    }

    /** Rust's {@code Path::parent() == None}: the root, or the empty path. */
    static boolean isRootOrEmpty(Path p) {
        return p.getNameCount() == 0 || p.toString().isEmpty();
    }

    private static List<Path> expanded(List<String> list, Policy policy) {
        var out = new ArrayList<Path>();
        if (list != null) {
            for (String e : list) {
                if (!e.equals(USER_PICK)) {
                    Path p = policy.expand(e);
                    if (p != null) {
                        out.add(p);
                    }
                }
            }
        }
        return out;
    }

    /** {@code risk}: {@code App.risk} from the requested permissions. */
    static Risk risk(List<String> features, Scopes scopes, Policy policy) {
        List<String> flags = criticalFlags(scopes, policy);
        boolean level3OrCustom = features.stream().anyMatch(AppBundle.LEVEL3_FEATURES::contains) || (scopes.openExternal() != null && !scopes.openExternal()
                .schemes()
                .equals(List.of("https")));
        String tier = !flags.isEmpty() ? "critical" : level3OrCustom ? "scoped" : "standard";
        return new Risk(tier, flags);
    }

    // ---- approval ------------------------------------------------------------------------

    static RpcException grantInvalid(String detail) {
        return AppLibrary.invalidParams(detail);
    }

    private static List<String> grantedStrings(Object v, String key) {
        if (!(v instanceof List<?> items)) {
            throw grantInvalid("grantedScopes." + key + " must be an array");
        }
        var out = new ArrayList<String>();
        for (Object it : items) {
            if (!(it instanceof String s)) {
                throw grantInvalid("grantedScopes." + key + " entries must be strings");
            }
            if (out.contains(s)) {
                throw grantInvalid("grantedScopes." + key + " has a duplicate");
            }
            out.add(s);
        }
        return out;
    }

    private static List<String> subset(Map<?, ?> granted, String key,
            List<String> requested, String path) {
        if (!granted.containsKey(key)) {
            return null;
        }
        List<String> list = grantedStrings(granted.get(key), path + "." + key);
        if (list.isEmpty()) {
            throw grantInvalid("grantedScopes." + path + "." + key + " must not be empty");
        }
        if (!requested.containsAll(list)) {
            throw grantInvalid("grantedScopes." + path + "." + key + " must be a subset of the request");
        }
        return list;
    }

    private static boolean flag(Map<?, ?> granted, String key,
            boolean requested, String path) {
        if (!granted.containsKey(key)) {
            return false;
        }
        if (granted.get(key) instanceof Boolean b) {
            if (b && !requested) {
                throw grantInvalid("grantedScopes." + path + "." + key + " is true only when requested");
            }
            return b;
        }
        throw grantInvalid("grantedScopes." + path + "." + key + " must be a boolean");
    }

    private static void grantedKeys(Map<?, ?> m, List<String> allowed,
            String path) {
        for (Object k : m.keySet()) {
            if (!allowed.contains(k)) {
                throw grantInvalid("grantedScopes." + path + ": unknown key " + Toml.rustDebug((String) k));
            }
        }
    }

    /** {@code restricted_bindings}. */
    private static TreeMap<String, Binding> restrictedBindings(Secrets requested, List<String> names, Network network,
            Exec exec) {
        var out = new TreeMap<String, Binding>(AppBundle::compareBytes);
        requested.bindings().forEach(
                (n, b) -> {
                    if (!names.contains(n)) {
                        return;
                    }
                    List<String> origins = b.origins()
                                            .stream()
                                            .filter(o -> network != null && network.origins().contains(o))
                                            .toList();
                    List<String> commands = b.commands()
                            .stream()
                            .filter(c -> c.equals(SHELL_BINDING)
                                    ? exec != null && exec.allowShell()
                                    : exec != null && exec.commands().contains(c))
                            .toList();
                    out.put(n, new Binding(origins, commands));
                });
        return out;
    }

    /**
     * {@code effective_binding}: the explicit binding, or every granted origin
     * and command.
     */
    static Binding effectiveBinding(Scopes grant, String name) {
        if (grant.secrets() != null && grant.secrets()
                .bindings()
                .get(name)
                != null) {
            return grant.secrets()
                        .bindings()
                        .get(name);
        }
        return new Binding(
                grant.network() == null ? List.of() : grant.network().origins(),
                grant.exec() == null ? List.of() : grant.exec().commands());
    }

    private static Map<String, List<List<String>>> norm(Map<String, Binding> m) {
        var out = new TreeMap<String, List<List<String>>>();
        m.forEach(
                (k, b) -> {
                    var o = new ArrayList<>(b.origins());
                    var c = new ArrayList<>(b.commands());
                    o.sort(AppBundle::compareBytes);
                    c.sort(AppBundle::compareBytes);
                    out.put(k, List.of(o, c));
                });
        return out;
    }

    /**
     * {@code check_grant}: {@code app.approve}'s {@code grantedScopes} against
     * the request for the granted features; null when nothing scoped is
     * granted.
     */
    static Scopes checkGrant(Scopes requested, List<String> features, Object raw,
            Policy policy) {
        Map<?, ?> granted;
        if (raw == null) {
            granted = Map.of();
        } else if (raw instanceof Map<?, ?> m) {
            granted = m;
        } else {
            throw grantInvalid("grantedScopes must be an object");
        }
        grantedKeys(granted, List.of("network", "exec", "fs", "secrets", "openExternal"), "");
        Object[][] needs = {
            {"network", features.contains("network")},
            {"exec", features.contains("exec")},
            {"fs", features.contains("fsRead") || features.contains("fsWrite")},
            {"secrets", features.contains("secrets")},
            {"openExternal", features.contains("openExternal") && granted.containsKey("openExternal")},};
        for (Object[] n : needs) {
            String key = (String) n[0];
            boolean needed = (Boolean) n[1];
            boolean present = granted.containsKey(key);
            if (needed && !present) {
                throw grantInvalid("grantedScopes." + key + " is required for the granted feature");
            }
            if (!needed && present) {
                throw grantInvalid("grantedScopes." + key + " names a feature that is not granted");
            }
        }
        Scopes out = Scopes.EMPTY;
        if (granted.containsKey("network")) {
            Network req = requested.network();
            if (req == null) {
                throw grantInvalid("grantedScopes.network was not requested");
            }
            if (!(granted.get("network") instanceof Map<?, ?> g)) {
                throw grantInvalid("grantedScopes.network must be an object");
            }
            grantedKeys(g, List.of("origins", "methods", "allowPrivateNet"), "network");
            List<String> origins = subset(g, "origins", req.origins(), "network");
            if (origins == null) {
                throw grantInvalid("grantedScopes.network.origins is required");
            }
            List<String> methods = subset(g, "methods", req.methods(), "network");
            if (methods == null) {
                throw grantInvalid("grantedScopes.network.methods is required");
            }
            out = out.withNetwork(new Network(origins, methods, flag(g, "allowPrivateNet", req.allowPrivateNet(), "network")));
        }
        if (granted.containsKey("exec")) {
            Exec req = requested.exec();
            if (req == null) {
                throw grantInvalid("grantedScopes.exec was not requested");
            }
            if (!(granted.get("exec") instanceof Map<?, ?> g)) {
                throw grantInvalid("grantedScopes.exec must be an object");
            }
            grantedKeys(g, List.of("commands", "allowShell", "cwdMode"), "exec");
            List<String> commands = subset(g, "commands", req.commands(), "exec");
            if (commands == null) {
                throw grantInvalid("grantedScopes.exec.commands is required");
            }
            String cwdMode;
            if (!g.containsKey("cwdMode")) {
                cwdMode = "temp";
            } else if (g.get("cwdMode") instanceof String m) {
                int a = CWD_MODES.indexOf(m);
                int b = CWD_MODES.indexOf(req.cwdMode());
                if (a < 0 || b < 0 || a > b) {
                    throw grantInvalid("grantedScopes.exec.cwdMode must be the requested mode or a narrower one");
                }
                cwdMode = m;
            } else {
                throw grantInvalid("grantedScopes.exec.cwdMode must be a string");
            }
            out = out.withExec(new Exec(commands, flag(g, "allowShell", req.allowShell(), "exec"), cwdMode));
        }
        if (granted.containsKey("fs")) {
            Fs req = requested.fs();
            if (req == null) {
                throw grantInvalid("grantedScopes.fs was not requested");
            }
            if (!(granted.get("fs") instanceof Map<?, ?> g)) {
                throw grantInvalid("grantedScopes.fs must be an object");
            }
            grantedKeys(g, List.of("read", "write"), "fs");
            List<String> readOut = null;
            List<String> writeOut = null;
            for (String key : List.of("read", "write")) {
                String feature = key.equals("read") ? "fsRead" : "fsWrite";
                List<String> requestedList = key.equals("read") ? req.read() : req.write();
                List<String> given = g.containsKey(key) ? grantedStrings(g.get(key), "fs." + key) : null;
                boolean grantedFeature = features.contains(feature);
                if (given != null && !grantedFeature) {
                    throw grantInvalid("grantedScopes.fs." + key + " needs the " + feature + " feature granted");
                }
                if (given == null && grantedFeature) {
                    throw grantInvalid("grantedScopes.fs." + key + " is required");
                }
                if (given != null
                        && given.isEmpty()
                        && (requestedList == null || !requestedList.contains(USER_PICK))) {
                    throw grantInvalid("grantedScopes.fs." + key + " must not be empty");
                }
                if (given == null) {
                    continue;
                }
                List<String> reqList = requestedList == null ? List.of() : requestedList;
                var literals = new ArrayList<Path>();
                for (String e : reqList) {
                    if (!e.equals(USER_PICK)) {
                        Path p = policy.expand(e);
                        if (p != null) {
                            literals.add(p);
                        }
                    }
                }
                boolean pickAllowed = reqList.contains(USER_PICK);
                int picks = 0;
                var canonList = new ArrayList<String>();
                for (String entry : given) {
                    boolean written = !entry.equals(USER_PICK) && reqList.contains(entry);
                    Path p;
                    if (written) {
                        p = policy.expand(entry);
                        if (p == null) {
                            throw grantInvalid("the daemon user has no home directory for ~/");
                        }
                    } else {
                        try {
                            p = Path.of(entry);
                        } catch (InvalidPathException e) {
                            throw grantInvalid("grantedScopes.fs." + key + " entries must be requested entries or absolute paths");
                        }
                    }
                    if (!p.isAbsolute()) {
                        throw grantInvalid("grantedScopes.fs." + key + " entries must be requested entries or absolute paths");
                    }
                    Path pp = p;
                    if (!written && literals.stream().noneMatch(l -> l.equals(pp))) {
                        if (!pickAllowed) {
                            throw grantInvalid("grantedScopes.fs." + key + " has a path outside the request");
                        }
                        picks++;
                        if (picks > MAX_PICKS) {
                            throw grantInvalid("grantedScopes.fs." + key + " has more than " + MAX_PICKS + " picked folders");
                        }
                    }
                    String s = policy.canonicalRoot(p, true).toString();
                    if (!canonList.contains(s)) {
                        canonList.add(s);
                    }
                }
                if (key.equals("read")) {
                    readOut = canonList;
                } else {
                    writeOut = canonList;
                }
            }
            out = out.withFs(new Fs(readOut, writeOut));
        }
        if (granted.containsKey("secrets")) {
            Secrets req = requested.secrets();
            if (req == null) {
                throw grantInvalid("grantedScopes.secrets was not requested");
            }
            if (!(granted.get("secrets") instanceof Map<?, ?> g)) {
                throw grantInvalid("grantedScopes.secrets must be an object");
            }
            grantedKeys(g, List.of("names", "bindings"), "secrets");
            List<String> names = subset(g, "names", req.names(), "secrets");
            if (names == null) {
                throw grantInvalid("grantedScopes.secrets.names is required");
            }
            TreeMap<String, Binding> bindings = restrictedBindings(req, names, out.network(), out.exec());
            if (g.containsKey("bindings")) {
                Map<String, Binding> given = parseBindings(g.get("bindings"));
                if (given == null) {
                    throw grantInvalid("grantedScopes.secrets.bindings is malformed");
                }
                if (!norm(given).equals(norm(bindings))) {
                    throw grantInvalid("grantedScopes.secrets.bindings must equal the requested bindings restricted to the grant");
                }
            }
            out = out.withSecrets(new Secrets(names, bindings));
        }
        if (granted.containsKey("openExternal")) {
            OpenExternal req = requested.openExternal() != null ? requested.openExternal() : new OpenExternal(List.of("https"));
            if (!(granted.get("openExternal") instanceof Map<?, ?> g)) {
                throw grantInvalid("grantedScopes.openExternal must be an object");
            }
            grantedKeys(g, List.of("schemes"), "openExternal");
            List<String> schemes = subset(g, "schemes", req.schemes(), "openExternal");
            if (schemes == null) {
                throw grantInvalid("grantedScopes.openExternal.schemes is required");
            }
            out = out.withOpenExternal(new OpenExternal(schemes));
        }
        return out.isEmpty() ? null : out;
    }

    /**
     * serde's {@code BTreeMap<String, Binding>}: both lists required, unknown
     * keys ignored.
     */
    private static Map<String, Binding> parseBindings(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) {
            return null;
        }
        var out = new TreeMap<String, Binding>();
        for (var e : m.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> b)
                    || !(b.get("origins") instanceof List<?> o)
                    || !(b.get("commands") instanceof List<?> c)
                    || !o.stream().allMatch(x -> x instanceof String)
                    || !c.stream().allMatch(x -> x instanceof String)) {
                return null;
            }
            out.put((String) e.getKey(),
                    new Binding(strings(o), strings(c)));
        }
        return out;
    }

    /** {@code check_execution_policy}: null unless exec is granted. */
    static ExecutionPolicy checkExecutionPolicy(Scopes grant, Object raw) {
        Exec exec = grant == null ? null : grant.exec();
        if (exec == null) {
            if (raw != null) {
                throw grantInvalid("executionPolicy is only allowed when exec is granted");
            }
            return null;
        }
        if (raw == null) {
            return new ExecutionPolicy(exec.commands().equals(List.of("*")) || exec.allowShell()
                    ? "prompt-each-time"
                    : "auto");
        }
        if (!(raw instanceof Map<?, ?> m)) {
            throw grantInvalid("executionPolicy must be an object");
        }
        if (m.keySet()
             .stream()
             .anyMatch(k -> !k.equals("exec"))) {
            throw grantInvalid("executionPolicy has an unknown key");
        }
        if (m.get("exec") instanceof String p && (p.equals("auto") || p.equals("prompt-each-time"))) {
            return new ExecutionPolicy(p);
        }
        throw grantInvalid("executionPolicy.exec must be auto or prompt-each-time");
    }
}
