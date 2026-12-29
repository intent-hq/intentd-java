package dev.intentapp.intentd.config;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;
import java.util.TreeMap;

import dev.intentapp.intentd.json.Json;

/**
 * intentd's {@code FileSecretStore}: secret settings as a sorted JSON object of
 * strings in {@code <data-dir>/.secrets.json}, written pretty-printed with mode
 * {@code 0600} and an atomic rename. An older port's {@code secrets.json} is
 * moved to the new name on first use.
 */
public final class SecretStore {
    private final Path file;
    private final TreeMap<String, String> values = new TreeMap<>();

    public SecretStore(Path dataDir) throws IOException {
        file = dataDir.resolve(".secrets.json");
        Path legacy = dataDir.resolve("secrets.json");
        if (!Files.exists(file) && Files.exists(legacy)) {
            Files.move(legacy, file);
        }
        if (Files.exists(file)) {
            if (!(Json.parse(Files.readString(file)) instanceof Map<?, ?> map)) {
                throw new IOException("secrets file is not a JSON object: " + file);
            }
            map.forEach((k, v) -> {
                if (v instanceof String s) {
                    values.put((String) k, s);
                }
            });
        }
    }

    private SecretStore(Path file, boolean unused) throws IOException {
        this.file = file;
        if (Files.exists(file)) {
            if (!(Json.parse(Files.readString(file)) instanceof Map<?, ?> map)) {
                throw new IOException("secrets file is not a JSON object: " + file);
            }
            map.forEach((k, v) -> {
                if (v instanceof String s) {
                    values.put((String) k, s);
                }
            });
        }
    }

    /** {@code FileSecretStore::derived}: a store kept in its own file. */
    public static SecretStore atFile(Path file) throws IOException {
        return new SecretStore(file, true);
    }

    /** The backing file. */
    public Path file() {
        return file;
    }

    public synchronized String load(String account) {
        return values.get(account);
    }

    /** Store a secret; on a write failure nothing changes. */
    public synchronized void store(String account, String value) throws IOException {
        var next = new TreeMap<>(values);
        next.put(account, value);
        save(next);
        values.put(account, value);
    }

    public synchronized void delete(String account) throws IOException {
        if (!values.containsKey(account)) {
            return;
        }
        var next = new TreeMap<>(values);
        next.remove(account);
        save(next);
        values.remove(account);
    }

    /**
     * Applies a batch of {@code (account, value)} mutations ({@code null}
     * deletes, non-null stores) in one atomic file rewrite (#4770). Absent
     * deletes are idempotent and skip rewriting when no key changed.
     */
    public synchronized void updateMany(Map<String, String> updates) throws IOException {
        if (updates == null || updates.isEmpty()) {
            return;
        }
        var next = new TreeMap<>(values);
        boolean persistNeeded = false;
        for (var entry : updates.entrySet()) {
            String key = entry.getKey();
            String val = entry.getValue();
            if (val != null) {
                next.put(key, val);
                persistNeeded = true;
            } else if (next.remove(key) != null) {
                persistNeeded = true;
            }
        }
        if (!persistNeeded) {
            return;
        }
        save(next);
        values.clear();
        values.putAll(next);
    }

    private void save(Map<String, String> snapshot) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Path tmp = file.resolveSibling(".secrets.json.tmp." + Long.toHexString(System.nanoTime()));
        Files.createFile(tmp);
        try {
            Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem.
        }
        Files.writeString(tmp, Json.writePretty(snapshot));
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
