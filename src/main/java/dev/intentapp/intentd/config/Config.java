package dev.intentapp.intentd.config;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * The daemon's {@code <data-dir>/config.toml}, as intentd keeps it: settings by
 * dotted wire path in a nested TOML schema, edited in place so comments and
 * layout survive ({@link Toml}), and replaced atomically. An older port's flat
 * {@code config.json} is moved into it once.
 */
public final class Config {
    public static final String WS_ENABLED = "server.wsApi.enabled";
    public static final String WS_PORT = "server.wsApi.port";
    public static final String BIND_ADDRESS = "server.bindAddress";
    public static final int DEFAULT_PORT = 5181;

    private final Path file;
    private Toml doc;

    public Config(Path dataDir) throws IOException {
        file = dataDir.resolve("config.toml");
        doc = new Toml(Files.exists(file) ? Files.readString(file) : "");
        Path legacy = dataDir.resolve("config.json");
        if (Files.exists(legacy)) {
            if (Json.parse(Files.readString(legacy)) instanceof Map<?, ?> map) {
                var next = new Toml(doc.text());
                map.forEach((k, v) -> {
                    if (next.get((String) k) == null) {
                        next.set((String) k, v);
                    }
                });
                save(next);
                doc = next;
            }
            Files.move(legacy, dataDir.resolve("config.json.migrated"), StandardCopyOption.REPLACE_EXISTING);
        }
    }

    public synchronized boolean wsEnabled() {
        return Boolean.TRUE.equals(doc.get(WS_ENABLED));
    }

    /** The saved WSS port, or {@code null} while unassigned. */
    public synchronized Integer wsPort() {
        return doc.get(WS_PORT) instanceof Number n ? n.intValue() : null;
    }

    /**
     * The configured bind set; a single string or an array of IPs. Defaults to
     * loopback.
     */
    public synchronized List<String> bindAddresses() {
        Object v = doc.get(BIND_ADDRESS);
        if (v instanceof String s) {
            return List.of(s);
        }
        if (v instanceof List<?> list && !list.isEmpty()) {
            return list.stream()
                       .map(String::valueOf)
                       .toList();
        }
        return List.of("127.0.0.1");
    }

    /** The value at a dotted path as written in the file, or null when absent. */
    public synchronized Object get(String key) {
        return doc.get(key);
    }

    public synchronized boolean has(String key) {
        return doc.get(key) != null;
    }

    /**
     * Applies {@code changes} (null removes) and saves atomically; on a write
     * failure nothing changes in memory.
     */
    public synchronized void putAll(Map<String, Object> changes) throws IOException {
        var next = new Toml(doc.text());
        changes.forEach(next::set);
        save(next);
        doc = next;
    }

    private void save(Toml next) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Path tmp = file.resolveSibling(".config.toml.tmp." + Long.toHexString(System.nanoTime()));
        Files.writeString(tmp, next.text());
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
