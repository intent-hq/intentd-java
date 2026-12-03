package dev.intentapp.intentd.config;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * Per-user daemon config, persisted as flat dotted keys in {@code
 * <data-dir>/config.json}. intentd uses {@code config.toml}; this slice keeps
 * the same key paths with a JSON file.
 */
public final class Config {
    public static final String WS_ENABLED = "server.wsApi.enabled";
    public static final String WS_PORT = "server.wsApi.port";
    public static final String BIND_ADDRESS = "server.bindAddress";
    public static final int DEFAULT_PORT = 5181;

    private final Path file;
    private final Map<String, Object> values = new LinkedHashMap<>();
    private long revision;

    public Config(Path file) throws IOException {
        this.file = file;
        if (Files.exists(file)) {
            if (!(Json.parse(Files.readString(file)) instanceof Map<?, ?> map)) {
                throw new IOException("config is not a JSON object: " + file);
            }
            map.forEach((k, v) -> values.put((String) k, v));
        }
    }

    public synchronized boolean wsEnabled() {
        return Boolean.TRUE.equals(values.get(WS_ENABLED));
    }

    /** The saved WSS port, or {@code null} while unassigned. */
    public synchronized Integer wsPort() {
        return values.get(WS_PORT) instanceof Long l ? l.intValue() : null;
    }

    /**
     * The configured bind set; a single string or an array of IPs. Defaults to
     * loopback.
     */
    public synchronized List<String> bindAddresses() {
        Object v = values.get(BIND_ADDRESS);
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

    public synchronized Object get(String key) {
        return values.get(key);
    }

    public synchronized boolean has(String key) {
        return values.containsKey(key);
    }

    public synchronized long revision() {
        return revision;
    }

    /**
     * Applies {@code changes} and saves atomically; on a write failure nothing
     * changes in memory.
     */
    public synchronized void putAll(Map<String, Object> changes) throws IOException {
        var next = new LinkedHashMap<>(values);
        changes.forEach((k, v) -> {
            if (v == null) {
                next.remove(k);
            } else {
                next.put(k, v);
            }
        });
        save(next);
        values.clear();
        values.putAll(next);
        revision++;
    }

    private void save(Map<String, Object> snapshot) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Files.writeString(tmp, Json.write(snapshot) + "\n");
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
