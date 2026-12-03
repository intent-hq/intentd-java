package dev.intentapp.intentd.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * The legacy owner bearer token (protocol §2.1, §2.3): 32 random bytes,
 * hex-encoded, stored under {@code server.auth.token} in a {@code 0600} file.
 * {@code INTENTD_AUTH_TOKEN} pins it.
 */
public final class TokenStore {
    private static final String KEY = "server.auth.token";
    private final Path file;
    private final boolean pinned;
    private volatile String token;

    public TokenStore(Path file) throws IOException {
        this.file = file;
        String env = System.getenv("INTENTD_AUTH_TOKEN");
        pinned = env != null && !env.isBlank();
        if (pinned) {
            token = env.strip();
        } else if (Files.exists(file)
                && Json.parse(Files.readString(file)) instanceof Map<?, ?> map
                && map.get(KEY) instanceof String saved
                && !saved.isEmpty()) {
            token = saved;
        } else {
            token = generate();
            save();
        }
    }

    public String token() {
        return token;
    }

    public boolean isPinned() {
        return pinned;
    }

    /** Constant-time comparison against the stored token. */
    public boolean matches(String candidate) {
        if (candidate == null) {
            return false;
        }
        return MessageDigest.isEqual(candidate.getBytes(StandardCharsets.UTF_8), token.getBytes(StandardCharsets.UTF_8));
    }

    public synchronized String rotate() throws IOException {
        if (pinned) {
            throw new IllegalStateException("cannot rotate token: INTENTD_AUTH_TOKEN is set (token is fixed by env)");
        }
        String previous = token;
        token = generate();
        try {
            save();
        } catch (IOException e) {
            token = previous;
            throw e;
        }
        return token;
    }

    private static String generate() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private void save() throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Files.deleteIfExists(tmp);
        Files.createFile(tmp);
        try {
            Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem.
        }
        var m = new LinkedHashMap<String, Object>();
        m.put(KEY, token);
        Files.writeString(tmp, Json.write(m) + "\n");
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
    }
}
