package dev.intentapp.intentd.config;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * The legacy owner bearer token (protocol §2.1, §2.3): 32 random bytes,
 * hex-encoded, stored under {@code server.auth.token} in a {@code 0600} file.
 * {@code INTENTD_AUTH_TOKEN} pins it.
 */
public final class TokenStore {
    private static final String KEY = "server.auth.token";
    private final SecretStore secrets;
    private final boolean pinned;
    private volatile String token;
    private final List<Runnable> rotations = new CopyOnWriteArrayList<>();

    public TokenStore(SecretStore secrets) throws IOException {
        this.secrets = secrets;
        String env = System.getenv("INTENTD_AUTH_TOKEN");
        pinned = env != null && !env.isBlank();
        String saved = secrets.load(KEY);
        if (pinned) {
            token = env.strip();
        } else if (saved != null && !saved.isEmpty()) {
            token = saved;
        } else {
            token = generate();
            secrets.store(KEY, token);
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
        String next = generate();
        secrets.store(KEY, next);
        token = next;
        for (var r : rotations) {
            r.run();
        }
        return next;
    }

    /**
     * Runs {@code listener} after each rotation (intentd's {@code
     * LegacyRotation} watch: connections the old token admitted close).
     */
    public void onRotate(Runnable listener) {
        rotations.add(listener);
    }

    private static String generate() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }
}
