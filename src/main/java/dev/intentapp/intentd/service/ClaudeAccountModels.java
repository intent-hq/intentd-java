package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;

/**
 * Stale account-model warning and refresh-time reset for Claude Code catalogs
 * ({@code claude_account_models.rs}, intentd #4128).
 */
final class ClaudeAccountModels {
    static final long STALE_AFTER_MS = 14L * 24 * 60 * 60 * 1000;
    private static final long DAY_MS = 24L * 60 * 60 * 1000;
    private static final long LOCK_STALE_MS = 10_000L;
    private static final long LOCK_SAFE_COMMIT_MS = 5_000L;
    private static final String OPTIONS_KEY = "additionalModelOptionsCache";
    private static final String ANSWERED_AT_KEY = "additionalModelOptionsAnsweredAt";
    private static final List<String> OTHER_AUTH = List.of("ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY");

    private final Path configFile;

    private ClaudeAccountModels(Path configFile) {
        this.configFile = configFile;
    }

    static ClaudeAccountModels fromEnv(Function<String, String> env) {
        String token = env.apply("CLAUDE_CODE_OAUTH_TOKEN");
        if (token == null || token.isBlank()) {
            return null;
        }
        for (String other : OTHER_AUTH) {
            String v = env.apply(other);
            if (v != null && !v.isBlank()) {
                return null;
            }
        }
        String configDir = env.apply("CLAUDE_CONFIG_DIR");
        Path file;
        if (configDir != null && !configDir.isBlank()) {
            file = Path.of(configDir.strip()).resolve(".claude.json");
        } else {
            String home = env.apply("HOME");
            if (home == null || home.isBlank()) {
                home = System.getProperty("user.home", "");
            }
            if (home.isBlank()) {
                return null;
            }
            file = Path.of(home).resolve(".claude.json");
        }
        return new ClaudeAccountModels(file);
    }

    static String warningText(long days) {
        return "Saved account models (like Fable) are " + days + " days old and CLAUDE_CODE_OAUTH_TOKEN can't update them. Refresh the model list to reset them.";
    }

    String warning(long nowMs) {
        Long ageMs = staleAgeMs(configFile, nowMs);
        if (ageMs == null || ageMs < STALE_AFTER_MS) {
            return null;
        }
        return warningText(ageMs / DAY_MS);
    }

    /**
     * Remove stale {@code additionalModelOptionsCache} / {@code
     * additionalModelOptionsAnsweredAt} from {@code .claude.json} under Claude
     * Code's {@code .claude.json.lock} directory lock.
     */
    @SuppressWarnings("unchecked")
    boolean clearStale(long nowMs) throws IOException {
        if (!Files.exists(configFile)) {
            return false;
        }
        Long preAge = staleAgeMs(configFile, nowMs);
        if (preAge == null || preAge < STALE_AFTER_MS) {
            return false;
        }
        Path target = Files.isSymbolicLink(configFile) ? configFile.toRealPath() : configFile;
        Path parent = target.getParent();
        if (parent == null) {
            return false;
        }
        Path lockDir = parent.resolve(".claude.json.lock");
        long acquiredAt = acquireLock(lockDir);
        if (acquiredAt < 0) {
            return false;
        }
        Object lockKey = fileKey(lockDir);
        try {
            if (!Files.exists(target)) {
                return false;
            }
            String raw = Files.readString(target, StandardCharsets.UTF_8);
            if (!(Json.parse(raw) instanceof Map<?, ?> parsed)) {
                return false;
            }
            var obj = new LinkedHashMap<String, Object>((Map<String, Object>) parsed);
            Long age = ageFromMap(obj, nowMs);
            if (age == null || age < STALE_AFTER_MS) {
                return false;
            }
            if (!obj.containsKey(OPTIONS_KEY) && !obj.containsKey(ANSWERED_AT_KEY)) {
                return false;
            }
            obj.remove(OPTIONS_KEY);
            obj.remove(ANSWERED_AT_KEY);
            if (System.currentTimeMillis() - acquiredAt > LOCK_SAFE_COMMIT_MS || !sameLock(lockDir, lockKey)) {
                return false;
            }
            Path tmp = parent.resolve(".claude.json.intentd-"
                    + ProcessHandle.current().pid()
                    + "-"
                    + System.nanoTime()
                    + ".tmp");
            try {
                Files.writeString(tmp, Json.write(obj) + "\n", StandardCharsets.UTF_8);
                try {
                    Files.setPosixFilePermissions(tmp, Files.getPosixFilePermissions(target));
                } catch (IOException | UnsupportedOperationException ignored) {
                    try {
                        Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rw-------"));
                    } catch (IOException | UnsupportedOperationException ignored2) {
                        // best effort
                    }
                }
                if (System.currentTimeMillis() - acquiredAt > LOCK_SAFE_COMMIT_MS || !sameLock(lockDir, lockKey)) {
                    return false;
                }
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                return true;
            } finally {
                Files.deleteIfExists(tmp);
            }
        } finally {
            if (sameLock(lockDir, lockKey)) {
                try {
                    Files.deleteIfExists(lockDir);
                } catch (IOException ignored) {
                    // best effort
                }
            }
        }
    }

    private static Long staleAgeMs(Path file, long nowMs) {
        try {
            if (!Files.isReadable(file)) {
                return null;
            }
            String raw = Files.readString(file, StandardCharsets.UTF_8);
            if (Json.parse(raw) instanceof Map<?, ?> obj) {
                return ageFromMap(obj, nowMs);
            }
        } catch (IOException | RuntimeException ignored) {
            // unreadable or malformed .claude.json
        }
        return null;
    }

    private static Long ageFromMap(Map<?, ?> obj, long nowMs) {
        if (!obj.containsKey(OPTIONS_KEY) && !obj.containsKey(ANSWERED_AT_KEY)) {
            return null;
        }
        if (!(obj.get(ANSWERED_AT_KEY) instanceof Number n)) {
            return null;
        }
        long at = n.longValue();
        if (at <= 0 || at > nowMs) {
            return null;
        }
        return nowMs - at;
    }

    private static long acquireLock(Path lockDir) {
        long deadline = System.currentTimeMillis() + 1_500L;
        while (System.currentTimeMillis() < deadline) {
            try {
                Files.createDirectory(lockDir);
                return System.currentTimeMillis();
            } catch (IOException e) {
                try {
                    if (Files.exists(lockDir)) {
                        long mtime = Files.getLastModifiedTime(lockDir).toMillis();
                        if (System.currentTimeMillis() - mtime > LOCK_STALE_MS) {
                            Files.deleteIfExists(lockDir);
                            continue;
                        }
                    }
                } catch (IOException ignored) {
                    // retry
                }
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return -1;
                }
            }
        }
        return -1;
    }

    private static Object fileKey(Path p) {
        try {
            return Files.readAttributes(p, BasicFileAttributes.class).fileKey();
        } catch (IOException e) {
            return null;
        }
    }

    private static boolean sameLock(Path lockDir, Object expectedKey) {
        if (!Files.isDirectory(lockDir)) {
            return false;
        }
        if (expectedKey == null) {
            return true;
        }
        return expectedKey.equals(fileKey(lockDir));
    }
}
