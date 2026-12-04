package dev.intentapp.intentd.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.service.AcpConnection.Failure;

/**
 * ACP session lifecycle requests (intentd {@code intent_acp::session}):
 * {@code session/new} / {@code load} / {@code resume} (60 s, or {@code
 * INTENTD_SESSION_SETUP_TIMEOUT_MS}), {@code session/prompt} bounded by an
 * activity-based idle timeout (30 min, or {@code
 * INTENTD_PROMPT_IDLE_TIMEOUT_MS}), {@code session/set_model}, {@code
 * session/set_config_option} and the {@code session/cancel} notification.
 */
final class AcpSession {
    private AcpSession() {}

    static Duration envMillis(String name, Duration fallback) {
        String v = System.getenv(name);
        if (v != null) {
            try {
                return Duration.ofMillis(Long.parseLong(v));
            } catch (NumberFormatException ignored) {
                // fall back
            }
        }
        return fallback;
    }

    static Duration setupTimeout() {
        return envMillis("INTENTD_SESSION_SETUP_TIMEOUT_MS", Duration.ofSeconds(60));
    }

    static Duration promptIdleTimeout() {
        return envMillis("INTENTD_PROMPT_IDLE_TIMEOUT_MS", Duration.ofMinutes(30));
    }

    /** The last {@code session/update} time; the prompt loop polls it. */
    static final class Activity {
        private final AtomicLong last = new AtomicLong(System.nanoTime());

        void touch() {
            last.set(System.nanoTime());
        }

        long idleMs() {
            return (System.nanoTime() - last.get()) / 1_000_000;
        }
    }

    private static Map<String, Object> sessionRequest(String sessionId, String cwd, List<Object> mcpServers,
            Map<String, Object> meta) {
        var m = new LinkedHashMap<String, Object>();
        if (meta != null) {
            m.put("_meta", meta);
        }
        if (sessionId != null) {
            m.put("sessionId", sessionId);
        }
        m.put("cwd", cwd);
        m.put("mcpServers", mcpServers == null ? new ArrayList<Object>() : mcpServers);
        return m;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> object(Object result, String method) throws Failure {
        if (!(result instanceof Map<?, ?> m)) {
            throw Failure.protocol("invalid "
                    + method
                    + " response: invalid type: "
                    + (result == null ? "null" : "value")
                    + ", expected struct");
        }
        return (Map<String, Object>) m;
    }

    /**
     * {@code session/new} → the response ({@code sessionId}, {@code modes},
     * {@code configOptions}, {@code models}, …).
     */
    static Map<String, Object> newSession(AcpConnection conn, String cwd, List<Object> mcpServers,
            Map<String, Object> meta)
            throws Failure {
        var res = object(conn.request("session/new", sessionRequest(null, cwd, mcpServers, meta), setupTimeout()),
                "session/new");
        if (!(res.get("sessionId") instanceof String)) {
            throw Failure.protocol("invalid session/new response: missing field `sessionId`");
        }
        return res;
    }

    static Map<String, Object> loadSession(AcpConnection conn, String sessionId, String cwd,
            List<Object> mcpServers, Map<String, Object> meta)
            throws Failure {
        return object(conn.request("session/load", sessionRequest(sessionId, cwd, mcpServers, meta), setupTimeout()),
                "session/load");
    }

    static Map<String, Object> resumeSession(AcpConnection conn, String sessionId, String cwd,
            List<Object> mcpServers, Map<String, Object> meta)
            throws Failure {
        return object(conn.request("session/resume", sessionRequest(sessionId, cwd, mcpServers, meta), setupTimeout()),
                "session/resume");
    }

    /**
     * A finished turn: {@code stopReason}, optional {@code usage} and {@code
     * _meta}.
     */
    record PromptOutcome(String stopReason, Object usage, Object meta) {}

    /**
     * The idle timeout display ({@code AcpError::PromptIdleTimeout}, Rust
     * {@code Duration} Debug).
     */
    static String idleTimeoutText(Duration window) {
        return "session/prompt idle timeout (" + rustDurationDebug(window) + " of silence)";
    }

    /** Rust's {@code Debug} for a {@code Duration} of whole milliseconds. */
    static String rustDurationDebug(Duration d) {
        long ms = d.toMillis();
        if (ms % 1000 == 0) {
            return (ms / 1000) + "s";
        }
        if (ms >= 1000) {
            String frac = String.format("%03d", ms % 1000).replaceAll("0+$", "");
            return (ms / 1000) + "." + frac + "s";
        }
        return ms + "ms";
    }

    /**
     * {@code session/prompt}: the turn ends when the agent answers; an idle
     * window with no {@code session/update} fails it ({@code kind = "idle"}).
     */
    static PromptOutcome prompt(AcpConnection conn, String sessionId, List<Object> prompt,
            Activity activity)
            throws Failure {
        return prompt(conn, sessionId, prompt, activity, null, 1000);
    }

    /**
     * A turn's stall watchdog: called each poll with the current silence; may
     * end the turn.
     */
    interface Watchdog {
        void tick(long silentMs) throws Failure;

        /** The prompt resolved: activity since the last tick counts as resumed. */
        default void settle(long silentMs) {}
    }

    /** {@code session/prompt} with a stall watchdog polled every {@code pollMs}. */
    static PromptOutcome prompt(AcpConnection conn, String sessionId, List<Object> prompt,
            Activity activity, Watchdog watchdog, long pollMs)
            throws Failure {
        var params = new LinkedHashMap<String, Object>();
        params.put("sessionId", sessionId);
        params.put("prompt", prompt);
        Duration idle = promptIdleTimeout();
        var result = new CompletableFuture<Object>();
        Thread.ofVirtual().start(() -> {
            try {
                result.complete(conn.request("session/prompt", params, Duration.ofHours(24)));
            } catch (Failure f) {
                result.completeExceptionally(f);
            }
        });
        while (true) {
            try {
                Object r = result.get(Math.max(10, Math.min(1000, pollMs)), TimeUnit.MILLISECONDS);
                if (watchdog != null) {
                    watchdog.settle(activity.idleMs());
                }
                var res = object(r, "session/prompt");
                if (!(res.get("stopReason") instanceof String stop)) {
                    throw Failure.protocol("invalid session/prompt response: missing field `stopReason`");
                }
                return new PromptOutcome(stop, res.get("usage"), res.get("_meta"));
            } catch (TimeoutException e) {
                if (activity.idleMs() >= idle.toMillis()) {
                    throw new Failure("idle", idleTimeoutText(idle), null);
                }
                if (watchdog != null) {
                    watchdog.tick(activity.idleMs());
                }
            } catch (ExecutionException e) {
                if (e.getCause() instanceof Failure f) {
                    throw f;
                }
                throw Failure.transport("response channel dropped");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw Failure.transport("response channel dropped");
            }
        }
    }

    static void setModel(AcpConnection conn, String sessionId, String modelId) throws Failure {
        var p = new LinkedHashMap<String, Object>();
        p.put("sessionId", sessionId);
        p.put("modelId", modelId);
        conn.request("session/set_model", p);
    }

    static Object setConfigOption(AcpConnection conn, String sessionId, String configId,
            String value)
            throws Failure {
        var p = new LinkedHashMap<String, Object>();
        p.put("sessionId", sessionId);
        p.put("configId", configId);
        p.put("value", value);
        return conn.request("session/set_config_option", p);
    }

    static void setMode(AcpConnection conn, String sessionId, String modeId) throws Failure {
        var p = new LinkedHashMap<String, Object>();
        p.put("sessionId", sessionId);
        p.put("modeId", modeId);
        conn.request("session/set_mode", p);
    }

    static void cancel(AcpConnection conn, String sessionId) {
        conn.notify("session/cancel", Map.of("sessionId", sessionId));
    }
}
