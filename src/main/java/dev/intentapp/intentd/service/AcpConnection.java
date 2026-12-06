package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import dev.intentapp.intentd.json.Json;

/**
 * The ACP JSON-RPC 2.0 connection to a provider process (intentd's {@code
 * intent_acp::transport::Connection}): newline-delimited messages on the
 * child's stdin / stdout, outbound requests with a pending map (a closed
 * stdout fails them with {@code JSON-RPC error 0: agent stdout closed}),
 * agent→client requests handed to a handler that answers through {@link
 * #respondResult} / {@link #respondError}, notifications handed to a
 * listener, and a stderr drain that keeps the last five lines and flags
 * auth-error patterns. Errors carry {@code AcpError}'s display text.
 */
final class AcpConnection {
    static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);
    static final int MAX_RECENT_STDERR_ERRORS = 5;
    static final int MAX_RECENT_STDERR_ENTRY_CHARS = 10_000;

    /** An {@code AcpError} with its display text. */
    static final class Failure extends Exception {
        final String kind;
        final Long rpcCode;

        /** The JSON-RPC error's own message (rpc failures). */
        String rpcMessage;

        Failure(String kind, String message, Long rpcCode) {
            super(message, null, false, false);
            this.kind = kind;
            this.rpcCode = rpcCode;
        }

        static Failure rpc(long code, String message, Object data) {
            var f = new Failure("rpc", McpConnection.rpcErrorText(code, message, data), code);
            f.rpcMessage = message;
            return f;
        }

        static Failure timeout(String method) {
            return new Failure("timeout", "request `" + method + "` timed out", null);
        }

        static Failure transport(String detail) {
            return new Failure("transport", "transport closed: " + detail, null);
        }

        static Failure protocol(String detail) {
            return new Failure("protocol", "protocol error: " + detail, null);
        }
    }

    /** An agent→client request. */
    record Incoming(Object id, String method, Object params) {}

    private final OutputStream stdin;
    private final AtomicLong nextId = new AtomicLong(1);
    private final Map<Long, CompletableFuture<Object>> pending = new ConcurrentHashMap<>();
    private volatile boolean stdoutClosed;
    private final Object writeLock = new Object();
    private final ArrayDeque<String> stderr = new ArrayDeque<>();
    private final AtomicBoolean authError = new AtomicBoolean();
    private final List<String> authPatterns;
    private volatile Consumer<Incoming> requests = r -> {};
    private volatile Consumer<Map<String, Object>> notifications = n -> {};
    private final CompletableFuture<Void> closed = new CompletableFuture<>();

    AcpConnection(OutputStream stdin, InputStream stdout, InputStream stderrStream,
                  List<String> authErrorPatterns) {
        this.stdin = stdin;
        this.authPatterns = authErrorPatterns.stream()
                .map(p -> p.toLowerCase(Locale.ROOT))
                .toList();
        Thread.ofVirtual()
                .name("acp-stdout")
                .start(() -> read(stdout));
        if (stderrStream != null) {
            Thread.ofVirtual()
                    .name("acp-stderr")
                    .start(() -> drainStderr(stderrStream));
        }
    }

    /** Agent→client requests; each runs on its own virtual thread. */
    void onRequest(Consumer<Incoming> handler) {
        this.requests = handler;
    }

    /** {@code session/update} and other notifications, in stdout order. */
    void onNotification(Consumer<Map<String, Object>> listener) {
        this.notifications = listener;
    }

    /** Completes when stdout closes. */
    CompletableFuture<Void> closedFuture() {
        return closed;
    }

    boolean stdoutClosed() {
        return stdoutClosed;
    }

    List<String> recentStderr() {
        synchronized (stderr) {
            return new ArrayList<>(stderr);
        }
    }

    boolean authErrorDetected() {
        return authError.get();
    }

    private void drainStderr(InputStream in) {
        try (in) {
            var line = new ByteArrayOutputStream();
            int b;
            while ((b = in.read()) >= 0) {
                if (b != '\n') {
                    line.write(b);
                    continue;
                }
                stderrLine(line.toByteArray());
                line.reset();
            }
            if (line.size() > 0) {
                stderrLine(line.toByteArray());
            }
        } catch (IOException ignored) {
            // the child went away
        }
    }

    /** Where the child's stderr is kept ({@link AgentLogs}), or null. */
    private volatile Path logDir;

    void logTo(Path dir) {
        this.logDir = dir;
    }

    private void stderrLine(byte[] raw) {
        AgentLogs.append(logDir, raw);
        String text = new String(raw, StandardCharsets.UTF_8);
        if (text.endsWith("\r")) {
            text = text.substring(0, text.length() - 1);
        }
        String trimmed = SkillService.rustTrim(text);
        if (trimmed.isEmpty()) {
            return;
        }
        if (!authPatterns.isEmpty()) {
            String lower = trimmed.toLowerCase(Locale.ROOT);
            if (authPatterns.stream().anyMatch(lower::contains)) {
                authError.set(true);
            }
        }
        String entry = trimmed.length() > MAX_RECENT_STDERR_ENTRY_CHARS ? trimmed.substring(0, MAX_RECENT_STDERR_ENTRY_CHARS) : trimmed;
        synchronized (stderr) {
            stderr.addLast(entry);
            while (stderr.size() > MAX_RECENT_STDERR_ERRORS) {
                stderr.removeFirst();
            }
        }
    }

    private void read(InputStream stdout) {
        try (var reader = new BufferedReader(new InputStreamReader(stdout, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                Object value;
                try {
                    value = Json.parse(line);
                } catch (RuntimeException e) {
                    continue;
                }
                dispatch(value);
            }
        } catch (IOException ignored) {
            // treated as closed
        }
        stdoutClosed = true;
        for (var id : pending.keySet()) {
            var f = pending.remove(id);
            if (f != null) {
                f.completeExceptionally(Failure.rpc(0, "agent stdout closed", null));
            }
        }
        closed.complete(null);
    }

    @SuppressWarnings("unchecked")
    private void dispatch(Object value) {
        if (!(value instanceof Map<?, ?> raw)) {
            return;
        }
        var obj = (Map<String, Object>) raw;
        Object id = obj.get("id");
        if (obj.get("method") instanceof String method) {
            Object params = obj.get("params");
            if (id != null) {
                var req = new Incoming(id, method, params);
                Thread.ofVirtual().start(() -> requests.accept(req));
            } else {
                notifications.accept(obj);
            }
            return;
        }
        if (!(id instanceof Long key)) {
            return;
        }
        var f = pending.remove(key);
        if (f == null) {
            return;
        }
        if (obj.containsKey("error")) {
            Object err = obj.get("error");
            long code = err instanceof Map<?, ?> m && m.get("code") instanceof Long c
                    ? c
                    : 0;
            String message = err instanceof Map<?, ?> m && m.get("message") instanceof String s
                    ? s
                    : "";
            Object data = err instanceof Map<?, ?> m ? m.get("data") : null;
            f.completeExceptionally(Failure.rpc(code, message, data));
        } else {
            f.complete(obj.get("result"));
        }
    }

    private void write(Map<String, Object> message) throws Failure {
        byte[] line = (Json.write(message) + "\n").getBytes(StandardCharsets.UTF_8);
        try {
            synchronized (writeLock) {
                stdin.write(line);
                stdin.flush();
            }
        } catch (IOException e) {
            throw Failure.transport("writer task closed");
        }
    }

    void notify(String method, Object params) {
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("method", method);
        m.put("params", params);
        try {
            write(m);
        } catch (Failure ignored) {
            // best effort
        }
    }

    Object request(String method, Object params) throws Failure {
        return request(method, params, DEFAULT_REQUEST_TIMEOUT);
    }

    Object request(String method, Object params, Duration timeout) throws Failure {
        long id = nextId.getAndIncrement();
        var f = new CompletableFuture<Object>();
        if (stdoutClosed) {
            throw Failure.rpc(0, "agent stdout closed", null);
        }
        pending.put(id, f);
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("id", id);
        m.put("method", method);
        m.put("params", params);
        try {
            write(m);
        } catch (Failure e) {
            pending.remove(id);
            throw e;
        }
        try {
            return timeout == null ? f.get() : f.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pending.remove(id);
            throw Failure.timeout(method);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Failure fail) {
                throw fail;
            }
            throw Failure.transport("response channel dropped");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pending.remove(id);
            throw Failure.transport("response channel dropped");
        }
    }

    void respondResult(Object id, Object result) throws Failure {
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("id", id);
        m.put("result", result);
        write(m);
    }

    void respondError(Object id, long code, String message,
                      Object data)
            throws Failure {
        var err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("message", message);
        err.put("data", data);
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("id", id);
        m.put("error", err);
        write(m);
    }

    void close() {
        try {
            stdin.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
