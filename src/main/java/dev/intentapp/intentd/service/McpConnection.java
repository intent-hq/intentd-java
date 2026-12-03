package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.json.Json;

/**
 * A newline-delimited JSON-RPC 2.0 client over a child's stdin / stdout, as
 * intentd's {@code intent_acp::Connection} runs it for MCP servers: requests
 * from the server and notifications are ignored, a closed stdout fails every
 * pending request with {@code JSON-RPC error 0: agent stdout closed}, and
 * stderr is drained. Errors carry {@code AcpError}'s display text.
 */
final class McpConnection {
    static final int MAX_RENDERED_DATA_BYTES = 1024;

    /** An {@code AcpError} with its display text. */
    static final class Failure extends Exception {
        final boolean timeout;

        Failure(String message, boolean timeout) {
            super(message, null, false, false);
            this.timeout = timeout;
        }
    }

    private final OutputStream stdin;
    private final AtomicLong nextId = new AtomicLong(1);
    private final Map<Long, CompletableFuture<Object>> pending = new ConcurrentHashMap<>();
    private volatile boolean stdoutClosed;
    private final Object writeLock = new Object();

    McpConnection(OutputStream stdin, InputStream stdout, InputStream stderr) {
        this.stdin = stdin;
        Thread.ofVirtual()
                .name("mcp-stdout")
                .start(() -> read(stdout));
        if (stderr != null) {
            Thread.ofVirtual()
                    .name("mcp-stderr")
                    .start(() -> {
                        try (stderr) {
                            stderr.transferTo(OutputStream.nullOutputStream());
                        } catch (IOException ignored) {
                            // the child went away
                        }
                    });
        }
    }

    /** {@code JsonRpcError}'s display: code, message, then the data (capped). */
    static String rpcErrorText(long code, String message, Object data) {
        var out = new StringBuilder("JSON-RPC error " + code + ": " + message);
        String text = switch (data) {
            case null -> null;
            case String s -> s.isEmpty() ? null : s;
            default -> Json.write(data);
        };
        if (text != null) {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            if (bytes.length <= MAX_RENDERED_DATA_BYTES) {
                out.append(": ").append(text);
            } else {
                int end = MAX_RENDERED_DATA_BYTES;
                while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
                    end--;
                }
                out.append(": ")
                   .append(new String(bytes, 0, end, StandardCharsets.UTF_8))
                   .append("… [truncated]");
            }
        }
        return out.toString();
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
                f.completeExceptionally(new Failure(rpcErrorText(0, "agent stdout closed", null), false));
            }
        }
    }

    private void dispatch(Object value) {
        if (!(value instanceof Map<?, ?> obj) || obj.get("method") instanceof String) {
            return;
        }
        if (!(obj.get("id") instanceof Long id)) {
            return;
        }
        var f = pending.remove(id);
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
            f.completeExceptionally(new Failure(rpcErrorText(code, message, data), false));
        } else {
            f.complete(obj.get("result"));
        }
    }

    private void write(Map<String, Object> message) throws IOException {
        byte[] line = (Json.write(message) + "\n").getBytes(StandardCharsets.UTF_8);
        synchronized (writeLock) {
            stdin.write(line);
            stdin.flush();
        }
    }

    void notify(String method, Object params) {
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("method", method);
        m.put("params", params);
        try {
            write(m);
        } catch (IOException ignored) {
            // best effort, as intentd's notify
        }
    }

    Object request(String method, Object params, Duration timeout) throws Failure {
        return request(method, params, timeout, false);
    }

    /**
     * One request; on timeout with {@code cancelOnTimeout}, an MCP {@code
     * notifications/cancelled} names the abandoned id.
     */
    Object request(String method, Object params, Duration timeout,
                   boolean cancelOnTimeout)
            throws Failure {
        long id = nextId.getAndIncrement();
        var f = new CompletableFuture<Object>();
        if (stdoutClosed) {
            throw new Failure(rpcErrorText(0, "agent stdout closed", null), false);
        }
        pending.put(id, f);
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        m.put("id", id);
        m.put("method", method);
        m.put("params", params);
        try {
            write(m);
        } catch (IOException e) {
            pending.remove(id);
            throw new Failure("transport closed: writer task closed", false);
        }
        try {
            return f.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            pending.remove(id);
            if (cancelOnTimeout) {
                var p = new LinkedHashMap<String, Object>();
                p.put("requestId", id);
                p.put("reason", method + " timed out after " + timeout.toMillis() + "ms");
                notify("notifications/cancelled", p);
            }
            throw new Failure("request `" + method + "` timed out", true);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Failure fail) {
                throw fail;
            }
            throw new Failure("transport closed: response channel dropped", false);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pending.remove(id);
            throw new Failure("transport closed: response channel dropped", false);
        }
    }

    void close() {
        try {
            stdin.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
