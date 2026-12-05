package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.service.HostExec.Args;

/**
 * Streaming exec for {@code host.execStream} ({@code host_exec_stream.rs},
 * PROTOCOL §5.14): {@code { requestId }} up front, then transient {@code
 * host:exec:stdout} / {@code host:exec:stderr} base64 chunks and a stored
 * terminal {@code host:exec:exit}; {@code host.execStream.write} feeds stdin
 * ({@code eof} closes it) and {@code host.execStream.cancel} reaps the child.
 * The argv, cwd containment and environment are {@code host.exec}'s. Port
 * difference: a workspace whose home is on a machine is not routed there
 * ({@code host.exec} is).
 */
final class HostExecStream {
    static final int READ_BUF_SIZE = 4096;
    static final int STDIN_QUEUE_CAP = 32;

    private final HostExec exec;
    private final EventBus events;
    private final Map<String, Stream> streams = new ConcurrentHashMap<>();
    private volatile boolean closed;

    HostExecStream(HostExec exec, EventBus events) {
        this.exec = exec;
        this.events = events;
    }

    private static final byte[] CLOSE = new byte[0];

    private static final class Stream {
        final LinkedBlockingQueue<byte[]> stdin = new LinkedBlockingQueue<>(STDIN_QUEUE_CAP);
        final AtomicBoolean cancel = new AtomicBoolean();
    }

    void register(Router router) {
        router.register("host.execStream", (p, c) -> start(p));
        router.register("host.execStream.write", (p, c) -> write(p));
        router.register(
                "host.execStream.cancel",
                (p, c) -> {
                    String id = requestId(p);
                    Stream s = streams.get(id);
                    boolean cancelled = s != null;
                    if (s != null) {
                        s.cancel.set(true);
                    }
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    out.put("cancelled", cancelled);
                    return out;
                });
    }

    private static String requestId(Params p) {
        if (p.raw().get("requestId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw HostExec.error(HostExec.INVALID_PARAMS, "Missing required parameter: requestId");
    }

    /** {@code parse_write_stdin} and the stream's initial stdin. */
    private static byte[] stdin(Map<?, ?> params) {
        Object text = params.get("stdin");
        Object b64 = params.get("stdinBase64");
        if (text == null && b64 == null) {
            return null;
        }
        if (text != null && b64 != null) {
            throw HostExec.error(HostExec.INVALID_PARAMS, "Invalid parameter: pass either stdin or stdinBase64, not both");
        }
        if (text != null) {
            if (!(text instanceof String s)) {
                throw HostExec.error(HostExec.INVALID_PARAMS, "Invalid parameter: stdin must be a string");
            }
            return s.getBytes(StandardCharsets.UTF_8);
        }
        if (!(b64 instanceof String s)) {
            throw HostExec.error(HostExec.INVALID_PARAMS, "Invalid parameter: stdinBase64 must be a string");
        }
        try {
            return AssetService.decodeStandard(s);
        } catch (IllegalArgumentException e) {
            throw HostExec.error(HostExec.INVALID_PARAMS, "Invalid parameter: stdinBase64 is not valid base64");
        }
    }

    private static String newId() {
        return "hexec-" + UUID.randomUUID();
    }

    private Map<String, Object> start(Params p) {
        if (closed) {
            throw HostExec.error(HostExec.INTERNAL_ERROR, "daemon is shutting down");
        }
        Args args = HostExec.parseArgs(p.raw());
        String requested = p.raw().get("requestId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        byte[] seed = stdin(p.raw());
        Path cwd = exec.prepare(args);
        String id = requested != null ? requested : newId();
        String ws = args.workspaceId() == null ? "" : args.workspaceId();
        var stream = new Stream();
        synchronized (streams) {
            if (closed) {
                throw HostExec.error(HostExec.INTERNAL_ERROR, "daemon is shutting down");
            }
            if (streams.containsKey(id)) {
                throw HostExec.error(HostExec.INVALID_PARAMS, "host.execStream requestId is already active");
            }
            Process proc;
            var pb = HostExec.command(args, cwd);
            Path leaf = Workloads.leafOf(pb.command());
            try {
                proc = pb.start();
            } catch (IOException e) {
                throw HostExec.error(HostExec.INTERNAL_ERROR, "spawn failed: " + args.command() + ": " + FileService.ioText(e));
            }
            if (seed != null && seed.length > 0) {
                stream.stdin.offer(seed);
            }
            streams.put(id, stream);
            Thread.ofVirtual()
                    .name("exec-stream-stdin")
                    .start(() -> forwardStdin(stream, proc.getOutputStream()));
            Thread readOut = Thread.ofVirtual()
                    .name("exec-stream-stdout")
                    .start(() -> read(ws, id, proc.getInputStream(), "host:exec:stdout"));
            Thread readErr = Thread.ofVirtual()
                    .name("exec-stream-stderr")
                    .start(() -> read(ws, id, proc.getErrorStream(), "host:exec:stderr"));
            Thread.ofVirtual()
                    .name("exec-stream-wait")
                    .start(() -> waitLoop(ws, id, proc, stream, args.timeoutMs(), List.of(readOut, readErr), leaf));
        }
        return Map.of("requestId", id);
    }

    private static void forwardStdin(Stream s, OutputStream pipe) {
        try (pipe) {
            while (true) {
                byte[] bytes = s.stdin.take();
                if (bytes == CLOSE) {
                    return;
                }
                pipe.write(bytes);
                pipe.flush();
            }
        } catch (IOException | InterruptedException ignored) {
            // The child is gone, or the daemon is stopping.
        }
    }

    private void read(String ws, String id, InputStream in,
                      String type) {
        byte[] buf = new byte[READ_BUF_SIZE];
        try (in) {
            int n;
            while ((n = in.read(buf)) > 0) {
                var data = new LinkedHashMap<String, Object>();
                data.put("requestId", id);
                data.put("chunk", Base64.getEncoder().encodeToString(Arrays.copyOf(buf, n)));
                if (events != null) {
                    events.publishTransient(type, ws, data);
                }
            }
        } catch (IOException ignored) {
            // Closed by the reap.
        }
    }

    private void waitLoop(
            String ws,
            String id,
            Process proc,
            Stream s,
            Long timeoutMs,
            List<Thread> readers,
            Path leaf) {
        long deadline = timeoutMs == null ? Long.MAX_VALUE : System.nanoTime() + timeoutMs * 1_000_000L;
        boolean timedOut = false;
        boolean cancelled = false;
        try {
            while (true) {
                if (s.cancel.get()) {
                    cancelled = true;
                    HostExec.kill(proc);
                    break;
                }
                if (System.nanoTime() >= deadline) {
                    timedOut = true;
                    HostExec.kill(proc);
                    break;
                }
                if (proc.waitFor(100, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            proc.waitFor();
            for (Thread t : readers) {
                t.join(HostExec.REAP_WAIT_MS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        s.stdin.offer(CLOSE);
        boolean killed = cancelled || timedOut;
        int code = proc.isAlive() ? -1 : proc.exitValue();
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", id);
        data.put("ok", !killed && code == 0);
        if (!killed && code >= 0) {
            data.put("exitCode", (long) code);
        }
        if (timedOut) {
            data.put("timedOut", true);
        }
        if (cancelled) {
            data.put("cancelled", true);
        }
        if (Workloads.memoryLimited(!killed && code == 0, leaf)) {
            data.put("exitReason", "memoryLimit");
        }
        if (events != null) {
            events.publish("host:exec:exit", ws, data);
        }
        streams.remove(id);
    }

    private Map<String, Object> write(Params p) {
        String id = requestId(p);
        byte[] data = stdin(p.raw());
        boolean eof = Boolean.TRUE.equals(p.raw().get("eof"));
        if (closed) {
            throw HostExec.error(HostExec.INTERNAL_ERROR, "daemon is shutting down");
        }
        Stream s = streams.get(id);
        if (s == null) {
            throw HostExec.error(HostExec.INTERNAL_ERROR, "unknown host.execStream requestId: " + id);
        }
        try {
            if (data != null && data.length > 0) {
                s.stdin.put(data);
            }
            if (eof) {
                s.stdin.put(CLOSE);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw HostExec.error(HostExec.INTERNAL_ERROR, "host.execStream " + id + " stdin closed");
        }
        return Map.of("ok", true);
    }

    /** {@code begin_shutdown}: no new streams; every live one is cancelled. */
    void shutdown() {
        synchronized (streams) {
            closed = true;
        }
        streams.values().forEach(s -> s.cancel.set(true));
    }
}
