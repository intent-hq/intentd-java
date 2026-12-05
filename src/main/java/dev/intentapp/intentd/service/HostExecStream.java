package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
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
import java.util.function.Consumer;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.RemoteIo;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.pty.Scrollback.Chunk;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.service.HostExec.Args;
import dev.intentapp.intentd.service.TerminalService.HomeTerminals;

/**
 * Streaming exec for {@code host.execStream} ({@code host_exec_stream.rs},
 * PROTOCOL §5.14): {@code { requestId }} up front, then transient {@code
 * host:exec:stdout} / {@code host:exec:stderr} base64 chunks and a stored
 * terminal {@code host:exec:exit}; {@code host.execStream.write} feeds stdin
 * ({@code eof} closes it) and {@code host.execStream.cancel} reaps the child.
 * The argv, cwd containment and environment are {@code host.exec}'s. Port
 * A workspace whose home is on a machine runs it there (an exec-mode {@code
 * ptyOpen}); its output arrives as {@code host:exec:stdout} only (the machine
 * runs it in a PTY) and its stdin cannot be closed.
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
        var homed = TerminalService.homeTerminals;
        if (DaemonMode.orchestrator()
                && homed != null
                && args.workspaceId() != null
                && homed.homed(args.workspaceId())) {
            return startHome(homed, args, requested, seed);
        }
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

    // ---- on the workspace's home (host_exec_stream.rs start_home_stream) ---------------------------

    /** {@code HOME_EXEC_EOF_UNSUPPORTED}. */
    static final String HOME_EXEC_EOF_UNSUPPORTED = "home-exec-eof-unsupported";

    /**
     * How long a cancelled or timed-out home stream waits for the machine to
     * report the end.
     */
    static final long HOME_KILL_WAIT_MS = 5000;

    private final Map<String, long[]> homeStreams = new ConcurrentHashMap<>();

    /**
     * {@code shell_command}: the argv as one {@code sh} line, each word
     * single-quoted when needed.
     */
    static String shellCommand(String command, List<String> args) {
        var words = new ArrayList<String>();
        words.add(command);
        words.addAll(args);
        var line = new StringBuilder();
        for (String w : words) {
            if (line.length() > 0) {
                line.append(' ');
            }
            if (!w.isEmpty() && w.chars().allMatch(c -> Character.isLetterOrDigit(c) || "-_./=:@%+,".indexOf(c) >= 0)) {
                line.append(w);
            } else {
                line.append('\'')
                    .append(w.replace("'", "'\\''"))
                    .append('\'');
            }
        }
        return line.toString();
    }

    /**
     * {@code start_home_stream}: an exec-mode {@code ptyOpen} on the workspace's
     * home, registered like a local stream so writes and cancels reach it; its
     * output is published as {@code host:exec:stdout} and its end as one
     * {@code host:exec:exit}. A {@code cwd} is relative to the home checkout.
     */
    private Map<String, Object> startHome(HomeTerminals homed, Args args, String requested,
            byte[] seed) {
        PtyHost pty = PtyHost.shared;
        if (pty == null) {
            throw HostExec.error(HostExec.INTERNAL_ERROR, "the workspace's home is not on a machine");
        }
        String ws = args.workspaceId();
        String id = requested != null ? requested : newId();
        String rel = null;
        if (args.cwd() != null && !args.cwd().isEmpty()) {
            Path given = Path.of(args.cwd());
            if (given.isAbsolute()) {
                Path root = exec.worktreeOf(ws);
                if (root == null || !given.normalize().startsWith(root.normalize())) {
                    throw HostExec.error(HostExec.INVALID_PARAMS, "invalid params: cwd must be inside the workspace checkout");
                }
                rel = root.normalize()
                          .relativize(given.normalize())
                          .toString();
            } else {
                rel = args.cwd();
            }
        }
        var stream = new Stream();
        synchronized (streams) {
            if (closed) {
                throw HostExec.error(HostExec.INTERNAL_ERROR, "daemon is shutting down");
            }
            if (streams.containsKey(id)) {
                throw HostExec.error(HostExec.INVALID_PARAMS, "host.execStream requestId is already active");
            }
            streams.put(id, stream);
        }
        String[] terminal = new String[1];
        var spec = new Spec(ws, "home-exec");
        long ptyId = pty.spawnRemote(spec, rel, new RemoteIo() {
            @Override
            public void input(byte[] data) {
                homed.input(terminal[0], data);
            }

            @Override
            public void resize(int r, int c) {
                // no PTY size for an exec
            }

            @Override
            public void kill() {
                homed.kill(terminal[0]);
            }
        });
        terminal[0] = "hexec-" + PtyHost.idString(ptyId);
        homeStreams.put(id, new long[] {ptyId});
        Consumer<Chunk> listener = chunk -> {
            var data = new LinkedHashMap<String, Object>();
            data.put("requestId", id);
            data.put("chunk", Base64.getEncoder().encodeToString(chunk.bytes()));
            events.publishTransient("host:exec:stdout", ws, data);
        };
        pty.attach(ptyId, listener);
        homed.openExec(
                ws,
                terminal[0],
                ptyId,
                pty,
                rel,
                shellCommand(args.command(), args.args()),
                args.env());
        if (seed != null && seed.length > 0) {
            try {
                homed.input(terminal[0], seed);
            } catch (RuntimeException e) {
                homed.kill(terminal[0]);
                streams.remove(id);
                homeStreams.remove(id);
                throw e;
            }
        }
        Thread.ofVirtual()
                .name("exec-stream-home")
                .start(() -> homeWait(ws, id, pty, ptyId, terminal[0], homed, stream, args.timeoutMs(), listener));
        return Map.of("requestId", id);
    }

    /**
     * {@code run_home_wait}: output until the end; a cancel or the timeout ends
     * it on the machine.
     */
    private void homeWait(
            String ws,
            String id,
            PtyHost pty,
            long ptyId,
            String terminalId,
            HomeTerminals homed,
            Stream s,
            Long timeoutMs,
            Consumer<Chunk> listener) {
        long deadline = timeoutMs == null ? Long.MAX_VALUE : System.nanoTime() + timeoutMs * 1_000_000L;
        boolean timedOut = false;
        boolean cancelled = false;
        long killedAt = 0;
        Exit exit = null;
        while (true) {
            try {
                exit = pty.tryExit(ptyId);
            } catch (RuntimeException e) {
                exit = null;
                break;
            }
            if (exit != null) {
                break;
            }
            long now = System.nanoTime();
            if (killedAt == 0 && (s.cancel.get() || now >= deadline)) {
                cancelled = s.cancel.get();
                timedOut = !cancelled;
                homed.kill(terminalId);
                killedAt = now;
            } else if (killedAt != 0 && now - killedAt >= HOME_KILL_WAIT_MS * 1_000_000L) {
                break;
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        pty.detach(ptyId, listener);
        Long code = exit != null && exit.observed() && exit.code() >= 0
                ? (long) exit.code()
                : null;
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", id);
        data.put("ok",
                code != null
                        && code == 0
                        && !cancelled
                        && !timedOut);
        if (code != null) {
            data.put("exitCode", code);
        }
        if (timedOut) {
            data.put("timedOut", true);
        }
        if (cancelled) {
            data.put("cancelled", true);
        }
        if (exit != null
                && exit.memoryLimit()
                && (code == null || code != 0)) {
            data.put("exitReason", "memoryLimit");
        }
        if (events != null) {
            events.publish("host:exec:exit", ws, data);
        }
        streams.remove(id);
        homeStreams.remove(id);
    }

    private Map<String, Object> write(Params p) {
        String id = requestId(p);
        byte[] data = stdin(p.raw());
        boolean eof = Boolean.TRUE.equals(p.raw().get("eof"));
        if (closed) {
            throw HostExec.error(HostExec.INTERNAL_ERROR, "daemon is shutting down");
        }
        long[] home = homeStreams.get(id);
        if (home != null) {
            if (eof) {
                throw HostExec.error(HostExec.INVALID_PARAMS, HOME_EXEC_EOF_UNSUPPORTED + ": the stdin of a process on the workspace's home cannot be closed; nothing was written");
            }
            if (data != null && data.length > 0) {
                PtyHost.shared.write(home[0], data);
            }
            return Map.of("ok", true);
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
