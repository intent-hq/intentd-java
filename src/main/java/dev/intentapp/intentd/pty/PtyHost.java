package dev.intentapp.intentd.pty;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.pty.Native.NativeException;
import dev.intentapp.intentd.pty.Scrollback.Chunk;
import dev.intentapp.intentd.pty.Scrollback.LineSnapshot;
import dev.intentapp.intentd.service.Workloads;
import dev.intentapp.intentd.service.Workloads.Kind;

/**
 * The PTY host for terminals and scripts (intentd's {@code
 * intent_pty::host::PtyHost}): every process runs on a real PTY as a session
 * leader, its output goes to a bounded {@link Scrollback} and to attached
 * listeners in order, its exit is latched once observed, and teardown
 * signals the whole process group (TERM, then KILL after a grace period).
 */
public final class PtyHost {
    public static final Duration TERM_GRACE = Duration.ofSeconds(2);
    public static final Duration OUTPUT_EOF_WAIT = Duration.ofSeconds(2);
    static final long REAP_POLL_MS = 20;
    static final int READ_CHUNK = 8192;

    /** A spawn request ({@code SpawnSpec}). */
    public static final class Spec {
        public final String scope;
        public final String command;
        public List<String> args = List.of();
        public String cwd;

        /**
         * Variables set for the child, in order (later wins), over the daemon's
         * environment.
         */
        public List<Entry<String, String>> env = List.of();

        public List<String> envRemove = List.of();
        public int rows = 24;
        public int cols = 80;
        public int scrollbackBytes = Scrollback.DEFAULT_BYTES;
        public String name;
        public boolean listed = true;

        /** The workload kind this PTY runs as (memory containment), or null for none. */
        public Kind workload;

        /** Optional terminal target metadata ({@code terminal.list}, #4645). */
        public Map<String, Object> target;

        /** Called with every output chunk, in order, before listeners. */
        public Consumer<byte[]> sink;

        /**
         * Optional stateful output filter (e.g. streaming secret redactor, #4680)
         * applied before scrollback, sink, or listeners observe any bytes.
         */
        public OutputFilter outputFilter;

        public Spec(String scope, String command) {
            this.scope = scope;
            this.command = command;
        }
    }

    /**
     * Stateful byte filter on PTY output ({@code intent_pty::OutputFilter},
     * #4680).
     */
    public interface OutputFilter {
        byte[] push(byte[] bytes);

        byte[] finish();
    }

    /** {@code PtyExit}: an unobservable exit reads as code 1, not observed. */
    public record Exit(int code, boolean success, boolean observed,
                       boolean memoryLimit) {
        static final Exit UNOBSERVABLE = new Exit(1, false, false);

        Exit(int code, boolean success, boolean observed) {
            this(code, success, observed, false);
        }
    }

    /** {@code PtyProcess}: the foreground program and the one before it. */
    public record Process(String foreground, String last) {}

    /** {@code PtyInfo}. */
    public record Info(String scope, String cwd, boolean alive,
                       String name, Process process, Map<String, Object> target) {
        public Info(String scope, String cwd, boolean alive,
                    String name, Process process) {
            this(scope, cwd, alive, name, process, null);
        }
    }

    /** A host error: the id is unknown ({@code notFound}) or the operation failed. */
    public static final class PtyException extends RuntimeException {
        public final boolean notFound;

        PtyException(String message, boolean notFound) {
            super(message, null, false, false);
            this.notFound = notFound;
        }
    }

    /**
     * The far side of a terminal that runs on another machine (a workspace
     * home, nodeProtocol 19): input, resize and kill go over the link; output
     * and the exit arrive through {@link #remoteOutput} and {@link #remoteExit}.
     */
    public interface RemoteIo {
        void input(byte[] data);

        void resize(int rows, int cols);

        void kill();
    }

    final class Session {
        /** Non-null for a terminal on another machine (no pid, no master). */
        RemoteIo remote;

        final String scope;
        final String name;
        final boolean listed;
        final String cwd;
        final Map<String, Object> target;
        final int pid;
        final int master;
        final Scrollback scrollback;
        final Consumer<byte[]> sink;
        final OutputFilter outputFilter;
        final List<Consumer<Chunk>> listeners = new CopyOnWriteArrayList<>();
        final Object fanout = new Object();
        final Object writeLock = new Object();
        boolean eof;
        Exit exit;

        /** The workload leaf cgroup the process runs in, or null. */
        Path leaf;

        Process process = new Process(null, null);
        Thread reader;
        final AtomicBoolean closed = new AtomicBoolean();

        Session(Spec spec, String cwd, int pid,
                int master) {
            this.scope = spec.scope;
            this.name = spec.name;
            this.listed = spec.listed;
            this.cwd = cwd;
            this.target = spec.target;
            this.pid = pid;
            this.master = master;
            this.scrollback = new Scrollback(spec.scrollbackBytes);
            this.sink = spec.sink;
            this.outputFilter = spec.outputFilter;
        }

        /** {@code observe_exit}: latch the exit once {@code waitpid} reports it. */
        synchronized Exit observeExit() {
            if (exit != null || remote != null) {
                return exit;
            }
            Integer status = Native.tryWait(pid);
            if (status == null) {
                return null;
            }
            if (status == Integer.MIN_VALUE) {
                exit = Exit.UNOBSERVABLE;
            } else if ((status & 0x7f) == 0) {
                int code = (status >> 8) & 0xff;
                exit = new Exit(code, code == 0, true, Workloads.memoryLimited(code == 0, leaf));
            } else {
                // Killed by a signal: portable-pty reports code 1.
                exit = new Exit(1, false, true, Workloads.memoryLimited(false, leaf));
            }
            return exit;
        }

        void publish(byte[] buf, int n) {
            byte[] raw = Arrays.copyOf(buf, n);
            synchronized (fanout) {
                byte[] bytes = outputFilter != null ? outputFilter.push(raw) : raw;
                if (bytes == null || bytes.length == 0) {
                    return;
                }
                emitLocked(bytes);
            }
        }

        void flushFilterLocked() {
            if (outputFilter == null) {
                return;
            }
            byte[] tail = outputFilter.finish();
            if (tail != null && tail.length > 0) {
                emitLocked(tail);
            }
        }

        private void emitLocked(byte[] bytes) {
            long start = scrollback.endOffset();
            scrollback.push(bytes);
            if (sink != null) {
                sink.accept(bytes);
            }
            var chunk = new Chunk(bytes, start, scrollback.endOffset());
            for (var l : listeners) {
                l.accept(chunk);
            }
        }

        void readLoop() {
            var buf = new byte[READ_CHUNK];
            try {
                while (true) {
                    int n = Native.read(master, buf);
                    if (n == 0) {
                        break;
                    }
                    if (n > 0) {
                        publish(buf, n);
                    }
                }
            } finally {
                synchronized (fanout) {
                    flushFilterLocked();
                    eof = true;
                    fanout.notifyAll();
                }
            }
        }
    }

    private static final String ID_LEASE_FILE = "pty-id-floor";
    private static final long ID_LEASE_BLOCK = 4096L;
    private static final AtomicLong FLOOR_WRITES = new AtomicLong();

    private final String bootId = UUID.randomUUID().toString();
    private final Map<Long, Session> sessions = new ConcurrentHashMap<>();
    private final Object idLock = new Object();
    private long nextIdValue;
    private Path idLeasePath;
    private long idLeaseUntil;
    private volatile boolean shutDown;

    /**
     * Never reuse a PTY id minted by an earlier host on {@code dataDir} (a
     * daemon restart, #4653). Call once at startup before the first spawn.
     */
    public void persistIdsIn(Path dataDir) throws IOException {
        Path path = dataDir.resolve(ID_LEASE_FILE);
        synchronized (idLock) {
            long floor = 0L;
            if (Files.exists(path)) {
                String text = Files.readString(path, StandardCharsets.UTF_8).trim();
                try {
                    floor = Long.parseLong(text);
                    if (floor < 0) {
                        throw new IOException(path + ": negative pty id floor");
                    }
                } catch (NumberFormatException e) {
                    throw new IOException(path + ": " + e.getMessage(), e);
                }
            }
            long start = Math.max(nextIdValue, floor);
            if (start > Long.MAX_VALUE - ID_LEASE_BLOCK) {
                throw new IOException("pty ids exhausted");
            }
            long until = start + ID_LEASE_BLOCK;
            writeFloor(path, until);
            nextIdValue = start;
            idLeasePath = path;
            idLeaseUntil = until;
        }
    }

    private long allocateId() {
        if (shutDown) {
            throw new PtyException("PTY host is shutting down", false);
        }
        synchronized (idLock) {
            long id = nextIdValue;
            if (idLeasePath != null && id >= idLeaseUntil) {
                long blocks = id / ID_LEASE_BLOCK + 1;
                if (blocks > Long.MAX_VALUE / ID_LEASE_BLOCK) {
                    throw new PtyException("pty ids exhausted", false);
                }
                long until = blocks * ID_LEASE_BLOCK;
                try {
                    writeFloor(idLeasePath, until);
                } catch (IOException e) {
                    throw new PtyException("failed to persist pty id floor: " + e.getMessage(), false);
                }
                idLeaseUntil = until;
            }
            if (id == Long.MAX_VALUE) {
                throw new PtyException("pty ids exhausted", false);
            }
            nextIdValue = id + 1;
            return id;
        }
    }

    private static void writeFloor(Path path, long floor) throws IOException {
        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = path.resolveSibling(ID_LEASE_FILE
                + ".tmp-"
                + ProcessHandle.current().pid()
                + "-"
                + FLOOR_WRITES.getAndIncrement());
        boolean ok = false;
        try {
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                ByteBuffer buf = ByteBuffer.wrap(Long.toString(floor).getBytes(StandardCharsets.UTF_8));
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            ok = true;
        } finally {
            if (!ok) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                    // best effort cleanup
                }
            }
        }
        if (parent != null) {
            try (FileChannel dir = FileChannel.open(parent, StandardOpenOption.READ)) {
                dir.force(true);
            } catch (IOException ignored) {
                // mounts without directory fsync (e.g. FUSE/network) are accepted
            }
        }
    }

    public String daemonBootId() {
        return bootId;
    }

    public static String idString(long id) {
        return "pty-" + id;
    }

    /** {@code PtyId::parse}: "pty-N", else null. */
    public static Long parseId(String s) {
        if (s == null || !s.startsWith("pty-")) {
            return null;
        }
        String digits = s.substring(4);
        if (digits.isEmpty() || !digits.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return null;
        }
        try {
            return Long.parseUnsignedLong(digits);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    Session get(long id) {
        Session s = sessions.get(id);
        if (s == null) {
            throw new PtyException(idString(id), true);
        }
        return s;
    }

    /** Spawn {@code spec} on a new PTY; returns its id. */
    public long spawn(Spec spec) {
        int[] fds = null;
        RuntimeException last = null;
        long backoff = 10;
        for (int attempt = 0;
             attempt < 8 && fds == null;
             attempt++) {
            try {
                fds = Native.openpty(spec.rows, spec.cols);
            } catch (NativeException e) {
                last = e;
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                backoff = Math.min(backoff * 2, 250);
            }
        }
        if (fds == null) {
            throw new PtyException(last == null ? "openpty failed" : last.getMessage(), false);
        }
        int master = fds[0];
        int slave = fds[1];
        var env = new LinkedHashMap<String, String>(System.getenv());
        env.putIfAbsent("SHELL", loginShell());
        for (var e : spec.env) {
            env.put(e.getKey(), e.getValue());
        }
        for (String k : spec.envRemove) {
            env.remove(k);
        }
        // portable-pty: a cwd that is not a directory falls back to HOME.
        String home = env.getOrDefault("HOME", "/");
        String dir = spec.cwd != null && Files.isDirectory(Path.of(spec.cwd))
                ? spec.cwd
                : home;
        var argv = new ArrayList<String>();
        argv.add(spec.command);
        argv.addAll(spec.args);
        int pid;
        Path leafPath = null;
        try {
            String program = searchPath(spec.command, dir, env.get("PATH"));
            if (spec.workload != null) {
                var real = new ArrayList<String>(argv);
                real.set(0, program);
                var wrapped = Workloads.wrap(spec.workload, real);
                if (wrapped != real) {
                    argv = new ArrayList<>(wrapped);
                    program = "/bin/sh";
                    leafPath = Workloads.leafOf(wrapped);
                }
            }
            String slavePath = Native.ttyname(slave);
            pid = Native.spawn(program, argv, env, dir, slavePath, master,
                    slave);
        } catch (PtyException e) {
            Native.close(master);
            Native.close(slave);
            throw e;
        } catch (NativeException e) {
            Native.close(master);
            Native.close(slave);
            throw new PtyException(osError(e.errno), false);
        }
        Native.close(slave);
        String cwd = spec.cwd != null ? spec.cwd : System.getProperty("user.dir");
        var session = new Session(spec, cwd, pid, master);
        session.leaf = leafPath;
        session.reader = Thread.ofPlatform()
                .daemon()
                .name("pty-reader-" + pid)
                .start(session::readLoop);
        Thread.ofVirtual()
                .name("pty-watch-" + pid)
                .start(() -> {
                    while (!session.closed.get() && session.observeExit() == null) {
                        sleep(REAP_POLL_MS);
                    }
                });
        long id = allocateId();
        if (shutDown) {
            Native.kill(-pid, Native.SIGKILL);
            throw new PtyException("pty host is shut down", false);
        }
        sessions.put(id, session);
        return id;
    }

    /**
     * The login shell from the password database, else /bin/sh (portable-pty's
     * {@code get_shell}).
     */
    static String loginShell() {
        try {
            String user = System.getProperty("user.name");
            for (String line : Files.readAllLines(Path.of("/etc/passwd"))) {
                String[] f = line.split(":", -1);
                if (f.length >= 7 && f[0].equals(user) && !f[6].isEmpty()) {
                    return f[6];
                }
            }
        } catch (IOException e) {
            // The fallback.
        }
        return "/bin/sh";
    }

    /**
     * portable-pty's {@code search_path}: a {@code ./} or {@code ../}
     * program is taken relative to {@code dir}; another relative one is
     * looked up on the child's PATH (each entry relative to {@code dir}); an
     * absolute one must be executable. Failures carry portable-pty's texts.
     */
    static String searchPath(String exe, String dir, String pathVar) {
        Path exePath = Path.of(exe);
        if (!exePath.isAbsolute()) {
            String first = exePath.getNameCount() > 0 ? exePath.getName(0).toString() : "";
            if (first.equals(".") || first.equals("..")) {
                Path abs = Path.of(dir).resolve(exePath);
                if (Files.isDirectory(abs)) {
                    throw new PtyException("Unable to spawn " + abs + " because it is a directory", false);
                }
                if (Files.isExecutable(abs)) {
                    return abs.toString();
                }
                if (Files.exists(abs)) {
                    throw new PtyException("Unable to spawn " + abs + " because it is not executable", false);
                }
                throw new PtyException("Unable to spawn " + abs + " because it does not exist", false);
            }
            var errors = new ArrayList<String>();
            if (pathVar != null) {
                for (String entry : pathVar.split(":", -1)) {
                    Path candidate = Path.of(dir)
                            .resolve(entry)
                            .resolve(exe);
                    if (Files.isDirectory(candidate)) {
                        errors.add(candidate + " exists but is a directory");
                    } else if (Files.isExecutable(candidate)) {
                        return candidate.toString();
                    } else if (Files.exists(candidate)) {
                        errors.add(candidate + " exists but is not executable");
                    }
                }
                errors.add("No viable candidates found in PATH " + Toml.rustDebug(pathVar));
            } else {
                errors.add("Unable to resolve the PATH");
            }
            throw new PtyException("Unable to spawn " + exe + " because:\n" + String.join(".\n", errors), false);
        }
        if (Files.isDirectory(exePath)) {
            throw new PtyException("Unable to spawn " + exe + " because it is a directory", false);
        }
        if (!Files.isExecutable(exePath)) {
            if (Files.exists(exePath)) {
                throw new PtyException("Unable to spawn " + exe + " because it is not executable (EACCES: Permission denied)", false);
            }
            throw new PtyException("Unable to spawn " + exe + " because it doesn't exist on the filesystem (ENOENT: No such file or directory)", false);
        }
        return exe;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * {@code attach}: the backlog and its position, then every later chunk to
     * {@code listener} (in order, with no gap or overlap).
     */
    public Chunk attach(long id, Consumer<Chunk> listener) {
        Session s = get(id);
        synchronized (s.fanout) {
            Chunk backlog = s.scrollback.positionedSnapshot(Integer.MAX_VALUE);
            s.listeners.add(listener);
            return backlog;
        }
    }

    public void detach(long id, Consumer<Chunk> listener) {
        Session s = sessions.get(id);
        if (s != null) {
            s.listeners.remove(listener);
        }
    }

    public Chunk positionedScrollback(long id, int maxBytes) {
        Session s = get(id);
        synchronized (s.fanout) {
            return s.scrollback.positionedSnapshot(maxBytes);
        }
    }

    public byte[] scrollback(long id) {
        Session s = get(id);
        synchronized (s.fanout) {
            return s.scrollback.snapshot();
        }
    }

    public LineSnapshot scrollbackLines(long id, int maxLines, Integer endLine) {
        Session s = get(id);
        synchronized (s.fanout) {
            return s.scrollback.snapshotLines(maxLines, endLine);
        }
    }

    public boolean outputEof(long id) {
        Session s = get(id);
        synchronized (s.fanout) {
            return s.eof;
        }
    }

    public Exit tryExit(long id) {
        return get(id).observeExit();
    }

    public Integer pid(long id) {
        Session s = sessions.get(id);
        return s == null ? null : s.pid;
    }

    /**
     * {@code wait_exit}: block until the exit is observed, optionally reap the
     * rest of the process group, then wait up to {@code outputEof} for the
     * output to end. Returns null for an unknown id.
     */
    public Exit waitExit(long id, Duration outputEof, boolean reapGroup) {
        Session s = sessions.get(id);
        if (s == null) {
            return null;
        }
        Exit exit;
        while ((exit = s.observeExit()) == null) {
            sleep(REAP_POLL_MS);
        }
        if (reapGroup && s.remote == null) {
            escalateGroupKill(s);
        }
        if (outputEof != null) {
            long deadline = System.nanoTime() + outputEof.toNanos();
            synchronized (s.fanout) {
                while (!s.eof) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        break;
                    }
                    try {
                        s.fanout.wait(Math.max(1, left / 1_000_000));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        return exit;
    }

    /**
     * A terminal that runs on another machine: no local process, output fed
     * from the link.
     */
    /**
     * The daemon's PTY host: one per process, so exit statuses are observed by
     * the instance that spawned.
     */
    public static volatile PtyHost shared;

    public long spawnRemote(Spec spec, String cwd, RemoteIo io) {
        var s = new Session(spec, cwd, -1, -1);
        s.remote = io;
        long id = allocateId();
        sessions.put(id, s);
        return id;
    }

    /** Output of a remote terminal, in order. */
    public void remoteOutput(long id, byte[] data) {
        Session s = sessions.get(id);
        if (s != null && s.remote != null && data.length > 0) {
            s.publish(data, data.length);
        }
    }

    /**
     * A remote terminal ended: its exit (null code: never started or lost) and
     * the end of its output.
     */
    public void remoteExit(long id, Integer code) {
        Session s = sessions.get(id);
        if (s == null || s.remote == null) {
            return;
        }
        synchronized (s) {
            if (s.exit == null) {
                s.exit = code == null ? Exit.UNOBSERVABLE : new Exit(code, code == 0, true);
            }
        }
        synchronized (s.fanout) {
            s.flushFilterLocked();
            s.eof = true;
            s.fanout.notifyAll();
        }
    }

    public void write(long id, byte[] data) {
        Session s = get(id);
        if (s.remote != null) {
            s.remote.input(data);
            return;
        }
        synchronized (s.writeLock) {
            try {
                Native.writeAll(s.master, data);
            } catch (NativeException e) {
                throw new PtyException(osError(e.errno), false);
            }
        }
    }

    public void resize(long id, int rows, int cols) {
        Session s = get(id);
        if (s.remote != null) {
            s.remote.resize(rows, cols);
            return;
        }
        try {
            Native.resize(s.master, rows, cols);
        } catch (NativeException e) {
            throw new PtyException(osError(e.errno), false);
        }
    }

    /** Signal the process group: "interrupt", "terminate" or "kill". */
    public void signal(long id, String sig) {
        Session s = get(id);
        if (s.remote != null) {
            if (sig.equals("interrupt")) {
                s.remote.input(new byte[] {3});
            } else {
                s.remote.kill();
            }
            return;
        }
        int signal = switch (sig) {
            case "interrupt" -> Native.SIGINT;
            case "terminate" -> Native.SIGTERM;
            default -> Native.SIGKILL;
        };
        int err = Native.kill(-s.pid, signal);
        if (err != 0) {
            throw new PtyException(osError(err), false);
        }
    }

    static String osError(int errno) {
        String text = switch (errno) {
            case 1 -> "Operation not permitted";
            case 3 -> "No such process";
            case 5 -> "Input/output error";
            case 9 -> "Bad file descriptor";
            case 22 -> "Invalid argument";
            case 25 -> "Inappropriate ioctl for device";
            default -> "Unknown error " + errno;
        };
        return text + " (os error " + errno + ")";
    }

    public boolean isAlive(long id) {
        Session s = sessions.get(id);
        return s != null && s.observeExit() == null;
    }

    public Info info(long id) {
        Session s = sessions.get(id);
        if (s == null) {
            return null;
        }
        synchronized (s) {
            return new Info(s.scope, s.cwd, s.observeExit() == null, s.name, s.process,
                    s.target);
        }
    }

    /**
     * {@code refresh_process}: the new foreground program, or null when it did
     * not change.
     */
    public Process refreshProcess(long id) {
        Session s = get(id);
        if (s.remote != null) {
            // A home terminal's process is not reported (node-link.md "Terminals on the home" 6).
            return null;
        }
        String foreground = foregroundProgram(s);
        synchronized (s) {
            if (Objects.equals(s.process.foreground(), foreground)) {
                return null;
            }
            String last = s.process.foreground() != null ? s.process.foreground() : s.process.last();
            s.process = new Process(foreground, last);
            return s.process;
        }
    }

    private static String foregroundProgram(Session s) {
        int group = Native.foregroundGroup(s.master);
        if (group <= 0 || group == s.pid) {
            return null;
        }
        try {
            String comm = Files.readString(Path.of("/proc/" + group + "/comm"), StandardCharsets.UTF_8).stripTrailing();
            return comm.isEmpty() ? null : comm;
        } catch (IOException e) {
            return null;
        }
    }

    public int count() {
        return sessions.size();
    }

    /** {@code list_scope}: listed, still-running PTYs of a scope. */
    public List<Long> listScope(String scope) {
        var out = new ArrayList<Long>();
        for (var e : sessions.entrySet()) {
            Session s = e.getValue();
            if (s.scope.equals(scope) && s.listed && s.observeExit() == null) {
                out.add(e.getKey());
            }
        }
        return out;
    }

    /** {@code kill}: remove the PTY and tear it down; false for an unknown id. */
    public boolean kill(long id) {
        Session s = sessions.remove(id);
        if (s == null) {
            return false;
        }
        teardown(s);
        return true;
    }

    /** {@code kill_all}: refuse new spawns and tear every PTY down. */
    public int killAll() {
        shutDown = true;
        var victims = new ArrayList<>(sessions.values());
        sessions.clear();
        var threads = new ArrayList<Thread>();
        for (Session s : victims) {
            threads.add(Thread.ofVirtual().start(() -> teardown(s)));
        }
        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return victims.size();
    }

    private void teardown(Session s) {
        if (s.remote != null) {
            s.remote.kill();
            return;
        }
        escalateGroupKill(s);
        s.closed.set(true);
        try {
            s.reader.join(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!s.reader.isAlive()) {
            Native.close(s.master);
        }
    }

    /**
     * {@code escalate_group_kill}: TERM the group, wait for it to empty, else
     * KILL.
     */
    private static void escalateGroupKill(Session s) {
        Native.kill(-s.pid, Native.SIGTERM);
        long iters = Math.max(1, TERM_GRACE.toMillis() / REAP_POLL_MS);
        boolean empty = false;
        for (long i = 0; i < iters; i++) {
            s.observeExit();
            if (Native.kill(-s.pid, 0) == 3) {
                empty = true;
                break;
            }
            sleep(REAP_POLL_MS);
        }
        if (!empty) {
            Native.kill(-s.pid, Native.SIGKILL);
        }
    }
}
