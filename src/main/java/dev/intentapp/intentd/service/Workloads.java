package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.UserDefinedFileAttributeView;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Workload memory containment ({@code intent-core/src/workload.rs},
 * intent-hq/intent#9809). Every process that runs user, agent or model code
 * (agent CLIs, adapter chains, MCP servers, scripts, terminals,
 * {@code host.exec}, setup, archive and cache-warm scripts) is a workload. On
 * Linux with a usable, delegated cgroup v2 the daemon splits its own cgroup:
 *
 * <pre>
 * &lt;domain&gt;/          the daemon's cgroup (or intentd-&lt;key&gt; under the root)
 * ├── supervisor/     the parent that spawned the daemon, when it shared the cgroup
 * ├── daemon/         the daemon and its internal helpers
 * └── workloads/      memory.max = ceiling, memory.swap.max = 0
 *     └── &lt;kind&gt;-&lt;pid&gt;-&lt;seq&gt;/   one leaf per workload
 * </pre>
 *
 * so a runaway workload is OOM-killed inside {@code workloads/} while the
 * daemon keeps its memory. Without a usable cgroup (not delegated, shared with
 * other processes, read-only) or with {@code agents.workloadMemoryMaxMb = 0},
 * workload roots only start with a raised {@code oom_score_adj}.
 *
 * <p>Java difference: the JVM has no {@code pre_exec}, so every workload runs
 * through a {@code /bin/sh} shim that joins its leaf, sets its score and
 * {@code exec}s the program (Rust does the same for PTYs with its
 * {@code cgroup-exec} shim).
 */
public final class Workloads {
    static final String FIX = "run intentd as root, or in its own systemd unit with Delegate=memory pids";
    static final long MIB = 1024L * 1024;
    static final long MIN_RESERVE_BYTES = 768 * MIB;
    static final long MAX_RESERVE_BYTES = 2048 * MIB;
    static final long MIN_CEILING_BYTES = 256 * MIB;
    static final int AGENT_OOM_SCORE_ADJ = 500;
    static final int TASK_OOM_SCORE_ADJ = 800;
    static final int DEFAULT_AGENT_NICE = 5;
    static final Path MOUNT = Path.of("/sys/fs/cgroup");

    /**
     * {@code WorkloadKind}: the leaf prefix, starting {@code oom_score_adj},
     * and whether the workload starts at agent CPU/IO priority.
     */
    public enum Kind {
        AGENT("agent", AGENT_OOM_SCORE_ADJ, true),
        ADAPTER("adapter", AGENT_OOM_SCORE_ADJ, true),
        MCP("mcp", AGENT_OOM_SCORE_ADJ, false),
        MODEL_SERVER("model", AGENT_OOM_SCORE_ADJ, false),
        SCRIPT("script", TASK_OOM_SCORE_ADJ, true),
        TERMINAL("term", TASK_OOM_SCORE_ADJ, false),
        AGENT_TERMINAL("agent-term", TASK_OOM_SCORE_ADJ, true),
        HOST_EXEC("exec", TASK_OOM_SCORE_ADJ, true),
        ARCHIVE("archive", TASK_OOM_SCORE_ADJ, true),
        CACHE_WARM("cache-warm", TASK_OOM_SCORE_ADJ, true);

        final String prefix;
        final int score;
        final boolean agentPriority;

        Kind(String prefix, int score, boolean agentPriority) {
            this.prefix = prefix;
            this.score = score;
            this.agentPriority = agentPriority;
        }
    }

    /**
     * The shim: join the leaf (when given), set the score (when given), lower
     * IO and CPU priority (when requested), and exec the program.
     */
    static final String SHIM = "[ \"$1\" != - ] && echo 0 > \"$1/cgroup.procs\" 2>/dev/null; "
            + "[ \"$2\" != - ] && echo \"$2\" > /proc/self/oom_score_adj 2>/dev/null; "
            + "n=\"$3\"; io=\"$4\"; shift 4; "
            + "if [ \"$io\" = idle ] && command -v ionice >/dev/null 2>&1; then ionice -c 3 -p $$ 2>/dev/null || true; "
            + "elif [ \"$io\" = low ] && command -v ionice >/dev/null 2>&1; then ionice -c 2 -n 7 -p $$ 2>/dev/null || true; fi; "
            + "if [ \"$n\" -gt 0 ] 2>/dev/null && command -v nice >/dev/null 2>&1; then exec nice -n \"$n\" \"$@\"; fi; "
            + "exec \"$@\"";

    private static final int AGENT_NICE = parseAgentNice(System.getenv("INTENTD_AGENT_NICE"));
    private static final String AGENT_IO_PRIORITY = parseAgentIoPriority(System.getenv("INTENTD_AGENT_IO_PRIORITY"));

    private static int parseAgentNice(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEFAULT_AGENT_NICE;
        }
        try {
            int n = Integer.parseInt(raw.trim());
            return Math.max(0, Math.min(19, n));
        } catch (NumberFormatException e) {
            return DEFAULT_AGENT_NICE;
        }
    }

    private static String parseAgentIoPriority(String raw) {
        boolean linux = System.getProperty("os.name", "")
                .toLowerCase()
                .contains("linux");
        String dflt = linux ? "idle" : "low";
        if (raw == null || raw.isBlank()) {
            return dflt;
        }
        return switch (raw.trim().toLowerCase()) {
            case "off" -> "off";
            case "low" -> "low";
            case "idle" -> "idle";
            default -> dflt;
        };
    }

    private static volatile String mode = "none";
    private static volatile String reason = "not initialised";
    private static volatile Path workloads;
    private static volatile Long memoryMax;
    private static final AtomicLong SEQ = new AtomicLong();

    /** Live leaves: the OOM kills already reported and the creation time. */
    private static final Map<Path, long[]> LEAVES = new ConcurrentHashMap<>();

    private Workloads() {}

    static long reserveBytes(long boxTotal) {
        return Math.min(Math.max(boxTotal / 100 * 15, MIN_RESERVE_BYTES), MAX_RESERVE_BYTES);
    }

    static long autoCeilingBytes(long boxTotal) {
        return Math.max(boxTotal - reserveBytes(boxTotal), MIN_CEILING_BYTES);
    }

    /**
     * {@code init}: set up containment once, before the first workload
     * spawn. {@code ceilingMb} is {@code agents.workloadMemoryMaxMb}: null
     * for auto, 0 for off. Never fails: every problem degrades to a weaker
     * mode with a reason.
     */
    public static synchronized void init(Long ceilingMb, Path dataDir) {
        if (!System.getProperty("os.name", "")
                .toLowerCase()
                .contains("linux")) {
            mode = "none";
            reason = "memory containment needs Linux cgroup v2";
            return;
        }
        if (ceilingMb != null && ceilingMb == 0) {
            fallback("turned off by agents.workloadMemoryMaxMb = 0");
            return;
        }
        try {
            setup(ceilingMb, dataDir == null ? "" : dataDir.toString());
            mode = "cgroup";
            reason = null;
            sweep();
        } catch (Refused e) {
            fallback(e.getMessage());
        }
        Thread.ofVirtual()
                .name("workload-leaf-sweeper")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(10_000);
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            sweep();
                        } catch (RuntimeException e) {
                            // next tick
                        }
                    }
                });
    }

    private static void fallback(String why) {
        mode = "oomScoreAdj";
        reason = why;
        workloads = null;
        memoryMax = null;
    }

    static final class Refused extends Exception {
        Refused(String m) {
            super(m);
        }
    }

    private static String read(Path p) throws IOException {
        return Files.readString(p, StandardCharsets.UTF_8);
    }

    private static Long readU64(Path p) {
        try {
            return Long.parseLong(read(p).strip());
        } catch (IOException | NumberFormatException e) {
            return null;
        }
    }

    private static List<Long> procs(Path dir) throws IOException {
        var out = new ArrayList<Long>();
        for (String s : read(dir.resolve("cgroup.procs")).split("\\s+")) {
            if (!s.isEmpty()) {
                out.add(Long.parseLong(s));
            }
        }
        return out;
    }

    private static void write(Path p, String value) throws Refused {
        try {
            Files.writeString(p, value);
        } catch (IOException e) {
            throw new Refused("cannot write "
                    + p
                    + ": "
                    + e.getMessage()
                    + (e instanceof AccessDeniedException ? "; " + FIX : ""));
        }
    }

    private static void makeDir(Path p) throws Refused {
        try {
            Files.createDirectory(p);
        } catch (FileAlreadyExistsException e) {
            // reused
        } catch (IOException e) {
            throw new Refused("cannot create "
                    + p
                    + ": "
                    + e.getMessage()
                    + (e instanceof AccessDeniedException ? "; " + FIX : ""));
        }
    }

    private static void requireMemory(Path dir, String rel) throws Refused {
        try {
            if (!List.of(read(dir.resolve("cgroup.controllers"))
                    .strip()
                    .split("\\s+"))
                    .contains("memory")) {
                throw new Refused("the memory controller is not available in cgroup " + rel + "; " + FIX);
            }
        } catch (IOException e) {
            throw new Refused("cannot read cgroup " + rel + ": " + e.getMessage());
        }
    }

    /**
     * A systemd {@code .service} / {@code .scope} may be split only when the
     * unit delegates it.
     */
    private static void requireDelegated(Path dir, String rel) throws Refused {
        String name = dir.getFileName().toString();
        String kind = name.endsWith(".service")
                ? ".service"
                : name.endsWith(".scope") ? ".scope" : null;
        if (kind == null) {
            return;
        }
        for (String attr : List.of("trusted.delegate", "user.delegate")) {
            try {
                var view = Files.getFileAttributeView(dir, UserDefinedFileAttributeView.class);
                if (view != null && attr.startsWith("user.") && view.list().contains("delegate")) {
                    var buf = ByteBuffer.allocate(8);
                    view.read("delegate", buf);
                    if (buf.position() > 0 && buf.get(0) == '1') {
                        return;
                    }
                }
            } catch (IOException | RuntimeException e) {
                // not readable: ask systemd
            }
        }
        try {
            var cmd = new ArrayList<String>(List.of("systemctl"));
            if (rel.contains("/user@")) {
                cmd.add("--user");
            }
            cmd.addAll(List.of("show", "--property=Delegate", "--value", name));
            Process p = new ProcessBuilder(cmd)
                    .redirectErrorStream(false)
                    .start();
            p.getOutputStream().close();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            if (p.waitFor() == 0 && out.equals("yes")) {
                return;
            }
        } catch (IOException e) {
            // no systemctl
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        throw new Refused("systemd "
                + kind.substring(1)
                + " "
                + name.substring(0, name.length() - kind.length())
                + " does not delegate its cgroup; add Delegate=memory pids to the unit");
    }

    private static void enableMemory(Path dir) throws Refused {
        try {
            if (List.of(read(dir.resolve("cgroup.subtree_control"))
                    .strip()
                    .split("\\s+"))
                    .contains("memory")) {
                return;
            }
        } catch (IOException e) {
            // write below reports it
        }
        write(dir.resolve("cgroup.subtree_control"), "+memory");
    }

    private static Long memTotal() {
        try {
            for (String l : read(Path.of("/proc/meminfo")).split("\n")) {
                if (l.startsWith("MemTotal:")) {
                    return Long.parseLong(l.substring(9)
                                           .replace("kB", "")
                                           .strip())
                            * 1024;
                }
            }
        } catch (IOException | NumberFormatException e) {
            // unknown
        }
        return null;
    }

    /** {@code cgroup::setup}: plan, split the domain, set the ceiling. */
    private static void setup(Long ceilingMb, String instanceKey) throws Refused {
        String start;
        try {
            start = read(Path.of("/proc/self/cgroup"))
                    .lines()
                    .filter(l -> l.startsWith("0::"))
                    .map(l -> l.substring(3).strip())
                    .findFirst()
                    .orElseThrow(() -> new Refused("cgroup v2 is not in use on this host (no unified hierarchy)"));
        } catch (IOException e) {
            throw new Refused("cannot read /proc/self/cgroup: " + e.getMessage());
        }
        if (!Files.isRegularFile(MOUNT.resolve("cgroup.controllers"))) {
            throw new Refused("cgroup v2 is not mounted at /sys/fs/cgroup");
        }
        long pid = ProcessHandle.current().pid();
        long parentPid = ProcessHandle.current()
                .parent()
                .map(ProcessHandle::pid)
                .orElse(-1L);
        Path base = start.equals("/") ? MOUNT : MOUNT.resolve(start.substring(1));
        Path domain;
        if (start.equals("/")) {
            requireMemory(MOUNT, "/");
            domain = MOUNT.resolve("intentd-" + String.format("%016x", AgentTmp.fnv1a64(instanceKey.getBytes(StandardCharsets.UTF_8))));
            enableMemory(MOUNT);
            makeDir(domain);
            enableMemory(domain);
            makeDir(domain.resolve("daemon"));
            write(domain.resolve("daemon/cgroup.procs"), Long.toString(pid));
        } else {
            String name = base.getFileName().toString();
            Path parent = base.getParent();
            if ((name.equals("supervisor") || name.equals("daemon")) && Files.isDirectory(parent.resolve("workloads"))) {
                // A respawn inside our own supervisor or daemon leaf: reuse its domain.
                domain = parent;
                makeDir(domain.resolve("daemon"));
                write(domain.resolve("daemon/cgroup.procs"), Long.toString(pid));
                enableMemory(domain);
            } else {
                requireMemory(base, start);
                requireDelegated(base, start);
                List<Long> procs;
                try {
                    procs = procs(base);
                } catch (IOException e) {
                    throw new Refused("cannot read " + start + "/cgroup.procs: " + e.getMessage());
                }
                long others = procs.stream()
                                   .filter(p -> p != pid && p != parentPid)
                                   .count();
                if (others > 0) {
                    throw new Refused("cgroup " + start + " is shared with " + others + " other process(es); " + FIX);
                }
                domain = base;
                if (procs.contains(parentPid)) {
                    makeDir(domain.resolve("supervisor"));
                    write(domain.resolve("supervisor/cgroup.procs"), Long.toString(parentPid));
                }
                makeDir(domain.resolve("daemon"));
                write(domain.resolve("daemon/cgroup.procs"), Long.toString(pid));
                enableMemory(domain);
            }
        }
        Path w = domain.resolve("workloads");
        makeDir(w);
        enableMemory(w);
        Long total = memTotal();
        for (Path d = domain;
             d != null && d.startsWith(MOUNT);
             d = d.equals(MOUNT) ? null : d.getParent()) {
            Long limit = readU64(d.resolve("memory.max"));
            if (limit != null) {
                total = total == null ? limit : Math.min(total, limit);
            }
        }
        if (total == null) {
            throw new Refused("total memory is unknown");
        }
        long max = ceilingMb == null ? autoCeilingBytes(total) : ceilingMb * MIB;
        write(w.resolve("memory.max"), Long.toString(max));
        write(w.resolve("memory.high"), "max");
        try {
            Files.writeString(w.resolve("memory.swap.max"), "0");
        } catch (IOException e) {
            // no swap accounting
        }
        try {
            Files.writeString(domain.resolve("daemon/memory.low"), Long.toString(reserveBytes(total)));
        } catch (IOException e) {
            // best effort
        }
        workloads = w;
        memoryMax = max;
    }

    /** {@code status()}: the {@code system.status.workloadContainment} object. */
    public static Map<String, Object> status() {
        var m = new LinkedHashMap<String, Object>();
        m.put("mode", mode);
        if (reason != null) {
            m.put("reason", reason);
        }
        Path w = workloads;
        if (w != null) {
            m.put("memoryMaxBytes", memoryMax);
            Long current = readU64(w.resolve("memory.current"));
            if (current != null) {
                m.put("memoryCurrentBytes", current);
            }
            Long kills = oomKills(w);
            if (kills != null) {
                m.put("oomKills", kills);
            }
        }
        return m;
    }

    static Long oomKills(Path dir) {
        try {
            for (String l : read(dir.resolve("memory.events")).split("\n")) {
                if (l.startsWith("oom_kill ")) {
                    return Long.parseLong(l.substring(9).strip());
                }
            }
        } catch (IOException | NumberFormatException e) {
            // unreadable
        }
        return null;
    }

    /**
     * The argv that runs {@code argv} as a {@code kind} workload: in cgroup
     * mode inside a fresh leaf, in oomScoreAdj mode with the raised score;
     * unchanged when there is no containment.
     */
    public static List<String> wrap(Kind kind, List<String> argv) {
        int niceInc = kind.agentPriority ? AGENT_NICE : 0;
        String ioPrio = kind.agentPriority ? AGENT_IO_PRIORITY : "off";
        boolean hasPriority = niceInc > 0 || !"off".equals(ioPrio);
        boolean containment = !mode.equals("none");
        if ((!containment && !hasPriority)
                || argv.isEmpty()
                || !resolvable(argv.getFirst())) {
            // A program that cannot be found fails at spawn with its own error, as without the shim.
            return argv;
        }
        String leaf = "-";
        Path w = workloads;
        if (w != null) {
            Path dir = w.resolve(kind.prefix
                    + "-"
                    + ProcessHandle.current().pid()
                    + "-"
                    + SEQ.getAndIncrement());
            try {
                Files.createDirectory(dir);
                LEAVES.put(dir, new long[] {0, System.currentTimeMillis()});
                leaf = dir.toString();
            } catch (IOException e) {
                System.getLogger("intentd.workload").log(Level.WARNING, "workload leaf cgroup not created; the workload runs in the shared box: " + dir + ": " + e.getMessage());
            }
        }
        String score = containment ? Integer.toString(kind.score) : "-";
        var out = new ArrayList<String>(List.of("/bin/sh", "-c", SHIM, "intentd-workload", leaf, score,
                Integer.toString(niceInc), ioPrio));
        out.addAll(argv);
        return out;
    }

    /**
     * The leaf cgroup a {@link #wrap}ped argv runs in, or null (no leaf, or not
     * wrapped).
     */
    public static Path leafOf(List<String> wrapped) {
        if (wrapped.size() > 5
                && "/bin/sh".equals(wrapped.get(0))
                && "intentd-workload".equals(wrapped.get(3))
                && !"-".equals(wrapped.get(4))) {
            return Path.of(wrapped.get(4));
        }
        return null;
    }

    /**
     * {@code memory_limit_reason}: a run that did not succeed and whose leaf saw
     * an OOM kill ended on the workload memory limit.
     */
    public static boolean memoryLimited(boolean success, Path leaf) {
        if (success || leaf == null) {
            return false;
        }
        Long kills = oomKills(leaf);
        return kills != null && kills > 0;
    }

    /** {@code ExitReason::MemoryLimit}'s {@code error} text. */
    public static final String MEMORY_LIMIT_MESSAGE = "killed: workload memory limit";

    /**
     * Whether {@code program} names an executable (a path, or a name on the
     * daemon's PATH).
     */
    static boolean resolvable(String program) {
        if (program.contains("/")) {
            return Files.isExecutable(Path.of(program));
        }
        String path = System.getenv("PATH");
        for (String dir : (path == null ? "/usr/bin:/bin" : path).split(":")) {
            if (!dir.isEmpty() && Files.isExecutable(Path.of(dir, program))) {
                return true;
            }
        }
        return false;
    }

    /** {@code poll_then_sweep}: log new OOM kills, then remove empty leaves. */
    static void sweep() {
        for (var e : LEAVES.entrySet()) {
            Long kills = oomKills(e.getKey());
            if (kills != null && kills > e.getValue()[0]) {
                System.getLogger("intentd.workload").log(Level.WARNING, "workload memory limit killed " + (kills - e.getValue()[0]) + " process(es) in " + e.getKey().getFileName());
                e.getValue()[0] = kills;
            }
        }
        Path w = workloads;
        if (w == null) {
            return;
        }
        try (var dirs = Files.list(w)) {
            for (Path d : dirs.filter(Files::isDirectory).toList()) {
                long[] own = LEAVES.get(d);
                if (own != null && System.currentTimeMillis() - own[1] < 30_000) {
                    // A fresh leaf its process may not have joined yet.
                    continue;
                }
                try {
                    if (procs(d).isEmpty() && Files.deleteIfExists(d)) {
                        LEAVES.remove(d);
                    }
                } catch (IOException e) {
                    // busy or gone
                }
            }
        } catch (IOException e) {
            // unreadable
        }
    }
}
