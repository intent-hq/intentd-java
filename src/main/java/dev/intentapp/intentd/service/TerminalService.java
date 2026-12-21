package dev.intentapp.intentd.service;

import java.nio.file.Path;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.function.Consumer;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.Info;
import dev.intentapp.intentd.pty.PtyHost.Process;
import dev.intentapp.intentd.pty.PtyHost.PtyException;
import dev.intentapp.intentd.pty.PtyHost.RemoteIo;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.pty.Scrollback.Chunk;
import dev.intentapp.intentd.pty.Scrollback.LineSnapshot;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.TerminalText.Tail;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;

/**
 * {@code terminal.*} (PROTOCOL §5.10), ported from intentd's {@code
 * terminal_ops.rs}: interactive PTYs scoped to a workspace (the user's login
 * shell by default), base64 input / output, {@code terminal:data} /
 * {@code terminal:process} / {@code terminal:exit} events with absolute
 * stream offsets, ANSI-stripped reads for agents, the Git credential
 * environment, terminals on a remote home and workload containment.
 */
public final class TerminalService {
    static final String DEFAULT_TERM = "xterm-256color";
    static final int BUFFER_MAX_BYTES = 351 * 1024;
    static final long PROCESS_SETTLE_MS = 250;
    static final long PROCESS_IDLE_CHECK_MS = 5_000;
    static final long EXIT_POLL_MS = 25;
    static final List<String> SCRUBBED_ENV_VARS = List.of("npm_config_prefix");

    private final Store store;
    private final EventBus events;
    private final PtyHost pty;
    private final FileService files;

    public TerminalService(Store store, EventBus events, PtyHost pty,
                           FileService files) {
        this.store = store;
        this.events = events;
        this.pty = pty;
        this.files = files;
    }

    /**
     * Terminals of an orchestrator's homed workspaces run on the home
     * (nodeProtocol 19).
     */
    interface HomeTerminals {
        /**
         * Whether the workspace's terminals run on its home; throws
         * home-unavailable when it cannot be reached.
         */
        boolean homed(String ws);

        /**
         * Sends {@code ptyOpen}; the session's output and exit come back
         * through the PTY host.
         */
        void open(
                String ws,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env,
                int cols,
                int rows);

        /**
         * {@code open_home_exec}: an exec-mode {@code ptyOpen} (no terminal
         * size) for {@code host.execStream} on the home.
         */
        void openExec(
                String ws,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env);

        void input(String terminalId, byte[] data);

        void resize(String terminalId, int rows, int cols);

        void kill(String terminalId);

        /**
         * {@code terminal.targets}: list available terminal targets for {@code
         * ws} (#4645).
         */
        List<Map<String, Object>> targets(String ws, Connection c);

        /**
         * Resolves a {@code terminal.create} {@code target} (#4645): returns
         * null when the target is the workspace home, else {@code { nodeId,
         * agentId?, wireTarget }}.
         */
        Map<String, Object> resolveTarget(String ws, Map<String, Object> targetReq, Connection c);

        /**
         * Sends {@code ptyOpen} for a non-home target (agent checkout or
         * machine home dir, #4645).
         */
        void openTarget(
                String ws,
                String nodeId,
                String agentId,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env,
                int cols,
                int rows);
    }

    static volatile HomeTerminals homeTerminals;

    public void register(Router router) {
        router.register("terminal.create", (p, c) -> create(p, c));
        router.register("terminal.write", (p, c) -> write(p));
        router.register("terminal.resize", (p, c) -> resize(p));
        router.register("terminal.kill", (p, c) -> kill(p));
        router.register("terminal.getBuffer", (p, c) -> getBuffer(p));
        router.register("terminal.list", (p, c) -> list(p));
        router.register("terminal.readOutput", (p, c) -> readOutput(p));
        router.register("terminal.targets", (p, c) -> targets(p, c));
    }

    // ---- params ------------------------------------------------------------------------------

    /** {@code opt_dim}: a positive integer that fits u16, else the default. */
    static int optDim(Params p, String name, int fallback) {
        Long n = CatalogPage.optInt(p.raw(), name);
        return n != null && n > 0 && n <= 0xFFFF
                ? (int) (long) n
                : fallback;
    }

    private static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    /**
     * {@code opt_string_map}: string values of an object, sorted by key; null
     * when not an object.
     */
    private static Map<String, String> optStringMap(Params p, String name) {
        if (!(p.raw().get(name) instanceof Map<?, ?> m)) {
            return null;
        }
        var out = new TreeMap<String, String>(GitService::byteCompare);
        for (var e : m.entrySet()) {
            if (e.getValue() instanceof String v) {
                out.put((String) e.getKey(), v);
            }
        }
        return out;
    }

    /** {@code resolve}: "pty-N", else not found "terminal X". */
    private static long resolve(String terminalId) {
        Long id = PtyHost.parseId(terminalId);
        if (id == null) {
            throw RpcException.notFound("not found: terminal " + terminalId);
        }
        return id;
    }

    private RuntimeException ptyError(PtyException e) {
        return e.notFound ? RpcException.notFound("not found: " + e.getMessage()) : RpcException.internal(e.getMessage());
    }

    /**
     * {@code refuse_terminal_if_retired}: the owning workspace of a live
     * terminal.
     */
    private void refuseIfRetired(String terminalId) {
        Long id = PtyHost.parseId(terminalId);
        Info info = id == null ? null : pty.info(id);
        if (info != null) {
            files.refuseIfRetired(info.scope());
        }
    }

    // ---- create ------------------------------------------------------------------------------

    /** {@code default_shell}: $SHELL, else /bin/sh. */
    static String defaultShell() {
        String shell = System.getenv("SHELL");
        return shell != null ? shell : "/bin/sh";
    }

    /** {@code interactive_login_args}: "-l" for zsh and bash. */
    static List<String> loginArgs(String shell) {
        String base = Path.of(shell).getFileName() == null ? shell : Path.of(shell)
                .getFileName()
                .toString();
        base = RepoCache.asciiLower(base);
        return base.equals("zsh") || base.equals("bash")
                ? List.of("-l")
                : List.of();
    }

    /**
     * {@code ensure_terminal_term}: an empty TERM becomes xterm-256color; none
     * at all gets one.
     */
    static void ensureTerm(List<Entry<String, String>> env, String inherited) {
        for (int i = env.size() - 1; i >= 0; i--) {
            if (env.get(i)
                   .getKey()
                   .equals("TERM")) {
                if (env.get(i)
                       .getValue()
                       .isEmpty()) {
                    env.set(i, new SimpleEntry<>("TERM", DEFAULT_TERM));
                }
                return;
            }
        }
        if (inherited == null || inherited.isEmpty()) {
            env.add(new SimpleEntry<>("TERM", DEFAULT_TERM));
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseTarget(Params p) {
        if (!p.raw().containsKey("target") || p.raw().get("target") == null) {
            return null;
        }
        if (!(p.raw().get("target") instanceof Map<?, ?> m) || !(m.get("kind") instanceof String kind)) {
            throw RpcException.invalidParams("invalid params: target must be an object with kind");
        }
        return switch (kind) {
            case "home" -> {
                if (m.size() != 1) {
                    throw RpcException.invalidParams("invalid params: home target takes no extra fields");
                }
                yield Map.of("kind", "home");
            }
            case "agent" -> {
                if (m.size() != 2 || !(m.get("remoteAgentId") instanceof String id) || id.isEmpty()) {
                    throw RpcException.invalidParams("invalid params: agent target requires remoteAgentId");
                }
                yield Map.of("kind", "agent", "remoteAgentId", id);
            }
            case "machine" -> {
                if (m.size() != 2 || !(m.get("nodeId") instanceof String id) || id.isEmpty()) {
                    throw RpcException.invalidParams("invalid params: machine target requires nodeId");
                }
                yield Map.of("kind", "machine", "nodeId", id);
            }
            default -> throw RpcException.invalidParams("invalid params: unknown target kind " + kind);
        };
    }

    private Map<String, Object> targets(Params p, Connection c) {
        String ws = GitService.requireWorkspace(p);
        var homed = homeTerminals;
        if (!DaemonMode.orchestrator() || homed == null) {
            throw RpcException.invalidParams("terminal.targets needs an orchestrator with workspace homes");
        }
        return Map.of("targets", homed.targets(ws, c));
    }

    private Map<String, Object> create(Params p, Connection c) {
        String ws = GitService.requireWorkspace(p);
        int cols = optDim(p, "cols", 80);
        int rows = optDim(p, "rows", 24);
        String cwd = optStr(p, "cwd");
        String command = optStr(p, "command");
        Map<String, String> env = optStringMap(p, "env");
        Map<String, Object> target = parseTarget(p);
        boolean offHome = target != null && !"home".equals(target.get("kind"));
        var homed = homeTerminals;
        if (offHome && (!DaemonMode.orchestrator() || homed == null)) {
            throw RpcException.invalidParams("terminal.create target needs an orchestrator with workspace homes");
        }
        if (offHome) {
            Map<String, Object> resolved = homed.resolveTarget(ws, target, c);
            files.refuseIfRetired(ws);
            if (resolved == null) {
                if (!homed.homed(ws)) {
                    throw RpcException.invalidParams("terminal.create target needs a workspace home on a machine");
                }
                return createOnHome(homed, ws, cwd, command, env, cols,
                        rows);
            }
            return createOnTarget(homed, ws, resolved, cwd, command, env,
                    cols, rows);
        }
        files.refuseIfRetired(ws);
        if (DaemonMode.orchestrator() && homed != null && homed.homed(ws)) {
            return createOnHome(homed, ws, cwd, command, env, cols,
                    rows);
        }
        boolean defaultShell = command == null;
        if (defaultShell) {
            command = defaultShell();
        }
        String spawnCwd = cwd;
        if (spawnCwd == null) {
            spawnCwd = store.tx(db -> store.findWorkspace(db, ws))
                            .map(GitService::worktreePath)
                            .map(Path::toString)
                            .orElse(null);
        }
        // injected_git_env + overlay_credential_env: the credential helper and
        // the commit identity, unless the caller sets the same key.
        var spawnEnv = new ArrayList<Entry<String, String>>();
        Path gitCwd = spawnCwd == null ? null : Path.of(spawnCwd);
        var injected = new ArrayList<Entry<String, String>>();
        GitCredential.childEnv(gitCwd).forEach((k, v) -> injected.add(new SimpleEntry<>(k, v)));
        injected.addAll(ScriptRuns.commitIdentityEnv(gitCwd));
        for (var e : injected) {
            if (env == null || !env.containsKey(e.getKey())) {
                spawnEnv.add(e);
            }
        }
        if (env != null) {
            for (var e : env.entrySet()) {
                spawnEnv.add(new SimpleEntry<>(e.getKey(), e.getValue()));
            }
        }
        ensureTerm(spawnEnv, System.getenv("TERM"));
        var spec = new Spec(ws, command);
        spec.workload = Kind.TERMINAL;
        if (defaultShell) {
            spec.args = loginArgs(command);
        }
        spec.env = spawnEnv;
        spec.envRemove = SCRUBBED_ENV_VARS.stream()
                .filter(k -> spawnEnv.stream().noneMatch(e -> e.getKey().equals(k)))
                .toList();
        spec.rows = rows;
        spec.cols = cols;
        spec.cwd = spawnCwd;
        long id;
        try {
            id = pty.spawn(spec);
        } catch (PtyException e) {
            throw ptyError(e);
        }
        String terminalId = PtyHost.idString(id);
        streamOutput(ws, id, terminalId);
        return Map.of("terminalId", terminalId);
    }

    /**
     * A terminal on the workspace's home: the buffer, offsets and events stay
     * here; the process runs in the home checkout. An absolute {@code cwd}
     * under the worktree maps to the same relative path; any other absolute
     * path is refused.
     */
    private Map<String, Object> createOnHome(
            HomeTerminals homed,
            String ws,
            String cwd,
            String command,
            Map<String, String> env,
            int cols,
            int rows) {
        String rel = null;
        if (cwd != null && !cwd.isEmpty()) {
            Path given = Path.of(cwd);
            if (given.isAbsolute()) {
                Path root = store.tx(db -> store.findWorkspace(db, ws))
                                 .map(GitService::worktreePath)
                                 .orElse(null);
                if (root == null || !given.normalize().startsWith(root.normalize())) {
                    throw RpcException.invalidParams("invalid params: cwd must be inside the workspace checkout");
                }
                rel = root.normalize()
                          .relativize(given.normalize())
                          .toString();
            } else {
                rel = cwd;
            }
        }
        var spec = new Spec(ws, command == null ? "home-shell" : command);
        spec.rows = rows;
        spec.cols = cols;
        String terminalIdHolder[] = new String[1];
        long id = pty.spawnRemote(spec, rel, new RemoteIo() {
            @Override
            public void input(byte[] data) {
                homed.input(terminalIdHolder[0], data);
            }

            @Override
            public void resize(int r, int c) {
                homed.resize(terminalIdHolder[0], r, c);
            }

            @Override
            public void kill() {
                homed.kill(terminalIdHolder[0]);
            }
        });
        String terminalId = PtyHost.idString(id);
        terminalIdHolder[0] = terminalId;
        streamOutput(ws, id, terminalId);
        homed.open(ws, terminalId, id, pty, rel, command,
                env, cols, rows);
        return Map.of("terminalId", terminalId);
    }

    /**
     * A terminal on a remote agent's checkout or another machine's home
     * directory (nodeProtocol 29, #4645). Off the home, {@code cwd} must be
     * relative to the target's directory.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> createOnTarget(
            HomeTerminals homed,
            String ws,
            Map<String, Object> resolved,
            String cwd,
            String command,
            Map<String, String> env,
            int cols,
            int rows) {
        String rel = null;
        if (cwd != null && !cwd.isEmpty()) {
            if (Path.of(cwd).isAbsolute()) {
                throw RpcException.invalidParams("cwd " + cwd + " must be relative on a terminal target other than the home");
            }
            rel = cwd;
        }
        String nodeId = (String) resolved.get("nodeId");
        String agentId = (String) resolved.get("agentId");
        var spec = new Spec(ws, command == null ? "home-shell" : command);
        spec.rows = rows;
        spec.cols = cols;
        spec.target = (Map<String, Object>) resolved.get("wireTarget");
        String[] terminalIdHolder = new String[1];
        long id = pty.spawnRemote(spec, rel, new RemoteIo() {
            @Override
            public void input(byte[] data) {
                homed.input(terminalIdHolder[0], data);
            }

            @Override
            public void resize(int r, int c) {
                homed.resize(terminalIdHolder[0], r, c);
            }

            @Override
            public void kill() {
                homed.kill(terminalIdHolder[0]);
            }
        });
        String terminalId = PtyHost.idString(id);
        terminalIdHolder[0] = terminalId;
        streamOutput(ws, id, terminalId);
        homed.openTarget(ws, nodeId, agentId, terminalId, id, pty,
                rel, command, env, cols, rows);
        return Map.of("terminalId", terminalId);
    }

    /**
     * Spawn a daemon-owned terminal (the setup script's) whose output streams
     * as {@code terminal:*} events like a {@code terminal.create} one.
     */
    public long spawnStreamed(Spec spec) {
        long id = pty.spawn(spec);
        streamOutput(spec.scope, id, PtyHost.idString(id));
        return id;
    }

    /**
     * {@code wait_exit(TERMINAL)}: the exit, then up to 2 s for the output to
     * end.
     */
    public Exit waitExit(long id) {
        return pty.waitExit(id, PtyHost.OUTPUT_EOF_WAIT, false);
    }

    // ---- events ------------------------------------------------------------------------------

    private void emitData(String ws, String terminalId, Chunk chunk) {
        var data = new LinkedHashMap<String, Object>();
        data.put("terminalId", terminalId);
        data.put("chunk", Base64.getEncoder().encodeToString(chunk.bytes()));
        data.put("daemonBootId", pty.daemonBootId());
        data.put("startOffset", Long.toString(chunk.startOffset()));
        data.put("endOffset", Long.toString(chunk.endOffset()));
        events.publishTransient("terminal:data", ws, data);
    }

    private void emitProcess(String ws, String terminalId, Process process) {
        var data = new LinkedHashMap<String, Object>();
        data.put("terminalId", terminalId);
        data.put("foregroundProcess", process.foreground());
        data.put("lastProcess", process.last());
        events.publishTransient("terminal:process", ws, data);
    }

    private void emitExit(String ws, String terminalId, Exit exit) {
        var data = new LinkedHashMap<String, Object>();
        data.put("terminalId", terminalId);
        data.put("exitCode",
                exit != null && exit.observed()
                        ? (Object) (long) exit.code()
                        : null);
        data.put("signal", null);
        if (exit != null && exit.memoryLimit()) {
            data.put("exitReason", "memoryLimit");
        }
        events.publish("terminal:exit", ws, data);
    }

    /**
     * {@code spawn_output_stream}: the backlog, then every chunk as {@code
     * terminal:data}; foreground-program changes as {@code terminal:process}
     * (checked 250 ms after output, else every 5 s); {@code terminal:exit} at
     * the end.
     */
    private void streamOutput(String ws, long id, String terminalId) {
        long[] checkAt = {System.nanoTime() + PROCESS_IDLE_CHECK_MS * 1_000_000};
        boolean[] soon = {false};
        Consumer<Chunk> listener = chunk -> {
            emitData(ws, terminalId, chunk);
            synchronized (checkAt) {
                if (!soon[0]) {
                    soon[0] = true;
                    checkAt[0] = System.nanoTime() + PROCESS_SETTLE_MS * 1_000_000;
                }
            }
        };
        Chunk backlog;
        try {
            backlog = pty.attach(id, listener);
        } catch (PtyException e) {
            emitExit(ws, terminalId, null);
            return;
        }
        if (backlog.bytes().length > 0) {
            emitData(ws, terminalId, backlog);
        }
        Thread.ofVirtual()
                .name("terminal-" + terminalId)
                .start(() -> {
                    try {
                        while (true) {
                            Exit exit;
                            try {
                                exit = pty.tryExit(id);
                            } catch (PtyException e) {
                                break;
                            }
                            if (exit != null) {
                                break;
                            }
                            boolean due;
                            synchronized (checkAt) {
                                due = System.nanoTime() >= checkAt[0];
                            }
                            if (due) {
                                try {
                                    Process process = pty.refreshProcess(id);
                                    if (process != null) {
                                        emitProcess(ws, terminalId, process);
                                    }
                                } catch (PtyException e) {
                                    break;
                                }
                                synchronized (checkAt) {
                                    soon[0] = false;
                                    checkAt[0] = System.nanoTime() + PROCESS_IDLE_CHECK_MS * 1_000_000;
                                }
                            }
                            Thread.sleep(EXIT_POLL_MS);
                        }
                        Exit exit = pty.waitExit(id, PtyHost.OUTPUT_EOF_WAIT, false);
                        pty.detach(id, listener);
                        emitExit(ws, terminalId, exit);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
    }

    // ---- other methods -----------------------------------------------------------------------

    private Map<String, Object> write(Params p) {
        String terminalId = GitService.requireStr(p, "terminalId");
        String data = GitService.requireStr(p, "data");
        refuseIfRetired(terminalId);
        long id = resolve(terminalId);
        byte[] bytes;
        try {
            bytes = AssetService.decodeStandard(data);
        } catch (IllegalArgumentException e) {
            throw RpcException.invalidParams("invalid params: invalid base64 data: " + e.getMessage());
        }
        try {
            pty.write(id, bytes);
        } catch (PtyException e) {
            throw ptyError(e);
        }
        return Map.of("ok", true);
    }

    private Map<String, Object> resize(Params p) {
        String terminalId = GitService.requireStr(p, "terminalId");
        int cols = optDim(p, "cols", 80);
        int rows = optDim(p, "rows", 24);
        refuseIfRetired(terminalId);
        long id = resolve(terminalId);
        try {
            pty.resize(id, rows, cols);
        } catch (PtyException e) {
            throw ptyError(e);
        }
        return Map.of("ok", true);
    }

    private Map<String, Object> kill(Params p) {
        String terminalId = GitService.requireStr(p, "terminalId");
        refuseIfRetired(terminalId);
        pty.kill(resolve(terminalId));
        return Map.of("ok", true);
    }

    private Map<String, Object> getBuffer(Params p) {
        String terminalId = GitService.requireStr(p, "terminalId");
        Long maxBytes = CatalogPage.optInt(p.raw(), "maxBytes");
        long id = resolve(terminalId);
        int max = maxBytes == null || maxBytes < 0
                ? BUFFER_MAX_BYTES
                : (int) Math.min(maxBytes, BUFFER_MAX_BYTES);
        Chunk snap;
        try {
            snap = pty.positionedScrollback(id, max);
        } catch (PtyException e) {
            throw ptyError(e);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("terminalId", terminalId);
        m.put("data", Base64.getEncoder().encodeToString(snap.bytes()));
        m.put("daemonBootId", pty.daemonBootId());
        m.put("startOffset", Long.toString(snap.startOffset()));
        m.put("endOffset", Long.toString(snap.endOffset()));
        return m;
    }

    private Map<String, Object> list(Params p) {
        String ws = GitService.requireWorkspace(p);
        var ids = new ArrayList<>(pty.listScope(ws));
        var rows = new ArrayList<Entry<String, Map<String, Object>>>();
        for (long id : ids) {
            Info info = pty.info(id);
            var m = new LinkedHashMap<String, Object>();
            String idStr = PtyHost.idString(id);
            m.put("id", idStr);
            m.put("name",
                    info != null && info.name() != null
                            ? info.name()
                            : "Terminal");
            m.put("cwd",
                    info != null && info.cwd() != null
                            ? info.cwd()
                            : "");
            m.put("isExecutingCommand", info != null && info.alive());
            m.put("foregroundProcess", info == null ? null : info.process().foreground());
            m.put("lastProcess", info == null ? null : info.process().last());
            if (info != null && info.target() != null) {
                m.put("target", info.target());
            }
            rows.add(new SimpleEntry<>(idStr, m));
        }
        rows.sort((a, b) -> GitService.byteCompare(a.getKey(), b.getKey()));
        var out = new LinkedHashMap<String, Object>();
        out.put("terminals",
                rows.stream()
                    .map(Entry::getValue)
                    .toList());
        out.put("daemonBootId", pty.daemonBootId());
        return out;
    }

    private Object readOutput(Params p) {
        String ws = GitService.requireWorkspace(p);
        String terminalId = GitService.requireStr(p, "terminalId");
        Long maxLines = CatalogPage.optInt(p.raw(), "maxLines");
        boolean paginate = Boolean.TRUE.equals(p.raw().get("paginate"));
        String pageToken = optStr(p, "nextToken");
        Long id = PtyHost.parseId(terminalId);
        Info info = id == null ? null : pty.info(id);
        if (info == null) {
            throw RpcException.internal("Terminal not found: " + terminalId);
        }
        if (!info.scope().equals(ws)) {
            throw RpcException.internal("Terminal does not belong to this workspace");
        }
        LineSnapshot snapshot;
        try {
            snapshot = pty.scrollbackLines(id, Integer.MAX_VALUE, null);
        } catch (PtyException e) {
            throw ptyError(e);
        }
        return renderOutput(
                snapshot,
                terminalId,
                info.cwd() == null ? "" : info.cwd(),
                maxLines,
                paginate,
                pageToken);
    }

    /**
     * {@code render_output}: the newest lines, ANSI-stripped, with a header; or
     * a page of lines.
     */
    static Object renderOutput(LineSnapshot snapshot, String terminalId, String cwd,
            Long maxLines, boolean paginate, String pageToken) {
        String clean = TerminalText.stripAnsi(Utf8.lossy(snapshot.bytes()));
        if (paginate || pageToken != null) {
            return TerminalText.paginateTextLines(clean, maxLines, pageToken);
        }
        if (!snapshot.retainedHasNonWhitespace()) {
            return "Terminal has no output yet.";
        }
        String[] lines = clean.split("\n", -1);
        int max = (int) Math.clamp(maxLines == null ? 200 : maxLines, 1, 10_000);
        var out = new ArrayList<>(List.of(lines).subList(Math.max(0, lines.length - max), lines.length));
        while (!out.isEmpty() && SetContentRules.trimUnicode(out.getLast()).isEmpty()) {
            out.removeLast();
        }
        Tail tail = TerminalText.tailWithinJsonBytes(String.join("\n", out), TerminalText.OUTPUT_TAIL_MAX_JSON_BYTES);
        String header;
        if (tail.cut()) {
            header = "Terminal "
                     + terminalId
                     + " (cwd: "
                     + cwd
                     + ") [showing last "
                     + tail.text().split("\n", -1).length
                     + " of "
                     + lines.length
                     + " lines; older output omitted to fit the reply size limit]";
        } else if (lines.length > max) {
            header = "Terminal "
                     + terminalId
                     + " (cwd: "
                     + cwd
                     + ") [showing last "
                     + max
                     + " of "
                     + lines.length
                     + " lines]";
        } else {
            header = "Terminal " + terminalId + " (cwd: " + cwd + ")";
        }
        return header
                + "\n"
                + "─".repeat(40)
                + "\n"
                + tail.text();
    }

    /** Kill every terminal of a workspace (retire / delete). */
    public void killWorkspace(String workspaceId) {
        for (long id : pty.listScope(workspaceId)) {
            pty.kill(id);
        }
    }
}
