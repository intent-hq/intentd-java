package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Stream;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.service.AcpConnection.Failure;
import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.InstalledCli.Context;
import dev.intentapp.intentd.service.InstalledCli.Context.Observed;
import dev.intentapp.intentd.service.InstalledCli.DiscoveryError;
import dev.intentapp.intentd.service.InstalledCli.Identity;
import dev.intentapp.intentd.service.Workloads.Kind;

/**
 * intentd's ephemeral ACP adapter launch ({@code acp_adapter}) and one-shot
 * model probe ({@code provider_models::probe}): spawn an adapter under the
 * daemon-wide adapter bound, {@code initialize}, then {@code session/new} (or
 * one extension method), extract the model rows from the result or a
 * model-update notification, and reap the process tree.
 */
final class AdapterProbe {
    private AdapterProbe() {}

    static final Duration OVERALL_TIMEOUT = Duration.ofSeconds(15);
    static final Duration INITIALIZE_TIMEOUT = Duration.ofSeconds(4);
    static final Duration NPX_INITIALIZE_TIMEOUT = Duration.ofSeconds(45);
    static final Duration NPX_OVERALL_TIMEOUT = Duration.ofSeconds(70);
    static final Duration SESSION_NEW_TIMEOUT = Duration.ofSeconds(10);
    static final Duration NPX_SESSION_NEW_TIMEOUT = Duration.ofSeconds(20);
    static final Duration NOTIFICATION_GRACE = Duration.ofSeconds(2);
    static final long EXIT_OBSERVE_GRACE_MS = 500;
    static final int STDERR_EXCERPT_MAX_CHARS = 4_096;
    static final int DEFAULT_MAX_CONCURRENT_ADAPTERS = 6;

    static final String NPX_NO_WORKSPACES_ARG = "--workspaces=false";
    static final String NPX_LAUNCH_DIR_PREFIX = "intentd-npx-";
    static final String NPX_LAUNCH_SENTINEL_MANIFEST = "{\n  \"name\": \"intentd-npx-launch\",\n  \"private\": true\n}\n";
    static final String NPX_ENV_PRELOAD_FILE = "intentd-npx-env.cjs";
    static final String NPX_ENV_PRELOAD_ENV = "INTENTD_NPX_ENV_PRELOAD";

    // ---- adapter bound -------------------------------------------------------------------------

    private static volatile Semaphore slots;
    private static volatile int slotLimit;

    /**
     * {@code init_adapter_slots}: install the bound once (later calls are
     * ignored).
     */
    static synchronized boolean initSlots(int limit) {
        if (slots != null) {
            return false;
        }
        slotLimit = Math.max(1, limit);
        slots = new Semaphore(slotLimit, true);
        return true;
    }

    private static Semaphore slots() {
        if (slots == null) {
            initSlots(DEFAULT_MAX_CONCURRENT_ADAPTERS);
        }
        return slots;
    }

    /** Chains alive now (permits handed out). */
    static int liveAdapters() {
        Semaphore s = slots;
        return s == null ? 0 : Math.max(0, slotLimit - s.availablePermits());
    }

    // ---- npx argv ------------------------------------------------------------------------------

    /** {@code npx_run_args}. */
    static List<String> npxRunArgs(String pkg) {
        return List.of(NPX_NO_WORKSPACES_ARG, "--ignore-scripts=false", "--include=optional",
                "--allow-scripts=" + pkg, "-y", pkg);
    }

    /** {@code is_npm_workspace_selector_env}. */
    static boolean isNpmWorkspaceSelectorEnv(String key) {
        String prefix = "npm_config_";
        if (key.length() < prefix.length() || !ModelNames.asciiEqIgnoreCase(key.substring(0, prefix.length()), prefix)) {
            return false;
        }
        String n = ModelNames.asciiLower(key.substring(prefix.length())
                .replace('_', '-'));
        return n.equals("workspace") || n.equals("workspaces") || n.equals("include-workspace-root");
    }

    // ---- launch description --------------------------------------------------------------------

    /** {@code AcpAdapterCommand}: how to launch an ephemeral adapter. */
    static final class Command {
        final Path program;
        final List<String> args;
        final List<String[]> envs = new ArrayList<>();
        final List<String> removed = new ArrayList<>();
        Path cwd;
        final boolean viaNpx;
        boolean coldStart;

        /** A profile overlay applied above the inherited environment. */
        Map<String, String> overlay;

        /** Request {@code _meta} for {@code session/new}. */
        Object sessionMeta;

        /** An installed-CLI launch (Codex / Claude Code through the pinned adapter). */
        Cli installedCli;

        /** The installed context prepared for this launch. */
        Prepared prepared;

        private Command(Path program, List<String> args, boolean viaNpx) {
            this.program = program;
            this.args = new ArrayList<>(args);
            this.viaNpx = viaNpx;
        }

        static Command npx(Path npx, String pkg) {
            var c = new Command(npx, npxRunArgs(pkg), true);
            for (var cli : Cli.values()) {
                if (pkg.equals(ModelCatalog.npxPackage(cli.providerId))) {
                    c.installedCli = cli;
                }
            }
            return c;
        }

        Command args(List<String> extra) {
            args.addAll(extra);
            return this;
        }

        static Command binary(Path bin, List<String> args) {
            return new Command(bin, args, false);
        }

        Command coldStart() {
            this.coldStart = true;
            return this;
        }

        Command env(String key, String value) {
            envs.add(new String[] {key, value});
            return this;
        }

        Command envRemove(String key) {
            removed.add(key);
            return this;
        }

        Command cwd(Path dir) {
            this.cwd = dir;
            return this;
        }

        Path workingDir() {
            return cwd != null ? cwd : Path.of(System.getProperty("java.io.tmpdir"));
        }

        private boolean extended() {
            return viaNpx || coldStart;
        }

        Duration initializeTimeout() {
            return extended() ? NPX_INITIALIZE_TIMEOUT : INITIALIZE_TIMEOUT;
        }

        Duration sessionNewTimeout() {
            return extended() ? NPX_SESSION_NEW_TIMEOUT : SESSION_NEW_TIMEOUT;
        }

        Duration setupTimeout() {
            return extended() ? NPX_OVERALL_TIMEOUT : OVERALL_TIMEOUT;
        }

        /** The child's environment, applied onto the inherited one. */
        void apply(Map<String, String> env, Path processCwd) {
            env.put("PATH", ProviderDiscovery.spawnPath(program));
            if (overlay != null) {
                env.putAll(overlay);
            }
            for (String[] kv : envs) {
                env.put(kv[0], kv[1]);
            }
            for (String key : removed) {
                env.remove(key);
            }
            if (viaNpx) {
                var keys = new TreeSet<String>();
                for (String k : env.keySet()) {
                    if (isNpmWorkspaceSelectorEnv(k)) {
                        keys.add(k);
                    }
                }
                keys.forEach(env::remove);
            }
        }
    }

    // ---- installed CLI ---------------------------------------------------------------------------

    /**
     * {@code PreparedInstalled}: the selected context, its observed identity,
     * and the exact environment and folder the adapter runs with.
     */
    record Prepared(Context context, Identity identity, Map<String, String> env,
                    Path cwd, Path npxDir, Path codexHome) {
        void release() {
            if (npxDir != null) {
                deleteTree(npxDir);
            }
            if (codexHome != null) {
                deleteTree(codexHome);
            }
        }
    }

    /**
     * {@code CatalogUnavailable}: why an installed catalog command could not be
     * prepared.
     */
    static final class Unavailable extends Exception {
        final String kind;

        Unavailable(String reason, String kind) {
            super(reason, null, false, false);
            this.kind = kind;
        }
    }

    /**
     * {@code prepare_installed_catalog}: discover the installed (or already
     * bundled) CLI, fingerprint its context, isolate Codex's home, and
     * select the launch (a confirmed-old CLI switches to the bundled copy).
     */
    static Command prepareInstalledCatalog(Command cmd) throws Unavailable {
        if (cmd.installedCli == null) {
            throw new Unavailable("catalog requires an installed CLI", null);
        }
        Context ctx;
        try {
            ctx = Context.discoverOrBundled(cmd.installedCli, false).withCatalogFingerprint();
        } catch (DiscoveryError e) {
            throw new Unavailable(e.getMessage(), e.cliMissing ? ModelCatalog.CLI_MISSING : null);
        } catch (IOException e) {
            throw new Unavailable(e.getMessage(), null);
        }
        Path npxDir = null;
        Path codexHome = null;
        try {
            if (cmd.viaNpx) {
                npxDir = createNpxLaunchDir();
            }
            if (cmd.installedCli == Cli.CODEX) {
                codexHome = ModelCatalog.isolatedCodexHome(ctx.codexHome());
            }
        } catch (IOException e) {
            if (npxDir != null) {
                deleteTree(npxDir);
            }
            throw new Unavailable("installed CLI isolation failed: " + FileService.ioText(e), null);
        }
        Path cwd = npxDir != null ? npxDir : cmd.workingDir();
        var overrides = new LinkedHashMap<String, String>();
        overrides.put("PATH", ProviderDiscovery.spawnPath(cmd.program));
        for (String[] kv : cmd.envs) {
            overrides.put(kv[0], kv[1]);
        }
        if (codexHome != null) {
            overrides.put("CODEX_HOME", codexHome.toString());
        }
        var env = new TreeMap<String, String>();
        ctx.apply(env, overrides);
        for (String key : cmd.removed) {
            env.remove(key);
        }
        if (cmd.viaNpx) {
            env.keySet().removeIf(AdapterProbe::isNpmWorkspaceSelectorEnv);
        }
        Observed observed;
        try {
            observed = ctx.selectLaunch(env, cwd);
        } catch (IOException e) {
            if (npxDir != null) {
                deleteTree(npxDir);
            }
            if (codexHome != null) {
                deleteTree(codexHome);
            }
            throw new Unavailable(e.getMessage(), null);
        }
        ctx.applySelection(env);
        cmd.prepared = new Prepared(ctx, observed.identity(), env, cwd, npxDir,
                codexHome);
        return cmd;
    }

    /** {@code installed_key}. */
    static String installedKey(Command cmd) {
        return cmd.prepared == null ? null : cmd.prepared.context().key(cmd.prepared.identity());
    }

    /** {@code installed_still_current}. */
    static boolean installedStillCurrent(Command cmd) {
        Prepared p = cmd.prepared;
        return p == null || p.context().stillCurrent(p.identity(), p.env(), p.cwd());
    }

    // ---- failures ------------------------------------------------------------------------------

    /** {@code ProbeError}, with its display text as the message. */
    static final class ProbeError extends Exception {
        final String kind;
        final Long code;
        final String rpcMessage;

        ProbeError(String kind, String message, Long code,
                   String rpcMessage) {
            super(message, null, false, false);
            this.kind = kind;
            this.code = code;
            this.rpcMessage = rpcMessage;
        }

        static ProbeError queueTimeout(long waitedMs, int limit) {
            return new ProbeError("queue-timeout", "timed out after " + waitedMs + "ms waiting for a free adapter slot (limit " + limit + ")",
                    null, null);
        }

        static ProbeError spawn(String e) {
            return new ProbeError("spawn", "failed to spawn adapter: " + e, null, null);
        }

        static ProbeError transport(String e) {
            return new ProbeError("transport", "probe transport failed: " + e, null, null);
        }

        static ProbeError rpc(Failure f) {
            return new ProbeError("rpc", "adapter returned an error: " + f.getMessage(), f.rpcCode, f.rpcMessage);
        }

        static ProbeError timeout() {
            return new ProbeError("timeout", "model probe timed out", null, null);
        }

        static ProbeError empty() {
            return new ProbeError("empty", "no models reported", null, null);
        }

        static ProbeError exited(String detail) {
            return new ProbeError("exited", "adapter exited before reporting models: " + detail, null, null);
        }

        boolean timedOut() {
            return kind.equals("timeout") || kind.equals("queue-timeout");
        }

        boolean authRequired() {
            return kind.equals("rpc") && code != null && ProviderModelParse.isAuthRequiredError(code, rpcMessage);
        }
    }

    private static ProbeError mapAcp(Failure f) {
        if (f.kind.equals("rpc")) {
            if (f.rpcCode != null && f.rpcCode == 0 && "agent stdout closed".equals(f.rpcMessage)) {
                return ProbeError.transport(f.rpcMessage);
            }
            return ProbeError.rpc(f);
        }
        return ProbeError.transport(f.getMessage());
    }

    // ---- spawn + reap --------------------------------------------------------------------------

    /** A spawned adapter and the resources held until its tree is reaped. */
    static final class Spawned {
        Process process;
        AcpConnection conn;
        final LinkedBlockingQueue<Map<String, Object>> notifications = new LinkedBlockingQueue<>();
        Path npxDir;
        boolean ownsNpxDir = true;
        boolean released;

        /**
         * Kill the process tree, then remove the launch dir and release the
         * slot.
         */
        void reap() {
            if (released) {
                return;
            }
            released = true;
            try {
                McpService.reapProcess(process);
            } finally {
                if (npxDir != null && ownsNpxDir) {
                    deleteTree(npxDir);
                }
                slots().release();
            }
        }
    }

    static Path createNpxLaunchDir() throws IOException {
        Path dir = Path.of(System.getProperty("java.io.tmpdir")).resolve(NPX_LAUNCH_DIR_PREFIX + UUID.randomUUID());
        try {
            Files.createDirectories(dir, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException e) {
            Files.createDirectories(dir);
        }
        Files.writeString(dir.resolve("package.json"), NPX_LAUNCH_SENTINEL_MANIFEST);
        try (var in = AdapterProbe.class.getResourceAsStream("/dev/intentapp/intentd/acp/intentd-npx-env.cjs")) {
            if (in == null) {
                throw new IOException("missing npx env preload resource");
            }
            Files.write(dir.resolve(NPX_ENV_PRELOAD_FILE), in.readAllBytes());
        }
        return dir;
    }

    static void deleteTree(Path dir) {
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // best effort
                }
            });
        } catch (IOException ignored) {
            // already gone
        }
    }

    /**
     * {@code spawn_adapter}: claim a slot (waiting at most {@code queueWait}),
     * then start the child with piped stdio in its own session.
     */
    static Spawned spawn(Command cmd, Duration queueWait) throws ProbeError {
        long started = System.nanoTime();
        Semaphore s = slots();
        boolean got;
        try {
            got = s.tryAcquire() || s.tryAcquire(queueWait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            got = false;
        }
        if (!got) {
            throw ProbeError.queueTimeout((System.nanoTime() - started) / 1_000_000, slotLimit);
        }
        var sp = new Spawned();
        try {
            Path processCwd = cmd.workingDir();
            Prepared prep = cmd.prepared;
            if (prep != null) {
                // Validate the original runtime again at the launch boundary.
                try {
                    var now = prep.context().observe(prep.env(), prep.cwd());
                    if (!now.identity().equals(prep.identity())) {
                        throw ProbeError.spawn(ModelCatalog.INSTALLED_SOURCE_CHANGED);
                    }
                } catch (IOException e) {
                    throw ProbeError.spawn(e.getMessage());
                }
                sp.npxDir = prep.npxDir();
                sp.ownsNpxDir = false;
                processCwd = prep.cwd();
            } else if (cmd.viaNpx) {
                try {
                    sp.npxDir = createNpxLaunchDir();
                } catch (IOException e) {
                    throw ProbeError.spawn(cmd.program + ": npx launch dir: " + FileService.ioText(e));
                }
                processCwd = sp.npxDir;
            }
            var argv = new ArrayList<String>();
            if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
                argv.add("/usr/bin/setsid");
            } else if (Files.isExecutable(Path.of("/bin/setsid"))) {
                argv.add("/bin/setsid");
            }
            argv.add(cmd.program.toString());
            argv.addAll(cmd.args);
            var pb = new ProcessBuilder(Workloads.wrap(Kind.ADAPTER, argv)).directory(processCwd.toFile());
            if (prep != null) {
                pb.environment().clear();
                pb.environment().putAll(prep.env());
            } else {
                cmd.apply(pb.environment(), processCwd);
            }
            if (sp.npxDir != null) {
                String preload = sp.npxDir.resolve(NPX_ENV_PRELOAD_FILE)
                                   .toString()
                                   .replace("\\", "\\\\")
                                   .replace("\"", "\\\"");
                String entry = "--require \"" + preload + "\"";
                String current = pb.environment().getOrDefault("NODE_OPTIONS", "");
                pb.environment().put("NODE_OPTIONS", current.isEmpty() ? entry : current + " " + entry);
                pb.environment().put(NPX_ENV_PRELOAD_ENV, entry);
            }
            if (!Files.exists(cmd.program)) {
                throw ProbeError.spawn(cmd.program + ": No such file or directory (os error 2)");
            }
            try {
                sp.process = pb.start();
            } catch (IOException e) {
                throw ProbeError.spawn(cmd.program + ": " + FileService.ioText(e));
            }
            sp.conn = new AcpConnection(sp.process.getOutputStream(), sp.process.getInputStream(), sp.process.getErrorStream(),
                    List.of());
            sp.conn.onNotification(sp.notifications::add);
            sp.conn.onRequest(r -> {
                try {
                    sp.conn.respondError(r.id(), -32601, "Method not found", null);
                } catch (Failure ignored) {
                    // adapter gone
                }
            });
            return sp;
        } catch (ProbeError e) {
            if (sp.process == null) {
                if (sp.npxDir != null && sp.ownsNpxDir) {
                    deleteTree(sp.npxDir);
                }
                s.release();
                sp.released = true;
            } else {
                sp.reap();
            }
            throw e;
        }
    }

    /** {@code initialize_params}. */
    static Map<String, Object> initializeParams() {
        var info = new LinkedHashMap<String, Object>();
        info.put("name", "Intent");
        info.put("version", Version.DAEMON);
        var fs = new LinkedHashMap<String, Object>();
        fs.put("readTextFile", false);
        fs.put("writeTextFile", false);
        var caps = new LinkedHashMap<String, Object>();
        caps.put("fs", fs);
        var p = new LinkedHashMap<String, Object>();
        p.put("protocolVersion", 1L);
        p.put("clientInfo", info);
        p.put("clientCapabilities", caps);
        return p;
    }

    /** Rust's {@code ExitStatus} display. */
    static String exitStatusText(int code) {
        if (code > 128 && code < 128 + 65) {
            int sig = code - 128;
            String name = switch (sig) {
                case 1 -> "SIGHUP";
                case 2 -> "SIGINT";
                case 3 -> "SIGQUIT";
                case 6 -> "SIGABRT";
                case 9 -> "SIGKILL";
                case 11 -> "SIGSEGV";
                case 13 -> "SIGPIPE";
                case 15 -> "SIGTERM";
                default -> null;
            };
            return "signal: "
                    + sig
                    + (name == null ? "" : " (" + name + ")");
        }
        return "exit status: " + code;
    }

    /** {@code stderr_excerpt}. */
    static String stderrExcerpt(List<String> stderr) {
        String truncated = "\n[stderr truncated]\n";
        var parts = new ArrayList<String>();
        for (String line : stderr) {
            String t = SkillService.rustTrim(line);
            if (!t.isEmpty()) {
                parts.add(t);
            }
        }
        String joined = String.join("\n", parts);
        if (joined.isEmpty()) {
            return null;
        }
        int count = joined.codePointCount(0, joined.length());
        if (count <= STDERR_EXCERPT_MAX_CHARS) {
            return joined;
        }
        int available = STDERR_EXCERPT_MAX_CHARS - truncated.length();
        int head = available / 2;
        int tail = available - head;
        int headEnd = joined.offsetByCodePoints(0, head);
        int tailStart = joined.offsetByCodePoints(0, count - tail);
        return joined.substring(0, headEnd) + truncated + joined.substring(tailStart);
    }

    /** {@code exited_detail}. */
    static String exitedDetail(Integer status, List<String> stderr) {
        if (status == null || status == 0) {
            return null;
        }
        String excerpt = stderrExcerpt(stderr);
        return exitStatusText(status)
                + (excerpt == null ? "" : "; stderr: " + excerpt);
    }

    private static Integer observeExit(Spawned sp) {
        Integer status = null;
        try {
            if (sp.process.waitFor(EXIT_OBSERVE_GRACE_MS, TimeUnit.MILLISECONDS)) {
                status = sp.process.exitValue();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (status != null && status != 0) {
            long deadline = System.currentTimeMillis() + EXIT_OBSERVE_GRACE_MS;
            while (sp.conn.recentStderr().isEmpty() && System.currentTimeMillis() < deadline) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        return status;
    }

    // ---- probe ---------------------------------------------------------------------------------

    /** What the probe asks after {@code initialize}. */
    enum Stage {
        SESSION_NEW,
        SESSION_ONLY,
        METHOD
    }

    static boolean isModelUpdateMethod(String method) {
        return method.equals("sessionUpdate") || method.equals("session/update") || method.equals("session/updateModels");
    }

    /** {@code run_acp_probe}: session/new, accepting model notifications. */
    static List<Map<String, Object>> runAcpProbe(Command cmd,
            Function<Object, List<Map<String, Object>>> extract)
            throws ProbeError {
        return run(cmd, extract, Stage.SESSION_NEW, null);
    }

    /** {@code run_acp_session_probe}: only the session/new result counts. */
    static List<Map<String, Object>> runSessionProbe(Command cmd,
            Function<Object, List<Map<String, Object>>> extract)
            throws ProbeError {
        return run(cmd, extract, Stage.SESSION_ONLY, null);
    }

    /** {@code run_acp_method_probe}: initialize, then one extension method. */
    static List<Map<String, Object>> runMethodProbe(Command cmd, String method,
            Function<Object, List<Map<String, Object>>> extract)
            throws ProbeError {
        return run(cmd, extract, Stage.METHOD, method);
    }

    private static List<Map<String, Object>> run(Command cmd,
            Function<Object, List<Map<String, Object>>> extract, Stage stage, String method)
            throws ProbeError {
        Spawned sp = spawn(cmd, cmd.setupTimeout());
        try {
            long deadline = System.nanoTime() + cmd.setupTimeout().toNanos();
            try {
                return drive(sp, cmd, extract, stage, method, deadline);
            } catch (ProbeError e) {
                throw attributeEarlyExit(e, sp);
            }
        } finally {
            sp.reap();
        }
    }

    private static ProbeError attributeEarlyExit(ProbeError err, Spawned sp) {
        if (err.kind.equals("spawn") || err.kind.equals("rpc") || err.kind.equals("queue-timeout")) {
            return err;
        }
        String detail = exitedDetail(observeExit(sp), sp.conn.recentStderr());
        return detail == null ? err : ProbeError.exited(detail);
    }

    private static Duration remaining(long deadline, Duration stage) throws ProbeError {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
            throw ProbeError.timeout();
        }
        return Duration.ofNanos(Math.min(left, stage.toNanos()));
    }

    /** A request bounded by both its stage budget and the overall setup cap. */
    private static Object request(Spawned sp, String m, Object params,
            Duration stage, long deadline)
            throws ProbeError {
        long left = deadline - System.nanoTime();
        Duration t = remaining(deadline, stage);
        try {
            return sp.conn.request(m, params, t);
        } catch (Failure f) {
            if (f.kind.equals("timeout") && t.toNanos() >= left) {
                throw ProbeError.timeout();
            }
            throw mapAcp(f);
        }
    }

    private static List<Map<String, Object>> drive(
            Spawned sp,
            Command cmd,
            Function<Object, List<Map<String, Object>>> extract,
            Stage stage,
            String method,
            long deadline)
            throws ProbeError {
        request(sp, "initialize", initializeParams(), cmd.initializeTimeout(),
                deadline);
        if (stage == Stage.METHOD) {
            Object result = request(sp, method, new LinkedHashMap<String, Object>(), cmd.sessionNewTimeout(),
                    deadline);
            var models = extract.apply(result);
            if (models.isEmpty()) {
                throw ProbeError.empty();
            }
            return models;
        }
        boolean acceptNotes = stage == Stage.SESSION_NEW;
        var params = new LinkedHashMap<String, Object>();
        params.put("cwd", cmd.workingDir().toString());
        params.put("mcpServers", new ArrayList<>());
        if (cmd.sessionMeta != null) {
            params.put("_meta", cmd.sessionMeta);
        }
        Duration t = remaining(deadline, cmd.sessionNewTimeout());
        var future = CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return (Object) sp.conn.request("session/new", params, t);
                    } catch (Failure f) {
                        throw new CompletionException(f);
                    }
                },
                Thread::startVirtualThread);
        while (!future.isDone()) {
            if (System.nanoTime() >= deadline) {
                throw ProbeError.timeout();
            }
            Map<String, Object> note;
            try {
                note = sp.notifications.poll(20, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw ProbeError.timeout();
            }
            if (note != null
                    && acceptNotes
                    && note.get("method") instanceof String m
                    && isModelUpdateMethod(m)) {
                var models = extract.apply(note.get("params"));
                if (!models.isEmpty()) {
                    return models;
                }
            }
        }
        Object result;
        try {
            result = future.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof Failure f) {
                if (f.kind.equals("timeout") && System.nanoTime() >= deadline - 1_000_000) {
                    throw ProbeError.timeout();
                }
                throw mapAcp(f);
            }
            throw ProbeError.transport(String.valueOf(e.getCause()));
        }
        var models = extract.apply(result);
        if (!models.isEmpty()) {
            return models;
        }
        if (!acceptNotes) {
            throw ProbeError.empty();
        }
        long grace = System.nanoTime() + NOTIFICATION_GRACE.toNanos();
        while (true) {
            long left = Math.min(grace, deadline) - System.nanoTime();
            if (left <= 0) {
                break;
            }
            Map<String, Object> note;
            try {
                note = sp.notifications.poll(left, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (note == null) {
                break;
            }
            if (note.get("method") instanceof String m && isModelUpdateMethod(m)) {
                var rows = extract.apply(note.get("params"));
                if (!rows.isEmpty()) {
                    return rows;
                }
            }
        }
        if (System.nanoTime() >= deadline) {
            throw ProbeError.timeout();
        }
        throw ProbeError.empty();
    }

    /** {@code stderr_tail}: the last ~200 chars of trimmed stderr. */
    static String stderrTail(String stderr) {
        String t = SkillService.rustTrim(stderr);
        int count = t.codePointCount(0, t.length());
        if (count <= 200) {
            return t;
        }
        return t.substring(t.offsetByCodePoints(0, count - 200));
    }

    /** Captured output of a one-shot CLI run. */
    record CliOutput(int status, String stdout, String stderr) {}

    /**
     * Run a CLI with stdin from /dev/null and a hard timeout (the tree is
     * killed on expiry); null on timeout.
     */
    static CliOutput runCli(List<String> argv, Map<String, String> env, Path cwd,
                            Duration timeout)
            throws IOException {
        return runCli(argv, env, cwd, timeout, false);
    }

    /** {@link #runCli}; {@code exact}: {@code env} is the whole environment. */
    static CliOutput runCli(List<String> argv, Map<String, String> env, Path cwd,
                            Duration timeout, boolean exact)
            throws IOException {
        var pb = new ProcessBuilder(argv).redirectInput(Redirect.from(new File("/dev/null")));
        if (exact) {
            pb.environment().clear();
        }
        if (env != null) {
            pb.environment().putAll(env);
        }
        if (cwd != null) {
            pb.directory(cwd.toFile());
        }
        Process p = pb.start();
        var out = CompletableFuture.supplyAsync(
                () -> {
                    try (var in = p.getInputStream()) {
                        return in.readAllBytes();
                    } catch (IOException e) {
                        return new byte[0];
                    }
                },
                Thread::startVirtualThread);
        var err = CompletableFuture.supplyAsync(
                () -> {
                    try (var in = p.getErrorStream()) {
                        return in.readAllBytes();
                    } catch (IOException e) {
                        return new byte[0];
                    }
                },
                Thread::startVirtualThread);
        try {
            if (!p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                McpService.reapProcess(p);
                return null;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            McpService.reapProcess(p);
            return null;
        }
        return new CliOutput(p.exitValue(), new String(out.join(), StandardCharsets.UTF_8), new String(err.join(), StandardCharsets.UTF_8));
    }

    static String lowerAscii(String s) {
        return s.toLowerCase(Locale.ROOT);
    }
}
