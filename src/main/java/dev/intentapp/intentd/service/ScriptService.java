package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.logging.Logger;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.PtyException;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.pty.Scrollback.Chunk;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ScriptOutputStore.SweepReport;
import dev.intentapp.intentd.service.ScriptOutputStore.Writer;
import dev.intentapp.intentd.service.SecretRequests.ScriptSecretRun;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.ScriptDef;

/**
 * Saved-script definitions ({@code script.create / list / get / archive /
 * restore / remove}, PROTOCOL §5.11), ported from intentd's {@code
 * script_ops.rs}: the store is the durable copy and an in-memory registry
 * holds each live definition with its runtime state; a workspace's
 * repo-config scripts are imported once, the first time it lists scripts.
 * Running scripts (start / stop / output / run) come in the next step.
 */
public final class ScriptService {
    static final int TEXT_FIELD_MAX_BYTES = 4 * 1024;
    static final int ENV_MAX_BYTES = 64 * 1024;
    static final int FULL_PAGE_MAX_BYTES = 480_000;
    static final int LIST_ENVELOPE_RESERVE = 1024;
    static final int SINGLE_READ_BUDGET_BYTES = 480_000;
    static final int MIN_PART_JSON_BYTES = 64 * 1024;

    /** {@code ScriptRuntimeState}: the wire runtime of one script. */
    static final class RuntimeState {
        String runId;
        volatile String status = "idle";
        Long pid;
        Long exitCode;
        String startedAt;
        String stoppedAt;
        long restartCount;
        String error;
        String detectedUrl;
        Boolean previouslyRunning;
        Map<String, Object> startedBy;
        String exitReason;

        RuntimeState copy() {
            var c = new RuntimeState();
            c.runId = runId;
            c.status = status;
            c.pid = pid;
            c.exitCode = exitCode;
            c.startedAt = startedAt;
            c.stoppedAt = stoppedAt;
            c.restartCount = restartCount;
            c.error = error;
            c.detectedUrl = detectedUrl;
            c.previouslyRunning = previouslyRunning;
            c.startedBy = startedBy;
            c.exitReason = exitReason;
            return c;
        }

        /** A default state that keeps the run id and its starter. */
        RuntimeState cleared() {
            var c = new RuntimeState();
            c.runId = runId;
            c.startedBy = startedBy;
            return c;
        }

        Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            putOpt(m, "runId", runId);
            m.put("status", status);
            putOpt(m, "pid", pid);
            putOpt(m, "exitCode", exitCode);
            putOpt(m, "startedAt", startedAt);
            putOpt(m, "stoppedAt", stoppedAt);
            m.put("restartCount", restartCount);
            putOpt(m, "error", error);
            putOpt(m, "detectedUrl", detectedUrl);
            putOpt(m, "previouslyRunning", previouslyRunning);
            putOpt(m, "startedBy", startedBy);
            putOpt(m, "exitReason", exitReason);
            return m;
        }

        private static void putOpt(Map<String, Object> m, String k, Object v) {
            if (v != null) {
                m.put(k, v);
            }
        }
    }

    private static final AtomicLong GENERATIONS = new AtomicLong();

    /**
     * A live definition, its runtime state and run bookkeeping ({@code
     * ManagedScript}).
     */
    static final class Managed {
        volatile ScriptDef def;
        volatile RuntimeState state = new RuntimeState();
        Long ptyId;
        boolean stoppedByUser;
        Thread supervisor;
        long generation = GENERATIONS.getAndIncrement();
        boolean lostAtDaemonStop;
        boolean runningAtShutdown;
        CountDownLatch runReserved;

        /** The durable run admission token. */
        volatile String runId;

        Long runGeneration;
        String cancellation;
        Map<String, Object> pendingResult;
        long cursorPty = -1;
        String cursorRun;
        long cursorBase;

        Managed(ScriptDef def) {
            this.def = def;
        }
    }

    private static final Logger LOG = Logger.getLogger(ScriptService.class.getName());

    private final Store store;
    private final EventBus events;

    /** Late wiring: script monitors observe output and settled runs. */
    volatile ScriptMonitors monitors;

    private final FileService files;
    private final PtyHost pty;
    private final ScriptOutputStore output;
    private volatile SettingsService settings;

    /** (workspaceId, scriptId) → live definition. */
    final Map<List<String>, Managed> scripts = new ConcurrentHashMap<>();

    private final Map<String, Object> workspaceLocks = new ConcurrentHashMap<>();

    public ScriptService(Store store, EventBus events, FileService files,
                         PtyHost pty, Path dataDir) {
        this.store = store;
        this.events = events;
        this.files = files;
        this.pty = pty;
        this.output = new ScriptOutputStore(dataDir);
        hydrate();
        WorkspaceService.scriptsRunning = this::seedScriptsRunning;
    }

    /** Late wiring: {@code ws.script.monitor}. */
    public void useMonitors(ScriptMonitors monitors) {
        this.monitors = monitors;
    }

    /** Late wiring: {@code scripts.outputMaxBytesPerRun}. */
    public void useSettings(SettingsService settings) {
        this.settings = settings;
    }

    public void register(Router router) {
        router.register("script.create", (p, c) -> create(p));
        router.register("script.list", (p, c) -> list(p));
        router.register("script.get", (p, c) -> get(p));
        router.register("script.archive", (p, c) -> archive(p, true));
        router.register("script.restore", (p, c) -> archive(p, false));
        router.register("script.remove", (p, c) -> remove(p));
        router.register("script.start",
                (p, c) -> machineRun("start", p) instanceof Object o ? o : start(p));
        router.register("script.stop",
                (p, c) -> machineRun("stop", p) instanceof Object o ? o : stop(p));
        router.register("script.restart",
                (p, c) -> machineRun("restart", p) instanceof Object o ? o : restart(p));
        router.register("script.status",
                (p, c) -> machineRun("status", p) instanceof Object o ? o : status(p));
        router.register("script.output",
                (p, c) -> machineRun("output", p) instanceof Object o ? o : outputMethod(p));
        router.register("script.run",
                (p, c) -> machineRun("run", p) instanceof Object o ? o : run(p));
    }

    private final List<List<String>> bootRestore = new ArrayList<>();
    private volatile boolean stoppedAll;

    /**
     * {@code hydrate}: settle runs a previous daemon left unfinished as
     * interrupted, then load every unarchived definition. A command that was
     * running hydrates as the terminal lost exit; a service that was running
     * as idle with {@code previouslyRunning}, and is queued to start again
     * (as is a saved autoStart service) by {@link #restoreAtBoot}.
     */
    @SuppressWarnings("unchecked")
    private void hydrate() {
        var recovered = new HashSet<String>();
        for (String[] r : store.tx(store::pendingScriptRuns)) {
            var result = lastRun(r[2], "interrupted", EXIT_CODE_UNOBSERVABLE, r[3], Ids.now(),
                    LOST_AT_DAEMON_STOP_ERROR, null, null);
            try {
                if (store.tx(db -> store.settleScriptRun(db, r[0], r[1], r[2], result, true))) {
                    recovered.add(r[0] + "\0" + r[1]);
                }
            } catch (RuntimeException e) {
                LOG.warning("script recovery persistence failed; leaving active: " + r[1] + ": " + e);
            }
        }
        List<ScriptDef> defs = store.tx(db -> {
            var out = new ArrayList<ScriptDef>();
            for (var w : store.listWorkspaces(db, true)) {
                out.addAll(store.listScripts(db, w.id(), false));
            }
            for (String k : recovered) {
                String[] parts = k.split("\0", 2);
                if (out.stream().noneMatch(d -> d.workspaceId().equals(parts[0]) && d.id().equals(parts[1]))) {
                    store.findScript(db, parts[0], parts[1], false).ifPresent(out::add);
                }
            }
            return out;
        });
        Set<String> wasRunning = new HashSet<>(store.tx(store::wasRunningScripts));
        for (String[] r : store.tx(store::pendingScriptRuns)) {
            wasRunning.add(r[0] + "\0" + r[1]);
        }
        for (ScriptDef d : defs) {
            String k = d.workspaceId() + "\0" + d.id();
            boolean marked = wasRunning.contains(k);
            boolean lost = marked && d.mode().equals("command");
            if (d.mode().equals("service")
                    && d.archivedAt() == null
                    && (marked || (Boolean.TRUE.equals(d.autoStart()) && d.purpose().equals("saved")))) {
                bootRestore.add(List.of(d.workspaceId(), d.id(),
                        marked ? "1" : "0"));
            }
            var m = new Managed(d);
            if (lost) {
                m.state.status = "exited";
                m.state.exitCode = EXIT_CODE_UNOBSERVABLE;
                m.state.error = LOST_AT_DAEMON_STOP_ERROR;
                m.lostAtDaemonStop = true;
            } else if (marked) {
                m.state.previouslyRunning = true;
            }
            store.tx(db -> store.latestScriptRun(db, d.workspaceId(), d.id())).ifPresent(l -> {
                m.state.runId = l.token();
                m.state.startedBy = l.result() == null ? null : (Map<String, Object>) l.result().get("startedBy");
            });
            scripts.put(List.of(d.workspaceId(), d.id()),
                    m);
            if (recovered.contains(k)) {
                emitChanged(d.workspaceId(), d.id(), "updated");
            }
        }
    }

    /**
     * Boot start of the services hydration queued: nothing in an archived
     * workspace; one failure does not stop the others.
     */
    public void restoreAtBoot() {
        for (var r : bootRestore) {
            String ws = r.get(0);
            boolean archived = store.tx(db -> store.findWorkspace(db, ws))
                                    .map(w -> w.archived())
                                    .orElse(true);
            if (archived) {
                continue;
            }
            try {
                startAs(ws, r.get(1), StartKind.RESTORE);
            } catch (RuntimeException e) {
                LOG.warning("boot start of service failed: "
                        + ws
                        + "/"
                        + r.get(1)
                        + ": "
                        + e);
            }
        }
        bootRestore.clear();
    }

    /**
     * {@code start_auto_start}: start the saved, unarchived autoStart scripts
     * of a workspace that became active.
     */
    public int startAutoStart(String ws) {
        if (!acceptsAutoStart(ws)) {
            return 0;
        }
        bootstrap(ws);
        int started = 0;
        for (var e : scripts.entrySet()) {
            ScriptDef d = e.getValue().def;
            if (!e.getKey()
                  .getFirst()
                  .equals(ws)
                    || !Boolean.TRUE.equals(d.autoStart())
                    || d.archivedAt() != null
                    || !d.purpose().equals("saved")) {
                continue;
            }
            try {
                if (startAs(ws, d.id(), StartKind.AUTO_START) != null) {
                    started++;
                }
            } catch (RuntimeException ex) {
                LOG.warning("autoStart script did not start: "
                        + ws
                        + "/"
                        + d.id()
                        + ": "
                        + ex);
            }
        }
        return started;
    }

    /**
     * {@code close_workspace}: refuse launches from now on and stop every
     * live script (workspace deletion or retirement).
     */
    public void closeWorkspace(String ws) {
        closing.add(ws);
        stopLive(ws, "cancelled by workspace deletion");
    }

    /** {@code stop_for_archive}: stop every live script of an archived workspace. */
    public void stopForArchive(String ws) {
        stopLive(ws, "cancelled by workspace archive");
    }

    private void stopLive(String ws, String reason) {
        for (var e : List.copyOf(scripts.entrySet())) {
            if (!e.getKey()
                  .getFirst()
                  .equals(ws)
                    || !live(e.getValue())) {
                continue;
            }
            String id = e.getKey().get(1);
            ReentrantLock lock = definitionLock(id);
            lock.lock();
            try {
                stopInner(ws, id, true, reason);
            } catch (RuntimeException ex) {
                LOG.warning("script stop failed: " + ws + "/" + id + ": " + ex);
            } finally {
                lock.unlock();
            }
        }
    }

    /**
     * {@code stop_all} at daemon shutdown: running scripts keep their
     * was-running marker so the next boot reads them as lost or restores them.
     */
    public synchronized void stopAll() {
        if (stoppedAll) {
            return;
        }
        stoppedAll = true;
        var running = new ArrayList<List<String>>();
        var handles = new ArrayList<Thread>();
        for (var e : scripts.entrySet()) {
            Managed m = e.getValue();
            synchronized (m) {
                m.stoppedByUser = true;
                boolean isRunning = m.state.status.equals("running");
                m.runningAtShutdown = isRunning
                                      || (m.runId != null && m.pendingResult == null)
                                      || Boolean.TRUE.equals(m.state.previouslyRunning);
                if (m.supervisor != null) {
                    handles.add(m.supervisor);
                    m.supervisor = null;
                }
                if (isRunning) {
                    running.add(e.getKey());
                }
            }
        }
        pty.killAll();
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        for (Thread t : handles) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                break;
            }
            try {
                t.join(Duration.ofNanos(left));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        for (var k : running) {
            persistWasRunning(k.get(0), k.get(1), true);
        }
    }

    private static List<String> key(String ws, String id) {
        return List.of(ws, id);
    }

    private static RpcException notFound(String id) {
        return RpcException.notFound("not found: script " + id);
    }

    private static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    // ---- rows and events ---------------------------------------------------------------------

    /** {@code with_runtime}: the definition plus its runtime state. */
    static Map<String, Object> row(Managed m) {
        var row = m.def.toWire();
        row.put("runtime", m.state.toWire());
        var hook = machineRuns;
        if (hook != null) {
            var entries = hook.apply(m.def.workspaceId(), m.def.id());
            if (!entries.isEmpty()) {
                row.put("machineRuns", entries);
            }
        }
        return row;
    }

    /**
     * Remote agents' machine runs of a script ({@code machineRuns} on rows),
     * set by {@link MachineScripts}.
     */
    static volatile BiFunction<String, String, List<Object>> machineRuns;

    /**
     * Whether a workspace has a live remote command-mode machine run (§5.1),
     * wired by {@link MachineScripts}.
     */
    static volatile Predicate<String> machineCommandRunning;

    /**
     * The app's and local agents' calls on a remote agent's machine run ({@code
     * remoteAgentId}); set by {@link MachineScripts}.
     */
    static volatile BiFunction<String, Params, Object> machineRunCall;

    /** Null when the call names no {@code remoteAgentId} (the home run). */
    private Object machineRun(String method, Params p) {
        if (p.raw().get("secretEnv") != null && (method.equals("start") || method.equals("run"))) {
            throw RpcException.invalidParams("secretEnv is only available to agents through ws.script.start / ws.script.run");
        }
        if (p.raw().get("remoteAgentId") == null) {
            return null;
        }
        if (!(p.raw().get("remoteAgentId") instanceof String)) {
            throw invalid("remoteAgentId must be a string");
        }
        if (method.equals("start") || method.equals("run")) {
            throw new RpcException(RpcException.INVALID_PARAMS, "remote-script-start-remote-only: only the remote agent starts its machine run",
                    Map.of("code", "remote-script-start-remote-only"));
        }
        var call = machineRunCall;
        if (call == null) {
            throw notFound(String.valueOf(p.raw().get("scriptId")));
        }
        return call.apply(method, p);
    }

    /**
     * Opens a homed workspace's run on its home: the remote PTY id, or null to
     * run it here.
     */
    interface HomeRuns {
        Long open(String ws, ScriptDef def, Spec spec,
                  PtyHost pty);

        default boolean isHomed(String ws) {
            return false;
        }
    }

    static volatile HomeRuns homeRuns;

    /**
     * Stops and drops a script's machine runs when its definition is replaced
     * or removed.
     */
    static volatile BiConsumer<String, String> definitionGone;

    private void emitChanged(String ws, String id, String action) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", id);
        data.put("action", action);
        data.put("script", row(m));
        events.publish("script:changed", ws, data);
        refreshScriptsRunning(ws);
    }

    // ---- create ------------------------------------------------------------------------------

    private static int utf8(String s) {
        return s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code check_script_fields}: 4 KiB name / cwd / category, 64 KiB of env
     * keys and values.
     */
    static void checkFields(String name, String cwd, String category,
                            Map<String, String> env) {
        for (String[] f : new String[][] {{"name", name}, {"cwd", cwd}, {"category", category}}) {
            int bytes = utf8(f[1]);
            if (bytes > TEXT_FIELD_MAX_BYTES) {
                throw invalid("script.create: `"
                        + f[0]
                        + "` is "
                        + bytes
                        + " bytes; the limit is "
                        + TEXT_FIELD_MAX_BYTES
                        + " bytes (UTF-8)");
            }
        }
        long envBytes = 0;
        if (env != null) {
            for (var e : env.entrySet()) {
                envBytes += utf8(e.getKey()) + utf8(e.getValue());
            }
        }
        if (envBytes > ENV_MAX_BYTES) {
            throw invalid("script.create: `env` keys and values total " + envBytes + " bytes; the limit is " + ENV_MAX_BYTES + " bytes (UTF-8)");
        }
    }

    /** {@code is_safe_relative}: not absolute, no {@code ..} component. */
    static boolean safeRelative(String rel) {
        Path p = Path.of(rel);
        if (p.isAbsolute()) {
            return false;
        }
        for (Path part : p) {
            if (part.toString().equals("..")) {
                return false;
            }
        }
        return true;
    }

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
        return new LinkedHashMap<>(out);
    }

    private Map<String, Object> create(Params p) {
        String ws = GitService.requireWorkspace(p);
        Map<String, Object> raw = p.raw();
        if (raw.containsKey("remoteAuthor")) {
            throw RpcException.invalidParams("remote-script-author-readonly: remoteAuthor is set by the backend");
        }
        String name = GitService.requireStr(p, "name");
        String command = GitService.requireStr(p, "command");
        String mode = GitService.requireStr(p, "mode");
        if (!mode.equals("service") && !mode.equals("command")) {
            throw RpcException.invalidParams("Invalid mode: " + mode + " (expected \"service\" or \"command\")");
        }
        String purposeParam = null;
        if (raw.containsKey("purpose")) {
            Object v = raw.get("purpose");
            if (!(v instanceof String s) || !(s.equals("saved") || s.equals("oneOff"))) {
                String got = v instanceof String s ? "unknown variant `" + s + "`, expected `saved` or `oneOff`" : "invalid type: " + RepoConfigFile.unexpected(v) + ", expected a string";
                throw RpcException.invalidParams("Invalid purpose: " + got);
            }
            purposeParam = (String) v;
        }
        String cwd = raw.get("cwd") instanceof String s ? s : null;
        Map<String, String> env = optStringMap(p, "env");
        String category = raw.get("category") instanceof String s ? s : null;
        Boolean autoStart = raw.get("autoStart") instanceof Boolean b ? b : null;
        String scriptId = raw.get("scriptId") instanceof String s && !s.isEmpty()
                ? s
                : UUID.randomUUID().toString();
        checkFields(name, cwd, category, env);
        files.refuseIfRetired(ws);
        ReentrantLock definition = definitionLock(scriptId);
        definition.lock();
        try {
            return createLocked(ws, scriptId, name, command, mode, purposeParam,
                    cwd, env, category, autoStart);
        } finally {
            definition.unlock();
        }
    }

    private Map<String, Object> createLocked(
            String ws,
            String scriptId,
            String name,
            String command,
            String mode,
            String purposeParam,
            String cwd,
            Map<String, String> env,
            String category,
            Boolean autoStart) {
        synchronized (workspaceLocks.computeIfAbsent(ws, k -> new Object())) {
            if (cwd != null && !safeRelative(cwd)) {
                throw invalid("cwd must be workspace-relative; absolute paths and '..' components are unsupported. Use '.' or omit cwd for the workspace root.");
            }
            Managed old = scripts.get(key(ws, scriptId));
            String source = old != null ? old.def.source() : "user";
            String createdAt = old != null ? old.def.createdAt() : Ids.now();
            String updatedAt = old != null ? Ids.now() : null;
            Map<String, Object> author = old != null ? old.def.remoteAuthor() : null;
            String previousPurpose = old != null ? old.def.purpose() : store.tx(db -> store.findScript(db, ws, scriptId, false))
                    .map(ScriptDef::purpose)
                    .orElse(null);
            String purpose = purposeParam != null
                    ? purposeParam
                    : previousPurpose != null
                            ? previousPurpose
                            : mode.equals("command") ? "oneOff" : "saved";
            boolean retireSaved = "saved".equals(previousPurpose) && purpose.equals("oneOff");
            if (purpose.equals("oneOff") && (!mode.equals("command") || Boolean.TRUE.equals(autoStart))) {
                throw invalid("oneOff requires command mode and autoStart disabled");
            }
            var def = new ScriptDef(
                    purpose,
                    null,
                    null,
                    scriptId,
                    ws,
                    name,
                    command,
                    cwd,
                    env,
                    mode,
                    category,
                    source,
                    autoStart,
                    createdAt,
                    updatedAt,
                    author);
            if (old != null && onlyAutoStartChanged(old.def, def)) {
                String stamp = updatedAt != null ? updatedAt : Ids.now();
                if (store.tx(db -> store.setScriptAutoStart(db, ws, scriptId, autoStart, stamp))) {
                    ScriptDef d = old.def;
                    old.def = new ScriptDef(
                            d.purpose(),
                            d.archivedAt(),
                            d.lastRun(),
                            d.id(),
                            d.workspaceId(),
                            d.name(),
                            d.command(),
                            d.cwd(),
                            d.env(),
                            d.mode(),
                            d.category(),
                            d.source(),
                            autoStart,
                            d.createdAt(),
                            stamp,
                            d.remoteAuthor());
                    emitChanged(ws, scriptId, "updated");
                    return old.def.toWire();
                }
            }
            if (old != null && old.runId != null) {
                stopInner(ws, scriptId, true, "cancelled by definition replacement");
            }
            var gone = definitionGone;
            if (gone != null && old != null) {
                gone.accept(ws, scriptId);
            }
            boolean stored = store.tx(db -> store.upsertScript(db, def, true));
            if (!stored) {
                throw notFound(scriptId);
            }
            String change = old != null ? "updated" : "created";
            Managed replaced = scripts.remove(key(ws, scriptId));
            if (replaced != null) {
                teardown(replaced);
            }
            scripts.put(key(ws, scriptId), new Managed(def));
            if (retireSaved) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", ws);
                data.put("scriptId", scriptId);
                data.put("action", "guest-access-revoked");
                events.publish("script:changed", ws, data);
            }
            emitChanged(ws, scriptId, change);
            return def.toWire();
        }
    }

    // ---- list --------------------------------------------------------------------------------

    /**
     * The one-time import of the repository's {@code .intent/config.json}
     * scripts when a workspace first lists scripts and has never held any.
     */
    private void bootstrap(String ws) {
        synchronized (workspaceLocks.computeIfAbsent(ws, k -> new Object())) {
            if (scripts.keySet()
                       .stream()
                       .anyMatch(k -> k.getFirst().equals(ws))
                    || store.tx(db -> store.scriptsInitialized(db, ws))) {
                return;
            }
            var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
            String repo = w == null ? null : w.str("repository_path");
            if (repo == null || repo.isEmpty()) {
                return;
            }
            Object repoScripts = RepoConfigFile.read(Path.of(repo)).get("scripts");
            if (!(repoScripts instanceof List<?> list) || list.isEmpty()) {
                return;
            }
            String now = Ids.now();
            var defs = new ArrayList<ScriptDef>();
            for (Object o : list) {
                @SuppressWarnings("unchecked")
                var s = (Map<String, Object>) o;
                @SuppressWarnings("unchecked")
                var env = (Map<String, String>) s.get("env");
                try {
                    checkFields((String) s.get("name"), (String) s.get("cwd"),
                            null, env);
                } catch (RpcException e) {
                    continue;
                }
                defs.add(
                        new ScriptDef(
                                "saved",
                                null,
                                null,
                                UUID.randomUUID().toString(),
                                ws,
                                (String) s.get("name"),
                                (String) s.get("command"),
                                (String) s.get("cwd"),
                                env,
                                (String) s.get("mode"),
                                (String) s.get("category"),
                                "user",
                                (Boolean) s.get("autoStart"),
                                now,
                                null,
                                null));
            }
            if (store.tx(db -> store.bootstrapScripts(db, ws, defs))) {
                for (ScriptDef d : defs) {
                    scripts.put(key(ws, d.id()), new Managed(d));
                }
                for (ScriptDef d : defs) {
                    emitChanged(ws, d.id(), "created");
                }
            }
        }
    }

    private List<Managed> active(String ws) {
        return scripts.entrySet()
                      .stream()
                      .filter(e -> e.getKey()
                                    .getFirst()
                                    .equals(ws)
                              && e.getValue().def.archivedAt() == null)
                      .map(Entry::getValue)
                      .sorted((a, b) -> {
                          int c = a.def.createdAt().compareTo(b.def.createdAt());
                          return c != 0 ? c : a.def.id().compareTo(b.def.id());
                      })
                      .toList();
    }

    /** {@code ScriptListOptions::parse}. */
    record ListOptions(boolean summary, int limit, String cursor) {}

    static ListOptions parseOptions(Map<String, Object> value) {
        RpcException bad = invalid("only active lists are supported; summary limit is 1–200 and cursors must be nonempty");
        if (value.containsKey("archive") && !"active".equals(value.get("archive"))) {
            throw bad;
        }
        boolean summary;
        if (!value.containsKey("view")) {
            summary = false;
        } else if ("full".equals(value.get("view"))) {
            summary = false;
        } else if ("summary".equals(value.get("view"))) {
            summary = true;
        } else {
            throw bad;
        }
        int limit = 100;
        if (value.containsKey("limit")) {
            if (!(value.get("limit") instanceof Long l) || l < 1 || l > 200) {
                throw bad;
            }
            limit = (int) (long) l;
        }
        String cursor = null;
        if (value.containsKey("cursor")) {
            if (!(value.get("cursor") instanceof String s) || s.isEmpty()) {
                throw bad;
            }
            cursor = s;
        }
        return new ListOptions(summary, limit, cursor);
    }

    static String scope(String method, String ws) {
        var l = new ArrayList<Object>(List.of(method, ws, "summary", "active"));
        l.add(null);
        return Json.write(l);
    }

    static String fullScope(String ws) {
        var l = new ArrayList<Object>(List.of("script.list", ws, "full", "active"));
        l.add(null);
        return Json.write(l);
    }

    static String cursor(String scope, String createdAt, String id) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 1L);
        m.put("scope", scope);
        m.put("created_at", createdAt);
        m.put("id", id);
        return Json.write(m);
    }

    /**
     * {@code ScriptListOptions::boundary}: (created_at, id) after which the
     * page starts.
     */
    static String[] boundary(ListOptions o, String scope) {
        if (o.cursor() == null) {
            return null;
        }
        RpcException bad = invalid("invalid or mismatched script list cursor");
        Object parsed;
        try {
            parsed = Json.parse(o.cursor());
        } catch (ParseException e) {
            throw bad;
        }
        if (!(parsed instanceof Map<?, ?> m)
                || m.size() != 4
                || !(m.get("version") instanceof Long v)
                || v != 1
                || !scope.equals(m.get("scope"))
                || !(m.get("created_at") instanceof String c)
                || c.isEmpty()
                || !(m.get("id") instanceof String id)
                || id.isEmpty()) {
            throw bad;
        }
        return new String[] {(String) m.get("created_at"), (String) m.get("id")};
    }

    private Map<String, Object> list(Params p) {
        String ws = GitService.requireWorkspace(p);
        Map<String, Object> raw = p.raw();
        ListOptions options;
        if (raw.containsKey("view") && !"full".equals(raw.get("view"))) {
            options = parseOptions(raw);
        } else {
            var summary = new LinkedHashMap<>(raw);
            summary.put("view", "summary");
            ListOptions o = parseOptions(summary);
            options = new ListOptions(false, o.limit(), o.cursor());
        }
        bootstrap(ws);
        return options.summary() ? summaryPage(ws, options) : fullPage(ws, options);
    }

    private static int compareKey(ScriptDef d, String[] b) {
        int c = d.createdAt().compareTo(b[0]);
        return c != 0 ? c : d.id().compareTo(b[1]);
    }

    private Map<String, Object> fullPage(String ws, ListOptions o) {
        String scope = fullScope(ws);
        String[] after = boundary(o, scope);
        var rows = active(ws)
                .stream()
                .filter(m -> after == null || compareKey(m.def, after) > 0)
                .toList();
        var page = new ArrayList<Object>();
        long bytes = 0;
        for (Managed m : rows) {
            var row = row(m);
            boundRow(row, FULL_PAGE_MAX_BYTES - LIST_ENVELOPE_RESERVE, List.of("id", "workspaceId", "createdAt"));
            long len = Json.write(row).getBytes(StandardCharsets.UTF_8).length + 1L;
            if (page.size() == o.limit() || (!page.isEmpty() && bytes + len > FULL_PAGE_MAX_BYTES)) {
                break;
            }
            bytes += len;
            page.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("scripts", page);
        if (page.size() < rows.size()) {
            ScriptDef last = rows.get(page.size() - 1).def;
            out.put("nextCursor",
                    cursor(scope, last.createdAt(), last.id()));
        }
        // serde: {"scripts": …} then nextCursor; the scripts key is set last in intentd but keeps its first position.
        return out;
    }

    /**
     * {@code bound_row}: drop the largest fields (not {@code keep}) until the
     * row fits.
     */
    static void boundRow(Map<String, Object> row, int budget, List<String> keep) {
        if (Json.write(row).getBytes(StandardCharsets.UTF_8).length <= budget) {
            return;
        }
        var fields = new ArrayList<Entry<Integer, String>>();
        for (var e : row.entrySet()) {
            if (!keep.contains(e.getKey())) {
                fields.add(Map.entry(Json.write(e.getValue()).getBytes(StandardCharsets.UTF_8).length,
                        e.getKey()));
            }
        }
        fields.sort((a, b) -> {
            int c = Integer.compare(b.getKey(), a.getKey());
            return c != 0 ? c : GitService.byteCompare(b.getValue(), a.getValue());
        });
        for (var f : fields) {
            Object value = row.get(f.getValue());
            CatalogPage.swapRemove(row, f.getValue());
            long size = value instanceof String s ? utf8(s) : Json.write(value).getBytes(StandardCharsets.UTF_8).length;
            row.put(f.getValue() + "Omitted", true);
            row.put(f.getValue() + "Bytes", size);
            if (Json.write(row).getBytes(StandardCharsets.UTF_8).length <= budget) {
                break;
            }
        }
    }

    /**
     * UTF-8 prefix of at most {@code limit} bytes, on a char boundary; and
     * whether it was cut.
     */
    static String bytePrefix(String text, int limit) {
        var b = text.getBytes(StandardCharsets.UTF_8);
        if (b.length <= limit) {
            return text;
        }
        int end = limit;
        while (end > 0 && (b[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(b, 0, end, StandardCharsets.UTF_8);
    }

    private static String codePointPrefix(String s, int count) {
        int n = s.codePointCount(0, s.length());
        return n <= count ? s : s.substring(0, s.offsetByCodePoints(0, count));
    }

    /**
     * The store's summary projection of one row, with serde_json's swap-remove
     * key order.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> summaryRow(ScriptDef d) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", d.id());
        row.put("workspaceId", d.workspaceId());
        row.put("name", d.name());
        row.put("mode", d.mode());
        row.put("source", d.source());
        row.put("createdAt", d.createdAt());
        row.put("updatedAt", d.updatedAt());
        row.put("category", d.category());
        row.put("autoStart",
                d.autoStart() == null ? null : (Object) (d.autoStart() ? 1L : 0L));
        row.put("purpose", d.purpose());
        row.put("commandPreview", codePointPrefix(d.command(), 160));
        row.put("commandBytes", (long) utf8(d.command()));
        Map<String, Object> lastRun = null;
        String lastError = null;
        if (d.lastRun() != null) {
            lastRun = new LinkedHashMap<>(d.lastRun());
            Object e = lastRun.remove("error");
            lastError = e instanceof String s ? s : null;
        }
        row.put("lastRun", lastRun);
        row.put("lastError", lastError == null ? null : codePointPrefix(lastError, 256));
        row.put("lastErrorBytes",
                lastError == null ? null : (Object) (long) utf8(lastError));
        row.put("remoteAuthor", d.remoteAuthor());
        row.values().removeIf(v -> v == null);
        String preview = bytePrefix((String) row.get("commandPreview"), 160);
        row.put("commandTruncated", (Long) row.get("commandBytes") > utf8(preview));
        row.put("commandPreview", preview);
        CatalogPage.swapRemove(row, "commandBytes");
        if (row.get("autoStart") instanceof Long n) {
            row.put("autoStart", n != 0);
        }
        if (row.get("lastError") instanceof String err) {
            String prefix = bytePrefix(err, 256);
            var lr = (Map<String, Object>) row.get("lastRun");
            if ((Long) row.get("lastErrorBytes") > utf8(prefix)) {
                lr.put("errorTruncated", true);
            }
            lr.put("error", prefix);
        }
        CatalogPage.swapRemove(row, "lastError");
        CatalogPage.swapRemove(row, "lastErrorBytes");
        return row;
    }

    private Map<String, Object> summaryPage(String ws, ListOptions o) {
        String scope = scope("script.list", ws);
        String[] before = boundary(o, scope);
        List<ScriptDef> defs = new ArrayList<>(store.tx(db -> store.listScripts(db, ws, false)));
        defs.sort((a, b) -> {
            int c = b.createdAt().compareTo(a.createdAt());
            return c != 0 ? c : b.id().compareTo(a.id());
        });
        var keys = defs.stream()
                       .filter(d -> before == null || compareKey(d, before) < 0)
                       .limit(o.limit() + 1L)
                       .toList();
        boolean more = keys.size() > o.limit();
        keys = keys.subList(0,
                Math.min(keys.size(), o.limit()));
        var rows = new ArrayList<Object>();
        for (ScriptDef d : keys) {
            var row = summaryRow(d);
            Managed m = scripts.get(key(ws, d.id()));
            var runtime = (m == null ? new Managed(d).state : m.state).toWire();
            if (runtime.get("error") instanceof String err) {
                String prefix = bytePrefix(err, 256);
                runtime.put("error", prefix);
                if (!prefix.equals(err)) {
                    runtime.put("errorTruncated", true);
                }
            }
            row.put("runtime", runtime);
            rows.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("view", "summary");
        out.put("scripts", rows);
        if (more) {
            ScriptDef last = keys.getLast();
            out.put("nextCursor",
                    cursor(scope, last.createdAt(), last.id()));
        }
        return out;
    }

    // ---- get ---------------------------------------------------------------------------------

    private Map<String, Object> get(Params p) {
        String ws = GitService.requireWorkspace(p);
        int offset = 0;
        Object off = p.raw().get("commandOffset");
        if (off != null) {
            if (!(off instanceof Long l) || l < 1) {
                throw RpcException.invalidParams("commandOffset must be a positive integer");
            }
            offset = (int) Math.min(l, Integer.MAX_VALUE);
        }
        String id = GitService.requireStr(p, "scriptId");
        ScriptDef def = store.tx(db -> store.findScript(db, ws, id, true)).orElseThrow(() -> invalid("unknown script ID"));
        Managed m = scripts.get(key(ws, id));
        var row = def.toWire();
        row.put("runtime", (m != null ? m.state : new Managed(def).state).toWire());
        pageTextField(row, "command", offset, SINGLE_READ_BUDGET_BYTES);
        return row;
    }

    private static int jsonLen(Object v) {
        return Json.write(v).getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code page_text_field}: a long text field split into offset windows that
     * fit the budget.
     */
    static void pageTextField(Map<String, Object> row, String field, int offset,
            int budget) {
        String full = row.get(field) instanceof String s ? s : "";
        byte[] bytes = full.getBytes(StandardCharsets.UTF_8);
        if (offset > 0 && (offset >= bytes.length || (bytes[offset] & 0xC0) == 0x80)) {
            throw RpcException.invalidParams(field
                    + "Offset ("
                    + offset
                    + ") is not a character boundary inside the "
                    + field
                    + " ("
                    + bytes.length
                    + " bytes)");
        }
        if (offset == 0 && jsonLen(row) <= budget) {
            return;
        }
        String cap = Character.toUpperCase(field.charAt(0)) + field.substring(1);
        String[] markers = {field + "Truncated", field + "Bytes", field + "Offset",
                "next" + cap + "Offset"};
        row.put(field, "");
        row.put(markers[0], true);
        row.put(markers[1], (long) bytes.length);
        row.put(markers[2], (long) offset);
        row.put(markers[3], (long) bytes.length);
        int room = Math.max(budget - jsonLen(row), MIN_PART_JSON_BYTES);
        String rest = new String(bytes, offset, bytes.length - offset, StandardCharsets.UTF_8);
        int used = 0;
        int i = 0;
        while (i < rest.length()) {
            int cp = rest.codePointAt(i);
            int len = TerminalText.jsonEscapedLen(cp);
            if (used + len > room) {
                break;
            }
            used += len;
            i += Character.charCount(cp);
        }
        String part = rest.substring(0, i);
        if (part.isEmpty() && !rest.isEmpty()) {
            part = rest.substring(0, Character.charCount(rest.codePointAt(0)));
        }
        int end = offset + utf8(part);
        row.put(field, part);
        if (offset == 0 && end == bytes.length) {
            for (String k : markers) {
                row.remove(k);
            }
        } else {
            row.put(markers[3], end < bytes.length ? (Object) (long) end : null);
        }
    }

    // ---- archive / restore / remove ------------------------------------------------------------

    private Map<String, Object> archive(Params p, boolean archive) {
        if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: workspaceId");
        }
        if (!p.raw().containsKey("scriptIds")) {
            throw RpcException.invalidParams("scriptIds is required");
        }
        if (!(p.raw().get("scriptIds") instanceof List<?> rawIds)) {
            throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(p.raw().get("scriptIds")) + ", expected a sequence");
        }
        var ids = new ArrayList<String>();
        for (Object o : rawIds) {
            if (!(o instanceof String s)) {
                throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(o) + ", expected a string");
            }
            ids.add(s);
        }
        if (ids.isEmpty() || ids.size() > 1000 || ids.stream().anyMatch(id -> SetContentRules.trimUnicode(id).isEmpty())) {
            throw RpcException.invalidParams("scriptIds must contain 1–1000 nonempty IDs");
        }
        var succeeded = new ArrayList<Object>();
        var skipped = new ArrayList<Object>();
        var seen = new HashSet<String>();
        for (String id : ids) {
            if (!seen.add(id)) {
                continue;
            }
            files.refuseIfRetired(ws);
            var durable = store.tx(db -> store.findScript(db, ws, id, false)).orElse(null);
            Managed m = durable == null ? null : scripts.computeIfAbsent(key(ws, id), k -> new Managed(durable));
            String reason = null;
            String timestamp = null;
            if (m == null) {
                reason = "notFound";
            } else if (archive && m.def.mode().equals("service")) {
                reason = "service";
            } else if (archive && isLive(m)) {
                reason = "live";
            } else {
                timestamp = archive
                        ? (m.def.archivedAt() != null ? m.def.archivedAt() : Ids.now())
                        : null;
            }
            if (reason != null) {
                var s = new LinkedHashMap<String, Object>();
                s.put("scriptId", id);
                s.put("reason", reason);
                skipped.add(s);
                continue;
            }
            if (!Objects.equals(m.def.archivedAt(), timestamp)) {
                String t = timestamp;
                store.tx(db -> store.setScriptArchivedAt(db, ws, id, t));
                ScriptDef d = m.def;
                m.def = new ScriptDef(
                        d.purpose(),
                        t,
                        d.lastRun(),
                        d.id(),
                        d.workspaceId(),
                        d.name(),
                        d.command(),
                        d.cwd(),
                        d.env(),
                        d.mode(),
                        d.category(),
                        d.source(),
                        d.autoStart(),
                        d.createdAt(),
                        d.updatedAt(),
                        d.remoteAuthor());
                emitChanged(ws, id, "updated");
            }
            succeeded.add(id);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put(archive ? "archived" : "restored", succeeded);
        out.put("skipped", skipped);
        return out;
    }

    /** A run is in progress (start / stop come with the next step). */
    static boolean isLive(Managed m) {
        synchronized (m) {
            return !m.state.status.equals("idle") && !m.state.status.equals("exited")
                    || m.runReserved != null
                    || (m.supervisor != null && m.supervisor.isAlive());
        }
    }

    /**
     * Kill a replaced entry's PTY and join its supervisor (it sees the entry
     * gone).
     */
    private void teardown(Managed m) {
        Thread handle;
        Long ptyId;
        synchronized (m) {
            handle = m.supervisor;
            m.supervisor = null;
            ptyId = m.ptyId;
        }
        if (ptyId != null) {
            pty.kill(ptyId);
        }
        join(handle);
    }

    /**
     * {@code update_auto_start_only}: only autoStart differs (unset spellings
     * of env and cwd are equal), so a live run is kept.
     */
    static boolean onlyAutoStartChanged(ScriptDef old, ScriptDef next) {
        if (Objects.equals(old.autoStart(), next.autoStart()) || old.archivedAt() != null) {
            return false;
        }
        return launchShape(old).equals(launchShape(next));
    }

    private static List<Object> launchShape(ScriptDef d) {
        var env = d.env() == null || d.env().isEmpty()
                ? null
                : d.env();
        var cwd = d.cwd() == null || d.cwd().isEmpty() || d.cwd().equals(".")
                ? null
                : d.cwd();
        return Arrays.asList(
                d.purpose(),
                d.archivedAt(),
                d.id(),
                d.workspaceId(),
                d.name(),
                d.command(),
                cwd,
                env,
                d.mode(),
                d.category(),
                d.source(),
                d.createdAt(),
                d.remoteAuthor());
    }

    // ---- running (script_ops.rs start / stop / restart / run / output) ------------------------

    static final long EXIT_CODE_UNOBSERVABLE = -1;
    static final String EXIT_UNOBSERVABLE_ERROR = "exit status unobservable";
    static final String LOST_AT_DAEMON_STOP_ERROR = "lost: the daemon stopped while the script was running";
    static final Duration AUTO_RESTART_DELAY = Duration.ofSeconds(1);
    static final int AUTO_RESTART_MAX_RETRIES = 5;
    static final long TOO_FAST_MS = 2000;
    static final long EXIT_POLL_MS = 25;
    static final int SCRIPT_SCROLLBACK_BYTES = 64 * 1024;
    static final long RUN_RESULT_OUTPUT_BYTES = 512 * 1024;
    static final long OUTPUT_CURSOR_MAX_BYTES = 359_424;
    static final String ALREADY_RUNNING = "Script is already running; wait for it to finish or use script.stop.";

    private final Map<String, ReentrantLock> definitionLocks = new ConcurrentHashMap<>();
    private final Set<String> closing = ConcurrentHashMap.newKeySet();

    /**
     * Released closing holds ({@code ScriptLocks.closing} counts): a storage
     * deletion refuses launches in the workspace while it removes a folder.
     */
    private final ConcurrentHashMap<String, Integer> closingHolds = new ConcurrentHashMap<>();

    /**
     * Whether launches in {@code ws} are refused: deleted, retired, or held by
     * a storage deletion.
     */
    boolean isClosing(String ws) {
        return closing.contains(ws) || closingHolds.getOrDefault(ws, 0) > 0;
    }

    /**
     * {@code workspace_has_live_scripts}: a live or admitted script, local or
     * on a machine.
     */
    public boolean workspaceHasLiveScripts(String ws) {
        for (var e : List.copyOf(scripts.entrySet())) {
            if (e.getKey()
                 .getFirst()
                 .equals(ws)) {
                if (live(e.getValue())) {
                    return true;
                }
                var hook = machineRuns;
                if (hook != null && !hook.apply(ws, e.getKey().get(1)).isEmpty()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code try_guard_no_running_scripts}: refuse launches in {@code ws} and
     * confirm none is live; null (hold released) when one is. Closing the
     * returned guard releases the hold.
     */
    public AutoCloseable tryGuardNoRunningScripts(String ws) {
        closingHolds.merge(ws, 1, Integer::sum);
        AutoCloseable release = () -> closingHolds.computeIfPresent(ws, (k, v) -> v <= 1 ? null : v - 1);
        for (var e : List.copyOf(scripts.entrySet())) {
            if (!e.getKey()
                  .getFirst()
                  .equals(ws)) {
                continue;
            }
            ReentrantLock lock = definitionLock(e.getKey().get(1));
            lock.lock();
            boolean isLive;
            try {
                isLive = live(e.getValue());
            } finally {
                lock.unlock();
            }
            var hook = machineRuns;
            if (isLive || hook != null && !hook.apply(ws, e.getKey().get(1)).isEmpty()) {
                closingHolds.computeIfPresent(ws, (k, v) -> v <= 1 ? null : v - 1);
                return null;
            }
        }
        return release;
    }

    private final Map<Long, Writer> sinks = new ConcurrentHashMap<>();

    private ReentrantLock definitionLock(String id) {
        return definitionLocks.computeIfAbsent(id, k -> new ReentrantLock());
    }

    private static Map<String, Object> reply(String id, String runId, boolean withRun) {
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("scriptId", id);
        if (withRun) {
            out.put("runId", runId);
        }
        return out;
    }

    private static Map<String, Object> warning(String text) {
        var out = new LinkedHashMap<String, Object>();
        out.put("output", "");
        out.put("warning", text);
        return out;
    }

    /** The {@code Error} display text of a launch failure. */
    static String errorText(RpcException e) {
        return e.code() == RpcException.INTERNAL && !"Internal error".equals(e.detail()) && "Internal error".equals(e.getMessage())
                ? "internal error: " + e.detail()
                : e.getMessage();
    }

    /** A run is in progress or admitted ({@code entry_is_live}). */
    boolean live(Managed m) {
        synchronized (m) {
            return !m.state.status.equals("idle") && !m.state.status.equals("exited")
                    || m.runReserved != null
                    || (m.supervisor != null && m.supervisor.isAlive())
                    || (m.ptyId != null && pty.isAlive(m.ptyId));
        }
    }

    /**
     * {@code ensure_known}: the registry entry, loading a durable (possibly
     * archived) definition with its latest run.
     */
    Managed ensureKnown(String ws, String id) {
        Managed m = scripts.get(key(ws, id));
        if (m != null) {
            return m;
        }
        ReentrantLock lock = definitionLock(id);
        lock.lock();
        try {
            return ensureKnownLocked(ws, id);
        } finally {
            lock.unlock();
        }
    }

    @SuppressWarnings("unchecked")
    private Managed ensureKnownLocked(String ws, String id) {
        Managed existing = scripts.get(key(ws, id));
        if (existing != null) {
            return existing;
        }
        ScriptDef def = store.tx(db -> store.findScript(db, ws, id, false)).orElseThrow(() -> notFound(id));
        var latest = store.tx(db -> store.latestScriptRun(db, ws, id));
        var m = new Managed(def);
        latest.ifPresent(l -> {
            m.state.runId = l.token();
            if (l.result() != null) {
                var r = l.result();
                m.state.status = "exited";
                m.state.exitCode = r.get("exitCode") instanceof Long c ? c : null;
                if (!LOST_AT_DAEMON_STOP_ERROR.equals(r.get("error"))) {
                    m.state.startedAt = (String) r.get("startedAt");
                    m.state.stoppedAt = (String) r.get("stoppedAt");
                }
                m.state.error = (String) r.get("error");
                m.state.startedBy = (Map<String, Object>) r.get("startedBy");
            }
        });
        scripts.put(key(ws, id), m);
        return m;
    }

    // ---- Workspace.scriptsRunning (§5.1) ---------------------------------------------------

    private final Map<String, Boolean> runningBaseline = new ConcurrentHashMap<>();

    /** {@code command_in_flight}: an admitted or live command run. */
    static boolean commandInFlight(Managed m) {
        // Lock-free: callers may hold another entry's monitor.
        RuntimeState state = m.state;
        String status = state.status;
        return m.def.mode().equals("command")
                && (m.runId != null
                        || status.equals("starting")
                        || status.equals("running")
                        || status.equals("restarting"));
    }

    boolean workspaceCommandRunning(String ws) {
        var remote = machineCommandRunning;
        return scripts.entrySet()
                      .stream()
                      .anyMatch(e -> e.getKey()
                                      .getFirst()
                                      .equals(ws)
                              && commandInFlight(e.getValue()))
                || (remote != null && remote.test(ws));
    }

    /** The served value, which also seeds the transition baseline. */
    public boolean seedScriptsRunning(String ws) {
        boolean running = workspaceCommandRunning(ws);
        runningBaseline.put(ws, running);
        return running;
    }

    /**
     * {@code maybe_emit_scripts_running_changed}: publish {@code
     * workspace:scriptsRunning-changed} when the flag transitioned (a missing
     * baseline reads false).
     */
    void refreshScriptsRunning(String ws) {
        if (ws.equals(WorkspaceService.CHIEF_ID)) {
            return;
        }
        synchronized (runningBaseline) {
            boolean running = workspaceCommandRunning(ws);
            if (runningBaseline.getOrDefault(ws, false) == running) {
                return;
            }
            if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
                return;
            }
            runningBaseline.put(ws, running);
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            data.put("scriptsRunning", running);
            events.publish("workspace:scriptsRunning-changed", ws, data);
        }
    }

    // ---- script output cleanup (script_output_cleanup.rs) ------------------------------------

    static final Duration SWEEP_INTERVAL = Duration.ofHours(1);

    /** {@code run_is_live}: the run is the script's current one and still active. */
    boolean runIsLive(String ws, String id, String run) {
        Managed m = scripts.get(key(ws, id));
        return m != null
                && (run.equals(m.state.runId) || run.equals(m.runId))
                && live(m);
    }

    private Duration outputRetention() {
        long hours = settings != null && settings.effective("scripts.outputRetentionHours") instanceof Number n
                ? n.longValue()
                : 168;
        return Duration.ofHours(hours);
    }

    /** {@code sweep_expired_script_output}. */
    SweepReport sweepExpiredOutput() {
        return output.sweep(
                outputRetention(),
                k -> runIsLive(k.workspace(), k.script(), k.run()));
    }

    /** {@code sweep_orphaned_script_output}: folders of deleted workspaces. */
    int sweepOrphanedOutput() {
        int removed = 0;
        for (String ws : output.workspaceIds()) {
            if (ws.equals(WorkspaceService.CHIEF_ID) || store.tx(db -> store.findWorkspace(db, ws)).isPresent()) {
                continue;
            }
            if (deleteWorkspaceOutput(ws)) {
                removed++;
            }
        }
        return removed;
    }

    /** Every log of a deleted workspace. */
    public boolean deleteWorkspaceOutput(String ws) {
        try {
            output.deleteWorkspace(ws);
            return true;
        } catch (IOException | RuntimeException e) {
            LOG.warning("script output delete failed: " + ws + ": " + e);
            return false;
        }
    }

    /**
     * {@code spawn_script_output_sweep_loop}: orphans once, then the hourly
     * expiry sweep.
     */
    public void startOutputSweep() {
        Thread.ofVirtual()
                .name("script-output-sweep")
                .start(() -> {
                    int orphans = sweepOrphanedOutput();
                    if (orphans > 0) {
                        LOG.info("script output: deleted folders of deleted workspaces: " + orphans);
                    }
                    while (!stoppedAll) {
                        var r = sweepExpiredOutput();
                        if (r.deleted() > 0 || r.failed() > 0 || r.staleTempsDeleted() > 0) {
                            LOG.info("script output: expiry sweep complete: " + r);
                        }
                        try {
                            Thread.sleep(SWEEP_INTERVAL);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                });
    }

    /** {@code require_launch_open_locked}. */
    private void requireLaunchOpen(String ws) {
        if (isClosing(ws)) {
            throw RpcException.notFound("not found: workspace " + ws);
        }
        files.refuseIfRetired(ws);
    }

    private void emitState(String ws, String id, RuntimeState state) {
        var data = state.toWire();
        data.put("scriptId", id);
        events.publish("script:state", ws, data);
        refreshScriptsRunning(ws);
    }

    /** Publishes the entry's state when it still has {@code generation}. */
    private void emitStateFor(String ws, String id, long generation) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        synchronized (m) {
            if (m.generation == generation) {
                emitState(ws, id, m.state);
            }
        }
    }

    private void emitOutput(String ws, String id, byte[] bytes,
                            String run, Long start) {
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", id);
        data.put("chunk", Base64.getEncoder().encodeToString(bytes));
        if (run != null) {
            data.put("runId", run);
            data.put("daemonBootId", pty.daemonBootId());
            data.put("startOffset", Long.toString(start));
            data.put("endOffset", Long.toString(start + bytes.length));
        }
        events.publishTransient("script:output", ws, data);
    }

    private void emitSeparator(String ws, String id, String message) {
        emitOutput(ws, id, ("\r\n--- " + message + " ---\r\n").getBytes(StandardCharsets.UTF_8),
                null, null);
    }

    private void emitOutputFor(String ws, String id, long generation,
            long ptyId, Chunk chunk) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        String run;
        long base;
        synchronized (m) {
            if (m.generation != generation) {
                return;
            }
            run = m.cursorPty == ptyId ? m.cursorRun : null;
            base = m.cursorBase;
        }
        emitOutput(ws, id, chunk.bytes(), run,
                run == null ? null : base + chunk.startOffset());
    }

    /** {@code persist_was_running}: best effort. */
    private void persistWasRunning(String ws, String id, boolean wasRunning) {
        Managed m = scripts.get(key(ws, id));
        if (m != null) {
            synchronized (m) {
                if (m.def.mode().equals("command") && m.runId != null && (wasRunning || m.runningAtShutdown)) {
                    return;
                }
            }
        }
        try {
            store.tx(db -> {
                store.setScriptWasRunning(db, ws, id, wasRunning);
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warning("persist script was_running marker failed: " + id + ": " + e);
        }
    }

    // ---- admission ----------------------------------------------------------------------------

    /** {@code set_archive}: persist, then update the registry and publish. */
    private void setArchive(String ws, String id, String timestamp) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            throw notFound(id);
        }
        if (Objects.equals(m.def.archivedAt(), timestamp)) {
            return;
        }
        if (!store.tx(db -> store.setScriptArchivedAt(db, ws, id, timestamp))) {
            throw notFound(id);
        }
        m.def = withArchive(m.def, timestamp, m.def.lastRun());
        emitChanged(ws, id, "updated");
    }

    static ScriptDef withArchive(ScriptDef d, String archivedAt, Map<String, Object> lastRun) {
        return new ScriptDef(
                d.purpose(),
                archivedAt,
                lastRun,
                d.id(),
                d.workspaceId(),
                d.name(),
                d.command(),
                d.cwd(),
                d.env(),
                d.mode(),
                d.category(),
                d.source(),
                d.autoStart(),
                d.createdAt(),
                d.updatedAt(),
                d.remoteAuthor());
    }

    /** {@code prepare_admission}: caller holds the definition lock. */
    private void prepareAdmission(String ws, String id, boolean restart,
            Map<String, Object> startedBy) {
        if (isClosing(ws)) {
            throw RpcException.notFound("not found: workspace " + ws);
        }
        files.refuseIfRetired(ws);
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            throw notFound(id);
        }
        synchronized (m) {
            if (m.runId != null) {
                throw RpcException.internal("previous script run has not durably settled");
            }
        }
        setArchive(ws, id, null);
        String token = UUID.randomUUID().toString();
        if (!store.tx(db -> store.admitScriptRun(db, ws, id, token))) {
            throw notFound(id);
        }
        synchronized (m) {
            m.state.startedAt = null;
            m.state.stoppedAt = null;
            m.state.runId = token;
            m.state.startedBy = startedBy;
            m.runId = token;
            m.runGeneration = restart ? null : m.generation;
            m.pendingResult = null;
        }
    }

    /**
     * {@code ScriptStartedBy::from_caller}: an agent's binding call starts the
     * run as that agent; socket clients start it as the user.
     */
    private static Map<String, Object> userStarter() {
        String agent = CallerAgent.id();
        if (agent != null) {
            var m = new LinkedHashMap<String, Object>();
            m.put("kind", "agent");
            m.put("agentId", agent);
            return m;
        }
        return Map.of("kind", "user");
    }

    // ---- results and settlement ---------------------------------------------------------------

    private void recordResult(String ws, String id, long generation,
            boolean failure, boolean timeout) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        synchronized (m) {
            if (m.generation == generation && m.runId != null) {
                recordResultLocked(m, failure, timeout);
            }
        }
    }

    /** {@code record_result_locked}: caller holds the entry. */
    static void recordResultLocked(Managed m, boolean failure, boolean timeout) {
        if (m.runId == null
                || m.runGeneration == null
                || m.runGeneration != m.generation
                || m.pendingResult != null) {
            return;
        }
        boolean cancelled = m.cancellation != null || timeout;
        boolean interrupted = m.runningAtShutdown || (!failure && Long.valueOf(EXIT_CODE_UNOBSERVABLE).equals(m.state.exitCode));
        String outcome = m.runningAtShutdown
                ? "interrupted"
                : cancelled
                        ? "cancelled"
                        : interrupted
                                ? "interrupted"
                                : failure || !Long.valueOf(0).equals(m.state.exitCode) ? "failed" : "succeeded";
        Long exit;
        if (cancelled && m.state.startedAt == null) {
            exit = null;
        } else if (cancelled) {
            exit = m.state.exitCode != null && m.state.exitCode != EXIT_CODE_UNOBSERVABLE
                    ? m.state.exitCode
                    : null;
        } else {
            exit = m.state.exitCode;
        }
        String error = m.runningAtShutdown
                ? LOST_AT_DAEMON_STOP_ERROR
                : timeout ? "command timed out" : cancelled ? m.cancellation : m.state.error;
        m.pendingResult = lastRun(
                m.runId,
                outcome,
                exit,
                m.state.startedAt,
                m.state.stoppedAt != null ? m.state.stoppedAt : Ids.now(),
                error,
                m.state.startedBy,
                m.state.exitReason);
    }

    /** A {@code ScriptLastRun} in serde order. */
    static Map<String, Object> lastRun(
            String runId,
            String outcome,
            Long exitCode,
            String startedAt,
            String stoppedAt,
            String error,
            Map<String, Object> startedBy,
            String exitReason) {
        var r = new LinkedHashMap<String, Object>();
        if (runId != null) {
            r.put("runId", runId);
        }
        r.put("outcome", outcome);
        if (exitCode != null) {
            r.put("exitCode", exitCode);
        }
        if (startedAt != null) {
            r.put("startedAt", startedAt);
        }
        r.put("stoppedAt", stoppedAt);
        if (error != null) {
            r.put("error", error);
        }
        if (startedBy != null) {
            r.put("startedBy", startedBy);
        }
        if (exitReason != null) {
            r.put("exitReason", exitReason);
        }
        return r;
    }

    /**
     * {@code queue_settlement}: settle on another thread under the definition
     * lock.
     */
    private void queueSettlement(String ws, String id, long generation) {
        Thread.ofVirtual()
                .name("script-settle-" + id)
                .start(() -> settle(ws, id, generation));
    }

    private void settle(String ws, String id, long generation) {
        ReentrantLock lock = definitionLock(id);
        lock.lock();
        try {
            finishRunLocked(ws, id, generation);
        } finally {
            lock.unlock();
        }
    }

    /** {@code finish_run_locked}: caller holds the definition lock. */
    private void finishRunLocked(String ws, String id, long generation) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        Thread handle;
        synchronized (m) {
            if (m.generation != generation || m.pendingResult == null) {
                return;
            }
            handle = m.supervisor;
            m.supervisor = null;
        }
        join(handle);
        CountDownLatch done;
        synchronized (m) {
            done = m.generation == generation ? m.runReserved : null;
        }
        await(done);
        String token;
        Map<String, Object> result;
        boolean preserveMarker;
        synchronized (m) {
            if (scripts.get(key(ws, id)) != m
                    || m.generation != generation
                    || m.runningAtShutdown
                    || m.runId == null
                    || m.pendingResult == null) {
                return;
            }
            token = m.runId;
            result = m.pendingResult;
            preserveMarker = m.def.mode().equals("service") && Boolean.TRUE.equals(m.state.previouslyRunning);
        }
        boolean settled;
        try {
            settled = store.tx(db -> store.settleScriptRun(db, ws, id, token, result, preserveMarker));
        } catch (RuntimeException e) {
            LOG.warning("script result persistence failed; leaving active: " + id + ": " + e);
            return;
        }
        if (!settled) {
            return;
        }
        synchronized (m) {
            if (m.generation == generation) {
                ScriptDef d = m.def;
                String archivedAt = d.purpose().equals("oneOff") && d.archivedAt() == null
                        ? (String) result.get("stoppedAt")
                        : d.archivedAt();
                m.def = withArchive(d, archivedAt,
                        d.mode().equals("command") ? result : d.lastRun());
                m.runId = null;
                m.pendingResult = null;
            }
        }
        emitChanged(ws, id, "updated");
        ScriptMonitors mon = monitors;
        if (mon != null) {
            mon.onRunSettled(ws, id, token, result);
        }
    }

    private void finishPreviousLocked(String ws, String id) {
        Managed m = scripts.get(key(ws, id));
        if (m != null) {
            long generation;
            synchronized (m) {
                generation = m.generation;
            }
            finishRunLocked(ws, id, generation);
        }
    }

    private static void join(Thread t) {
        if (t == null || t == Thread.currentThread()) {
            return;
        }
        try {
            t.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(CountDownLatch latch) {
        if (latch == null) {
            return;
        }
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---- launch -------------------------------------------------------------------------------

    /** {@code resolve_cwd}: the worktree, or a safe relative cwd inside it. */
    private Path resolveCwd(String ws, ScriptDef def) {
        Path root = store.tx(db -> store.findWorkspace(db, ws))
                         .map(GitService::worktreePath)
                         .orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        String rel = def.cwd();
        if (rel == null || rel.isEmpty()) {
            return root;
        }
        if (!safeRelative(rel)) {
            throw RpcException.internal("Script \"" + def.name() + "\" cwd escapes workspace root: " + rel);
        }
        return root.resolve(rel);
    }

    /** {@code build_spec}. */
    private Spec buildSpec(String ws, ScriptDef def, Path cwd) {
        String shell = ScriptRuns.defaultShell();
        var spec = new Spec(ws, shell);
        spec.workload = Kind.SCRIPT;
        spec.args = ScriptRuns.shellArgs(shell, def.command());
        spec.cwd = cwd == null ? null : cwd.toString();
        var env = ScriptRuns.envOverlay(cwd, def.env());
        spec.env = env;
        spec.envRemove = ScriptRuns.scrubbedExcept(env);
        spec.listed = false;
        spec.scrollbackBytes = SCRIPT_SCROLLBACK_BYTES;
        return spec;
    }

    private long outputCap() {
        if (settings != null && settings.effective("scripts.outputMaxBytesPerRun") instanceof Number n) {
            return n.longValue();
        }
        return ScriptOutputStore.DEFAULT_MAX_BYTES_PER_RUN;
    }

    /** {@code spawn_monitored}: spawn with the run's log as the output sink. */
    private long spawnMonitored(String ws, String id, long generation,
            ScriptDef def, Path cwd) {
        return spawnMonitored(ws, id, generation, def, cwd, null);
    }

    private long spawnMonitored(String ws, String id, long generation,
            ScriptDef def, Path cwd, ScriptSecretRun secrets) {
        Managed m = scripts.get(key(ws, id));
        String run;
        synchronized (m == null ? new Object() : m) {
            if (m == null || m.generation != generation || m.stoppedByUser) {
                throw RpcException.invalidParams("invalid params: script launch was cancelled");
            }
            run = m.state.runId;
        }
        var hr = homeRuns;
        if (secrets != null && hr != null && hr.isHomed(ws)) {
            throw RpcException.invalidParams("secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link");
        }
        var spec = buildSpec(ws, def, cwd);
        if (secrets != null) {
            var env = new ArrayList<Entry<String, String>>(spec.env);
            env.addAll(secrets.env());
            spec.env = env;
            spec.envRemove = ScriptRuns.scrubbedExcept(env);
            spec.outputFilter = secrets.outputFilter();
        }
        Writer writer = null;
        long base = 0;
        if (run != null && !isClosing(ws)) {
            writer = output.openWriter(ws, id, run, outputCap());
            base = writer.end();
            Writer w = writer;
            String runToken = run;
            spec.sink = bytes -> {
                w.append(bytes);
                ScriptMonitors mon = monitors;
                if (mon != null) {
                    mon.onOutput(ws, id, runToken, bytes);
                }
            };
        }
        long ptyId;
        try {
            // On an orchestrator a homed workspace's run is a home run (node-link.md "Home runs and setup").
            Long remote = hr == null ? null : hr.open(ws, def, spec, pty);
            ptyId = remote != null ? remote : pty.spawn(spec);
        } catch (PtyException e) {
            if (writer != null) {
                writer.close();
            }
            throw e.notFound ? RpcException.notFound("not found: " + e.getMessage()) : RpcException.internal(e.getMessage());
        }
        if (writer != null) {
            sinks.put(ptyId, writer);
        }
        synchronized (m) {
            if (m.generation == generation) {
                m.cursorPty = writer != null ? ptyId : -1;
                m.cursorRun = run;
                m.cursorBase = base;
            }
        }
        return ptyId;
    }

    /** {@code release_pty}: the session and its log writer. */
    private void releasePty(long ptyId) {
        pty.kill(ptyId);
        var writer = sinks.remove(ptyId);
        if (writer != null) {
            writer.close();
        }
    }

    /** {@code mark_running}: false when the entry is gone, replaced or stopped. */
    private boolean markRunning(String ws, String id, long generation,
            long ptyId, boolean refuseIfStopped) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return false;
        }
        String token;
        String mode;
        synchronized (m) {
            if (m.generation != generation || (refuseIfStopped && m.stoppedByUser)) {
                return false;
            }
            token = m.runId;
            mode = m.def.mode();
        }
        String startedAt = Ids.now();
        if (token != null) {
            try {
                store.tx(db -> {
                    store.startScriptRun(db, ws, id, token, startedAt);
                    return null;
                });
            } catch (RuntimeException e) {
                LOG.warning("persist script start time failed: " + id + ": " + e);
            }
        } else if (mode.equals("service")) {
            persistWasRunning(ws, id, true);
        }
        Integer pid = pty.pid(ptyId);
        boolean clearMarker;
        synchronized (m) {
            if (scripts.get(key(ws, id)) == m && m.generation == generation && !(refuseIfStopped && m.stoppedByUser)) {
                m.ptyId = ptyId;
                m.lostAtDaemonStop = false;
                m.state.status = "running";
                m.state.pid = pid == null ? null : (long) pid;
                m.state.startedAt = startedAt;
                m.state.exitCode = null;
                m.state.exitReason = null;
                m.state.stoppedAt = null;
                m.state.error = null;
                m.state.detectedUrl = null;
                m.state.previouslyRunning = null;
                emitState(ws, id, m.state);
                return true;
            }
            clearMarker = m.generation == generation && !(m.runningAtShutdown && Boolean.TRUE.equals(m.state.previouslyRunning));
        }
        if (clearMarker) {
            persistWasRunning(ws, id, false);
        }
        return false;
    }

    record Exited(boolean stoppedByUser, long restartCount) {}

    /**
     * {@code mark_exited}: null when the entry is gone or replaced. A run the
     * user stopped has no observable status (its session is torn down) and is
     * recorded without the "exit status unobservable" error (bug #31).
     */
    private Exited markExited(String ws, String id, long generation,
            Exit exit, boolean timedOut) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return null;
        }
        Exited flags;
        boolean keepMarker;
        synchronized (m) {
            if (m.generation != generation) {
                return null;
            }
            m.state.status = "exited";
            long code = terminalExitCode(exit);
            m.state.exitCode = code;
            m.state.exitReason = exit != null && exit.memoryLimit()
                    ? "memoryLimit"
                    : null;
            if (m.state.exitReason != null) {
                m.state.error = Workloads.MEMORY_LIMIT_MESSAGE;
            }
            if (code == EXIT_CODE_UNOBSERVABLE) {
                m.state.error = m.stoppedByUser ? null : EXIT_UNOBSERVABLE_ERROR;
            }
            m.state.stoppedAt = Ids.now();
            if (m.def.mode().equals("command") || m.stoppedByUser) {
                recordResultLocked(m, false, timedOut);
            }
            flags = new Exited(m.stoppedByUser, m.state.restartCount);
            keepMarker = m.runningAtShutdown;
        }
        if (!keepMarker) {
            persistWasRunning(ws, id, false);
        }
        synchronized (m) {
            if (m.generation != generation) {
                return null;
            }
            emitState(ws, id, m.state);
        }
        return flags;
    }

    static long terminalExitCode(Exit exit) {
        return exit != null && exit.observed()
                ? exit.code()
                : EXIT_CODE_UNOBSERVABLE;
    }

    /** {@code fail}: a launch that never ran. */
    @SuppressWarnings("unused")
    private void fail(String ws, String id, long generation,
                      String err, boolean restoring) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return;
        }
        boolean lostSuperseded;
        synchronized (m) {
            if (m.generation != generation) {
                return;
            }
            if (restoring) {
                LOG.warning("restore previously running service failed: " + ws + "/" + id + ": " + err);
                var next = m.state.cleared();
                next.previouslyRunning = m.state.previouslyRunning;
                m.state = next;
            } else {
                m.state.status = "exited";
                m.state.exitCode = EXIT_CODE_UNOBSERVABLE;
                m.state.error = err;
                m.state.stoppedAt = Ids.now();
            }
            m.ptyId = null;
            recordResultLocked(m, true, false);
            if (restoring && m.pendingResult != null && "failed".equals(m.pendingResult.get("outcome"))) {
                m.pendingResult.put("exitCode", EXIT_CODE_UNOBSERVABLE);
                m.pendingResult.put("error", err);
            }
            lostSuperseded = m.lostAtDaemonStop || m.def.mode().equals("command");
            m.lostAtDaemonStop = false;
        }
        if (lostSuperseded) {
            persistWasRunning(ws, id, false);
        }
        emitStateFor(ws, id, generation);
        queueSettlement(ws, id, generation);
    }

    record RunEnd(Exit exit, long endedAt, boolean timedOut) {}

    /**
     * {@code run_one}: stream the PTY's output as {@code script:output},
     * detect a dev-server URL, and return once the child ends (or {@code
     * deadline} passes: the PTY is then killed and the run timed out).
     */
    private RunEnd runOne(String ws, String id, long generation,
                          long ptyId, boolean detectUrl, Long deadline) {
        var queue = new LinkedBlockingQueue<Chunk>();
        Consumer<Chunk> listener = queue::add;
        Chunk backlog;
        try {
            backlog = pty.attach(ptyId, listener);
        } catch (PtyException e) {
            return new RunEnd(tryExit(ptyId), System.nanoTime(), false);
        }
        boolean[] urlDone = {!detectUrl};
        Consumer<Chunk> handle = chunk -> {
            emitOutputFor(ws, id, generation, ptyId, chunk);
            if (!urlDone[0]) {
                urlDone[0] = tryDetectUrl(ws, id, generation, chunk.bytes());
            }
        };
        if (backlog.bytes().length > 0) {
            handle.accept(backlog);
        }
        long nextPoll = System.nanoTime() + EXIT_POLL_MS * 1_000_000;
        long endedAt;
        while (true) {
            long now = System.nanoTime();
            if (deadline != null && now - deadline >= 0) {
                pty.detach(ptyId, listener);
                return new RunEnd(null, now, true);
            }
            if (now - nextPoll >= 0) {
                nextPoll = now + EXIT_POLL_MS * 1_000_000;
                if (!sessionRunning(ptyId)) {
                    endedAt = System.nanoTime();
                    break;
                }
            }
            Chunk chunk;
            try {
                chunk = queue.poll(Math.max(1, (nextPoll - System.nanoTime()) / 1_000_000), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                endedAt = System.nanoTime();
                break;
            }
            if (chunk != null) {
                handle.accept(chunk);
            }
        }
        Exit exit = pty.waitExit(ptyId, PtyHost.OUTPUT_EOF_WAIT, true);
        pty.detach(ptyId, listener);
        Chunk chunk;
        while ((chunk = queue.poll()) != null) {
            handle.accept(chunk);
        }
        return new RunEnd(exit, endedAt, false);
    }

    /** {@code try_exit} is still {@code Ok(None)}. */
    private boolean sessionRunning(long ptyId) {
        try {
            return pty.tryExit(ptyId) == null;
        } catch (PtyException e) {
            return false;
        }
    }

    private Exit tryExit(long ptyId) {
        try {
            return pty.tryExit(ptyId);
        } catch (PtyException e) {
            return null;
        }
    }

    /** {@code try_detect_url}: true once detection is complete. */
    private boolean tryDetectUrl(String ws, String id, long generation,
            byte[] bytes) {
        String url = ScriptRuns.findLocalUrl(TerminalText.stripAnsi(new String(bytes, StandardCharsets.UTF_8)));
        if (url == null) {
            return false;
        }
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            return true;
        }
        synchronized (m) {
            if (m.generation != generation || m.state.detectedUrl != null) {
                return true;
            }
            m.state.detectedUrl = url;
            emitState(ws, id, m.state);
        }
        return true;
    }

    // ---- supervisor ---------------------------------------------------------------------------

    /**
     * {@code supervise}: spawn, stream, and auto-restart a service (1 s
     * apart, at most 5 times) unless it was stopped, ran under 2 s, or the
     * workspace is closing.
     */
    private void supervise(String ws, String id, ScriptDef def,
                           long generation, boolean restoring, ScriptSecretRun initialSecrets) {
        boolean detect = def.mode().equals("service");
        Long prev = null;
        var nextSecrets = initialSecrets;
        while (true) {
            if (prev != null) {
                pty.kill(prev);
            }
            long ptyId;
            try {
                var secrets = nextSecrets;
                nextSecrets = null;
                ptyId = spawnMonitored(ws, id, generation, def, resolveCwd(ws, def),
                        secrets);
            } catch (RpcException e) {
                fail(ws, id, generation, errorText(e), restoring);
                return;
            }
            prev = ptyId;
            long started = System.nanoTime();
            if (!markRunning(ws, id, generation, ptyId, true)) {
                releasePty(ptyId);
                return;
            }
            restoring = false;
            RunEnd end = runOne(ws, id, generation, ptyId, detect, null);
            long ranForMs = Math.max(0, (end.endedAt() - started) / 1_000_000);
            Exited flags = markExited(ws, id, generation, end.exit(), false);
            if (flags == null) {
                releasePty(ptyId);
                return;
            }
            if (flags.stoppedByUser() || !def.mode().equals("service") || isClosing(ws)) {
                queueSettlement(ws, id, generation);
                break;
            }
            if (ranForMs < TOO_FAST_MS) {
                emitSeparator(ws, id, "Exited too quickly (" + ranForMs + "ms) — not restarting. Check your configuration.");
                break;
            }
            if (flags.restartCount() >= AUTO_RESTART_MAX_RETRIES) {
                break;
            }
            Managed m = scripts.get(key(ws, id));
            if (m == null) {
                return;
            }
            long attempt;
            synchronized (m) {
                if (m.generation != generation) {
                    return;
                }
                m.state.restartCount++;
                m.state.status = "restarting";
                attempt = m.state.restartCount;
                emitState(ws, id, m.state);
            }
            try {
                Thread.sleep(AUTO_RESTART_DELAY);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            synchronized (m) {
                if (scripts.get(key(ws, id)) != m || m.generation != generation) {
                    return;
                }
                if (m.stoppedByUser || isClosing(ws)) {
                    break;
                }
            }
            emitSeparator(ws, id, "Restarting (attempt " + attempt + "/" + AUTO_RESTART_MAX_RETRIES + ")");
        }
        if (prev != null) {
            releasePty(prev);
        }
        recordResult(ws, id, generation, false, false);
        queueSettlement(ws, id, generation);
    }

    // ---- start / stop / restart ---------------------------------------------------------------

    private Map<String, Object> startReply(Managed m, String id) {
        String run;
        synchronized (m) {
            run = m.state.runId;
        }
        return reply(id, run, run != null);
    }

    /** {@code script.start}: a live script is a no-op. */
    private Map<String, Object> start(Params p) {
        if (p.raw().get("secretEnv") != null) {
            throw RpcException.invalidParams("secretEnv is only available to agents through ws.script.start / ws.script.run");
        }
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        Map<String, Object> out = startAs(ws, id, StartKind.CLIENT, null);
        return out;
    }

    /** Start a command-mode script with per-run {@code secretEnv} (#4680). */
    Map<String, Object> startWithSecrets(String ws, String id, ScriptSecretRun secrets) {
        return startAs(ws, id, StartKind.CLIENT, secrets);
    }

    enum StartKind {
        CLIENT,
        AUTO_START,
        RESTORE
    }

    private Map<String, Object> startAs(String ws, String id, StartKind kind) {
        return startAs(ws, id, kind, null);
    }

    /** {@code start_as}: null when a daemon start launched nothing. */
    private Map<String, Object> startAs(String ws, String id, StartKind kind,
            ScriptSecretRun secrets) {
        Managed m = ensureKnown(ws, id);
        if (secrets != null) {
            if (!"command".equals(m.def.mode())) {
                throw RpcException.invalidParams("secretEnv is only supported on command-mode scripts, not service scripts");
            }
            if (live(m)) {
                throw RpcException.invalidParams("script is already running; stop it before starting a run with secretEnv");
            }
            var hr = homeRuns;
            if (hr != null && hr.isHomed(ws)) {
                throw RpcException.invalidParams("secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link");
            }
        } else if (kind == StartKind.CLIENT && live(m)) {
            return startReply(m, id);
        }
        ReentrantLock lock = definitionLock(id);
        lock.lock();
        try {
            requireLaunchOpen(ws);
            if (kind != StartKind.CLIENT && !acceptsAutoStart(ws)) {
                return null;
            }
            m = scripts.get(key(ws, id));
            if (m == null) {
                throw notFound(id);
            }
            if (secrets != null) {
                if (!"command".equals(m.def.mode())) {
                    throw RpcException.invalidParams("secretEnv is only supported on command-mode scripts, not service scripts");
                }
                if (live(m)) {
                    throw RpcException.invalidParams("script is already running; stop it before starting a run with secretEnv");
                }
                var hr = homeRuns;
                if (hr != null && hr.isHomed(ws)) {
                    throw RpcException.invalidParams("secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link");
                }
            } else if (live(m)) {
                return startReply(m, id);
            }
            if (kind == StartKind.RESTORE && !bootStartEligible(m)) {
                return reply(id, null, false);
            }
            finishPreviousLocked(ws, id);
            prepareAdmission(ws, id, false,
                    kind == StartKind.CLIENT ? userStarter() : null);
            return startInner(ws, id, kind == StartKind.RESTORE, secrets);
        } finally {
            lock.unlock();
        }
    }

    private boolean acceptsAutoStart(String ws) {
        return store.tx(db -> store.findWorkspace(db, ws))
                    .map(w ->
                            !w.archived() && !"Retired".equals(w.str("status")) && !"Deleted".equals(w.str("status")))
                    .orElse(false);
    }

    static boolean bootStartEligible(Managed m) {
        synchronized (m) {
            return !m.stoppedByUser
                    && m.def.archivedAt() == null
                    && (Boolean.TRUE.equals(m.state.previouslyRunning) || Boolean.TRUE.equals(m.def.autoStart()));
        }
    }

    private Map<String, Object> startInner(String ws, String id, boolean restoring) {
        return startInner(ws, id, restoring, null);
    }

    private Map<String, Object> startInner(String ws, String id, boolean restoring,
            ScriptSecretRun secrets) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            throw notFound(id);
        }
        synchronized (m) {
            if (restoring && !bootStartEligible(m)) {
                return reply(id, null, false);
            }
            if (m.state.status.equals("running") || m.state.status.equals("starting")) {
                return reply(id, m.state.runId, m.state.runId != null);
            }
            m.stoppedByUser = false;
            m.generation = GENERATIONS.getAndIncrement();
            m.runGeneration = m.generation;
            m.pendingResult = null;
            m.cancellation = null;
            boolean launching = !m.state.status.equals("restarting");
            if (launching) {
                m.state.status = "starting";
                m.state.pid = null;
                m.state.startedAt = null;
                m.state.exitCode = null;
                m.state.exitReason = null;
                m.state.stoppedAt = null;
                m.state.error = null;
                m.state.detectedUrl = null;
            }
            ScriptDef def = m.def;
            long generation = m.generation;
            boolean restore = restoring;
            m.supervisor = Thread.ofVirtual()
                    .name("script-" + id)
                    .unstarted(() -> {
                        if (launching) {
                            emitStateFor(ws, id, generation);
                        }
                        supervise(ws, id, def, generation, restore, secrets);
                    });
            m.supervisor.start();
            return reply(id, m.state.runId, true);
        }
    }

    private Map<String, Object> stop(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        ReentrantLock lock = definitionLock(id);
        lock.lock();
        try {
            Managed m = scripts.get(key(ws, id));
            boolean liveNow = m != null && live(m) && m.pendingResult == null;
            if (!liveNow) {
                files.refuseIfRetired(ws);
            }
            ensureKnownLocked(ws, id);
            return stopInner(ws, id, true, "cancelled by script.stop");
        } finally {
            lock.unlock();
        }
    }

    /** {@code stop_inner_reason}: caller holds the definition lock. */
    private Map<String, Object> stopInner(String ws, String id, boolean retire,
            String reason) {
        Managed m = scripts.get(key(ws, id));
        if (m == null) {
            throw notFound(id);
        }
        Thread handle;
        Long ptyId;
        boolean wasRunning;
        CountDownLatch runDone;
        synchronized (m) {
            m.stoppedByUser = true;
            m.cancellation = m.runId != null && m.pendingResult == null
                    ? reason
                    : null;
            handle = m.supervisor;
            m.supervisor = null;
            ptyId = m.ptyId;
            wasRunning = m.state.status.equals("running");
            runDone = m.runReserved;
        }
        if (ptyId != null) {
            pty.kill(ptyId);
        }
        join(handle);
        if (runDone != null) {
            await(runDone);
            synchronized (m) {
                if (m.state.status.equals("running") && m.state.pid == null) {
                    m.state = m.state.cleared();
                }
            }
        }
        if (!wasRunning) {
            RuntimeState settled = null;
            boolean dismissed;
            synchronized (m) {
                String previous = m.state.status;
                if (!m.state.status.equals("running")) {
                    m.state.status = "idle";
                }
                dismissed = m.state.previouslyRunning != null;
                m.state.previouslyRunning = null;
                if (m.lostAtDaemonStop) {
                    m.lostAtDaemonStop = false;
                    m.state = m.state.cleared();
                    dismissed = true;
                }
                if (dismissed || !previous.equals(m.state.status)) {
                    settled = m.state.copy();
                }
            }
            if (settled != null) {
                if (dismissed) {
                    persistWasRunning(ws, id, false);
                }
                emitState(ws, id, settled);
            }
        }
        if (retire) {
            Long generation;
            synchronized (m) {
                generation = m.runId != null && m.pendingResult == null
                        ? m.generation
                        : null;
            }
            if (generation != null) {
                recordResult(ws, id, generation, false, false);
            }
            finishPreviousLocked(ws, id);
            String unsettled;
            synchronized (m) {
                unsettled = m.runningAtShutdown ? null : m.runId;
            }
            if (unsettled != null) {
                var latest = store.tx(db -> store.latestScriptRun(db, ws, id));
                if (latest.isPresent() && latest.get()
                        .token()
                        .equals(unsettled)
                        && latest.get().result() == null) {
                    throw RpcException.internal("stopped script run has not durably settled");
                }
            }
        }
        persistWasRunning(ws, id, false);
        return reply(id, null, false);
    }

    private Map<String, Object> restart(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        ReentrantLock lock = definitionLock(id);
        lock.lock();
        try {
            requireLaunchOpen(ws);
            ensureKnownLocked(ws, id);
            stopInner(ws, id, true, "cancelled by script.stop");
            prepareAdmission(ws, id, true, userStarter());
            Managed m = scripts.get(key(ws, id));
            synchronized (m) {
                m.state.restartCount = 0;
                m.stoppedByUser = false;
                m.state.status = "restarting";
                emitState(ws, id, m.state);
            }
            return startInner(ws, id, false);
        } finally {
            lock.unlock();
        }
    }

    // ---- status / output ----------------------------------------------------------------------

    private Map<String, Object> status(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        Managed m = ensureKnown(ws, id);
        synchronized (m) {
            return m.state.toWire();
        }
    }

    private Object outputMethod(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        Map<String, Object> raw = p.raw();
        Long maxLines = optInt(raw, "maxLines");
        Managed m = ensureKnown(ws, id);
        String run;
        synchronized (m) {
            run = m.state.runId;
        }
        Boolean paginateParam = raw.get("paginate") instanceof Boolean b ? b : null;
        String token = raw.get("nextToken") instanceof String t ? t : null;
        if (Boolean.TRUE.equals(raw.get("cursor"))) {
            if (Boolean.TRUE.equals(paginateParam) || token != null) {
                throw RpcException.invalidParams("cursor cannot be combined with paginate or nextToken");
            }
            return outputCursor(ws, id, run, maxLines);
        }
        boolean paginate = Boolean.TRUE.equals(paginateParam) || token != null;
        if (run == null) {
            return paginate ? TerminalText.paginateTextLines("", maxLines, token) : "No output yet.";
        }
        if (paginate) {
            return output.paginate(ws, id, run, maxLines, token);
        }
        int lineCount = ScriptRuns.clampLineCount(maxLines, 100);
        var tail = output.tail(ws, id, run, lineCount);
        // intentd answers "No output yet." whenever the tail is blank, so
        // maxLines: 1 hid every log ending in a newline (bug #32): only a
        // blank log has no output.
        if (tail == null || SetContentRules.trimUnicode(tail.text()).isEmpty() && output.blank(ws, id, run)) {
            return "No output yet.";
        }
        return ScriptRuns.formatOutputTail(tail.text(), tail.totalLines(), lineCount);
    }

    private Map<String, Object> outputCursor(String ws, String id, String run,
            Long maxLines) {
        var out = new LinkedHashMap<String, Object>();
        out.put("runId", run);
        out.put("daemonBootId", pty.daemonBootId());
        if (run == null) {
            out.put("data", "");
            out.put("startOffset", "0");
            out.put("endOffset", "0");
            out.put("logStartOffset", "0");
            out.put("totalLines", 0L);
            return out;
        }
        var t = output.cursorTail(ws, id, run, ScriptRuns.clampLineCount(maxLines, 100), OUTPUT_CURSOR_MAX_BYTES);
        out.put("data", t == null ? "" : Base64.getEncoder().encodeToString(t.bytes()));
        out.put("startOffset", Long.toString(t == null ? 0 : t.start()));
        out.put("endOffset", Long.toString(t == null ? 0 : t.end()));
        out.put("logStartOffset", Long.toString(t == null ? 0 : t.logStart()));
        out.put("totalLines", (long) (t == null ? 0 : t.totalLines()));
        return out;
    }

    /** The router's {@code opt_int}: an integer, or a float cast (saturating). */
    static Long optInt(Map<String, Object> raw, String name) {
        Object v = raw.get(name);
        if (v instanceof Long l) {
            return l;
        }
        return v instanceof Number n ? (long) n.doubleValue() : null;
    }

    /** {@code run_log_text}: the run log's newest 512 KiB. */
    private String runLogText(String ws, String id, String run) {
        if (run == null) {
            return "";
        }
        try {
            byte[] bytes = output.tailBytes(ws, id, run, RUN_RESULT_OUTPUT_BYTES);
            return bytes == null ? "" : new String(bytes, StandardCharsets.UTF_8);
        } catch (RuntimeException e) {
            LOG.warning("script run output read failed: " + e);
            return "";
        }
    }

    // ---- script.run ---------------------------------------------------------------------------

    /**
     * {@code script.run}: run a command to completion (optional timeout) and
     * return its exit code and output.
     */
    private Map<String, Object> run(Params p) {
        if (p.raw().get("secretEnv") != null) {
            throw RpcException.invalidParams("secretEnv is only available to agents through ws.script.start / ws.script.run");
        }
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        Long maxLines = optInt(p.raw(), "maxLines");
        Long timeoutSeconds = optInt(p.raw(), "timeoutSeconds");
        if (timeoutSeconds == null) {
            timeoutSeconds = optInt(p.raw(), "timeout");
        }
        return runInner(ws, id, maxLines, timeoutSeconds, null);
    }

    /**
     * Run a command-mode script to completion with per-run {@code secretEnv}
     * (#4680).
     */
    Map<String, Object> runWithSecrets(String ws, String id, Long maxLines,
            Long timeoutSeconds, ScriptSecretRun secrets) {
        return runInner(ws, id, maxLines, timeoutSeconds, secrets);
    }

    private Map<String, Object> runInner(String ws, String id, Long maxLines,
            Long timeoutSeconds, ScriptSecretRun secrets) {
        Managed m = ensureKnown(ws, id);
        if (secrets != null) {
            if (!"command".equals(m.def.mode())) {
                throw RpcException.invalidParams("secretEnv is only supported on command-mode scripts, not service scripts");
            }
            if (live(m)) {
                throw RpcException.invalidParams("script is already running; stop it before starting a run with secretEnv");
            }
            var hr = homeRuns;
            if (hr != null && hr.isHomed(ws)) {
                throw RpcException.invalidParams("secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link");
            }
        } else if (live(m)) {
            return warning(ALREADY_RUNNING);
        }
        ReentrantLock lock = definitionLock(id);
        ScriptDef def;
        RuntimeState prev;
        long generation;
        CountDownLatch reserved;
        lock.lock();
        try {
            m = scripts.get(key(ws, id));
            if (m == null) {
                throw notFound(id);
            }
            if (secrets != null) {
                if (!"command".equals(m.def.mode())) {
                    throw RpcException.invalidParams("secretEnv is only supported on command-mode scripts, not service scripts");
                }
                if (live(m)) {
                    throw RpcException.invalidParams("script is already running; stop it before starting a run with secretEnv");
                }
                var hr = homeRuns;
                if (hr != null && hr.isHomed(ws)) {
                    throw RpcException.invalidParams("secretEnv is not supported for scripts running on a remote workspace home; secret values never cross the node link");
                }
            } else if (live(m)) {
                return warning(ALREADY_RUNNING);
            }
            boolean mayWrite;
            synchronized (m) {
                mayWrite = m.def.mode().equals("service")
                           || m.def.archivedAt() != null
                           || m.runId != null
                           || m.pendingResult != null;
            }
            if (mayWrite || isClosing(ws)) {
                requireLaunchOpen(ws);
            }
            finishPreviousLocked(ws, id);
            setArchive(ws, id, null);
            synchronized (m) {
                if (m.def.mode().equals("service")) {
                    if (secrets != null) {
                        throw RpcException.invalidParams("secretEnv is only supported on command-mode scripts, not service scripts");
                    }
                    return warning("Script is a service; use script.start instead of script.run.");
                }
                if (m.state.status.equals("running") || m.state.status.equals("starting")) {
                    if (secrets != null) {
                        throw RpcException.invalidParams("script is already running; stop it before starting a run with secretEnv");
                    }
                    return warning(ALREADY_RUNNING);
                }
                prev = m.state.copy();
                m.state.status = "running";
                m.state.pid = null;
                m.state.exitCode = null;
                m.state.exitReason = null;
                m.state.error = null;
                m.state.startedAt = null;
                m.state.stoppedAt = null;
                m.stoppedByUser = false;
                m.generation = GENERATIONS.getAndIncrement();
                m.pendingResult = null;
                m.cancellation = null;
                m.runReserved = new CountDownLatch(1);
                reserved = m.runReserved;
                def = m.def;
                generation = m.generation;
            }
            try {
                prepareAdmission(ws, id, false, userStarter());
            } catch (RuntimeException e) {
                releaseReservation(m, generation, prev);
                throw e;
            }
        } finally {
            lock.unlock();
        }
        String runId;
        synchronized (m) {
            runId = m.state.runId;
        }
        long ptyId;
        try {
            ptyId = spawnMonitored(ws, id, generation, def, resolveCwd(ws, def),
                    secrets);
        } catch (RpcException e) {
            fail(ws, id, generation, errorText(e), false);
            releaseLease(m, generation, reserved);
            throw e;
        }
        Exit exit = null;
        boolean timedOut = false;
        try {
            if (!markRunning(ws, id, generation, ptyId, true)) {
                releasePty(ptyId);
            } else {
                Long deadline = timeoutSeconds != null && timeoutSeconds > 0
                        ? System.nanoTime() + Math.min(timeoutSeconds, Long.MAX_VALUE / 2_000_000_000L) * 1_000_000_000L
                        : null;
                RunEnd end = runOne(ws, id, generation, ptyId, false, deadline);
                if (end.timedOut()) {
                    pty.kill(ptyId);
                    timedOut = true;
                }
                exit = tryExit(ptyId);
                if (exit == null && !timedOut) {
                    exit = end.exit();
                }
                markExited(ws, id, generation, exit, timedOut);
                releasePty(ptyId);
            }
        } finally {
            releaseLease(m, generation, reserved);
        }
        settle(ws, id, generation);
        String out = runLogText(ws, id, runId);
        if (maxLines != null && maxLines > 0) {
            out = ScriptRuns.lastNLines(out, (int) Math.min(maxLines, Integer.MAX_VALUE));
        }
        return ScriptRuns.runResult(terminalExitCode(exit), out, timedOut);
    }

    /** {@code RunLease} drop: the run is no longer reserved. */
    private static void releaseLease(Managed m, long generation, CountDownLatch reserved) {
        synchronized (m) {
            if (m.generation == generation && m.runReserved == reserved) {
                m.runReserved = null;
            }
        }
        reserved.countDown();
    }

    /** {@code RunReservation} drop before a launch: restore the prior state. */
    private static void releaseReservation(Managed m, long generation, RuntimeState prev) {
        synchronized (m) {
            if (m.generation != generation) {
                return;
            }
            if (m.state.status.equals("running")) {
                String runId = m.state.runId;
                var startedBy = m.state.startedBy;
                m.state = m.stoppedByUser ? new RuntimeState() : prev.copy();
                m.state.runId = runId;
                m.state.startedBy = startedBy;
            }
            if (m.runReserved != null) {
                m.runReserved.countDown();
                m.runReserved = null;
            }
        }
    }

    private Map<String, Object> remove(Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        files.refuseIfRetired(ws);
        if (!store.tx(db -> store.scriptWorkspace(db, id))
                  .map(ws::equals)
                  .orElse(false)) {
            throw notFound(id);
        }
        var gone = definitionGone;
        if (gone != null) {
            gone.accept(ws, id);
        }
        ReentrantLock definition = definitionLock(id);
        definition.lock();
        Managed m;
        try {
            m = ensureKnownLocked(ws, id);
            if (m.runId != null) {
                stopInner(ws, id, true, "cancelled by definition removal");
            }
            store.tx(db -> store.removeScript(db, ws, id));
            m = scripts.remove(key(ws, id));
            if (m == null) {
                throw notFound(id);
            }
            teardown(m);
            try {
                output.deleteScript(ws, id);
            } catch (IOException | RuntimeException e) {
                LOG.warning("script output delete failed: " + ws + "/" + id + ": " + e);
            }
        } finally {
            definition.unlock();
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", id);
        data.put("action", "removed");
        data.put("purpose", m.def.purpose());
        events.publish("script:changed", ws, data);
        refreshScriptsRunning(ws);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("scriptId", id);
        return out;
    }
}
