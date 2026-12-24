package dev.intentapp.intentd.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ScriptMonitors.Options;
import dev.intentapp.intentd.service.ScriptService.RuntimeState;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.ScriptDef;

/**
 * Remote agents' machine runs of saved scripts (scripts.md "Scripts of remote
 * agents (remoteScripts: 1)"; node-link.md "Saved scripts (nodeProtocol 8)").
 * The definitions stay on the backend; when a remote agent starts a script,
 * the process runs on its machine in its checkout, driven by {@code
 * scriptStart} / {@code scriptStop} frames, and the backend keeps that run's
 * state, output and {@code lastRun}. Each remote agent has at most one machine
 * run per script. A service run is restarted by this supervisor (one second
 * after an exit it did not ask for), each process with a new {@code spawnId}.
 */
final class MachineScripts {
    /** What a machine run needs from the link to its machine. */
    interface Link {
        /**
         * The negotiated protocol of the machine's link, connecting on demand;
         * throws when unreachable.
         */
        int protocol(String nodeId);

        /** Sends a script frame to the machine; false when the link is down. */
        boolean send(String nodeId, Map<String, Object> frame);
    }

    /** Most output kept per machine run, in memory (the newest bytes). */
    static final int OUTPUT_CAP = 4 * 1024 * 1024;

    static final long STOP_WAIT_MS = 10_000;

    final class Run {
        final String workspaceId;
        final String scriptId;
        final String agentId;
        final String nodeId;
        volatile ScriptDef def;
        final RuntimeState state = new RuntimeState();
        volatile String spawnId;
        volatile boolean stoppedByUser;
        final StringBuilder output = new StringBuilder();
        volatile Map<String, Object> lastRun;
        final Object exited = new Object();

        Run(String workspaceId, String scriptId, String agentId,
            String nodeId) {
            this.workspaceId = workspaceId;
            this.scriptId = scriptId;
            this.agentId = agentId;
            this.nodeId = nodeId;
        }

        boolean live() {
            return List.of("starting", "running", "restarting").contains(state.status);
        }

        Map<String, Object> entry() {
            var m = new LinkedHashMap<String, Object>();
            m.put("remoteAgentId", agentId);
            m.put("nodeId", nodeId);
            synchronized (this) {
                m.put("runtime", state.toWire());
            }
            if (lastRun != null) {
                m.put("lastRun", lastRun);
            }
            return m;
        }
    }

    private final Map<List<String>, Run> runs = new ConcurrentHashMap<>();
    private final ScriptService scripts;
    private final EventBus events;
    private final Link link;

    MachineScripts(ScriptService scripts, EventBus events, Link link) {
        this.scripts = scripts;
        this.events = events;
        this.link = link;
        ScriptService.definitionGone = this::definitionGone;
        ScriptService.machineRunCall = this::appCall;
        ScriptService.machineRuns = (ws, id) -> {
            var out = new ArrayList<Object>();
            for (var r : runs.values()) {
                if (r.workspaceId.equals(ws) && r.scriptId.equals(id)) {
                    out.add(r.entry());
                }
            }
            return out;
        };
        ScriptService.machineCommandRunning = this::workspaceCommandRunning;
    }

    boolean workspaceCommandRunning(String ws) {
        for (var r : runs.values()) {
            ScriptDef def = r.def;
            if (r.workspaceId.equals(ws)
                    && def != null
                    && "command".equals(def.mode())
                    && r.live()) {
                return true;
            }
        }
        return false;
    }

    private static List<String> key(String ws, String scriptId, String agentId) {
        return List.of(ws, scriptId, agentId);
    }

    /**
     * The calling remote agent's {@code ws.script.*} frame; null when the frame
     * is not about a run.
     */
    Object call(String ws, String agentId, String nodeId,
                boolean secretsEffective, String method, Map<?, ?> a) {
        if (a.get("remoteAgentId") instanceof String other && !other.equals(agentId)) {
            throw new HostError("remote-script-not-owned: a remote agent can only address its own machine runs");
        }
        String rest = method.substring("script.".length());
        return switch (rest) {
            case "start" -> start(ws, agentId, nodeId, scriptId(a), false,
                    parseSecretEnvForRemote(secretsEffective, a.get("secretEnv")));
            case "restart" -> {
                if (a.get("secretEnv") != null) {
                    throw new HostError("secretEnv is not supported by ws.script.restart; use ws.script.start(scriptId, { secretEnv }) on a command-mode script");
                }
                yield start(ws, agentId, nodeId, scriptId(a), true,
                        List.of());
            }
            case "stop" -> stop(ws, agentId, scriptId(a));
            case "status" -> status(ws, agentId, scriptId(a));
            case "output" -> output(ws, agentId, scriptId(a),
                    a.get("maxLines") instanceof Long n ? n : null);
            case "run" -> run(ws, agentId, nodeId, scriptId(a), a,
                    parseSecretEnvForRemote(secretsEffective, a.get("secretEnv")));
            case "monitor" -> monitor(ws, agentId, scriptId(a), a);
            case "monitors", "monitorsPage" -> monitorList(ws, agentId);
            case "monitorDetails" -> monitorRow(ws, agentId, monitorId(a));
            case "unmonitor" -> unmonitor(ws, agentId, monitorId(a));
            default -> null;
        };
    }

    private static List<String[]> parseSecretEnvForRemote(boolean secretsEffective, Object secretEnv) {
        if (secretEnv == null) {
            return List.of();
        }
        if (!secretsEffective) {
            throw new HostError("script: secretEnv is unavailable — " + AgentBindings.SECRET_REQUESTS_UNAVAILABLE);
        }
        try {
            return SecretRequests.parseSecretEnv(secretEnv);
        } catch (RpcException e) {
            throw new HostError(AgentBindings.errorText(e));
        }
    }

    /** The app or a local agent addressing a remote agent's existing machine run. */
    private Object appCall(String method, Params p) {
        String ws = GitService.requireWorkspace(p);
        String id = GitService.requireStr(p, "scriptId");
        String agentId = (String) p.raw().get("remoteAgentId");
        var r = runs.get(key(ws, id, agentId));
        if (r == null) {
            throw RpcException.invalidParams("not found: no machine run of script " + id + " for agent " + agentId);
        }
        try {
            return switch (method) {
                case "stop" -> stop(ws, agentId, id);
                case "restart" -> start(ws, agentId, r.nodeId, id, true,
                        List.of());
                case "status" -> status(ws, agentId, id);
                default -> output(ws, agentId, id,
                        p.raw().get("maxLines") instanceof Long n ? n : null);
            };
        } catch (HostError e) {
            throw RpcException.invalidParams(e.getMessage());
        }
    }

    // ---- monitors on machine runs (scripts.md "Wakes of machine-run monitors") -------------------

    /**
     * Delivers a machine-run monitor's wake to its owner as an ordinary queued
     * message.
     */
    interface Waker {
        void wake(String workspaceId, String agentId, String text,
                  Map<String, Object> metadata);
    }

    volatile Waker waker;

    /**
     * A machine-run monitor, in memory only: one per run, owned by the run's
     * agent.
     */
    private final class Monitor {
        final Map<String, Object> row = new LinkedHashMap<>();
        final Run run;
        final Pattern pattern;
        final Long lineCount;
        long observed;
        volatile boolean ended;
        Thread timer;

        Monitor(Run run, Pattern pattern, Long lineCount) {
            this.run = run;
            this.pattern = pattern;
            this.lineCount = lineCount;
        }
    }

    private final Map<String, Monitor> monitors = new ConcurrentHashMap<>();
    private final AtomicBoolean shuttingDown = new AtomicBoolean();

    boolean hasActiveRunsOrMonitors() {
        return !monitors.isEmpty() || !runs.isEmpty();
    }

    /**
     * #4198: on graceful daemon shutdown, latch out new monitor registrations
     * and persist active machine-run monitors as {@code script_notification_job}
     * rows so they wake their owner after restart.
     */
    void shutdownAll(Store store) {
        if (!shuttingDown.compareAndSet(false, true)) {
            return;
        }
        var active = List.copyOf(monitors.values());
        monitors.clear();
        for (var m : active) {
            synchronized (m) {
                if (m.ended) {
                    continue;
                }
                m.ended = true;
            }
            if (m.timer != null) {
                m.timer.interrupt();
            }
            if (store == null) {
                continue;
            }
            m.row.put("state", "failed");
            m.row.put("reason", "daemon-restarted");
            m.row.put("settledAt", Ids.now());
            var md = ScriptMonitors.wakeMetadata(m.row);
            md.put("remoteAgentId", m.row.get("remoteAgentId"));
            md.put("nodeId", m.row.get("nodeId"));
            String text = ScriptMonitors.wakeText(m.row).replace("Script " + m.row.get("scriptName"), "Script " + m.row.get("scriptName") + " on machine " + m.row.get("nodeId"));
            String now = Ids.now();
            try {
                store.tx(
                        db -> store.exec(
                                db,
                                "INSERT OR IGNORE INTO script_notification_job" + " (id, workspace_id, monitor_id, owner_agent_id, message_text, metadata_json, status, attempts, created_at, updated_at)" + " VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)",
                                "snj-" + UUID.randomUUID(),
                                m.row.get("workspaceId"),
                                m.row.get("monitorId"),
                                m.row.get("agentId"),
                                text,
                                Json.write(md),
                                now,
                                now));
            } catch (Exception ignored) {
                // Best-effort persistence during shutdown.
            }
        }
    }

    private static String monitorId(Map<?, ?> a) {
        if (a.get("monitorId") instanceof String id && !id.isEmpty()) {
            return id;
        }
        throw new HostError("monitorId is required");
    }

    private Map<String, Object> monitor(String ws, String agentId, String id,
            Map<?, ?> a) {
        Options options;
        try {
            options = ScriptMonitors.parseOptions(a);
        } catch (RpcException e) {
            throw new HostError(e.getMessage());
        }
        var r = run(ws, agentId, id);
        for (var m : monitors.values()) {
            if (m.run == r && !m.ended) {
                if (options.run() != null && !options.run().equals(m.row.get("runId"))) {
                    throw new HostError("runId differs from the active monitor");
                }
                return Map.of("ok", true, "monitor", new LinkedHashMap<>(m.row));
            }
        }
        if (options.run() != null && !options.run().equals(r.state.runId)) {
            throw new HostError("runId is unavailable");
        }
        if (!r.live()) {
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", false);
            out.put("refused", true);
            out.put("reason", "run-finished");
            out.put("scriptId", id);
            out.put("runId", r.state.runId);
            return out;
        }
        var m = new Monitor(r, options.pattern(), options.count());
        String now = Ids.now();
        m.row.put("monitorId", "monitor-" + UUID.randomUUID());
        m.row.put("workspaceId", ws);
        m.row.put("agentId", agentId);
        m.row.put("scriptId", id);
        m.row.put("runId", r.state.runId);
        m.row.put("scriptName", r.def.name());
        m.row.put("mode", r.def.mode());
        m.row.put("remoteAgentId", agentId);
        m.row.put("nodeId", r.nodeId);
        m.row.put("state", "active");
        m.row.put("createdAt", now);
        m.row.put("expiresAt",
                Ids.iso(Instant.now().plusMillis(options.ttl())));
        if (options.text() != null) {
            m.row.put("outputPattern", options.text());
        }
        monitors.put((String) m.row.get("monitorId"), m);
        m.timer = Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(options.ttl());
            } catch (InterruptedException e) {
                return;
            }
            end(m, "ttl-expired", "expired", null);
        });
        return Map.of("ok", true, "monitor", new LinkedHashMap<>(m.row));
    }

    private Map<String, Object> monitorList(String ws, String agentId) {
        var rows = new ArrayList<Object>();
        for (var m : monitors.values()) {
            if (!m.ended && m.row.get("workspaceId").equals(ws) && m.row.get("agentId").equals(agentId)) {
                rows.add(new LinkedHashMap<>(m.row));
            }
        }
        return Map.of("monitors", rows);
    }

    private Map<String, Object> monitorRow(String ws, String agentId, String monitorId) {
        var m = monitors.get(monitorId);
        if (m == null || !m.row.get("workspaceId").equals(ws) || !m.row.get("agentId").equals(agentId)) {
            throw new HostError("not found: script monitor " + monitorId);
        }
        return new LinkedHashMap<>(m.row);
    }

    private Map<String, Object> unmonitor(String ws, String agentId, String monitorId) {
        monitorRow(ws, agentId, monitorId);
        var m = monitors.remove(monitorId);
        boolean cancelled = m != null && !m.ended;
        if (m != null) {
            m.ended = true;
            if (m.timer != null) {
                m.timer.interrupt();
            }
        }
        return Map.of("ok", true, "cancelled", cancelled);
    }

    /**
     * Ends a monitor once with its wake: {@code finished}, {@code ttl-expired}
     * or {@code output-match}.
     */
    private void end(Monitor m, String reason, String state,
                     Map<String, Object> trigger) {
        synchronized (m) {
            if (m.ended) {
                return;
            }
            m.ended = true;
        }
        monitors.remove((String) m.row.get("monitorId"));
        if (m.timer != null && Thread.currentThread() != m.timer) {
            m.timer.interrupt();
        }
        m.row.put("state", state);
        m.row.put("reason", reason);
        m.row.put("settledAt", Ids.now());
        if (reason.equals("finished")) {
            var r = m.run;
            var result = new LinkedHashMap<String, Object>();
            synchronized (r) {
                result.put("outcome",
                        r.stoppedByUser
                                ? "cancelled"
                                : r.state.exitCode != null && r.state.exitCode == 0
                                        ? "succeeded"
                                        : "failed");
                if (r.state.exitCode != null) {
                    result.put("exitCode", r.state.exitCode);
                }
                if (r.state.startedAt != null) {
                    result.put("startedAt", r.state.startedAt);
                }
                if (r.state.stoppedAt != null) {
                    result.put("stoppedAt", r.state.stoppedAt);
                }
            }
            m.row.put("result", result);
        }
        if (trigger != null) {
            m.row.put("trigger", trigger);
        }
        var w = waker;
        if (w != null) {
            var md = ScriptMonitors.wakeMetadata(m.row);
            md.put("remoteAgentId", m.row.get("remoteAgentId"));
            md.put("nodeId", m.row.get("nodeId"));
            String text = ScriptMonitors.wakeText(m.row).replace("Script " + m.row.get("scriptName"), "Script " + m.row.get("scriptName") + " on machine " + m.row.get("nodeId"));
            w.wake((String) m.row.get("workspaceId"), (String) m.row.get("agentId"),
                    text, md);
        }
    }

    /** New output of a run: an output-pattern monitor matches it line by line. */
    private void observeOutput(Run r, String data) {
        for (var m : monitors.values()) {
            if (m.run != r || m.ended) {
                continue;
            }
            for (String line : data.split("\n")) {
                m.observed++;
                if (m.pattern != null && m.pattern.matcher(line).find()) {
                    var trigger = new LinkedHashMap<String, Object>();
                    trigger.put("observedLineCount", m.observed);
                    trigger.put("matchedLine", line.length() > 4096 ? line.substring(0, 4096) : line);
                    end(m, "output-match", "triggered", trigger);
                    break;
                }
                if (m.lineCount != null && m.observed >= m.lineCount) {
                    var trigger = new LinkedHashMap<String, Object>();
                    trigger.put("observedLineCount", m.observed);
                    end(m, "output-match", "triggered", trigger);
                    break;
                }
            }
        }
    }

    /**
     * The run ended (exit, stop, restart, removal): its monitor wakes once with
     * {@code finished}.
     */
    private void runEnded(Run r) {
        for (var m : List.copyOf(monitors.values())) {
            if (m.run == r) {
                end(m, "finished", "finished", null);
            }
        }
    }

    private static String scriptId(Map<?, ?> a) {
        if (a.get("scriptId") instanceof String id && !id.isEmpty()) {
            return id;
        }
        throw new HostError("scriptId is required");
    }

    private ScriptDef definition(String ws, String id) {
        var m = scripts.ensureKnown(ws, id);
        if (m == null || m.def == null) {
            throw new HostError("not found: script " + id);
        }
        return m.def;
    }

    private Run run(String ws, String agentId, String id) {
        var r = runs.get(key(ws, id, agentId));
        if (r == null) {
            throw new HostError("not found: script " + id);
        }
        return r;
    }

    private Map<String, Object> start(String ws, String agentId, String nodeId,
            String id, boolean restart, List<String[]> secretEnv) {
        var def = definition(ws, id);
        boolean hasSecrets = secretEnv != null && !secretEnv.isEmpty();
        if (hasSecrets && !"command".equals(def.mode())) {
            throw new HostError("secretEnv is only supported on command-mode scripts, not service scripts");
        }
        int protocol;
        try {
            protocol = link.protocol(nodeId);
        } catch (RuntimeException e) {
            throw new HostError("machine-unreachable: " + e.getMessage());
        }
        if (protocol < RemoteRouting.SCRIPT_PROTOCOL) {
            throw new HostError("machine-update-required: the agent's machine needs an update to run saved scripts");
        }
        if (hasSecrets && protocol < RemoteRouting.SCRIPT_SECRETS_PROTOCOL) {
            throw new HostError("machine-update-required: Passing secretEnv to ws.script.start / ws.script.run needs the machine on a newer Intent.");
        }
        var r = runs.computeIfAbsent(key(ws, id, agentId), k -> new Run(ws, id, agentId, nodeId));
        if (r.live()) {
            if (hasSecrets) {
                throw new HostError("script is already running; stop it before starting a run with secretEnv");
            }
            if (!restart) {
                return reply(id, r.state.runId);
            }
            stopProcess(r);
        }
        synchronized (r) {
            r.def = def;
            r.stoppedByUser = false;
            r.output.setLength(0);
            reset(r.state);
            r.state.runId = "run-" + UUID.randomUUID();
            r.state.status = "starting";
            r.state.startedBy = Map.of("kind", "agent", "agentId", agentId);
        }
        spawn(r, secretEnv);
        changed(r);
        return reply(id, r.state.runId);
    }

    private static void reset(RuntimeState state) {
        state.pid = null;
        state.exitCode = null;
        state.startedAt = null;
        state.stoppedAt = null;
        state.restartCount = 0;
        state.error = null;
        state.detectedUrl = null;
        state.exitReason = null;
    }

    private static Map<String, Object> reply(String id, String runId) {
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("scriptId", id);
        if (runId != null) {
            out.put("runId", runId);
        }
        return out;
    }

    private void spawn(Run r) {
        spawn(r, List.of());
    }

    private void spawn(Run r, List<String[]> secretEnv) {
        var def = r.def;
        String spawnId = UUID.randomUUID().toString();
        r.spawnId = spawnId;
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "scriptStart");
        frame.put("agentId", r.agentId);
        frame.put("scriptId", r.scriptId);
        frame.put("spawnId", spawnId);
        frame.put("command", def.command());
        frame.put("mode", def.mode());
        if (def.cwd() != null && !def.cwd().isEmpty()) {
            frame.put("cwd", def.cwd());
        }
        if (def.env() != null && !def.env().isEmpty()) {
            var env = new ArrayList<Object>();
            def.env().forEach((k, v) -> env.add(Map.of("key", k, "value", v)));
            frame.put("env", env);
        }
        if (secretEnv != null && !secretEnv.isEmpty()) {
            var se = new ArrayList<Object>(secretEnv.size());
            for (String[] pair : secretEnv) {
                var item = new LinkedHashMap<String, Object>();
                item.put("variable", pair[0]);
                item.put("secretName", pair[1]);
                se.add(item);
            }
            frame.put("secretEnv", se);
        }
        if (!link.send(r.nodeId, frame)) {
            exited(r, spawnId, null, "remote-script-lost: the link to the machine is down");
        }
    }

    /** A script frame from the machine {@code nodeId}. */
    void onFrame(String nodeId, Map<String, Object> f) {
        if (!(f.get("agentId") instanceof String agentId) || !(f.get("scriptId") instanceof String id) || !(f.get("spawnId") instanceof String spawnId)) {
            return;
        }
        Run r = null;
        for (var candidate : runs.values()) {
            if (candidate.agentId.equals(agentId) && candidate.scriptId.equals(id) && candidate.nodeId.equals(nodeId)) {
                r = candidate;
            }
        }
        if (r == null || !spawnId.equals(r.spawnId)) {
            return;
        }
        switch (String.valueOf(f.get("type"))) {
            case "scriptStarted" -> {
                synchronized (r) {
                    r.state.status = "running";
                    r.state.pid = f.get("pid") instanceof Long pid ? pid : null;
                    r.state.startedAt = Ids.now();
                }
                changed(r);
            }
            case "scriptOutput" -> {
                if (f.get("data") instanceof String data) {
                    synchronized (r) {
                        r.output.append(data);
                        if (r.output.length() > OUTPUT_CAP) {
                            r.output.delete(0, r.output.length() - OUTPUT_CAP);
                        }
                        if (r.state.detectedUrl == null) {
                            r.state.detectedUrl = ScriptRuns.findLocalUrl(data);
                        }
                    }
                    observeOutput(r, data);
                }
            }
            case "scriptExited" -> exited(
                    r,
                    spawnId,
                    f.get("exitCode") instanceof Long code ? code : null,
                    f.get("error") instanceof String e ? e : null,
                    // nodeProtocol 20: the machine's workload memory limit killed a process of the run.
                    "memoryLimit".equals(f.get("exitReason")) ? "memoryLimit" : null);
            default -> {}
        }
    }

    private void exited(Run r, String spawnId, Long exitCode,
                        String error) {
        exited(r, spawnId, exitCode, error, null);
    }

    private void exited(Run r, String spawnId, Long exitCode,
                        String error, String exitReason) {
        boolean restart;
        synchronized (r) {
            if (!spawnId.equals(r.spawnId)) {
                return;
            }
            r.spawnId = null;
            r.state.status = "exited";
            r.state.exitCode = exitCode != null ? exitCode : -1L;
            r.state.error = exitCode != null
                    ? null
                    : error != null ? error : "remote-script-lost: the machine reported no exit code";
            r.state.stoppedAt = Ids.now();
            r.state.pid = null;
            r.state.exitReason = exitCode != null && exitCode == 0
                    ? null
                    : exitReason;
            restart = "service".equals(r.def.mode())
                      && !r.stoppedByUser
                      && (error == null || !error.startsWith("node-script-"))
                      && (error == null || !error.startsWith("remote-script-lost"));
            if ("command".equals(r.def.mode())) {
                var last = new LinkedHashMap<String, Object>();
                last.put("outcome",
                        r.stoppedByUser ? "cancelled" : r.state.exitCode == 0 ? "succeeded" : "failed");
                last.put("exitCode", r.state.exitCode);
                if (r.state.startedAt != null) {
                    last.put("startedAt", r.state.startedAt);
                }
                last.put("stoppedAt", r.state.stoppedAt);
                if (r.state.error != null) {
                    last.put("error", r.state.error);
                }
                if (r.state.exitReason != null) {
                    last.put("exitReason", r.state.exitReason);
                }
                r.lastRun = last;
            }
            if (restart) {
                r.state.status = "restarting";
                r.state.restartCount++;
            }
            r.notifyAll();
        }
        changed(r);
        if (!restart) {
            runEnded(r);
        }
        if (restart) {
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(ScriptService.AUTO_RESTART_DELAY.toMillis());
                } catch (InterruptedException e) {
                    return;
                }
                synchronized (r) {
                    if (!"restarting".equals(r.state.status) || r.stoppedByUser) {
                        return;
                    }
                }
                spawn(r);
            });
        }
    }

    private void stopProcess(Run r) {
        String spawnId;
        synchronized (r) {
            r.stoppedByUser = true;
            spawnId = r.spawnId;
            if (spawnId == null) {
                r.state.status = "exited";
                r.notifyAll();
                return;
            }
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "scriptStop");
        frame.put("agentId", r.agentId);
        frame.put("scriptId", r.scriptId);
        frame.put("spawnId", spawnId);
        if (link.send(r.nodeId, frame)) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(STOP_WAIT_MS);
            synchronized (r) {
                while (spawnId.equals(r.spawnId) && System.nanoTime() < deadline) {
                    try {
                        r.wait(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        exited(r, spawnId, null, "remote-script-lost: the machine did not acknowledge the stop");
    }

    private Map<String, Object> stop(String ws, String agentId, String id) {
        var r = runs.get(key(ws, id, agentId));
        if (r == null) {
            definition(ws, id);
            return reply(id, null);
        }
        if (r.live()) {
            stopProcess(r);
        } else {
            // Dismiss a stopped run: its entry leaves the rows.
            runs.remove(key(ws, id, agentId), r);
        }
        changed(r);
        return reply(id, null);
    }

    private Map<String, Object> status(String ws, String agentId, String id) {
        var r = run(ws, agentId, id);
        synchronized (r) {
            return r.state.toWire();
        }
    }

    private String output(String ws, String agentId, String id,
                          Long maxLines) {
        var r = runs.get(key(ws, id, agentId));
        if (r == null) {
            definition(ws, id);
            return "No output yet.";
        }
        String text;
        synchronized (r) {
            text = r.output.toString();
        }
        if (text.isEmpty()) {
            return "No output yet.";
        }
        int n = ScriptRuns.clampLineCount(maxLines, 100);
        int total = text.split("\n", -1).length;
        return ScriptRuns.formatOutputTail(ScriptRuns.lastNLines(text, n), total, n);
    }

    private Map<String, Object> run(String ws, String agentId, String nodeId,
            String id, Map<?, ?> a, List<String[]> secretEnv) {
        long timeout = a.get("timeoutSeconds") instanceof Long t
                ? t
                : a.get("timeout") instanceof Long t2 ? t2 : 300;
        boolean hasSecrets = secretEnv != null && !secretEnv.isEmpty();
        start(ws, agentId, nodeId, id, !hasSecrets,
                secretEnv);
        var r = run(ws, agentId, id);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeout);
        boolean timedOut = false;
        synchronized (r) {
            while (!"exited".equals(r.state.status)) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    timedOut = true;
                    break;
                }
                try {
                    r.wait(Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        if (timedOut) {
            stopProcess(r);
        }
        int n = ScriptRuns.clampLineCount(a.get("maxLines") instanceof Long m ? m : null, 100);
        String text;
        synchronized (r) {
            text = ScriptRuns.lastNLines(r.output.toString(), n);
        }
        return ScriptRuns.runResult(r.state.exitCode == null ? -1 : r.state.exitCode, text, timedOut);
    }

    /**
     * The link to {@code nodeId} dropped: every live run on it ends with {@code
     * remote-script-lost:}.
     */
    void lost(String nodeId) {
        for (var r : runs.values()) {
            if (r.nodeId.equals(nodeId) && r.live()) {
                synchronized (r) {
                    r.stoppedByUser = true;
                }
                String spawnId = r.spawnId;
                if (spawnId != null) {
                    exited(r, spawnId, null, "remote-script-lost: the link to the machine closed");
                }
            }
        }
    }

    /**
     * The agent ended for good (its final stop was acknowledged): its machine
     * runs are settled and dropped.
     */
    void agentGone(String agentId) {
        var affected = new LinkedHashSet<String>();
        for (var r : List.copyOf(runs.values())) {
            if (r.agentId.equals(agentId)) {
                String spawnId = r.spawnId;
                if (spawnId != null) {
                    synchronized (r) {
                        r.stoppedByUser = true;
                    }
                    exited(r, spawnId, null, "remote-script-lost: the agent was stopped for good");
                }
                runs.remove(key(r.workspaceId, r.scriptId, agentId), r);
                affected.add(r.workspaceId);
            }
        }
        for (String ws : affected) {
            scripts.refreshScriptsRunning(ws);
        }
    }

    /**
     * A changed or removed definition: every machine run of it stops and its
     * entries go.
     */
    void definitionGone(String ws, String id) {
        boolean removed = false;
        for (var r : List.copyOf(runs.values())) {
            if (r.workspaceId.equals(ws) && r.scriptId.equals(id)) {
                if (r.live()) {
                    stopProcess(r);
                }
                runs.remove(key(ws, id, r.agentId), r);
                removed = true;
            }
        }
        if (removed) {
            scripts.refreshScriptsRunning(ws);
        }
    }

    private void changed(Run r) {
        var data = new LinkedHashMap<String, Object>();
        data.put("scriptId", r.scriptId);
        data.put("remoteAgentId", r.agentId);
        data.put("nodeId", r.nodeId);
        synchronized (r) {
            data.put("state", r.state.toWire());
        }
        events.publish("script:state", r.workspaceId, data);
        scripts.refreshScriptsRunning(r.workspaceId);
    }
}
