package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.lang.System.Logger.Level;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.event.EventBus.Subscription;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AcpConnection.Failure;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentPreview.Preview;
import dev.intentapp.intentd.service.AgentRuntime.ProviderReturnHooks;
import dev.intentapp.intentd.service.AgentRuntime.QuotaFailover;
import dev.intentapp.intentd.service.AgentRuntime.RemoteFailoverRefused;
import dev.intentapp.intentd.service.AgentRuntime.Transcript;
import dev.intentapp.intentd.service.AgentTmp.Removal;
import dev.intentapp.intentd.service.AgentWorkers.Projection;
import dev.intentapp.intentd.service.CloudStarts.Admitted;
import dev.intentapp.intentd.service.Harness.TurnEnvelope;
import dev.intentapp.intentd.service.Pagination.Newest;
import dev.intentapp.intentd.service.ProviderReturn.State;
import dev.intentapp.intentd.service.UnslothServers.ServerStatus;
import dev.intentapp.intentd.service.WorkspaceService.InitialAgents;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * Agent sessions (intentd {@code agent_ops.rs} / {@code agent_manager.rs}),
 * first slice: {@code agent.create} (explicit provider / model or the
 * settings default provider; no initial message), {@code agent.get} and
 * {@code agent.list} over the stored rows, and {@code agent:created}. Live
 * sessions (spawn, turns) come in the next slices.
 */
public final class AgentService {
    /**
     * {@code with_chief_cwd_root}: the Assistant's provider spawn folder,
     * emptied now.
     */
    public static void useChiefCwd(Path dir) {
        AgentRuntime.useChiefCwd(dir);
    }

    static final String HARNESS_VERSION = "3.24";
    static final List<String> FEATURE_KEYS = List.of(
            "backgroundHooks",
            "hostExec",
            "scripts",
            "terminalAccess",
            "browserAutomation",
            "desktopControl",
            "richChatBlocks",
            "structuredQuestions",
            "secretRequests",
            "attentionRequests",
            "stateSnapshot",
            "prMonitor",
            "taskGraph",
            "peerAgents",
            "mcpTools");

    final Store store;
    private final EventBus events;
    private volatile SettingsService settings;
    volatile GitService git;
    final AgentRuntime runtime;

    /** The note service the agent's {@code ws.note.*} bindings read through. */
    public void useNotes(NoteService notes) {
        runtime.notes = notes;
    }

    /**
     * The event-subscription registry ({@code ws.event.subscribe}, the delete /
     * retire teardown).
     */
    /**
     * The live queue entries of an agent (the waiting probe of completion
     * delivery).
     */
    List<Map<String, Object>> queueSnapshot(String agentId) {
        return queue.snapshot(agentId);
    }

    /**
     * Starts the completion-watch registry ({@code ws.agent.watch}) and
     * rehydrates it.
     */
    public void startWatches() {
        WorkspaceService.backgroundTasksRunning = runtime::seedBackgroundTasks;
        runtime.watches = new CompletionWatches(store, events, this, runtime);
        runtime.watches.healOnStartup();
        runtime.watches.rehydrateGroups();
    }

    /** Late wiring: {@code ws.script.monitor}. */
    public void useScriptMonitors(ScriptMonitors monitors) {
        runtime.scriptMonitors = monitors;
    }

    /**
     * Late wiring: {@code ws.script.start} / {@code ws.script.run} with per-run
     * {@code secretEnv}.
     */
    public void useScripts(ScriptService scripts) {
        runtime.scripts = scripts;
    }

    /** Late wiring: {@code ws.primitive.addAgentAction}. */
    public void usePrimitives(PrimitiveService primitives) {
        runtime.primitives = primitives;
    }

    /**
     * Late wiring: desktop control ({@code ws.desktop.*}, the snapshot state,
     * terminations).
     */
    public void useDesktop(DesktopControl desktop) {
        runtime.desktop = desktop;
    }

    /**
     * {@code desktop_terminate_agent}: a stopped, retired, reported or deleted
     * agent ends its control.
     */
    void terminateDesktop(String agentId) {
        DesktopControl d = runtime.desktop;
        if (d != null) {
            d.terminateAgent(agentId);
        }
    }

    /** The session's effective {@code agentFeatures.desktopControl}. */
    boolean desktopFeature(Session s) {
        return runtime.feature(s, "desktopControl");
    }

    /** Whether workspace {@code ws} is archived. */
    boolean workspaceArchived(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT archived FROM workspace WHERE id = ?", ws));
        return !rows.isEmpty() && rows.getFirst().get("archived") instanceof Number n && n.longValue() != 0;
    }

    /**
     * The archive sweep ({@code archive_workspace} tail, {@code
     * agent_resources}) and the unarchive drain kick: on archive, busy agents
     * of the workspace are interrupted (not the calling agent), their hooks and
     * PR monitors are cancelled silently, and each owner gets ONE notice naming
     * what was cancelled, parked behind the archived gate until the workspace
     * is active again; on unarchive, parked queues drain. A turn starting in an
     * archived workspace unarchives it ({@code autoUnarchive}).
     */
    public void useArchiveSweeps(WorkspaceService workspaces) {
        runtime.autoUnarchive = (ws, s) -> workspaces.autoUnarchive(ws, s.id, s.name);
        workspaces.onArchive(this::archiveSweep);
        workspaces.onUnarchive(ws -> Thread.ofVirtual().start(() -> {
            for (var r : store.tx(db -> store.rows(db, "SELECT id FROM agent_session WHERE workspace_id = ?", ws))) {
                var s = load((String) r.get("id"));
                if (s != null) {
                    runtime.drain(s);
                }
            }
        }));
    }

    void archiveSweep(String ws) {
        String caller = CallerAgent.id();
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM agent_session WHERE workspace_id = ?", ws))) {
            String id = (String) r.get("id");
            if (!id.equals(caller) && runtime.isBusy(id)) {
                try {
                    runtime.interrupt(id);
                } catch (RuntimeException e) {
                    System.getLogger("intentd.archive").log(Level.WARNING, "archive sweep: interrupt failed: " + e.getMessage());
                }
            }
        }
        var hooksByOwner = new TreeMap<String, List<String[]>>();
        var hookService = runtime.hooks;
        if (hookService != null) {
            for (var h : hookService.cancelWorkspaceHooks(ws)) {
                if (h.get("agentId") instanceof String owner) {
                    hooksByOwner.computeIfAbsent(owner, k -> new ArrayList<>()).add(new String[] {String.valueOf(h.get("name")), String.valueOf(h.get("hookId"))});
                }
            }
        }
        var monitorsByOwner = new TreeMap<String, List<String[]>>();
        var monitors = prMonitors;
        if (monitors != null) {
            for (var m : monitors.cancelWorkspaceMonitors(ws)) {
                monitorsByOwner.computeIfAbsent(m.agentId(), k -> new ArrayList<>()).add(new String[] {m.label(), m.monitorId()});
            }
        }
        var owners = new TreeSet<String>();
        owners.addAll(hooksByOwner.keySet());
        owners.addAll(monitorsByOwner.keySet());
        for (String owner : owners) {
            var hs = hooksByOwner.getOrDefault(owner, List.of());
            var ms = monitorsByOwner.getOrDefault(owner, List.of());
            var items = new ArrayList<String>();
            hs.forEach(h -> items.add("hook \"" + h[0] + "\" (" + h[1] + ")"));
            ms.forEach(m -> items.add("PR monitor " + m[0]));
            var reArm = new ArrayList<String>();
            if (!hs.isEmpty()) {
                reArm.add("ws.hook.get(hookId) recovers a hook's script for ws.hook.schedule");
            }
            if (!ms.isEmpty()) {
                reArm.add("ws.pr.monitor re-registers a PR");
            }
            String notice = "[SYSTEM NOTICE] This workspace was archived and has since been unarchived. While it was archived, "
                    + (items.size() == 1 ? "this background watch was cancelled and was NOT resumed" : "these background watches were cancelled and were NOT resumed")
                    + ": "
                    + String.join(", ", items)
                    + ". If a condition still matters, re-arm it: "
                    + String.join("; ", reArm)
                    + ".";
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put("type", "workspace_archive_wake");
            metadata.put("hookIds",
                    hs.stream()
                      .map(h -> h[1])
                      .toList());
            metadata.put("prMonitorIds",
                    ms.stream()
                      .map(m -> m[1])
                      .toList());
            try {
                var s = load(owner);
                deliverWake(s == null ? ws : s.workspaceId, owner, notice,
                        metadata, null);
            } catch (RuntimeException e) {
                System.getLogger("intentd.archive").log(Level.WARNING, "archive sweep: consolidated watch-cancel wake delivery failed: " + e.getMessage());
            }
        }
    }

    /** A system message on a terminal agent's conversation, without a turn. */
    void appendSystemMessage(String agentId, String message, Map<String, Object> metadata) {
        runtime.appendMessage(agentId, "msg-" + UUID.randomUUID(), "system", message, metadata,
                Ids.now());
    }

    /** Late wiring: {@code ws.browser.*}. */
    public void useBrowserTabs(BrowserTabs browserTabs) {
        runtime.browserTabs = browserTabs;
    }

    /** Late wiring: {@code ws.host.exec}. */
    public void useHostExec(HostExec hostExec) {
        runtime.hostExec = hostExec;
    }

    /**
     * Interrupted-agent recovery: heal sessions a daemon stop left mid-turn,
     * register {@code agent.listInterrupted} / {@code
     * agent.resolveInterrupted}, and run the resume-on-start policy.
     */
    /** The interrupted-agent recovery, once {@link #startInterrupted} ran. */
    private volatile InterruptedAgents interruptedAgents;

    /**
     * {@code resume_suspend_interrupted_agents}: resumes only the pending
     * {@code system_suspend} rows (never ones a user left pending for another
     * reason); a session with no provider session id stays pending for a
     * manual retry. A concurrent resume of the same row is the expected dedupe.
     */
    public int resumeSuspendInterrupted() {
        var ia = interruptedAgents;
        if (ia == null) {
            return 0;
        }
        int resumed = 0;
        for (var r : store.tx(db -> store.rows(db, "SELECT i.agent_id, s.acp_session_id FROM interrupted_agent i LEFT JOIN agent_session s ON s.id = i.agent_id WHERE i.resolution = 'pending' AND i.reason = 'system_suspend' ORDER BY i.interrupted_at"))) {
            String id = (String) r.get("agent_id");
            if (r.get("acp_session_id") == null) {
                Logger.getLogger(AgentService.class.getName()).info("wake-resume: no resumable acpSessionId; leaving pending for manual retry: " + id);
                continue;
            }
            try {
                ia.resume(id);
                resumed++;
                Logger.getLogger(AgentService.class.getName()).info("wake-resume: resumed suspend-interrupted agent " + id);
            } catch (RuntimeException e) {
                Logger.getLogger(AgentService.class.getName()).fine("wake-resume: resume skipped (already resolved or transient failure): " + id + ": " + e.getMessage());
            }
        }
        return resumed;
    }

    /**
     * The host suspend detector ({@code wakeResume.enabled}): sleep-induced
     * turn failures enroll for resume, and each wake (debounced 2 s) resumes
     * them.
     */
    public void useSuspendTracker(SuspendTracker tracker) {
        runtime.suspend = tracker;
        var pending = new AtomicBoolean();
        tracker.onResume(len -> {
            if (!pending.compareAndSet(false, true)) {
                return; // a sweep is already scheduled: wake flaps coalesce
            }
            Thread.ofVirtual()
                    .name("wake-resume")
                    .start(() -> {
                        try {
                            Thread.sleep(2000);
                        } catch (InterruptedException e) {
                            return;
                        } finally {
                            pending.set(false);
                        }
                        resumeSuspendInterrupted();
                    });
        });
    }

    public void startInterrupted(Router router) {
        var interrupted = new InterruptedAgents(store, events, this, runtime);
        interruptedAgents = interrupted;
        int healed = interrupted.healOnStartup();
        if (healed > 0) {
            System.getLogger("intentd.interrupted").log(Level.INFO, "healed " + healed + " interrupted agent session(s)");
        }
        interrupted.register(router);
        interrupted.startupResume(runtime.setting.apply("agents.resumeInterruptedOnStart"));
    }

    /** Wires background hooks ({@code hook.*}) and resumes active hooks. */
    public HookService startHooks() {
        var hooks = new HookService(store, events, this, runtime);
        runtime.hooks = hooks;
        int resumed = hooks.rehydrate();
        if (resumed > 0) {
            System.getLogger("intentd.hooks").log(Level.INFO, "resumed " + resumed + " background hook(s)");
        }
        return hooks;
    }

    // ---- agent.delegate (agent_ops.rs agent_delegate_op) -------------------------------------

    static final long MAX_DELEGATION_DEPTH = 2;
    static final long MAX_DELEGATION_DEPTH_LIMIT = 10;
    static final long DEFAULT_MAX_SUB_AGENTS = 50;

    /** Live {@code agents.maxDelegationDepth} setting (0..=10, default 2). */
    long maxDelegationDepth() {
        Object raw = runtime.setting.apply("agents.maxDelegationDepth");
        if (raw instanceof Number n) {
            long v = n.longValue();
            return Math.max(0L, Math.min(MAX_DELEGATION_DEPTH_LIMIT, v));
        }
        return MAX_DELEGATION_DEPTH;
    }

    /** Live {@code agents.maxSubAgents} setting (min 1, default 50, #4668). */
    long maxSubAgents() {
        Object raw = runtime.setting.apply("agents.maxSubAgents");
        if (raw instanceof Number n && n.longValue() >= 1) {
            return n.longValue();
        }
        return DEFAULT_MAX_SUB_AGENTS;
    }

    /**
     * Enforces {@code agents.maxSubAgents} on live direct sub-agents per parent
     * (#4668).
     */
    void enforceMaxSubAgents(String ws, String parent) {
        long cap = maxSubAgents();
        var rows = store.tx(db -> store.rows(db, "SELECT COUNT(*) AS n FROM agent_session WHERE workspace_id = ? AND parent_agent_id = ? AND status <> 'deleted' AND retired_at IS NULL",
                ws, parent));
        long live = rows.isEmpty() ? 0L : ((Number) rows.getFirst().get("n"))
                .longValue();
        if (live >= cap) {
            throw RpcException.invalidParams("invalid params: Cannot create sub-agent: this parent already has " + live + " live sub-agents, at the `agents.maxSubAgents` cap (" + cap + "). Retire or delete a sub-agent, or raise the cap in settings.");
        }
    }

    private static String firstNonEmpty(Object v) {
        if (!(v instanceof String s)) {
            return null;
        }
        String t = SkillService.rustTrim(s);
        return t.isEmpty() ? null : t;
    }

    /**
     * {@code truncate_agent_name}: over 100 UTF-16 units → the first 97 (no
     * split pair) + "...".
     */
    static String truncateAgentName(String name) {
        if (name.length() <= 100) {
            return name;
        }
        int cut = 97;
        if (Character.isHighSurrogate(name.charAt(cut - 1))) {
            cut--;
        }
        return name.substring(0, cut) + "...";
    }

    /** Harness v1 {@code delegation_first_message} (unchanged through 3.17). */
    static String delegationFirstMessage(String body, String title, String noteId) {
        String preamble = "**Your Task Note:** \""
                + title
                + "\" (ID: "
                + noteId
                + ")\n"
                + "This note is your workspace for this task. Update it with your progress, findings, and deliverables.\n"
                + "\n"
                + "**SCOPE: Complete THIS task only.** When done, mark it complete and end your session. Do not pick up "
                + "other tasks.";
        return body != null && !body.isEmpty()
                ? body + "\n\n---\n" + preamble
                : preamble;
    }

    /**
     * {@code inheritable_parent_provider}: the parent's provider when it is a
     * plain (not profile-qualified), registered, enabled provider.
     */
    private String inheritableParentProvider(String parent) {
        var rows = store.tx(db -> store.rows(db, "SELECT provider, metadata FROM agent_session WHERE id = ?", parent));
        if (rows.isEmpty()
                || !(rows.getFirst().get("provider") instanceof String provider)
                || SkillService.rustTrim(provider).isEmpty()
                || provider.contains("@")
                || provider(provider) == null) {
            return null;
        }
        if (providerDisabled(provider)) {
            return null;
        }
        return provider;
    }

    /**
     * {@code agent_delegate_op} for one task: the child's first message
     * (instructions, task text or the task note, plus the task-note
     * preamble), depth / scope / occupancy guards, create with the parent,
     * task and delegation metadata, assign the task, arm the parent's
     * completion watch, start the child's turn. Not ported: batches
     * ({@code tasks}), {@code waitMode: "after_all"} groups, placement.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> delegate(String ws, Map<String, Object> in, String parent) {
        if ("cow".equals(in.get("isolation"))) {
            throw RpcException.invalidParams("invalid params: isolation \"cow\" was removed; per-agent copy-on-write " + "sandboxes are retired and agents that are not placed on a remote machine work in the workspace " + "checkout");
        }
        if (in.containsKey("greedy")) {
            throw RpcException.invalidParams("invalid params: agent.delegate: greedy was removed; delegate a held task " + "individually to force it past the conflict hold");
        }
        if (in.get("placement") != null && remoteAgents == null) {
            throw RpcException.unsupported("agent.delegate placement: remote machines are not available in this daemon");
        }
        if (in.containsKey("isolated") && in.get("isolated") != null && !(in.get("isolated") instanceof Boolean)) {
            throw RpcException.invalidParams("invalid params: isolated must be a boolean");
        }
        if (in.get("tasks") != null) {
            throw RpcException.unsupported("agent.delegate tasks (batch delegation) is not available in this daemon yet");
        }

        String taskNoteId = in.get("taskNoteId") instanceof String t
                ? t
                : in.get("noteId") instanceof String n ? n : null;
        String taskTextMsg = firstNonEmpty(in.get("taskText"));
        String message = firstNonEmpty(in.get("agentInstructions"));
        if (message == null) {
            message = taskTextMsg;
        }
        if (taskNoteId == null && message == null) {
            throw RpcException.invalidParams("invalid params: agent.delegate requires taskNoteId, taskText, or agentInstructions");
        }
        Map<String, Object> metadata;
        if (parent != null) {
            metadata = new LinkedHashMap<>();
            metadata.put("type", "agent_message");
            metadata.put("fromAgentId", parent);
            var pn = store.tx(db -> store.rows(db, "SELECT name FROM agent_session WHERE id = ?", parent));
            metadata.put("fromAgentName", pn.isEmpty() ? null : pn.getFirst().get("name"));
        } else {
            metadata = stampPrincipalAttribution(null);
        }
        NoteRow note = null;
        if (taskNoteId != null) {
            String nid = taskNoteId;
            note = store.tx(db -> store.findNote(db, ws, nid)).orElseThrow(() -> RpcException.invalidParams("invalid params: agent.delegate: task note not found in this workspace: " + nid));
        }
        if (message == null && note != null) {
            message = firstNonEmpty(note.content());
            if (message == null) {
                message = firstNonEmpty(note.title());
            }
        }
        if (note != null) {
            String title = firstNonEmpty(note.title());
            message = delegationFirstMessage(message, title == null ? "" : title, taskNoteId);
        }
        String childName = taskTextMsg != null
                ? taskTextMsg
                : note != null ? firstNonEmpty(note.title()) : null;
        if (childName != null) {
            childName = truncateAgentName(childName);
        }
        Map<String, Object> parentRow = null;
        if (parent != null) {
            var rows = store.tx(db -> store.rows(db, "SELECT name, status, workspace_id, delegation_depth FROM agent_session WHERE id = ?", parent));
            parentRow = rows.isEmpty() ? null : rows.getFirst();
        }
        long parentDepth = parentRow != null && parentRow.get("delegation_depth") instanceof Number d
                ? d.longValue()
                : 0;
        long maxDepth = maxDelegationDepth();
        if (parent != null && parentDepth >= maxDepth) {
            throw RpcException.invalidParams("invalid params: Cannot delegate task: maximum delegation depth (" + maxDepth + ") reached. You are at depth " + parentDepth + ". Please complete this task directly instead of delegating further.");
        }
        if (parent != null) {
            enforceMaxSubAgents(ws, parent);
        }
        boolean parentDeleted = parentRow != null && "deleted".equals(parentRow.get("status"));
        if (parentRow != null && !parentDeleted) {
            CompletionWatches.checkWatchScope((String) parentRow.get("workspace_id"), ws);
        }
        if (!Boolean.TRUE.equals(in.get("force")) && note != null) {
            TaskMeta task = TaskMeta.parse(note.taskJson());
            if (task != null && !task.status().equals("complete") && !task.status().equals("cancelled")) {
                var live = store.tx(db -> TaskWriteService.liveAssignee(store, db, task.assignedAgentIds()));
                if (live != null) {
                    throw RpcException.invalidParams("invalid params: Task is already being worked by agent "
                            + live.get("id")
                            + " (\""
                            + live.get("name")
                            + "\"). Use agent.sendToTask or "
                            + "agent.wakeOrCreate to reach the existing agent, or pass force: true to intentionally add a "
                            + "second agent.");
                }
            }
        }
        String specialist = in.get("specialist") instanceof String sp ? sp : null;
        String model = in.get("model") instanceof String mo ? mo : null;
        String provider = in.get("provider") instanceof String pr ? pr : null;
        if (provider == null && parent != null) {
            boolean specialistProvider = false;
            if (model == null && specialist != null && specialists != null) {
                Path wp = workspacePath(ws);
                String canonical = specialists.canonicalIdOrErr(specialist, wp);
                specialistProvider = specialists.resolve(canonical, wp) instanceof Map<?, ?> def && def.get("codingAgent") instanceof String coding && !coding.isEmpty();
            }
            if (!specialistProvider) {
                provider = inheritableParentProvider(parent);
            }
        }
        var extra = new LinkedHashMap<String, Object>();
        if (parent != null) {
            extra.put("delegationDepth", parentDepth + 1);
        }
        if (message != null) {
            extra.put("initialMessage", message);
        }
        extra.put("isBackground", true);
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", ws);
        if (childName != null) {
            p.put("name", childName);
        }
        p.put("nameExplicitlySet", false);
        if (model != null) {
            p.put("model", model);
        }
        if (specialist != null) {
            p.put("specialistId", specialist);
        }
        if (provider != null) {
            p.put("provider", provider);
        }
        if (in.get("reasoningEffort") instanceof String effort) {
            p.put("reasoningEffort", effort);
        }
        if (in.get("placement") != null) {
            p.put("placement", in.get("placement"));
        }
        if (Boolean.TRUE.equals(in.get("isolated"))) {
            p.put("isolated", true);
        }
        p.put("metadata", extra);
        Boolean skip = Boolean.TRUE.equals(in.get("skipAutoCommit")) ? Boolean.TRUE : null;
        var created = create(p, parent, taskNoteId, skip);
        var agent = (Map<String, Object>) created.get("agent");
        String childId = (String) agent.get("id");
        if (taskNoteId != null && runtime.router != null) {
            var ap = new LinkedHashMap<String, Object>();
            ap.put("workspaceId", ws);
            ap.put("noteId", taskNoteId);
            ap.put("agentId", childId);
            ap.put("force", true);
            try {
                runtime.router.call("task.assignAgent", ap, null);
            } catch (RuntimeException e) {
                // intentd ignores the assignment result
            }
        }
        if (parent != null && !parentDeleted && runtime.watches != null) {
            String home = parentRow != null ? (String) parentRow.get("workspace_id") : ws;
            String parentName = parentRow != null ? String.valueOf(parentRow.get("name")) : "";
            if ("after_all".equals(in.get("waitMode"))) {
                String gid = runtime.watches.getOrCreateGroup(home, parent);
                runtime.watches.enrollChild(gid, childId);
                runtime.watches.registerGrouped(home, ws, parent, parentName, childId, gid);
            } else {
                runtime.watches.register(home, ws, parent, parentName, childId, false);
            }
            runtime.watches.publishSubscriptionsChanged(home, parent);
        }
        if (message != null) {
            try {
                deliverWake(ws, childId, message, metadata, null);
            } catch (RuntimeException e) {
                System.getLogger("intentd.delegate").log(Level.WARNING, "delegate: failed to start child turn for " + childId + ": " + e.getMessage());
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", childId);
        out.put("name", agent.get("name"));
        if (agent.get("provider") instanceof String prov) {
            out.put("provider", prov);
        }
        return out;
    }

    // ---- agent.reportToParent (agent_ops.rs agent_report_to_parent_op) ------------------------

    static final String REPORT_DEBOUNCE_HOLD_KIND = "report-debounce";

    /** Harness v1 {@code report_to_parent_wake} (unchanged through 3.17). */
    static String reportToParentWake(String name, String id, String report,
            boolean watchConsumed) {
        String text = "[WORKSPACE EVENTS] Child agent " + name + " (" + id + ") reported. Report: " + report;
        if (watchConsumed) {
            text += " NOTE: this report consumed your one-shot watch on this agent — it will NOT fire again on " + "completion (failure/deletion still deliver). Call ws.agent.watch(\"" + id + "\") again to be woken at its next completion.";
        }
        return text;
    }

    /**
     * {@code agent_report_to_parent_op}: persist the completion report,
     * {@code agent:updated}, move the linked task to {@code review_required},
     * and wake the parent with the report — held for the debounce window
     * ({@code agents.reportToParentDebounceSeconds}, default 30) so a child
     * that settles inside it produces one combined wake.
     */
    Map<String, Object> reportToParent(String ws, Object report, String caller) {
        if (caller == null) {
            throw RpcException.internal("report_to_parent is only available to delegated agents");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT name, workspace_id, parent_agent_id, task_note_id FROM agent_session WHERE id = ?", caller));
        if (rows.isEmpty() || !ws.equals(rows.getFirst().get("workspace_id"))) {
            throw RpcException.notFound("not found: agent session " + caller);
        }
        terminateDesktop(caller);
        var row = rows.getFirst();
        if (!(row.get("parent_agent_id") instanceof String parent)) {
            throw RpcException.internal("report_to_parent is only available to delegated agents");
        }
        String name = String.valueOf(row.get("name"));
        String reportText = report instanceof String str ? str : Json.write(report);
        long reportLen = reportText.codePointCount(0, reportText.length());
        String savedAt = Ids.now();
        store.tx(db -> store.exec(db, "UPDATE agent_session SET completion_report = ?, completion_report_timestamp = ?, " + "updated_at = ? WHERE id = ?",
                reportText, savedAt, savedAt, caller));
        var s = load(caller);
        if (s != null) {
            s.completionReport = reportText;
            s.completionReportTimestamp = savedAt;
            s.updatedAt = savedAt;
        }
        var updated = new LinkedHashMap<String, Object>();
        updated.put("agentId", caller);
        updated.put("completionReportLength", reportLen);
        events.publishSession("agent:updated", ws, caller, updated);
        if (row.get("task_note_id") instanceof String noteId && runtime.router != null) {
            var note = store.tx(db -> store.findNote(db, ws, noteId));
            TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
            if (task != null && !List.of("complete", "cancelled", "review_required").contains(task.status())) {
                var p = new LinkedHashMap<String, Object>();
                p.put("workspaceId", ws);
                p.put("noteId", noteId);
                p.put("status", "review_required");
                try {
                    CallerAgent.runAs(caller, () -> runtime.router.call("task.updateNoteStatus", p, null));
                } catch (RuntimeException e) {
                    System.getLogger("intentd.report").log(Level.WARNING, "failed to transition linked task status: " + e.getMessage());
                }
            }
        }
        if (runtime.watches != null && runtime.watches.childInUndeliveredGroup(parent, caller)) {
            var grouped = new LinkedHashMap<String, Object>();
            grouped.put("ok", true);
            grouped.put("parentAgentId", parent);
            grouped.put("reportLength", reportLen);
            grouped.put("savedAt", savedAt);
            return grouped;
        }
        boolean armed = runtime.watches != null && runtime.watches.forChild(caller)
                .stream()
                .anyMatch(w -> w.groupId() == null && w.parentAgentId().equals(parent));
        String wake = reportToParentWake(name, caller, reportText, false);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", caller);
        data.put("agentName", name);
        data.put("completionReport", reportText);
        data.put("report", reportText);
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", caller);
        actor.put("name", name);
        var ev = new LinkedHashMap<String, Object>();
        ev.put("id", UUID.randomUUID().toString());
        ev.put("type", "agent:reportToParent");
        ev.put("timestamp", savedAt);
        ev.put("data", data);
        ev.put("actor", actor);
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", "event_notification");
        metadata.put("eventCount", 1L);
        metadata.put("eventTypes", new ArrayList<Object>(List.of("agent:reportToParent")));
        metadata.put("events", new ArrayList<Object>(List.of(ev)));
        if (armed) {
            metadata.put("watchStillArmed", true);
        }
        long debounce = setting("agents.reportToParentDebounceSeconds") instanceof Number n ? n.longValue() : 30;
        var parentRows = store.tx(db -> store.rows(db, "SELECT workspace_id FROM agent_session WHERE id = ?", parent));
        String parentWs = parentRows.isEmpty() ? ws : (String) parentRows.getFirst().get("workspace_id");
        if (debounce > 0) {
            String holdUntil = Ids.iso(Instant.now().plusMillis(debounce * 1000));
            var held = queue.enqueueHeld(parent, wake, metadata, REPORT_DEBOUNCE_HOLD_KIND, holdUntil, caller);
            queue.persistAndPublish(parent, parentWs);
            armHoldRelease(parent, parentWs, held.entry().id, holdUntil);
            if (runtime.watches != null) {
                runtime.watches.stampDeliveredReport(parent, caller, savedAt);
            }
        } else {
            try {
                deliverWake(parentWs, parent, wake, metadata, null);
                if (runtime.watches != null) {
                    runtime.watches.stampDeliveredReport(parent, caller, savedAt);
                }
            } catch (RuntimeException e) {
                System.getLogger("intentd.report").log(Level.WARNING, "failed to deliver reportToParent progress wake to " + parent + ": " + e.getMessage());
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("parentAgentId", parent);
        out.put("reportLength", reportLen);
        out.put("savedAt", savedAt);
        return out;
    }

    /**
     * {@code arm_hold_release_timer} + {@code flush_expired_hold}: clear the
     * hold when due, then drain.
     */
    void armHoldRelease(String agentId, String workspaceId, String messageId,
                        String holdUntil) {
        Thread.ofVirtual().start(() -> {
            String until = holdUntil;
            while (until != null && !until.isEmpty()) {
                try {
                    long wait = Duration.between(Instant.now(), Instant.parse(until)).toMillis();
                    if (wait > 0) {
                        Thread.sleep(wait);
                    }
                } catch (InterruptedException e) {
                    return;
                } catch (RuntimeException e) {
                    // unparsable: flush now
                }
                until = queue.flushExpiredHold(agentId, messageId);
            }
            if (until != null) {
                queue.persistAndPublish(agentId, workspaceId);
                var s = load(agentId);
                if (s != null && !runtime.isBusy(agentId)) {
                    runtime.drain(s);
                }
            }
        });
    }

    /**
     * The settlement's report retracts ({@code retract_held_message} then
     * {@code retract_flushed_report_messages}): the removed report wakes of
     * {@code child} on {@code parent}'s queue, flushed ones first, the held
     * one last.
     */
    List<QueuedMessage> retractReportWakes(String parent, String parentWorkspaceId, String child) {
        var flushed = queue.retractFlushedReports(parent, child);
        var held = queue.retractHeld(parent, child, REPORT_DEBOUNCE_HOLD_KIND);
        var out = new ArrayList<QueuedMessage>(flushed);
        if (held != null) {
            out.add(held);
        }
        if (!out.isEmpty()) {
            queue.persistAndPublish(parent, parentWorkspaceId);
        }
        return out;
    }

    // ---- agent.requestDiscussion / reportBlocker (agent_request_attention_op) -----------------

    /**
     * {@code agent_resolve_blocker_op}: clear this agent's own blocker when it
     * is still the observed one; a blocked linked task returns to in_progress.
     */
    Map<String, Object> resolveBlocker(String ws, String caller, String reason) {
        String r = reason == null ? "" : reason.strip();
        if (r.isEmpty()) {
            throw RpcException.invalidParams("invalid params: reason is required");
        }
        var s = load(caller);
        if (s == null || !s.workspaceId.equals(ws)) {
            throw RpcException.notFound("not found: agent session " + caller);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("resolved", false);
        out.put("reason", r);
        if (!"blocker".equals(s.attentionRequestKind) || s.attentionRequestReason == null) {
            return out;
        }
        String savedAt = s.attentionRequestTimestamp;
        int cleared = store.tx(db -> store.exec(db, "UPDATE agent_session SET attention_request_kind = NULL, attention_request_reason = NULL, attention_request_timestamp = NULL " + "WHERE id = ? AND workspace_id = ? AND attention_request_kind = 'blocker' AND attention_request_reason = ? AND attention_request_timestamp IS ?",
                caller, ws, s.attentionRequestReason, savedAt));
        if (cleared == 0) {
            return out;
        }
        var pending = deferredAttention.get(caller);
        if (pending != null && pending.metaKind().equals("blocker-report")) {
            deferredAttention.remove(caller, pending);
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", caller);
        data.put("attentionRequestCleared", true);
        events.publishSession("agent:updated", ws, caller, data);
        var now = load(caller);
        if (now != null
                && Objects.equals(now.taskNoteId, s.taskNoteId)
                && s.taskNoteId != null
                && runtime.router != null) {
            String noteId = s.taskNoteId;
            var note = store.tx(db -> store.findNote(db, ws, noteId));
            TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
            if (task != null && "blocked".equals(task.status()) && task.assignedAgentIds().contains(caller)) {
                var p = new LinkedHashMap<String, Object>();
                p.put("workspaceId", ws);
                p.put("noteId", noteId);
                p.put("status", "in_progress");
                try {
                    CallerAgent.runAs(caller, () -> runtime.router.call("task.updateNoteStatus", p, null));
                } catch (RuntimeException e) {
                    System.getLogger("intentd.attention").log(Level.WARNING, "blocker recovery task transition skipped: " + e.getMessage());
                }
            }
        }
        out.put("resolved", true);
        return out;
    }

    /**
     * {@code clear_daemon_stall_blocker_after_success}: a successful turn
     * clears the agent's daemon-raised provider-stall blocker (still the
     * observed one); best effort.
     */
    void clearDaemonStallBlocker(String ws, String agentId) {
        var s = load(agentId);
        if (s == null
                || !s.workspaceId.equals(ws)
                || !"blocker".equals(s.attentionRequestKind)
                || !AgentRuntime.isDaemonStallBlockerReason(s.attentionRequestReason)) {
            return;
        }
        try {
            var r = resolveBlocker(ws, agentId, s.attentionRequestReason);
            if (Boolean.TRUE.equals(r.get("resolved"))) {
                Logger.getLogger(AgentService.class.getName()).info("provider-stall blocker cleared after a successful turn: " + agentId);
            }
        } catch (RuntimeException e) {
            Logger.getLogger(AgentService.class.getName()).warning("failed to clear provider-stall blocker after a successful turn: " + e.getMessage());
        }
    }

    /**
     * {@code truncation_redrive_eligible}: a delegated agent (with a parent),
     * no completion report, whose linked task is still in progress. Fails
     * closed.
     */
    boolean truncationRedriveEligible(String agentId) {
        try {
            var s = load(agentId);
            if (s == null
                    || s.parentAgentId == null
                    || (s.completionReport != null && !s.completionReport.isEmpty())
                    || s.taskNoteId == null) {
                return false;
            }
            String noteId = s.taskNoteId;
            var note = store.tx(db -> store.findNote(db, s.workspaceId, noteId));
            TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
            return task != null && "in_progress".equals(task.status());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * {@code unwatched_background_jobs}'s session half: only a delegated agent
     * that has not reported, whose task (if any) is still open. Store failures
     * fail closed (a reminder is a turn the agent did not ask for).
     */
    boolean backgroundJobReminderEligible(String agentId) {
        try {
            var s = load(agentId);
            if (s == null
                    || s.parentAgentId == null
                    || (s.completionReport != null && !s.completionReport.isEmpty())) {
                return false;
            }
            if (s.taskNoteId != null) {
                String noteId = s.taskNoteId;
                var note = store.tx(db -> store.findNote(db, s.workspaceId, noteId));
                TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
                if (task != null && List.of("complete", "cancelled", "review_required").contains(task.status())) {
                    return false;
                }
            }
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    record DeferredAttention(String workspaceId, String metaKind, String reason,
            String savedAt, Map<String, Object> data, boolean muted) {}

    private final Map<String, DeferredAttention> deferredAttention = new ConcurrentHashMap<>();

    static String attentionVerb(String kind) {
        return kind.equals("blocker") ? "reports a blocker" : "requests a discussion";
    }

    /**
     * {@code agent_request_attention_op}: store the request, surface it (or
     * defer it to the end of a running turn), move the linked task to
     * {@code discussion_needed} / {@code blocked}, wake the parent and every
     * other non-ask watcher.
     */
    Map<String, Object> requestAttention(String ws, String kind, String reasonRaw,
            String caller) {
        if (caller == null) {
            throw RpcException.internal("requestAttention is only available to agents");
        }
        String metaKind;
        String taskTarget;
        switch (kind) {
            case "discussion" -> {
                metaKind = "discussion-request";
                taskTarget = "discussion_needed";
            }
            case "blocker" -> {
                metaKind = "blocker-report";
                taskTarget = "blocked";
            }
            default -> throw RpcException.invalidParams("invalid params: invalid attention kind: " + kind + " (must be \"discussion\" or \"blocker\")");
        }
        String reason = SkillService.rustTrim(reasonRaw);
        if (reason.isEmpty()) {
            throw RpcException.invalidParams("invalid params: reason is required");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT name, workspace_id, parent_agent_id, task_note_id, " + "notifications_muted FROM agent_session WHERE id = ?", caller));
        if (rows.isEmpty() || !ws.equals(rows.getFirst().get("workspace_id"))) {
            throw RpcException.notFound("not found: agent session " + caller);
        }
        var row = rows.getFirst();
        String name = String.valueOf(row.get("name"));
        String parent = (String) row.get("parent_agent_id");
        boolean muted = row.get("notifications_muted") instanceof Number n && n.longValue() != 0;
        String savedAt = Ids.now();
        store.tx(db -> store.exec(db, "UPDATE agent_session SET attention_request_kind = ?, attention_request_reason = ?, " + "attention_request_timestamp = ?, updated_at = ? WHERE id = ? AND workspace_id = ?",
                kind, reason, savedAt, savedAt, caller, ws));
        var s = load(caller);
        if (s != null) {
            s.attentionRequestKind = kind;
            s.attentionRequestReason = reason;
            s.attentionRequestTimestamp = savedAt;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("agentId", caller);
        data.put("agentName", name);
        data.put("kind", kind);
        data.put("reason", reason);
        if (parent != null) {
            data.put("parentAgentId", parent);
        }
        var raise = new DeferredAttention(ws, metaKind, reason, savedAt, data, muted);
        if (runtime.isBusy(caller)) {
            deferredAttention.put(caller, raise);
        } else {
            surfaceAttention(caller, raise);
        }
        if (row.get("task_note_id") instanceof String noteId && runtime.router != null) {
            var note = store.tx(db -> store.findNote(db, ws, noteId));
            TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
            if (task != null && !List.of("complete", "cancelled", taskTarget).contains(task.status())) {
                var p = new LinkedHashMap<String, Object>();
                p.put("workspaceId", ws);
                p.put("noteId", noteId);
                p.put("status", taskTarget);
                try {
                    CallerAgent.runAs(caller, () -> runtime.router.call("task.updateNoteStatus", p, null));
                } catch (RuntimeException e) {
                    System.getLogger("intentd.attention").log(Level.WARNING, "failed to transition linked task status: " + e.getMessage());
                }
            }
        }
        if (parent != null) {
            var pr = store.tx(db -> store.rows(db, "SELECT workspace_id FROM agent_session WHERE id = ?", parent));
            String parentWs = pr.isEmpty() ? ws : (String) pr.getFirst().get("workspace_id");
            String wake = "[WORKSPACE EVENTS] Child agent "
                    + name
                    + " ("
                    + caller
                    + ") "
                    + attentionVerb(kind)
                    + ": "
                    + reason;
            try {
                deliverWake(parentWs, parent, wake, attentionMetadata(caller, name, savedAt, data, false), null);
            } catch (RuntimeException e) {
                System.getLogger("intentd.attention").log(Level.WARNING, "failed to deliver attention-request wake to parent " + parent + ": " + e.getMessage());
            }
        }
        if (runtime.watches != null) {
            for (var w : runtime.watches.forChild(caller)) {
                if (w.completionOnly() || w.parentAgentId().equals(parent)) {
                    continue;
                }
                String promise = w.groupId() != null ? "you will be woken when its delegation group settles" : "you will still be woken at its completion";
                String wake = "[WORKSPACE EVENTS] Watched agent "
                        + name
                        + " ("
                        + caller
                        + ") "
                        + attentionVerb(kind)
                        + ": "
                        + reason
                        + " (Your watch on this agent remains armed; "
                        + promise
                        + ".)";
                try {
                    deliverWake(w.parentWorkspaceId(), w.parentAgentId(), wake,
                            attentionMetadata(caller, name, savedAt, data, true), null);
                } catch (RuntimeException e) {
                    System.getLogger("intentd.attention").log(Level.WARNING, "failed to deliver attention-request wake to watcher " + w.parentAgentId() + ": " + e.getMessage());
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("kind", kind);
        out.put("reason", reason);
        out.put("savedAt", savedAt);
        return out;
    }

    private static Map<String, Object> attentionMetadata(String caller, String name, String savedAt,
            Map<String, Object> data, boolean watchStillArmed) {
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", caller);
        actor.put("name", name);
        var ev = new LinkedHashMap<String, Object>();
        ev.put("id", UUID.randomUUID().toString());
        ev.put("type", "agent:attention-requested");
        ev.put("timestamp", savedAt);
        ev.put("data", data);
        ev.put("actor", actor);
        var md = new LinkedHashMap<String, Object>();
        md.put("type", "event_notification");
        md.put("eventCount", 1L);
        md.put("eventTypes", new ArrayList<Object>(List.of("agent:attention-requested")));
        if (watchStillArmed) {
            md.put("watchStillArmed", true);
        }
        md.put("events", new ArrayList<Object>(List.of(ev)));
        return md;
    }

    /**
     * {@code surface_attention_request}: when the request is still current,
     * {@code agent:updated}, the transcript system notice and {@code
     * agent:attention-requested}.
     */
    void surfaceAttention(String caller, DeferredAttention raise) {
        var cur = store.tx(db -> store.rows(db, "SELECT attention_request_timestamp FROM agent_session WHERE id = ?", caller));
        if (cur.isEmpty() || !raise.savedAt().equals(cur.getFirst().get("attention_request_timestamp"))) {
            return;
        }
        var upd = new LinkedHashMap<String, Object>();
        upd.put("agentId", caller);
        upd.put("attentionRequestKind", raise.data().get("kind"));
        upd.put("attentionRequestTimestamp", raise.savedAt());
        events.publishSession("agent:updated", raise.workspaceId(), caller, upd);
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", raise.reason());
        block.put("meta", new LinkedHashMap<String, Object>(Map.of("kind", raise.metaKind())));
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        var message = runtime.appendMessage(caller, EventBus.uuidV7(), "system", blocks, null,
                raise.savedAt());
        runtime.publishMessageEvents(raise.workspaceId(), caller, message, null);
        var data = new LinkedHashMap<String, Object>(raise.data());
        if (raise.muted()) {
            data.put("notificationsMuted", true);
        }
        events.publishSession("agent:attention-requested", raise.workspaceId(), caller, data);
    }

    /**
     * {@code flush_deferred_attention}: surface a request raised while the turn
     * ran.
     */
    void flushDeferredAttention(String agentId) {
        var raise = deferredAttention.remove(agentId);
        if (raise != null) {
            surfaceAttention(agentId, raise);
        }
    }

    // ---- ws.agent.send (agent_send_message from an agent) -------------------------------------

    /**
     * An agent's message to another agent: {@code attribute_turn_sender}
     * for an agent sender, then {@code send_message} ({@code normal}: queue
     * behind a busy turn) or {@code interrupt_send_message} ({@code
     * interrupt}: preempt the busy turn, else park at the front). Steering is
     * not ported: an explicit {@code steer} to a busy agent is refused like a
     * provider without steering.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> sendFromAgent(
            String ws,
            String target,
            String message,
            String messageId,
            String priority,
            Object explicitMetadata,
            String caller) {
        rejectSelfTargetedSend("agent.sendMessage", target, caller);
        var s = load(target);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + target);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: agent " + target + " is retired; restore it with agent.restore before interacting");
        }
        if (priority != null && !List.of("normal", "interrupt", "steer").contains(priority)) {
            throw RpcException.invalidParams("invalid params: priority must be \"normal\", \"interrupt\" or \"steer\"");
        }
        if ("steer".equals(priority) && runtime.steerTarget(target).equals("unsupported")) {
            throw RpcException.invalidParams("invalid params: agent " + target + " cannot be steered: its provider does not support steering a running turn");
        }
        Map<String, Object> metadata = explicitMetadata instanceof Map<?, ?> em ? new LinkedHashMap<>((Map<String, Object>) em) : new LinkedHashMap<>(Map.of("type", "agent_message"));
        metadata.remove("fromPrincipalId");
        // Only the composing agent's own send keeps its supplied sender (intentd#4037, #4047): a
        // lineage message (crossWorkspace.send, "name, workspace") or an Assistant message
        // (app.agents.send, "Assistant" with its source link) the daemon composed. A caller-supplied
        // composed type, fromWorkspaceId or senderVerified is dropped.
        if (!(DaemonOnlyMetadata.inComposedSend() && caller.equals(metadata.get("fromAgentId")))) {
            DaemonOnlyMetadata.dropComposedSender(metadata, "agent_message");
            var cn = store.tx(db -> store.rows(db, "SELECT name FROM agent_session WHERE id = ?", caller));
            metadata.put("fromAgentName", cn.isEmpty() ? null : cn.getFirst().get("name"));
        }
        metadata.put("fromAgentId", caller);
        message = annotateSender(message, metadata);
        if ("steer".equals(priority) && runtime.steerTarget(target).equals("live")) {
            runtime.splitTurnForSteer(target);
        }
        if ("steer".equals(priority) && runtime.steerTarget(target).equals("live") && runtime.deliverSteer(target, steerPrompt(s.workspaceId, message, null))) {
            return persistSteerRow(s, messageId, message, null, null, metadata);
        }
        boolean interrupt = "interrupt".equals(priority);
        if (interrupt && runtime.isBusy(target)) {
            var by = new LinkedHashMap<String, Object>();
            by.put("kind", "agent");
            by.put("agentId", caller);
            runtime.interrupt(target, "preempted_by_message", by);
        }
        queue.nextSubmissionOrder();
        if (quarantined(s) || !runtime.tryBegin(target)) {
            var queued = queue.enqueue(target, messageId, message, null, null, metadata,
                    interrupt, false);
            queue.persistAndPublish(target, s.workspaceId);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("queued", true);
            out.put("queuedMessage", queued.entry().toValue(queued.position()));
            out.put("turnId", queued.entry().turnId);
            return out;
        }
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", message);
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        String now = Ids.now();
        String turnId = "user-msg-" + UUID.randomUUID();
        var appended = runtime.appendMessage(target, messageId, "user", blocks, metadata, now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ?", now, target));
        runtime.publishMessageEvents(s.workspaceId, target, appended, turnId);
        runtime.startTurn(s, message, turnId);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("messageId", messageId);
        out.put("submissionIds", new ArrayList<Object>(List.of(messageId)));
        out.put("turnId", turnId);
        return out;
    }

    /**
     * {@code agent_remove_queued_message_owned}: remove the caller's own queued
     * entry; false when gone.
     */
    boolean removeOwnedQueued(String target, String messageId, String caller) {
        var s = load(target);
        boolean owned = queue.snapshot(target)
                             .stream()
                             .anyMatch(e ->
                                     messageId.equals(e.get("id")) && e.get("messageMetadata") instanceof Map<?, ?> md && caller.equals(md.get("fromAgentId")));
        if (!owned || !queue.remove(target, messageId)) {
            return false;
        }
        if (s != null) {
            queue.persistAndPublish(target, s.workspaceId);
        }
        return true;
    }

    /** {@code reject_self_targeted_send}. */
    static void rejectSelfTargetedSend(String method, String target, String caller) {
        if (target.equals(caller)) {
            throw RpcException.invalidParams("invalid params: " + method + ": an agent cannot message itself (target " + target + " is the caller). Use ws.agent.reportToParent to report progress to your parent, or " + "record the information in a note instead.");
        }
    }

    /**
     * {@code agent_send_to_task_op} from an agent: the task's first assigned
     * agent gets the message ({@code {ok, agentId, result}}), or {@code
     * {ok: false, delivered: false, error}} when nobody is assigned.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> sendToTask(
            String ws,
            String taskNoteId,
            String message,
            String messageId,
            String priority,
            Object explicitMetadata,
            String caller) {
        String target = firstAssignee(ws, taskNoteId);
        if (target == null) {
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", false);
            out.put("delivered", false);
            out.put("error", "No agent assigned to task");
            return out;
        }
        rejectSelfTargetedSend("agent.sendToTask", target, caller);
        var result = sendFromAgent(ws, target, message, messageId, priority, explicitMetadata,
                caller);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", target);
        out.put("result", result);
        return out;
    }

    /**
     * The first entry of {@code task.getMyTask}'s {@code assignedAgents}, or
     * null.
     */
    @SuppressWarnings("unchecked")
    String firstAssignee(String ws, String taskNoteId) {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", ws);
        p.put("taskNoteId", taskNoteId);
        var task = (Map<String, Object>) runtime.router.call("task.getMyTask", p, null);
        if (task.get("assignedAgents") instanceof List<?> l && !l.isEmpty()) {
            Object first = l.getFirst();
            if (first instanceof String id) {
                return id;
            }
            if (first instanceof Map<?, ?> m && m.get("id") instanceof String id) {
                return id;
            }
        }
        return null;
    }

    /**
     * {@code annotate_sender_attribution}: an agent-sent message (metadata
     * {@code fromAgentId}) starts with the one-line A2A header; an already
     * annotated text is left alone.
     */
    static String annotateSender(String content, Object metadata) {
        if (!(metadata instanceof Map<?, ?> md) || !(md.get("fromAgentId") instanceof String from)) {
            return content;
        }
        boolean isChief = "chief_message".equals(md.get("type")) && WorkspaceService.CHIEF_ID.equals(md.get("fromWorkspaceId"));
        String note;
        if (isChief) {
            note = Harness.latest().chiefSenderNote(from);
        } else {
            String name = md.get("fromAgentName") instanceof String n ? n : null;
            note = Harness.latest().a2aSenderNote(name, from);
        }
        String head = note + "\n\n";
        return content.startsWith(head) ? content : head + content;
    }

    // ---- agent.wakeOrCreate (agent_wake_or_create_op) -----------------------------------------

    record AssignedScan(Map<String, Object> live, Map<String, Object> inheritance, List<String> cleanedUp,
                        List<String> poisoned) {}

    private boolean poisoned(Map<String, Object> row) {
        return row.get("id") instanceof String id
                ? runtime.sessionPoisoned(id, (String) row.get("status"),
                        row.get("stop_reason") instanceof String r ? r : null)
                : "error".equals(row.get("status")) && row.get("stop_reason") instanceof String reason && TaskWriteService.sessionFatal(reason);
    }

    /**
     * The quarantine gate (monorepo#840): a poisoned session is not redriven
     * by a delivery; the message parks in the queue until agent.retry.
     */
    private boolean quarantined(Session s) {
        var rows = store.tx(db -> store.rows(db, "SELECT status, stop_reason FROM agent_session WHERE id = ?", s.id));
        return !rows.isEmpty() && runtime.sessionPoisoned(s.id, (String) rows.getFirst().get("status"),
                rows.getFirst().get("stop_reason") instanceof String r ? r : null);
    }

    /**
     * {@code migrate_poisoned_queues_to} (monorepo#847): move each poisoned
     * sibling's parked queue onto {@code target} and hard-delete it; returns
     * the ids whose migration failed (they stay assigned for a retry).
     */
    private List<String> migratePoisonedQueues(List<String> poisoned, String target, String targetWs) {
        var failed = new ArrayList<String>();
        for (String id : poisoned) {
            try {
                migrateQueueAndGc(id, target, targetWs);
            } catch (RuntimeException e) {
                Logger.getLogger(AgentService.class.getName()).warning("wakeOrCreate: poisoned-session queue migration/GC failed; continuing with the wake (monorepo#847): poisoned="
                        + id
                        + " target="
                        + target
                        + " error="
                        + e.getMessage());
                failed.add(id);
            }
        }
        return failed;
    }

    /**
     * {@code migrate_queue_and_gc_poisoned_session}: both sessions must be in
     * {@code ws} (a missing poisoned session is a no-op move); the queue moves
     * atomically, then the poisoned session is deleted ({@code agent:deleted},
     * failure streak cleared).
     */
    int migrateQueueAndGc(String poisonedId, String targetId, String ws) {
        var target = load(targetId);
        if (target == null || !ws.equals(target.workspaceId)) {
            throw RpcException.notFound("not found: agent session " + targetId);
        }
        var poisoned = load(poisonedId);
        if (poisoned != null && !ws.equals(poisoned.workspaceId)) {
            throw RpcException.notFound("not found: agent session " + poisonedId);
        }
        int moved = queue.moveAll(poisonedId, targetId);
        if (moved > 0) {
            queue.publishUpdated(targetId, ws);
        }
        deleteNow(poisonedId, ws);
        runtime.clearFailureStreak(poisonedId);
        return moved;
    }

    /**
     * {@code scan_assigned_agents}: newest live assignee, inheritance source,
     * stale and poisoned ids.
     */
    AssignedScan scanAssigned(List<String> assigned) {
        Map<String, Object> live = null;
        Map<String, Object> inheritance = null;
        var cleaned = new ArrayList<String>();
        var poisonedIds = new ArrayList<String>();
        for (int i = assigned.size() - 1; i >= 0; i--) {
            String id = assigned.get(i);
            var rows = store.tx(db -> store.rows(db, "SELECT id, name, status, retired_at, stop_reason, specialist, model, " + "workspace_id FROM agent_session WHERE id = ?", id));
            if (live != null) {
                if (!rows.isEmpty()
                        && rows.getFirst().get("retired_at") == null
                        && !"deleted".equals(rows.getFirst().get("status"))
                        && poisoned(rows.getFirst())) {
                    poisonedIds.add(id);
                    cleaned.add(id);
                }
                continue;
            }
            if (rows.isEmpty()) {
                cleaned.add(id);
                continue;
            }
            var row = rows.getFirst();
            if (row.get("retired_at") != null) {
                if (inheritance == null) {
                    inheritance = row;
                }
                cleaned.add(id);
            } else if (!"deleted".equals(row.get("status")) && !poisoned(row)) {
                if (inheritance == null) {
                    inheritance = row;
                }
                live = row;
            } else {
                if (!"deleted".equals(row.get("status"))) {
                    poisonedIds.add(id);
                }
                if (inheritance == null) {
                    inheritance = row;
                }
                cleaned.add(id);
            }
        }
        return new AssignedScan(live, inheritance, cleaned, poisonedIds);
    }

    /**
     * {@code remove_agent_ids_from_workspace_tasks}: drop stale assignees from
     * every task, {@code note:updated} each.
     */
    int removeAgentIdsFromTasks(String ws, List<String> stale) {
        if (stale.isEmpty()) {
            return 0;
        }
        int updated = 0;
        var notes = store.tx(db -> store.listNotes(db, ws));
        for (var n : notes) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t == null || t.assignedAgentIds()
                              .stream()
                              .noneMatch(stale::contains)) {
                continue;
            }
            var ids = new ArrayList<>(t.assignedAgentIds());
            ids.removeAll(stale);
            var next = new TaskMeta(
                    t.status(),
                    ids,
                    t.acceptanceCriteria(),
                    t.estimatedEffort(),
                    t.actualEffort(),
                    t.blockedReason(),
                    t.startedAt(),
                    t.completedAt(),
                    t.peerOrder(),
                    t.dependsOn(),
                    t.conflictsWith(),
                    t.unmetDependsOn());
            String now = Ids.now();
            var row = new NoteRow(
                    n.id(),
                    n.workspaceId(),
                    n.title(),
                    n.content(),
                    n.contentType(),
                    n.tags(),
                    n.isPinned(),
                    n.isArchived(),
                    n.isDefault(),
                    n.parentId(),
                    n.visibility(),
                    next.storedJson(),
                    n.rev() + 1,
                    n.createdAt(),
                    now);
            store.tx(db -> {
                store.updateNoteMetadata(db, row);
                return null;
            });
            var data = new LinkedHashMap<String, Object>();
            data.put("noteId", n.id());
            data.put("title", n.title());
            data.put("action", "update");
            events.publish("note:updated", ws, data);
            updated++;
        }
        return updated;
    }

    static final List<String> WAKE_CREATE_OPTIONS = List.of(
            "name",
            "specialist",
            "provider",
            "agentType",
            "model",
            "reasoningEffort",
            "contextReferences",
            "metadata",
            "skipAutoCommit",
            "placement",
            "isolated");

    /**
     * {@code agent_wake_or_create_op}: wake (or queue to) the task's newest
     * live assignee, else create one (specialist / model inherited from the
     * newest previous session, the {@code create} options, {@code Task:
     * <title>} by default), deliver the context message, prune stale
     * assignments; an agent caller gets a completion watch on the target.
     * Not ported: moving a poisoned session's queue to the new agent.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> wakeOrCreate(
            String ws,
            String taskNoteId,
            String contextMessage,
            String model,
            String effort,
            Object explicitMetadata,
            Map<String, Object> create,
            String caller) {
        if (model != null && model.contains(":")) {
            throw RpcException.invalidParams("invalid params: model must be a bare model id without ':' (got \"" + model + "\"); pass the provider separately alongside the bare model");
        }
        Map<String, Object> callerRow = null;
        Long parentDepth = null;
        if (caller != null) {
            var rows = store.tx(db -> store.rows(db, "SELECT id, name, status, workspace_id, metadata FROM agent_session " + "WHERE id = ?", caller));
            if (!rows.isEmpty()) {
                callerRow = rows.getFirst();
                Object md = callerRow.get("metadata") instanceof String m ? Json.parse(m) : null;
                parentDepth = md instanceof Map<?, ?> mm && mm.get("delegationDepth") instanceof Long d
                        ? d
                        : 0L;
            }
        }
        long maxDepth = maxDelegationDepth();
        if (parentDepth != null && parentDepth >= maxDepth) {
            throw RpcException.invalidParams("invalid params: agent.wakeOrCreate: delegation depth " + parentDepth + " exceeds MAX_DELEGATION_DEPTH (" + maxDepth + ")");
        }
        if (caller != null) {
            enforceMaxSubAgents(ws, caller);
        }
        boolean callerDeleted = callerRow != null && "deleted".equals(callerRow.get("status"));
        if (callerRow != null && !callerDeleted) {
            CompletionWatches.checkWatchScope((String) callerRow.get("workspace_id"), ws);
        }
        Map<String, Object> metadata = null;
        if (caller != null) {
            metadata = explicitMetadata instanceof Map<?, ?> em ? new LinkedHashMap<>((Map<String, Object>) em) : new LinkedHashMap<>(Map.of("type", "agent_message"));
            metadata.remove("fromPrincipalId");
            metadata.put("fromAgentId", caller);
            metadata.put("fromAgentName", callerRow == null ? null : callerRow.get("name"));
        } else if (explicitMetadata instanceof Map<?, ?> em) {
            metadata = new LinkedHashMap<>((Map<String, Object>) em);
        }
        var tp = new LinkedHashMap<String, Object>();
        tp.put("workspaceId", ws);
        tp.put("taskNoteId", taskNoteId);
        var task = (Map<String, Object>) runtime.router.call("task.getMyTask", tp, null);
        String title = String.valueOf(task.get("title"));
        var assigned = new ArrayList<String>();
        if (task.get("assignedAgents") instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String id) {
                    assigned.add(id);
                } else if (o instanceof Map<?, ?> mm && mm.get("id") instanceof String id) {
                    assigned.add(id);
                }
            }
        }
        var scan = scanAssigned(assigned);
        var cleaned = new ArrayList<>(scan.cleanedUp());
        String callerHome = callerRow != null ? (String) callerRow.get("workspace_id") : ws;
        String callerName = callerRow != null ? String.valueOf(callerRow.get("name")) : "";
        if (scan.live() != null) {
            String agentId = (String) scan.live().get("id");
            String agentName = String.valueOf(scan.live().get("name"));
            String status = String.valueOf(scan.live().get("status"));
            // Migrate before the wake can claim a turn; keyed on the target's home.
            var failed = migratePoisonedQueues(scan.poisoned(), agentId,
                    (String) scan.live().get("workspace_id"));
            cleaned.removeAll(failed);
            var result = deliverWake(ws, agentId, contextMessage, metadata, null);
            removeAgentIdsFromTasks(ws, cleaned);
            boolean queued = Boolean.TRUE.equals(result.get("queued"));
            var response = wakeResponse(agentId, agentName, false, queued ? "message_queued_to_active_agent" : "woke_existing",
                    title, result, cleaned);
            if (caller != null && !callerDeleted && runtime.watches != null) {
                boolean existed = runtime.watches.forParent(caller)
                        .stream()
                        .anyMatch(w -> w.childAgentId().equals(agentId) && w.groupId() == null);
                String sub = runtime.watches.register(callerHome, ws, caller, callerName, agentId, false);
                if (!existed) {
                    runtime.watches.publishSubscriptionsChanged(callerHome, caller);
                }
                response.put("subscriptionId", sub);
                response.put("message", queued ? "Agent \""
                        + agentId
                        + "\" is already actively working on task \""
                        + title
                        + "\".\n"
                        + "Context message has been queued and will be delivered when the agent finishes its "
                        + "current response.\nYou will be notified when the agent responds."
                        : "Woke existing agent \""
                        + agentId
                        + "\" for task \""
                        + title
                        + "\".\nAgent status: "
                        + status
                        + "\nContext message delivered.\nYou will be notified when the agent responds.");
            }
            return response;
        }
        var opts = create == null ? Map.<String, Object>of() : create;
        String createModel = opts.get("model") instanceof String cm ? cm : null;
        if (createModel != null && createModel.contains(":")) {
            throw RpcException.invalidParams("invalid params: create.model must be a bare model id without ':' (got \"" + createModel + "\"); pass the provider separately alongside the bare model");
        }
        Path wp = workspacePath(ws);
        String createSpecialist = opts.get("specialist") instanceof String cs ? cs : null;
        if (createSpecialist != null && specialists != null) {
            specialists.canonicalIdOrErr(createSpecialist, wp);
        }
        var stale = new ArrayList<String>(cleaned);
        stale.removeAll(scan.poisoned());
        removeAgentIdsFromTasks(ws, stale);
        String inheritedSpecialist = scan.inheritance() != null
                        && scan.inheritance().get("specialist") instanceof String sp
                        && specialists != null
                        && specialists.canonicalId(sp, wp) != null
                ? sp
                : null;
        String specialist = inheritedSpecialist != null ? inheritedSpecialist : createSpecialist;
        String inheritedModel = scan.inheritance() != null && scan.inheritance().get("model") instanceof String im
                ? im
                : null;
        String useModel = model != null
                ? model
                : inheritedModel != null ? inheritedModel : createModel;
        String useEffort = effort != null
                ? effort
                : opts.get("reasoningEffort") instanceof String ce ? ce : null;
        String name = opts.get("name") instanceof String cn ? cn : "Task: " + title;
        var md = opts.get("metadata") instanceof Map<?, ?> cmd ? new LinkedHashMap<String, Object>((Map<String, Object>) cmd) : new LinkedHashMap<String, Object>();
        md.putIfAbsent("taskNoteId", taskNoteId);
        md.putIfAbsent("source", "wake_or_create_task_agent");
        md.putIfAbsent("isBackground", true);
        md.putIfAbsent("delegationDepth", parentDepth == null ? 0L : parentDepth + 1);
        if (caller != null) {
            md.putIfAbsent("createdByAgentId", caller);
        }
        if (opts.get("contextReferences") != null) {
            md.putIfAbsent("contextReferences", opts.get("contextReferences"));
        }
        if (opts.get("agentType") instanceof String at) {
            md.putIfAbsent("agentType", at);
        }
        if (opts.get("skipAutoCommit") instanceof Boolean sk) {
            md.putIfAbsent("skipAutoCommit", sk);
        }
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", ws);
        p.put("name", name);
        if (useModel != null) {
            p.put("model", useModel);
        }
        if (specialist != null) {
            p.put("specialistId", specialist);
        }
        if (opts.get("provider") instanceof String pr) {
            p.put("provider", pr);
        }
        if (useEffort != null) {
            p.put("reasoningEffort", useEffort);
        }
        p.put("metadata", md);
        Boolean skip = Boolean.TRUE.equals(opts.get("skipAutoCommit")) ? Boolean.TRUE : null;
        String parentForChild = callerRow != null && !callerDeleted
                ? caller
                : null;
        var created = create(p, parentForChild, taskNoteId, skip);
        var agent = (Map<String, Object>) created.get("agent");
        String agentId = (String) agent.get("id");
        String agentName = String.valueOf(agent.get("name"));
        var ap = new LinkedHashMap<String, Object>();
        ap.put("workspaceId", ws);
        ap.put("noteId", taskNoteId);
        ap.put("agentId", agentId);
        ap.put("force", true);
        try {
            runtime.router.call("task.assignAgent", ap, null);
        } catch (RuntimeException e) {
            // intentd ignores the assignment result
        }
        var failed = migratePoisonedQueues(scan.poisoned(), agentId, ws);
        cleaned.removeAll(failed);
        var migrated = new ArrayList<>(scan.poisoned());
        migrated.removeAll(failed);
        removeAgentIdsFromTasks(ws, migrated);
        var result = deliverWake(ws, agentId, contextMessage, metadata, null);
        var response = wakeResponse(agentId, agentName, true, "created_new", title, result,
                cleaned);
        if (caller != null && !callerDeleted && runtime.watches != null) {
            String sub = runtime.watches.register(callerHome, ws, caller, callerName, agentId, false);
            runtime.watches.publishSubscriptionsChanged(callerHome, caller);
            response.put("subscriptionId", sub);
            response.put("message", "Created new agent \"" + agentId + "\" for task \"" + title + "\".\nContext message delivered.\nYou will be notified when the agent responds.");
        }
        return response;
    }

    /** {@code build_wake_response}. */
    static Map<String, Object> wakeResponse(
            String agentId,
            String agentName,
            boolean created,
            String action,
            String title,
            Object result,
            List<String> cleaned) {
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", agentId);
        out.put("agentName", agentName);
        out.put("created", created);
        out.put("action", action);
        out.put("taskTitle", title);
        out.put("result", result);
        if (!cleaned.isEmpty()) {
            out.put("cleanedUpAgentIds", new ArrayList<Object>(cleaned));
        }
        return out;
    }

    // ---- ws.agent.stop / delete (agent_ops/descendants.rs) -------------------------------------

    static final int MAX_ANCESTRY_HOPS = 64;

    private boolean isAncestor(String ancestor, Session s) {
        String parent = s.parentAgentId;
        for (int i = 0; i < MAX_ANCESTRY_HOPS; i++) {
            if (parent == null) {
                return false;
            }
            if (parent.equals(ancestor)) {
                return true;
            }
            var p = load(parent);
            parent = p == null ? null : p.parentAgentId;
        }
        return false;
    }

    /**
     * {@code stop_one_descendant}: soft-retire one live sub-agent; true when it
     * changed.
     */
    private boolean stopOneDescendant(String id, String reason) {
        var fresh = load(id);
        if (fresh == null || fresh.retiredAt != null) {
            return false;
        }
        return retireOne(fresh, reason) != null;
    }

    /**
     * {@code agent_end_descendant_op}: an agent stops (soft-retires) or
     * deletes one of its sub-agents and that agent's whole subtree.
     */
    Map<String, Object> endDescendant(String caller, String target, boolean delete,
            String reason) {
        String verb = delete ? "delete" : "stop";
        if (caller.equals(target)) {
            throw RpcException.invalidParams("invalid params: cannot " + verb + " yourself: ws.agent." + verb + " acts on your sub-agents; use ws.agent.retire to retire yourself");
        }
        var s = load(target);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + target);
        }
        if (!isAncestor(caller, s)) {
            throw RpcException.invalidParams("invalid params: cannot "
                    + verb
                    + " "
                    + target
                    + ": it is not one of your sub-agents. You can "
                    + verb
                    + " only agents you created (and their sub-agents).");
        }
        String why = reason != null ? reason : "stopped by parent agent " + caller;
        var ended = new ArrayList<Object>();
        var failed = new ArrayList<Object>();
        try {
            if (stopOneDescendant(target, why) && !delete) {
                ended.add(target);
            }
        } catch (RuntimeException e) {
            failed.add(new LinkedHashMap<String, Object>(Map.of("agentId", target, "error", String.valueOf(e.getMessage()))));
            return endResult(delete, target, ended, failed);
        }
        var seen = new HashSet<String>();
        while (true) {
            var subtree = new ArrayList<>(descendants(target)
                    .stream()
                    .filter(m -> seen.add(m.id))
                    .toList());
            if (subtree.isEmpty()) {
                break;
            }
            Collections.reverse(subtree);
            for (var member : subtree) {
                try {
                    boolean done;
                    if (delete) {
                        deleteNow(member.id, member.workspaceId);
                        done = true;
                    } else {
                        done = stopOneDescendant(member.id, why);
                    }
                    if (done) {
                        ended.add(member.id);
                    }
                } catch (RuntimeException e) {
                    failed.add(new LinkedHashMap<String, Object>(Map.of("agentId", member.id, "error", String.valueOf(e.getMessage()))));
                }
            }
        }
        if (delete) {
            if (failed.isEmpty()) {
                deleteNow(target, s.workspaceId);
                ended.add(target);
            } else {
                failed.add(new LinkedHashMap<String, Object>(Map.of("agentId", target, "error", "kept (stopped) because a sub-agent of it could not be deleted; retry")));
            }
        }
        return endResult(delete, target, ended, failed);
    }

    Map<String, Object> retireChild(String caller, String target, String reason) {
        if (caller.equals(target)) {
            throw RpcException.invalidParams("invalid params: cannot retireChild yourself: ws.agent.retireChild acts on your sub-agents; use ws.agent.retire(reason?) to retire yourself");
        }
        var s = load(target);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + target);
        }
        if (!isAncestor(caller, s)) {
            throw RpcException.invalidParams("invalid params: cannot retireChild " + target + ": it is not one of your sub-agents. You can retireChild only agents you created (and their sub-agents).");
        }
        var subtree = new ArrayList<Session>();
        subtree.add(s);
        subtree.addAll(descendants(target));
        var active = new ArrayList<String>();
        for (var member : subtree) {
            if (member.retiredAt != null) {
                continue;
            }
            boolean runningTurn = "running".equals(member.status) || "starting".equals(member.status);
            boolean queued = !Set.of("complete", "completed", "cancelled", "deleted").contains(member.status) && !store.tx(db -> store.rows(db, "SELECT 1 FROM agent_message_queue WHERE agent_id = ? LIMIT 1", member.id)).isEmpty();
            if (runningTurn || queued) {
                active.add(member.id);
            }
        }
        if (!active.isEmpty()) {
            throw RpcException.invalidParams("cannot retireChild "
                    + target
                    + ": "
                    + active.size()
                    + " agent(s) still running a turn: "
                    + String.join(", ", active)
                    + ". Wait for them to finish, or use ws.agent.stop(\""
                    + target
                    + "\", { reason? }) to force-stop and retire a running sub-agent.");
        }
        if (s.retiredAt != null) {
            var res = new LinkedHashMap<String, Object>();
            res.put("success", true);
            res.put("retiredAt", s.retiredAt);
            res.put("alreadyRetired", true);
            return res;
        }
        String why = reason != null ? reason : "retired by parent agent " + caller;
        var children = new ArrayList<>(descendants(target));
        Collections.reverse(children);
        for (var child : children) {
            if (child.retiredAt == null) {
                var rp = new LinkedHashMap<String, Object>();
                rp.put("agentId", child.id);
                rp.put("workspaceId", child.workspaceId);
                rp.put("reason", why);
                retire(rp);
            }
        }
        var tp = new LinkedHashMap<String, Object>();
        tp.put("agentId", target);
        tp.put("workspaceId", s.workspaceId);
        tp.put("reason", why);
        return retire(tp);
    }

    private static Map<String, Object> endResult(boolean delete, String target, List<Object> ended,
            List<Object> failed) {
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", failed.isEmpty());
        out.put("success", failed.isEmpty());
        out.put("agentId", target);
        out.put(delete ? "deleted" : "stopped", ended);
        out.put("failed", failed);
        return out;
    }

    /**
     * {@code agent_remove_queued_message_owned_op}: the caller's own queued
     * entry only.
     */
    Map<String, Object> removeOwnedQueuedOp(String target, String messageId, String caller) {
        var entry = queue.snapshot(target)
                         .stream()
                         .filter(e -> messageId.equals(e.get("id")))
                         .findFirst()
                         .orElse(null);
        if (entry == null) {
            throw RpcException.notFound("not found: queued message " + messageId);
        }
        if (!(entry.get("messageMetadata") instanceof Map<?, ?> md) || !caller.equals(md.get("fromAgentId"))) {
            throw RpcException.invalidParams("invalid params: queued message " + messageId + " belongs to another sender (or the user) and cannot be removed");
        }
        if (!removeOwnedQueued(target, messageId, caller)) {
            throw RpcException.notFound("not found: queued message " + messageId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("messageId", messageId);
        return out;
    }

    public void useSubscriptions(EventSubscriptions subscriptions) {
        runtime.subscriptions = subscriptions;
    }

    /** The comment service the agent's {@code ws.comment.list} reads through. */
    public void useComments(CommentService comments) {
        runtime.comments = comments;
    }

    private final AgentQueue queue;
    private final ConversationGoals goals;
    final PendingInput pending;

    /** Agent secret requests (§5.56): memory-only values for ws.host.exec. */
    final SecretRequests secrets = new SecretRequests(this);

    /** {@code ws.file.pull}'s pieces and transfers on this backend. */
    final FilePulls pulls = new FilePulls(this);

    /** The Assistant's ws.rpc surface. */
    volatile AgentRpc rpc;

    public AgentService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        this.runtime = new AgentRuntime(store, events);
        this.runtime.service = this;
        new WorkspaceStatus(store, events).useRuntime(runtime);
        this.queue = new AgentQueue(store, events);
        this.goals = new ConversationGoals(store, events, this);
        this.pending = new PendingInput(store, events, this);
        runtime.pending = pending;
        this.runtime.queue = queue;
        this.runtime.setting = this::setting;
        this.runtime.loadSession = this::load;
        queue.rehydrate();
        this.runtime.defaultPolicy = () -> setting("agents.permissionPolicy") instanceof String v && List.of("interactive", "allow", "auto", "deny").contains(v.strip()
                        .toLowerCase(Locale.ROOT))
                ? v.strip().toLowerCase(Locale.ROOT)
                : "allow";
    }

    /** Stops every live agent process (daemon shutdown). */
    public void shutdown() {
        runtime.shutdown();
    }

    public void useSettings(SettingsService settings) {
        this.settings = settings;
        runtime.replayToolChars = () -> settings.effective("agents.historyReplayToolContentChars") instanceof Number n && n.intValue() > 0
                ? n.intValue()
                : HistoryXml.DEFAULT_TOOL_CONTENT_CHARS;
    }

    private SpecialistService specialists;

    public void useSpecialists(SpecialistService specialists) {
        this.specialists = specialists;
    }

    /** Agents placed on exposed machines (wired when remote machines are on). */
    volatile RemoteAgents remoteAgents;

    /** {@code git_ops::worktree_path}-like: the workspace's checkout, or null. */
    private Path workspacePath(String workspaceId) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        if (w == null) {
            return null;
        }
        for (String col : List.of("path", "worktree_path", "repository_path")) {
            String v = w.str(col);
            if (v != null && !v.isEmpty()) {
                return Path.of(v);
            }
        }
        return null;
    }

    /** Late wiring: agent change attribution and its reads. */
    /** The usage statistics and token usage (stats.*, turn bookkeeping). */
    public void useUsageStats(Router router) {
        var stats = new UsageStats(store, events, this);
        stats.register(router);
        runtime.usageStats = stats;
        stats.startReaper();
    }

    /** Workspace discussions (null until wired). */
    volatile Discussions discussions;

    /**
     * discussion.* and the discussion turn hooks; recover_discussion_activity
     * at boot.
     */
    public void useDiscussions(Router router) {
        var d = new Discussions(store, events, this);
        d.register(router);
        discussions = d;
        runtime.discussions = d;
        try {
            store.tx(db -> {
                store.exec(db, "UPDATE discussion_agent_activity SET state='stopped',error='Interrupted by daemon restart.',updated_at=?,version=version+1 WHERE state='working' " + "OR (state='queued' AND NOT EXISTS(SELECT 1 FROM discussion_agent_delivery d WHERE d.message_id=discussion_agent_activity.message_id AND d.agent_id=discussion_agent_activity.agent_id))",
                        Ids.now());
                for (var r : store.rows(db, "SELECT DISTINCT message_id FROM discussion_agent_activity")) {
                    Discussions.refreshActivity(store, db, (String) r.get("message_id"));
                }
                return null;
            });
            Thread.ofVirtual().start(() -> d.dispatchDeliveries(null));
        } catch (RuntimeException e) {
            System.getLogger("intentd.discussions").log(Level.WARNING, "discussion recovery failed: " + e.getMessage());
        }
    }

    /**
     * {@code admit_discussion_delivery}: queue an explicit discussion turn and
     * kick the drain.
     */
    void enqueueDiscussion(String agentId, String turnId, String content,
                           Map<String, Object> metadata, boolean userOrigin) {
        var s = load(agentId);
        if (s == null) {
            return;
        }
        queue.nextSubmissionOrder();
        queue.enqueue(agentId, turnId, content, null, null, metadata,
                false, userOrigin);
        queue.persistAndPublish(agentId, s.workspaceId);
        Thread.ofVirtual().start(() -> runtime.drain(s));
    }

    /**
     * A stopped discussion invocation: drop its queued turn, or interrupt it
     * while it runs.
     */
    void dropDiscussionTurn(String agentId, String turnId) {
        var s = load(agentId);
        if (s == null) {
            return;
        }
        if (queue.remove(agentId, turnId)) {
            queue.persistAndPublish(agentId, s.workspaceId);
        } else if (turnId.equals(runtime.currentTurnId(agentId))) {
            runtime.interrupt(agentId);
        }
    }

    /** agent.importableSessions.list / agent.importSession (§5.5). */
    public void useSessionImport(Router router) {
        new SessionImport(store, events, this).register(router);
    }

    /**
     * {@code refuse_local_agent_in_orchestrator_mode}: on an orchestrator, a
     * local agent (created before the switch) never starts; remote agents and
     * unknown ids (the caller reports them) pass.
     */
    void refuseLocalAgent(Object agentId, String what) {
        if (!DaemonMode.orchestrator() || !(agentId instanceof String id)) {
            return;
        }
        if (load(id) == null) {
            return;
        }
        var r = remoteAgents;
        if (r != null && r.placed(id)) {
            return;
        }
        // An imported agent still marked for a runner walks the ordered list again; a failure is the
        // placement refusal (nodes.md "Imported workspaces").
        if (r != null && r.placeIfImported(load(id))) {
            return;
        }
        throw DaemonMode.refusal(what + " for agent " + id + ", which runs on this backend");
    }

    /** agent.completeOnce (§5.32). */
    public void useCompleteOnce(Router router) {
        completeOnce = new CompleteOnce(store, this);
        router.register("host.providerTestPrompt",
                (p, c) -> {
                    if (DaemonMode.orchestrator()) {
                        throw DaemonMode.refusal("the provider test prompt");
                    }
                    if (!(p.raw().get("providerId") instanceof String id) || id.isEmpty()) {
                        throw new RpcException(-32602, "Missing required parameter: providerId", Map.of("code", "invalid-params"));
                    }
                    Object m = p.raw().get("model");
                    if (m != null && !(m instanceof String ms && !ms.isEmpty())) {
                        throw new RpcException(-32602, "Invalid parameter: model must be a non-empty string", Map.of("code", "invalid-params"));
                    }
                    return completeOnce.testPrompt(id, (String) m);
                });
        completeOnce.register(router);
    }

    /** The one-shot runner (null until wired). */
    volatile CompleteOnce completeOnce;

    /** host.executionContext, workspace.findRepositories. */
    public void useHostMethods(SettingsService settings, SecretStore secrets, Router router) {
        var hostMethods = new HostMethods(settings, this, secrets);
        hostMethods.register(router);
        hostMethods.watchExecutionContext(events);
        new AgentMemory(store, runtime).register(router);
        new DebugStacks().register(router);
        new Linear(secrets).register(router);
        new Sentry(secrets, settings).register(router);
    }

    /**
     * Intent apps (phase 1): the library under {@code <dataDir>/apps}, sessions
     * and app principals.
     */
    public void useApps(Path dataDir, ProviderService providers, AttachmentService attachments,
                        Router router) {
        new AppLibrary(store, events, dataDir, this, providers, attachments).register(router);
        providers.useEnablement(this::providerDisabled);
        this.providers = providers;
        runtime.profileEnv = ref -> {
            providers.ensureSelectable(ref);
            return providers.resolveLocalProfileEnv(ref);
        };
        runtime.profileProcess = providers::registerProcess;
        runtime.quotaFailover = new QuotaFailover() {
            @Override
            public String trySwitch(Session s, List<String> tried, String error) {
                return switchForQuota(s, tried, error);
            }

            @Override
            public boolean hasCandidate(Session s, List<String> tried) {
                return hasQuotaFailoverCandidate(s, tried);
            }
        };
        runtime.providerReturn = new ProviderReturnHooks() {
            @Override
            public void begin(String agentId) {
                beginProviderReturn(agentId);
            }

            @Override
            public void announce(String workspaceId, String agentId) {
                announceProviderReturn(workspaceId, agentId);
            }

            @Override
            public void working(String agentId, String provider, Instant attemptStarted) {
                var pr = providers;
                boolean machineSignIn = runtime.remoteHost != null && runtime.remoteHost.placed(agentId) && runtime.remoteHost.machineSignIn(agentId);
                if (pr != null
                        && provider != null
                        && !provider.isBlank()
                        && !machineSignIn) {
                    pr.quotaCache.markWorking(pr.liveActivation.processRead(agentId, provider), attemptStarted, Instant.now());
                }
            }
        };
        providers.agentUpdated = (ws, data) -> events.publishAgent("agent:updated", ws, (String) data.get("agentId"), data);
    }

    /**
     * {@code candidate_walk}: the {@code backup} profiles of {@code current}'s
     * base in saved order, then the conversation's {@code home} (same base,
     * still saved, not itself a backup), taken in a cycle starting after
     * {@code current}, skipping it and every tried reference.
     */
    static List<String> candidateWalk(String current, List<String> tried, List<String> backups,
            String home, List<String> savedRefs) {
        var rotation = new ArrayList<>(backups);
        if (home != null) {
            int at = current.indexOf('@');
            String base = at < 0 ? current : current.substring(0, at);
            int hat = home.indexOf('@');
            String homeBase = hat < 0 ? home : home.substring(0, hat);
            boolean exists = hat < 0 || savedRefs.contains(home);
            if (homeBase.equals(base) && exists && !rotation.contains(home)) {
                rotation.add(home);
            }
        }
        var out = new ArrayList<String>();
        int start = rotation.indexOf(current) + 1;
        for (int offset = 0; offset < rotation.size(); offset++) {
            String candidate = rotation.get((start + offset) % rotation.size());
            if (!candidate.equals(current) && !tried.contains(candidate)) {
                out.add(candidate);
            }
        }
        return out;
    }

    /**
     * {@code next_candidate_avoiding}: the first candidate the shared quota
     * cache does not mark exhausted, else the first (a mark is advisory).
     */
    static String nextCandidateAvoiding(List<String> walk, List<String> exhausted) {
        if (walk.isEmpty()) {
            return null;
        }
        for (String c : walk) {
            if (!exhausted.contains(c)) {
                return c;
            }
        }
        return walk.getFirst();
    }

    private static String baseOf(String selection) {
        int at = selection.indexOf('@');
        return at < 0 ? selection : selection.substring(0, at);
    }

    /**
     * {@code has_quota_failover_candidate}: the failed attempt's rotation has a
     * candidate left.
     */
    boolean hasQuotaFailoverCandidate(Session s, List<String> tried) {
        var pr = providers;
        if (pr == null
                || s.provider == null
                || s.provider.isBlank()
                || providerDisabled(baseOf(s.provider))) {
            return false;
        }
        var current = load(s.id);
        State state = current == null ? null : ProviderReturn.read(current.metadata);
        var t = new ArrayList<>(tried);
        if (!t.contains(s.provider)) {
            t.add(s.provider);
        }
        return !candidateWalk(s.provider, t, pr.backupRefs(baseOf(s.provider)),
                state == null ? null : state.home, pr.savedRefs())
                .isEmpty();
    }

    /**
     * {@code try_quota_failover}: a turn that failed for quota marks its
     * configuration exhausted for every conversation, then (while the session
     * still carries the failed attempt's identity: a user switch always wins)
     * moves the agent onto the next candidate of its rotation (backups of its
     * own base in saved order, then home), preferring unmarked ones. Null when
     * nothing moved (no candidate left, base disabled, identity changed); a
     * remote agent passes over backups its machine cannot run and, with none
     * left, throws {@link AgentRuntime.RemoteFailoverRefused}; when home
     * rejected a return with nothing left, the return timer moves to the
     * reported reset or the next backoff step.
     */
    String switchForQuota(Session s, List<String> tried, String error) {
        var pr = providers;
        if (pr == null || s.provider == null || s.provider.isBlank()) {
            return null;
        }
        Instant now = Instant.now();
        Instant reported = ProviderReturn.parseResetTime(error, now, ZoneId.systemDefault());
        boolean remote = runtime.remoteHost != null && runtime.remoteHost.placed(s.id);
        // Every other conversation learns of the spent quota now, whether or not this one moves; a remote
        // run on its machine's own sign-in used another account than this backend's and marks nothing.
        if (!remote || !runtime.remoteHost.machineSignIn(s.id)) {
            pr.quotaCache.markExhausted(pr.liveActivation.processRead(s.id, s.provider), reported, now);
        }
        var current = load(s.id);
        if (current == null
                || current.provider == null
                || !current.provider.equals(s.provider)
                || !Objects.equals(current.model, s.model)) {
            return null;
        }
        String from = current.provider;
        if (providerDisabled(baseOf(from))) {
            return null;
        }
        if (!tried.contains(from)) {
            tried.add(from);
        }
        State state = ProviderReturn.read(current.metadata);
        // A remote agent only moves to a configuration that can run on its machine; the others count as
        // tried and are passed over.
        String target;
        String passedOver = null;
        String passedWhy = null;
        while (true) {
            var walk = candidateWalk(from, tried, pr.backupRefs(baseOf(from)),
                    state == null ? null : state.home, pr.savedRefs());
            target = nextCandidateAvoiding(walk, pr.quotaCache.exhausted(now));
            if (target == null || !remote) {
                break;
            }
            tried.add(target);
            String why = remoteRefusal(s.id, target);
            if (why == null) {
                break;
            }
            if (passedOver == null) {
                passedOver = target;
                passedWhy = why;
            }
        }
        if (target == null && remote && passedOver != null) {
            if (state != null && state.home.equals(from)) {
                var failedReturn = ProviderReturn.onFailedReturn(state, reported, now);
                store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?)), updated_at = ? WHERE id = ? AND workspace_id = ? AND provider = ? AND model IS ?",
                        Json.write(failedReturn.toJson()), Ids.now(), s.id, current.workspaceId, from, current.model));
            }
            throw new RemoteFailoverRefused(REMOTE_FAILOVER_UNAVAILABLE
                    + " "
                    + pr.readableSelection(from)
                    + " ran out of quota on "
                    + runtime.remoteHost.machineName(s.id)
                    + ". The backup "
                    + pr.readableSelection(passedOver)
                    + " can't run there: "
                    + passedWhy);
        }
        if (target == null) {
            if (state != null && state.home.equals(from)) {
                var failedReturn = ProviderReturn.onFailedReturn(state, reported, now);
                store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?)), updated_at = ? WHERE id = ? AND workspace_id = ? AND provider = ? AND model IS ?",
                        Json.write(failedReturn.toJson()), Ids.now(), s.id, current.workspaceId, from, current.model));
            }
            return null;
        }
        if (!tried.contains(target)) {
            tried.add(target);
        }
        var next = ProviderReturn.onSwitch(state, from, target, reported, now);
        return landQuotaSwitch(current, target, next, false) ? target : null;
    }

    /** {@code REMOTE_FAILOVER_UNAVAILABLE}. */
    static final String REMOTE_FAILOVER_UNAVAILABLE = "remote-failover-unavailable:";

    /**
     * {@code remote_refusal}: why {@code reference} cannot run on the remote
     * agent's machine under its launch rules (null when it can); a sandbox has
     * no sign-in, so there a candidate must send a set variable.
     */
    String remoteRefusal(String agentId, String reference) {
        var pr = providers;
        boolean cloud = runtime.remoteHost != null && runtime.remoteHost.cloud(agentId);
        try {
            var plan = pr.remoteLaunchPlan(reference, cloud);
            if (cloud && (plan.env() == null || plan.env()
                    .entries()
                    .stream()
                    .noneMatch(e -> e.value() != null))) {
                return "It sends no sign-in, and a sandbox has none of its own.";
            }
            return null;
        } catch (RpcException e) {
            Logger.getLogger(AgentService.class.getName()).info("backup the launch rules refuse on the remote agent's machine; passed over: "
                    + agentId
                    + " "
                    + reference
                    + ": "
                    + e.getMessage());
            return e.getMessage();
        }
    }

    /**
     * {@code switch_provider_for_quota}'s landing: the target and the return
     * state in one compare-and-set on provider and model ({@code
     * yieldToManualChoice}: also not when a manual choice was saved since),
     * then {@code agent:updated} and one {@code provider_failover} row.
     */
    private boolean landQuotaSwitch(Session current, String target, State next,
            boolean yieldToManualChoice) {
        var pr = providers;
        String from = current.provider;
        String now = Ids.now();
        String manualGuard = yieldToManualChoice ? " AND (metadata IS NULL OR NOT json_valid(metadata) OR json_extract(metadata, '$.manualChoice') IS NULL)" : "";
        // The return state this switch replaces, kept to undo a remote switch whose backup does not start.
        String previousReturn = current.metadata instanceof Map<?, ?> md && md.get(ProviderReturn.METADATA_KEY) != null
                ? Json.write(md.get(ProviderReturn.METADATA_KEY))
                : null;
        int landed = store.tx(db -> store.exec(db, "UPDATE agent_session SET provider = ?, metadata = json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?)), updated_at = ? WHERE id = ? AND workspace_id = ? AND provider = ? AND model IS ?" + manualGuard,
                target, Json.write(next.toJson()), now, current.id, current.workspaceId, from, current.model));
        if (landed == 0) {
            return false;
        }
        Logger.getLogger(AgentService.class.getName()).info("provider quota exhausted; switching to backup profile: agent " + current.id + " " + from + " -> " + target);
        returnAnnouncements.remove(current.id);
        if (next.returning != null) {
            returnAnnouncements.add(current.id);
        }
        String model = current.model == null || current.model.isEmpty()
                ? null
                : current.model;
        var updated = new LinkedHashMap<String, Object>();
        updated.put("agentId", current.id);
        updated.put("modelId", model);
        updated.put("providerId", target);
        events.publishSession("agent:updated", current.workspaceId, current.id, updated);
        if (runtime.remoteHost != null && runtime.remoteHost.placed(current.id)) {
            // A remote switch is announced once the machine runs the backup, and undone if it cannot start
            // it (intent-hq/intent#8317).
            pendingRemoteFailovers.put(current.id, new PendingRemoteFailover(current.workspaceId, from, target, current.model, previousReturn));
            return true;
        }
        announceFailover(current.workspaceId, current.id, from, target, model);
        return true;
    }

    /**
     * {@code PendingRemoteFailover}: a persisted, unconfirmed remote switch (in
     * memory).
     */
    record PendingRemoteFailover(String workspaceId, String from, String to,
            String model, String previousReturn) {}

    final Map<String, PendingRemoteFailover> pendingRemoteFailovers = new ConcurrentHashMap<>();

    /**
     * The machine started the agent's run ({@code error} null) or could not
     * ({@code error} its reason): a pending remote switch is announced, or
     * undone (provider and return state restored, {@code agent:updated}) and the
     * turn fails with what went wrong and what to do.
     */
    void remoteStartOutcome(String agentId, String error) {
        var p = pendingRemoteFailovers.remove(agentId);
        if (p == null) {
            return;
        }
        String model = p.model() == null || p.model().isEmpty()
                ? null
                : p.model();
        if (error == null) {
            announceFailover(p.workspaceId(), agentId, p.from(),
                    p.to(), model);
            return;
        }
        String restore = p.previousReturn() == null ? "json_remove(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "')" : "json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?))";
        int restored = store.tx(db -> p.previousReturn() == null ? store.exec(
                db,
                "UPDATE agent_session SET provider = ?, metadata = " + restore + ", updated_at = ? WHERE id = ? AND provider = ? AND model IS ?",
                p.from(),
                Ids.now(),
                agentId,
                p.to(),
                p.model())
                : store.exec(
                db,
                "UPDATE agent_session SET provider = ?, metadata = " + restore + ", updated_at = ? WHERE id = ? AND provider = ? AND model IS ?",
                p.from(),
                p.previousReturn(),
                Ids.now(),
                agentId,
                p.to(),
                p.model()));
        if (restored > 0) {
            var updated = new LinkedHashMap<String, Object>();
            updated.put("agentId", agentId);
            updated.put("modelId", model);
            updated.put("providerId", p.from());
            events.publishSession("agent:updated", p.workspaceId(), agentId, updated);
        }
        String machine = runtime.remoteHost == null ? "its machine" : runtime.remoteHost.machineName(agentId);
        runtime.failoverRefusals.put(
                agentId,
                remoteBackupFailedText(providers.readableSelection(p.from()), providers.readableSelection(p.to()), machine, error));
    }

    /** {@code remote_backup_failed_text}. */
    static String remoteBackupFailedText(String from, String backup, String machine,
            String reason) {
        String r = reason.strip();
        while (r.endsWith(".")) {
            r = r.substring(0, r.length() - 1);
        }
        String cause = null;
        if (r.contains("node-checkout-failed") || r.contains("node-git-")) {
            cause = machine + " couldn't fetch the agent's code from this backend";
        } else if (r.contains("node-capacity")) {
            cause = machine + " has no room for another agent";
        } else if (r.contains("node-shutting-down")) {
            cause = machine + " is shutting down";
        } else if (r.contains("node-link-")) {
            cause = "the connection to " + machine + " was lost";
        }
        String advice;
        if (cause != null) {
            advice = cause + ", which is not a sign-in problem. Retry the message, or create a new agent.";
        } else if (r.contains("profile-not-remote-compatible")) {
            advice = backup + " can't run on other machines: it isn't marked for remote machines, or it uses an account folder on this backend. Turn on Use on remote machines for it in Settings → Providers, or create a new agent with a configuration that is marked.";
        } else if (r.contains("request `initialize` timed out")) {
            advice = "the backup " + backup + " started on " + machine + ", but its provider did not respond in time, which is not a sign-in problem. Retry the message, or create a new agent.";
        } else if (r.contains("exited with status")) {
            advice = "the provider stopped on "
                     + machine
                     + " before it was ready. Retry the message; if it stops again, check that "
                     + backup
                     + " is signed in on "
                     + machine
                     + ", or create a new agent.";
        } else {
            advice = "Sign in to " + backup + " on " + machine + ", or create a new agent with another account.";
        }
        return REMOTE_FAILOVER_UNAVAILABLE
                + " "
                + from
                + " ran out of quota on "
                + machine
                + ", and the backup "
                + backup
                + " couldn't start there: "
                + r
                + ". "
                + advice;
    }

    /** One {@code provider_failover} row naming both configurations. */
    private void announceFailover(String workspaceId, String agentId, String from,
            String target, String model) {
        var pr = providers;
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", pr.readableSelection(from) + " ran out of quota. Switched to the backup " + pr.readableSelection(target) + ".");
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        var meta = new LinkedHashMap<String, Object>();
        meta.put("type", "provider_failover");
        meta.put("fromProvider", from);
        meta.put("toProvider", target);
        meta.put("model", model);
        meta.put("reason", QuotaErrors.QUOTA_EXCEEDED_ERROR_CODE);
        try {
            var message = runtime.appendMessage(agentId, "msg-" + UUID.randomUUID(), "system", blocks, meta,
                    Ids.now());
            runtime.publishMessageEvents(workspaceId, agentId, message, null);
        } catch (RuntimeException e) {
            Logger.getLogger(AgentService.class.getName()).warning("failed to persist provider failover notice: " + e.getMessage());
        }
    }

    /**
     * {@code avoid_exhausted_provider}: a turn whose configuration the shared
     * cache marks out of quota starts on the first unmarked candidate instead
     * (the backup gets the message itself); with every candidate marked it
     * tries its own.
     */
    void avoidExhaustedProvider(String agentId) {
        var pr = providers;
        var s = load(agentId);
        if (pr == null
                || s == null
                || s.provider == null
                || s.provider.isBlank()) {
            return;
        }
        Instant now = Instant.now();
        Instant until = pr.quotaCache.exhaustedUntil(s.provider, now);
        boolean remote = runtime.remoteHost != null && runtime.remoteHost.placed(agentId);
        // A remote run on its machine's own sign-in uses another account: the backend's mark is not about it.
        if (until == null || (remote && runtime.remoteHost.machineSignIn(agentId))) {
            return;
        }
        if (providerDisabled(baseOf(s.provider))) {
            return;
        }
        State state = ProviderReturn.read(s.metadata);
        var exhausted = pr.quotaCache.exhausted(now);
        String target = null;
        for (String c : candidateWalk(s.provider, List.of(), pr.backupRefs(baseOf(s.provider)),
                state == null ? null : state.home, pr.savedRefs())) {
            if (!exhausted.contains(c) && (!remote || remoteRefusal(agentId, c) == null)) {
                target = c;
                break;
            }
        }
        if (target == null) {
            return;
        }
        var next = ProviderReturn.onSkip(state, s.provider, target, until, now);
        landQuotaSwitch(s, target, next, true);
    }

    /**
     * The session metadata as a JSON object for json_set (a non-object is kept
     * under priorNonObjectMetadata).
     */
    static final String METADATA_OBJECT = "CASE WHEN metadata IS NULL OR NOT json_valid(metadata) THEN '{}' " + "WHEN json_type(metadata) = 'object' THEN metadata ELSE json_object('priorNonObjectMetadata', json(metadata)) END";

    /** Agents whose current message is a return home not yet announced. */
    private final Set<String> returnAnnouncements = ConcurrentHashMap.newKeySet();

    /**
     * {@code begin_provider_return} / {@code return_home_if_due}: at the start
     * of a new turn an earlier unaccepted return is over; a pending manual
     * choice is consumed (its first turn tries it); an agent already on home
     * while away is a return attempt (rotation); otherwise a due return moves
     * the agent onto home (compare-and-set, {@code agent:updated}) and arms the
     * announcement.
     */
    void beginProviderReturn(String agentId) {
        returnAnnouncements.remove(agentId);
        var s = load(agentId);
        if (s == null) {
            return;
        }
        Map<?, ?> md = s.metadata instanceof Map<?, ?> m ? m : Map.of();
        if (md.get("manualChoice") instanceof String token) {
            store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, '$.manualChoice') WHERE id = ? AND json_valid(metadata) AND json_extract(metadata, '$.manualChoice') = ?",
                    agentId, token));
            return;
        }
        returnHomeIfDue(s);
        avoidExhaustedProvider(agentId);
    }

    /** {@code return_home_if_due_from}. */
    private void returnHomeIfDue(Session s) {
        String agentId = s.id;
        State state = ProviderReturn.read(s.metadata);
        if (state == null || s.provider == null || s.provider.isBlank()) {
            return;
        }
        if (s.provider.equals(state.home)) {
            if (state.returning == null) {
                state.returning = "rotation";
            }
            int landed = store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?)) WHERE id = ? AND provider = ? AND model IS ?",
                    Json.write(state.toJson()), agentId, s.provider, s.model));
            if (landed > 0) {
                returnAnnouncements.add(agentId);
            }
            return;
        }
        var pr = providers;
        Instant nowInstant = Instant.now();
        // Home known working again goes back now; a due return to a home still marked out of quota waits.
        if (pr == null || !pr.quotaCache.isKnownWorking(state.home)) {
            if (!ProviderReturn.returnDue(state, nowInstant)) {
                return;
            }
            if (pr != null && pr.quotaCache.isExhausted(state.home, nowInstant)) {
                return;
            }
        }
        int hat = state.home.indexOf('@');
        String homeBase = hat < 0 ? state.home : state.home.substring(0, hat);
        if ((pr != null && pr.replacementReason(state.home) != null) || providerDisabled(homeBase)) {
            // Home is no longer available: stay on the current provider.
            store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, '$." + ProviderReturn.METADATA_KEY + "') WHERE id = ? AND json_valid(metadata)", agentId));
            return;
        }
        if (runtime.remoteHost != null && runtime.remoteHost.placed(agentId)) {
            return;
        }
        String current = s.provider;
        state.awayOn = current;
        state.returning = "timer";
        int landed = store.tx(db -> store.exec(db, "UPDATE agent_session SET provider = ?, metadata = json_set(" + METADATA_OBJECT + ", '$." + ProviderReturn.METADATA_KEY + "', json(?)), updated_at = ? WHERE id = ? AND provider = ? AND model IS ? AND (metadata IS NULL OR NOT json_valid(metadata) OR json_extract(metadata, '$.manualChoice') IS NULL)",
                state.home, Json.write(state.toJson()), Ids.now(), agentId, current, s.model));
        if (landed == 0) {
            return;
        }
        var updated = new LinkedHashMap<String, Object>();
        updated.put("agentId", agentId);
        updated.put("modelId",
                s.model == null || s.model.isEmpty()
                        ? null
                        : s.model);
        updated.put("providerId", state.home);
        events.publishSession("agent:updated", s.workspaceId, agentId, updated);
        returnAnnouncements.add(agentId);
    }

    /**
     * {@code announce_provider_return_if_pending}: home accepted the turn —
     * the state is cleared and a timed return gets its {@code
     * provider_returned} notice.
     */
    void announceProviderReturn(String workspaceId, String agentId) {
        if (!returnAnnouncements.remove(agentId)) {
            return;
        }
        var s = load(agentId);
        if (s == null) {
            return;
        }
        State state = ProviderReturn.read(s.metadata);
        if (state == null
                || state.returning == null
                || s.provider == null
                || !s.provider.equals(state.home)) {
            return;
        }
        store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, '$." + ProviderReturn.METADATA_KEY + "') WHERE id = ? AND json_valid(metadata)", agentId));
        if (!"timer".equals(state.returning)) {
            return;
        }
        var pr = providers;
        Function<String, String> label = sel -> pr == null ? sel : pr.readableSelection(sel);
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", "Quota on "
                + label.apply(state.home)
                + " has reset. Switched back from "
                + label.apply(state.awayOn)
                + ".");
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        var meta = new LinkedHashMap<String, Object>();
        meta.put("type", ProviderReturn.RETURNED_NOTICE_TYPE);
        meta.put("fromProvider", state.awayOn);
        meta.put("toProvider", state.home);
        meta.put("model",
                s.model == null || s.model.isEmpty()
                        ? null
                        : s.model);
        meta.put("reason", ProviderReturn.QUOTA_RESET_REASON);
        try {
            var message = runtime.appendMessage(agentId, "msg-" + UUID.randomUUID(), "system", blocks, meta,
                    Ids.now());
            runtime.publishMessageEvents(workspaceId, agentId, message, null);
        } catch (RuntimeException e) {
            Logger.getLogger(AgentService.class.getName()).warning("failed to persist provider returned notice: " + e.getMessage());
        }
    }

    /** Starts the idle agent reaper (after the settings are wired). */
    public void startIdleReaper() {
        runtime.startIdleReaper();
    }

    /**
     * Starts the descendant-tree sampler and installs the aggregate memory
     * budget ({@code agents.memoryBudgetMb}, read once at boot: absent = auto,
     * 0 = off).
     */
    public void startMemorySampler() {
        var tree = new TreeMemory(runtime::localRootPids, TreeMemory.resolveBudget(runtime.setting.apply("agents.memoryBudgetMb")));
        runtime.tree = tree;
        tree.start();
        if (tree.budgetBytes > 0) {
            Logger.getLogger(AgentService.class.getName()).info("aggregate agent memory budget: " + tree.budgetBytes / TreeMemory.MIB + " MB");
        }
    }

    /**
     * The {@code system.status} tree fields (always present, null until the
     * first sample) and, while the budget is on, its admission state.
     */
    public void memoryStatus(Map<String, Object> m) {
        var tree = runtime.tree;
        var s = tree == null ? null : tree.last();
        m.put("childProcesses", s == null ? null : s.processes());
        m.put("childMemoryBytes", s == null ? null : s.memoryBytes());
        m.put("childMemoryPeakBytes", s == null ? null : tree.peak());
        m.put("agentMemoryBytes", s == null ? null : s.agentBytes());
        m.put("agentProcessCount", s == null ? null : s.agentCount());
        if (tree != null && tree.budgetBytes > 0) {
            m.put("agentMemoryBudgetBytes", tree.budgetBytes);
            Long charged = tree.chargedNow();
            if (charged != null) {
                m.put("agentMemoryChargedBytes", charged);
            }
            m.put("queuedSpawns", (long) runtime.queuedSpawns.get());
        }
    }

    /** The provider profiles (set by {@link #useApps}); null in tests. */
    volatile ProviderService providers;

    /**
     * {@code rehydrate_after_import}: the imported agents' queues, then the
     * idempotent boot loaders (completion watches, event subscriptions,
     * hooks); PR monitors are read from the store by their ticker; undelivered
     * delegation groups are rehydrated and reconciled.
     */
    Map<String, Object> rehydrateImported(Collection<String> agentIds, String workspaceId) {
        int queues = runtime.queue == null ? 0 : runtime.queue.rehydrateFor(agentIds);
        int watches = runtime.watches == null ? 0 : runtime.watches.healOnStartup();
        if (runtime.watches != null) {
            runtime.watches.rehydrateGroups();
        }
        int subs = runtime.subscriptions == null ? 0 : runtime.subscriptions.healOnStartup();
        int hooks = runtime.hooks == null ? 0 : runtime.hooks.rehydrate();
        long monitors = store.tx(db -> store.rows(db, "SELECT COUNT(*) AS n FROM pr_monitor WHERE workspace_id = ? AND state = 'active'", workspaceId))
                             .getFirst()
                             .get("n") instanceof Number n
                ? n.longValue() : 0;
        var out = new LinkedHashMap<String, Object>();
        out.put("hooks", (long) hooks);
        out.put("eventSubscriptions", (long) subs);
        out.put("prMonitors", monitors);
        out.put("agentQueues", (long) queues);
        out.put("delegationGroups", 0L);
        out.put("completionWatches", (long) watches);
        return out;
    }

    /** The agents with a turn in flight. */
    Set<String> busyAgentIds() {
        return new HashSet<>(runtime.busyAgents());
    }

    /**
     * {@code AgentManager::stop_many}: stop every listed agent (a no-op for an
     * idle one).
     */
    void stopAgents(Collection<String> ids) {
        for (String id : ids) {
            try {
                runtime.interrupt(id);
            } catch (RuntimeException e) {
                System.getLogger(AgentService.class.getName()).log(Level.WARNING, "transfer: stopping agent " + id + " failed: " + e.getMessage());
            }
        }
    }

    /** {@code ws.pr.snapshot}'s reader, set by {@link #useGitHub}. */
    volatile PrSnapshot prSnapshot;

    /** The PR monitors, set by {@link #useGitHub}. */
    volatile PrMonitors prMonitors;

    volatile PrRefresh prRefresh;

    /**
     * The {@code github.*} methods; {@code cacheParent} is the repo cache's
     * parent folder.
     */
    public void useGitHub(SettingsService settings, SecretStore secrets, Supplier<Path> cacheParent,
                          Router router) {
        var githubMethods = new GitHubMethods(secrets, settings, cacheParent, events);
        githubMethods.register(router);
        GitCredential.register(router, settings, secrets);
        var gitlabAuth = new GitLabAuth(secrets, settings, events);
        new SourceControlMethods(secrets, settings, githubMethods, gitlabAuth).register(router);
        var collaboration = new Collaboration(store, secrets, settings, events, gitlabAuth,
                new PrincipalService(store));
        collaboration.register(router);
        new IdentityProofs(secrets, gitlabAuth, collaboration).register(router);
        new GitLabCheckout(store, gitlabAuth, cacheParent).register(router);
        var repositoryContext = new RepositoryContextService(store, gitlabAuth);
        repositoryContext.register(router);
        new RepositorySelectionService(store).register(router);
        new GitLabChildGit(store, gitlabAuth).register(router);
        var resourceRead = new ResourceRead(store, gitlabAuth);
        resourceRead.useContext(repositoryContext);
        resourceRead.register(router);
        var accept = acceptChanges;
        if (accept != null) {
            // Native review for GitLab merge requests: the review branch of accept-changes.prepare / execute.
            var nativeReview = new NativeReview(store, gitlabAuth, repositoryContext, accept);
            nativeReview.register(router);
            accept.useNativeReview(nativeReview);
        }
        new Voice(store, secrets, settings).register(router);
        prRefresh = new PrRefresh(store, events, secrets);
        prRefresh.register(router);
        prSnapshot = new PrSnapshot(store, secrets, settings);
        prMonitors = new PrMonitors(store, events, secrets, settings, this);
        prMonitors.register(router);
        prMonitors.start();
        if (git != null) {
            new PrSweep(store, events, secrets, prRefresh, prMonitors, git);
        }
    }

    /** accept-changes.* (§5.18). */
    /** The accept-changes methods, set by {@link #useAcceptChanges}. */
    volatile AcceptChanges acceptChanges;

    public void useAcceptChanges(SecretStore secrets, Router router) {
        var accept = new AcceptChanges(store, events, this, secrets);
        acceptChanges = accept;
        accept.register(router);
        accept.startStatusRefresher();
    }

    UsageStats usageStats() {
        return runtime.usageStats;
    }

    public void useFileTracking(FileTracking tracking, Router router) {
        tracking.register(router);
        runtime.fileTracking = tracking;
        tracking.startAutoCommit(router);
        tracking.startLocksLoop();
    }

    public void useGit(GitService git) {
        this.git = git;
    }

    /** The shared PTY host that serves agents' {@code terminal/*} requests. */
    public void usePty(PtyHost pty) {
        runtime.pty = pty;
    }

    /** Workspace setup states, for the turn's setup notice. */
    public void useSetup(SetupService setup) {
        runtime.setupState = ws -> setup.states.get(ws);
    }

    /** Intent's MCP servers, for the system prompt's skills block. */
    public void useMcp(McpService mcp) {
        runtime.mcp = mcp;
    }

    public void register(Router router) {
        runtime.router = router;
        router.register("agent.create", (p, c) -> create(p.raw()));
        router.register("agent.get", (p, c) -> get(p.raw()));
        router.register("agent.list", (p, c) -> list(p.raw()));
        router.register("unsloth.status", (p, c) -> unslothStatus());
        router.register("unsloth.stop", (p, c) -> unslothStop(p.raw()));
        router.register(
                "agent.sendMessage",
                (p, c) -> {
                    refuseLocalAgent(p.raw().get("agentId"), "agent.sendMessage");
                    boolean human = SenderMachineHint.isHumanAuthoredMetadata(p.raw().get("messageMetadata"));
                    if (human
                            && c != null
                            && c.clientId() != null
                            && p.raw().get("agentId") instanceof String agentId) {
                        runtime.pendingSenderClient.put(agentId, c.clientId());
                    }
                    var result = sendMessage(p.raw());
                    if (human && c != null && p.raw().get("agentId") instanceof String agentId) {
                        recordBrowserSender(agentId, result, c.clientId());
                    }
                    return result;
                });
        router.register("agent.setGoal", (p, c) -> goals.setGoal(p.raw()));
        router.register("agent.dismissQuestions", (p, c) -> pending.dismissQuestions(p.raw()));
        router.register("agent.resolveProposal", (p, c) -> pending.resolveProposal(p.raw()));
        rpc = new AgentRpc(router, this);
        rpc.register(router);
        secrets.register(router);
        pending.rpc = rpc;
        router.register("agent.respondPermission", (p, c) -> respondPermission(p.raw()));
        router.register("agent.pendingPermissions", (p, c) -> pendingPermissions(p.raw()));
        router.register("agent.getQueue", (p, c) -> getQueue(p.raw()));
        router.register("agent.diagnostics",
                (p, c) -> {
                    var raw = p.raw();
                    return new AgentDiagnostics(store, this, runtime).run(
                            requireWorkspace(raw),
                            raw.get("agentId") instanceof String a ? a : null,
                            raw.get("taskNoteId") instanceof String t ? t : null,
                            optInt(raw.get("staleRespondingAfterMs")),
                            optInt(raw.get("limit")));
                });
        router.register("agent.getConversation",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return new Conversation(store, runtime).get(p.raw(), load(id), id);
                });
        router.register("agent.getCondensedTimeline",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return getCondensedTimeline(p.raw(), load(id), id);
                });
        router.register("agent.getCondensedGroup",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return getCondensedGroup(p.raw(), load(id), id);
                });
        router.register("agent.getMessageBlock",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return new Conversation(store, runtime).getMessageBlock(p.raw(), load(id), id);
                });
        router.register("agent.getSession",
                (p, c) ->
                        Map.of("session", getSession(requireAgentId(p.raw()))));
        router.register("agent.rename", (p, c) -> rename(p.raw()));
        router.register("agent.setModel",
                (p, c) -> {
                    refuseLocalAgent(p.raw().get("agentId"), "agent.setModel");
                    return setModel(p.raw());
                });
        router.register("agent.getModels",
                (p, c) -> {
                    // Auggie's CLI catalog (skipped for now): an unavailable CLI is an empty list.
                    var out = new LinkedHashMap<String, Object>();
                    out.put("models", new ArrayList<>());
                    return out;
                });
        router.register("agent.getCreationPreferences", (p, c) -> creationPreferences(p.raw()));
        router.register("agent.appendMessage", (p, c) -> appendMessage(p.raw()));
        router.register("agent.replaceMessages", (p, c) -> replaceMessages(p.raw()));
        router.register("agent.listUserMessages",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return new Conversation(store, runtime).listUserMessages(p.raw(), load(id), id);
                });
        router.register("agent.listActive", (p, c) -> listActive());
        router.register("agent.getSessionStats", (p, c) -> sessionStats(p.raw()));
        router.register("agent.summary", (p, c) -> summary(p.raw()));
        router.register("agent.delegate", (p, c) -> wireDelegate(p.raw()));
        router.register("agent.retry",
                (p, c) -> {
                    refuseLocalAgent(p.raw().get("agentId"), "agent.retry");
                    return retry(p.raw());
                });
        router.register("agent.sendQueuedMessagesNow", (p, c) -> sendQueuedMessagesNow(p.raw()));
        router.register("agent.editAndRegenerate",
                (p, c) -> {
                    refuseLocalAgent(p.raw().get("agentId"), "agent.editAndRegenerate");
                    return editAndRegenerate(p.raw());
                });
        router.register(
                "task.removeAgentFromAllTasks",
                (p, c) -> {
                    String ws = requireWorkspace(p.raw());
                    String agent = requireStrParam(p.raw(), "agentId");
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    out.put("updatedCount", (long) removeAgentIdsFromTasks(ws, List.of(agent)));
                    return out;
                });
        router.register("task.linkAgent", (p, c) -> taskLink(p.raw()));
        router.register("task.unlinkAgent", (p, c) -> taskUnlink(p.raw()));
        router.register("task.listAgentLinks", (p, c) -> taskLinks(p.raw()));
        router.register("agent.reportToParent",
                (p, c) -> {
                    String ws = requireWorkspace(p.raw());
                    if (p.raw().get("report") == null) {
                        throw RpcException.invalidParams("Missing required parameter: report");
                    }
                    return reportToParent(ws, p.raw().get("report"),
                            null);
                });
        router.register("agent.sendToTask", (p, c) -> wireSendToTask(p.raw()));
        router.register("agent.wakeOrCreate", (p, c) -> wireWakeOrCreate(p.raw()));
        router.register("agent.delete", (p, c) -> delete(p.raw()));
        router.register("agent.cancelDelete", (p, c) -> cancelDelete(p.raw()));
        router.register("agent.retire", (p, c) -> retire(p.raw()));
        router.register("agent.compact", (p, c) -> compact(p.raw()));
        router.register("agent.handOff", (p, c) -> handOff(p.raw()));
        router.register("agent.restore", (p, c) -> restore(p.raw()));
        router.register("agent.markSeen", (p, c) -> markSeen(p.raw()));
        router.register("agent.update", (p, c) -> update(p.raw()));
        router.register("agent.queueMessage",
                (p, c) -> {
                    refuseLocalAgent(p.raw().get("agentId"), "agent.queueMessage");
                    return queueMessage(p.raw());
                });
        router.register("agent.removeQueuedMessage", (p, c) -> removeQueuedMessage(p.raw()));
        router.register("agent.getSubscriptions",
                (p, c) -> {
                    requireWorkspace(p.raw());
                    String id = requireAgentId(p.raw());
                    return runtime.watches.getSubscriptions(id);
                });
        router.register(
                "agent.cancelSubscriptions",
                (p, c) -> {
                    requireWorkspace(p.raw());
                    String id = requireAgentId(p.raw());
                    Object sid = p.raw().get("subscriptionId");
                    Object gid = p.raw().get("groupId");
                    if (sid != null && !(sid instanceof String)) {
                        throw RpcException.invalidParams("subscriptionId must be a string");
                    }
                    if (gid != null && !(gid instanceof String)) {
                        throw RpcException.invalidParams("groupId must be a string");
                    }
                    return runtime.watches.cancelSubscriptions(id, (String) sid, (String) gid);
                });
        router.register("agent.editQueuedMessage", (p, c) -> editQueuedMessage(p.raw()));
        router.register("agent.sendQueuedMessageNow", (p, c) -> sendQueuedMessageNow(p.raw()));
        router.register("agent.workers.list", (p, c) -> workersList(p.raw()));
        router.register("agent.workers.stop", (p, c) -> workersStop(p.raw()));
        router.register("agent.workers.subscribe", this::workersSubscribe);
        router.register(
                "agent.stop",
                (p, c) -> {
                    String stopId = requireAgentId(p.raw());
                    terminateDesktop(stopId);
                    runtime.interrupt(stopId);
                    return Map.of("success", true);
                });
    }

    // ---- agent.workers.* (§5.5b) -----------------------------------------------------------------

    private static String requireWireId(Map<String, Object> p, String name) {
        if (p.get(name) instanceof String s && AgentWorkers.wireId(s)) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be a nonempty string of at most 256 bytes without control characters");
    }

    /** {@code authorize_agent_workers}: the agent's provider, else not-found. */
    private String authorizeWorkers(String workspaceId, String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT workspace_id, provider FROM agent_session WHERE id = ?", agentId));
        if (rows.isEmpty() || !workspaceId.equals(rows.getFirst().get("workspace_id"))) {
            throw RpcException.notFound("not found: agent " + agentId);
        }
        return rows.getFirst().get("provider") instanceof String s ? s : "";
    }

    private Map<String, Object> workersList(Map<String, Object> p) {
        String ws = requireWireId(p, "workspaceId");
        String agent = requireWireId(p, "agentId");
        String provider = authorizeWorkers(ws, agent);
        Map<String, Object> snapshot = runtime.workers.snapshot(agent);
        return snapshot != null ? snapshot : Projection.noSession(ws, agent, provider).snapshot(AgentWorkers.nowMs());
    }

    static final int MAX_WORKER_SUBSCRIPTIONS = 8;

    private final Map<Connection, List<Subscription>> workerSubscriptions = Collections.synchronizedMap(new WeakHashMap<>());

    /**
     * {@code agent.workers.subscribe}: ack, the seq-0 snapshot, then one
     * complete snapshot per change of the agent's projection; a failed re-read
     * (agent gone, access lost) ends the stream.
     */
    private Map<String, Object> workersSubscribe(Params p, Connection connection) {
        Map<String, Object> raw = p.raw();
        String ws = raw.get("workspaceId") instanceof String s && AgentWorkers.wireId(s)
                ? s
                : null;
        String agent = raw.get("agentId") instanceof String s && AgentWorkers.wireId(s)
                ? s
                : null;
        if (ws == null || agent == null) {
            throw RpcException.invalidParams("workspaceId and agentId must be nonempty strings of at most 256 bytes without control characters");
        }
        Map<String, Object> first;
        try {
            first = workersList(Map.of("workspaceId", ws, "agentId", agent));
        } catch (RpcException e) {
            throw "not-found".equals(e.data() instanceof Map<?, ?> d ? d.get("code") : null) ? RpcException.notFound("Agent not found") : e;
        }
        List<Subscription> mine;
        synchronized (workerSubscriptions) {
            mine = workerSubscriptions.computeIfAbsent(connection, k -> new ArrayList<>());
            mine.removeIf(sub -> !sub.live());
            if (mine.size() >= MAX_WORKER_SUBSCRIPTIONS) {
                throw new RpcException(RpcException.INVALID_PARAMS, "Too many agent.workers subscriptions on this connection",
                        Map.of("code", "capacity"));
            }
        }
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var subscription = events.subscribeChannel(
                connection,
                List.of("agent:workers-changed", "workspace:updated"),
                ws,
                null,
                () -> NoteService.subscriptionPush(id[0], "snapshot", 0, "snapshot", first, false,
                        null),
                event -> {
                    boolean changed = "agent:workers-changed".equals(event.get("type")) && event.get("data") instanceof Map<?, ?> d && agent.equals(d.get("agentId"));
                    Map<String, Object> snapshot;
                    try {
                        snapshot = workersList(Map.of("workspaceId", ws, "agentId", agent));
                    } catch (RpcException e) {
                        events.unsubscribe(connection, id[0]);
                        return null;
                    }
                    return changed ? NoteService.subscriptionPush(id[0], "snapshot", seq.getAndIncrement(), "snapshot", snapshot,
                            false, null)
                            : null;
                });
        id[0] = subscription.id();
        synchronized (workerSubscriptions) {
            mine.add(subscription);
        }
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", subscription.id());
    }

    private static RpcException providerError(String detail) {
        return new RpcException(RpcException.INTERNAL, "provider request failed: " + detail, Map.of("code", "provider-error"));
    }

    private Map<String, Object> workersStop(Map<String, Object> p) {
        String ws = requireWireId(p, "workspaceId");
        String agent = requireWireId(p, "agentId");
        String generation = requireWireId(p, "connectionGeneration");
        String task = requireWireId(p, "asyncTaskId");
        authorizeWorkers(ws, agent);
        var target = runtime.workers.stopTarget(agent, generation, task);
        if (target == null) {
            throw RpcException.notFound("not found: worker " + task);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("asyncTaskId", task);
        if (target.decline()) {
            out.put("stopped", false);
            return out;
        }
        if (target.connection() == null) {
            throw providerError("the provider connection ended before the stop was sent");
        }
        if (!generation.equals(runtime.workers.generationFor(agent, target.connection()))) {
            throw providerError("the worker's provider connection was replaced before the stop was sent");
        }
        if (target.fence().get()) {
            throw providerError("the provider connection ended before the stop was sent");
        }
        var req = new LinkedHashMap<String, Object>();
        req.put("sessionId", target.sessionId());
        req.put("asyncTaskId", task);
        Object answer;
        try {
            answer = target.connection().request(AgentWorkers.STOP_METHOD, req, Duration.ofSeconds(15));
        } catch (Failure f) {
            throw providerError(f.getMessage());
        }
        out.put("stopped", answer instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("stopped")));
        return out;
    }

    // ---- params ---------------------------------------------------------------------------------

    static String optStr(Map<String, Object> p, String k) {
        return p.get(k) instanceof String s ? s : null;
    }

    static String optNonEmpty(Map<String, Object> p, String k) {
        String s = optStr(p, k);
        return s != null && !SkillService.rustTrim(s).isEmpty()
                ? s
                : null;
    }

    static Boolean optBoolStrict(Map<String, Object> p, String k) {
        Object v = p.get(k);
        if (v == null) {
            return null;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        throw RpcException.invalidParams(k + " must be a boolean");
    }

    // ---- task ↔ agent links (task.linkAgent / unlinkAgent / listAgentLinks) ------------------

    private static String linkWorkspace(Map<String, Object> p) {
        if (p.get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private static String nonEmpty(Map<String, Object> p, String name) {
        if (p.get(name) instanceof String s && !SkillService.rustTrim(s).isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    private void requireWorkspaceRow(String ws) {
        if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
            throw RpcException.notFound("Workspace not found");
        }
    }

    private static Map<String, Object> linkRow(Map<String, Object> r) {
        var m = new LinkedHashMap<String, Object>();
        m.put("workspaceId", r.get("workspace_id"));
        m.put("noteId", r.get("note_id"));
        m.put("taskKey", r.get("task_key"));
        m.put("taskText", r.get("task_text"));
        m.put("agentId", r.get("agent_id"));
        m.put("createdAt", r.get("created_at"));
        return m;
    }

    private Map<String, Object> taskLink(Map<String, Object> p) {
        String ws = linkWorkspace(p);
        String note = requireStrParam(p, "noteId");
        String text = nonEmpty(p, "taskText");
        String agent = nonEmpty(p, "agentId");
        String key = p.get("taskKey") instanceof String k && !k.isEmpty()
                ? k
                : text;
        requireWorkspaceRow(ws);
        long created = System.currentTimeMillis();
        store.tx(db -> store.exec(db, "INSERT OR REPLACE INTO task_agent_link (workspace_id, note_id, task_key, task_text, agent_id, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                ws, note, key, text, agent, created));
        var link = new LinkedHashMap<String, Object>();
        link.put("workspaceId", ws);
        link.put("noteId", note);
        link.put("taskKey", key);
        link.put("taskText", text);
        link.put("agentId", agent);
        link.put("createdAt", created);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("noteId", note);
        data.put("taskKey", key);
        data.put("link", link);
        events.publish("task:agent-linked", ws, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("link", link);
        return out;
    }

    private Map<String, Object> taskUnlink(Map<String, Object> p) {
        String ws = linkWorkspace(p);
        String note = requireStrParam(p, "noteId");
        String key = nonEmpty(p, "taskKey");
        requireWorkspaceRow(ws);
        int removed = store.tx(db -> store.exec(db, "DELETE FROM task_agent_link WHERE workspace_id = ? AND note_id = ? AND task_key = ?",
                ws, note, key));
        if (removed > 0) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            data.put("noteId", note);
            data.put("taskKey", key);
            events.publish("task:agent-unlinked", ws, data);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("removed", removed > 0);
        return out;
    }

    private Map<String, Object> taskLinks(Map<String, Object> p) {
        String ws = linkWorkspace(p);
        requireWorkspaceRow(ws);
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM task_agent_link WHERE workspace_id = ? ORDER BY created_at, note_id, task_key", ws));
        var links = new ArrayList<Object>();
        var byNote = new LinkedHashMap<String, Object>();
        for (var r : rows) {
            var link = linkRow(r);
            links.add(link);
            @SuppressWarnings("unchecked")
            var inner = (Map<String, Object>) byNote.computeIfAbsent((String) r.get("note_id"), k -> new LinkedHashMap<String, Object>());
            inner.put((String) r.get("task_key"), link);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("links", links);
        out.put("linksByNoteId", byNote);
        return out;
    }

    /**
     * The router's {@code strip_sender_attribution}: user-origin sends carry no
     * agent sender.
     */
    static Object stripSenderAttribution(Object metadata) {
        if (metadata instanceof Map<?, ?> m) {
            var copy = new LinkedHashMap<Object, Object>(m);
            copy.remove("fromAgentId");
            copy.remove("fromAgentName");
            DaemonOnlyMetadata.dropComposedSender(copy, null);
            if ("script_monitor_wake".equals(copy.get("type"))) {
                copy.remove("remoteAgentId");
                copy.remove("nodeId");
            }
            return copy;
        }
        return metadata;
    }

    private static String requireStrParam(Map<String, Object> p, String name) {
        if (p.get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * {@code agent_edit_and_regenerate}: replace a user message and everything
     * after it with an edited message, on a fresh provider session. The
     * target must be a user message of this agent's transcript.
     */
    @SuppressWarnings("unchecked")
    private Object editAndRegenerate(Map<String, Object> p) {
        String id = requireAgentId(p);
        String messageId = requireStrParam(p, "messageId");
        String content = requireStrParam(p, "content");
        String ws = requireWorkspace(p);
        String model = p.get("model") instanceof String m ? m : null;
        if (model != null && model.contains(":")) {
            throw RpcException.invalidParams("invalid params: model must be a bare model id without ':' (got \"" + model + "\"); pass the provider separately alongside the bare model");
        }
        Session s = load(id);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        var rows = store.tx(db -> store.rows(db, "SELECT id, seq, role FROM agent_message WHERE agent_id = ? ORDER BY seq", id));
        Map<String, Object> target = null;
        int idx = -1;
        for (int i = 0; i < rows.size(); i++) {
            if (messageId.equals(rows.get(i).get("id"))) {
                target = rows.get(i);
                idx = i;
                break;
            }
        }
        if (target == null) {
            throw RpcException.invalidParams("invalid params: agent.editAndRegenerate: messageId " + messageId + " not found in transcript");
        }
        if (!"user".equals(target.get("role"))) {
            throw RpcException.invalidParams("invalid params: agent.editAndRegenerate: messageId " + messageId + " is not a user message (role: " + target.get("role") + ")");
        }
        // resolve_image_block_references: an image kept from the edited message names its block; it is
        // read before the transcript is cut.
        Object imageBlocks = p.get("imageBlocks");
        if (imageBlocks instanceof List<?> imgs) {
            var resolved = new ArrayList<Object>();
            for (int i = 0; i < imgs.size(); i++) {
                Object o = imgs.get(i);
                if (!(o instanceof Map<?, ?> img) || !img.containsKey("messageId") && !img.containsKey("blockId")) {
                    resolved.add(o);
                    continue;
                }
                String refMessage = img.get("messageId") instanceof String m && !m.isEmpty()
                        ? m
                        : null;
                String refBlock = img.get("blockId") instanceof String b && !b.isEmpty()
                        ? b
                        : null;
                if (refMessage == null
                        || refBlock == null
                        || img.containsKey("data")
                        || img.containsKey("attachmentId")) {
                    throw RpcException.invalidParams("agent.editAndRegenerate: imageBlocks[" + i + "] block reference needs a non-empty `messageId` and `blockId` and no `data` or `attachmentId`");
                }
                Object block = new Conversation(store, runtime).fullBlock(id, refMessage, refBlock);
                String notImage = "agent.editAndRegenerate: imageBlocks[" + i + "] references block " + refBlock + ", which is not an image with stored bytes";
                if (!(block instanceof Map<?, ?> b) || !"image".equals(b.get("type"))) {
                    throw RpcException.invalidParams(notImage);
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("type", "image");
                if (b.get("data") instanceof String d && !d.isBlank()) {
                    out.put("data", d);
                } else if (b.get("attachmentId") instanceof String a2 && !a2.isBlank()) {
                    out.put("attachmentId", a2);
                } else {
                    throw RpcException.invalidParams(notImage);
                }
                if (b.get("mimeType") instanceof String mime && !mime.isBlank()) {
                    out.put("mimeType", mime);
                }
                resolved.add(out);
            }
            imageBlocks = resolved;
        }
        // Arm force_recreate before stop: the regenerated turn opens a fresh session.
        runtime.forceRecreate.add(id);
        if (runtime.isBusy(id)) {
            runtime.interrupt(id);
        }
        runtime.stop(id);
        if (!queue.snapshot(id).isEmpty()) {
            queue.drop(id);
            queue.persistAndPublish(id, s.workspaceId);
        }
        if (model != null) {
            var sm = new LinkedHashMap<String, Object>();
            sm.put("agentId", id);
            sm.put("workspaceId", ws);
            sm.put("modelId", model);
            runtime.router.call("agent.setModel", sm, null);
        }
        long firstDropped = (Long) target.get("seq");
        int remaining = idx;
        int truncated = store.tx(db -> store.exec(db, "DELETE FROM agent_message WHERE agent_id = ? AND seq >= ?", id, firstDropped));
        refreshMessagePreviews(id);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("truncatedCount", (long) truncated);
        data.put("remainingCount", (long) remaining);
        events.publishSession("agent:updated", s.workspaceId, id, data);
        var send = new LinkedHashMap<String, Object>();
        send.put("agentId", id);
        send.put("workspaceId", ws);
        send.put("content", content);
        if (imageBlocks != null) {
            send.put("imageBlocks", imageBlocks);
        }
        if (p.get("fileBlocks") != null) {
            send.put("fileBlocks", p.get("fileBlocks"));
        }
        Object result = runtime.router.call("agent.sendMessage", send, null);
        if (result instanceof Map<?, ?> rm) {
            var out = new LinkedHashMap<String, Object>((Map<String, Object>) rm);
            out.put("truncatedCount", (long) truncated);
            return out;
        }
        return result;
    }

    /**
     * The session's message preview columns from its newest user and
     * assistant rows ({@code truncate_agent_messages_from}).
     */
    private void refreshMessagePreviews(String id) {
        var newest = new ArrayList<Map<String, Object>>();
        for (String role : List.of("assistant", "user")) {
            var r = store.tx(db -> store.rows(db, "SELECT id, seq, role, content FROM agent_message WHERE agent_id = ? AND role = ? ORDER BY seq DESC LIMIT 1",
                    id, role));
            if (!r.isEmpty()) {
                newest.add(r.getFirst());
            }
        }
        newest.sort((a, b) -> Long.compare((Long) a.get("seq"), (Long) b.get("seq")));
        String assistantPreview = null;
        String userPreview = null;
        String lastRole = null;
        String lastId = null;
        Object lastTool = null;
        for (var m : newest) {
            Object blocks = Json.parse((String) m.get("content"));
            String role = (String) m.get("role");
            if (role.equals("assistant")) {
                assistantPreview = AgentPreview.previewColumn("assistant", blocks);
            } else {
                userPreview = AgentPreview.previewColumn("user", blocks);
            }
            lastRole = role;
            lastId = (String) m.get("id");
            lastTool = AgentPreview.lastToolUse(blocks);
        }
        String ap = assistantPreview;
        String up = userPreview;
        String lr = lastRole;
        String li = lastId;
        String lt = lastTool == null ? null : Json.write(lastTool);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET last_assistant_preview = ?, last_user_preview = ?, last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? WHERE id = ?",
                ap, up, lr, li, lt, id));
    }

    /**
     * {@code agent_retry}: lift a failed agent's park (status pending when
     * queued messages wait, else idle; stop reason cleared) and drain its
     * queue. The failed prompt itself is not replayed.
     */
    private Map<String, Object> retry(Map<String, Object> p) {
        String id = requireAgentId(p);
        requireWorkspace(p);
        Session s = load(id);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: agent " + id + " is retired; restore it with agent.restore before retrying");
        }
        var out = new LinkedHashMap<String, Object>();
        var row = store.tx(db -> store.rows(db, "SELECT status FROM agent_session WHERE id = ?", id));
        if (row.isEmpty() || !"error".equals(row.getFirst().get("status"))) {
            out.put("ok", false);
            return out;
        }
        if (runtime.isBusy(id)) {
            runtime.drain(s);
            out.put("ok", true);
            out.put("redriven", true);
            return out;
        }
        // agent.retry is the deliberate escape hatch: the identical-failure streak clears.
        runtime.clearFailureStreak(id);
        boolean redriven = queue.hasReadyToSend(id);
        runtime.setStatus(s, redriven ? "pending" : "idle", false, true);
        String turnId = redriven ? queue.peekReadyTurnId(id) : null;
        runtime.drain(s);
        out.put("ok", true);
        out.put("redriven", redriven);
        if (turnId != null && !turnId.isEmpty()) {
            out.put("turnId", turnId);
        }
        return out;
    }

    /** Wire {@code agent.delegate}: the FE front door (no parent). */
    @SuppressWarnings("unchecked")
    private Map<String, Object> wireDelegate(Map<String, Object> p) {
        String misplaced = AgentBindings.misplacedMember(p);
        if (misplaced == null && p.get("tasks") instanceof List<?> entries) {
            for (Object e : entries) {
                if (e instanceof Map<?, ?> m && (misplaced = AgentBindings.misplacedMember(m)) != null) {
                    break;
                }
            }
        }
        if (misplaced != null) {
            throw RpcException.invalidParams(misplaced);
        }
        String ws = requireWorkspace(p);
        var rest = new LinkedHashMap<String, Object>(p);
        rest.remove("workspaceId");
        return delegate(ws, rest, null);
    }

    /** Wire {@code agent.sendToTask}: a user-origin message to the task's agent. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> wireSendToTask(Map<String, Object> p) {
        String ws = requireWorkspace(p);
        String task = requireStrParam(p, "taskNoteId");
        String message = requireStrParam(p, "message");
        String target = firstAssignee(ws, task);
        if (target == null) {
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", false);
            out.put("delivered", false);
            out.put("error", "No agent assigned to task");
            return out;
        }
        var send = new LinkedHashMap<String, Object>();
        send.put("workspaceId", ws);
        send.put("agentId", target);
        send.put("content", message);
        if (p.get("priority") instanceof String pr) {
            send.put("priority", pr);
        }
        Object md = stripSenderAttribution(p.get("messageMetadata"));
        if (md != null) {
            send.put("messageMetadata", md);
        }
        var result = runtime.router.call("agent.sendMessage", send, null);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", target);
        out.put("result", result);
        return out;
    }

    /** Wire {@code agent.wakeOrCreate}. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> wireWakeOrCreate(Map<String, Object> p) {
        String misplaced = AgentBindings.misplacedMember(p);
        if (misplaced == null && p.get("create") instanceof Map<?, ?> cm) {
            misplaced = AgentBindings.misplacedMember(cm);
        }
        if (misplaced != null) {
            throw RpcException.invalidParams(misplaced);
        }
        String ws = requireWorkspace(p);
        String task = requireStrParam(p, "taskNoteId");
        String context = requireStrParam(p, "contextMessage");
        Map<String, Object> create = null;
        Object rawCreate = p.get("create");
        if (rawCreate instanceof Map<?, ?> cm) {
            create = (Map<String, Object>) Json.parse(Json.write(cm));
        } else if (rawCreate != null) {
            throw RpcException.invalidParams("agent.wakeOrCreate: invalid `create` payload: invalid type: " + Json.write(rawCreate) + ", expected struct AgentWakeCreateOptions");
        }
        String model = p.get("model") instanceof String m && !m.isEmpty()
                ? m
                : null;
        String effort = p.get("reasoningEffort") instanceof String e ? e : null;
        String caller = p.get("callerAgentId") instanceof String ca && !ca.isEmpty()
                ? ca
                : null;
        return wakeOrCreate(ws, task, context, model, effort,
                stripSenderAttribution(p.get("messageMetadata")), create, caller);
    }

    /** {@code opt_int}: an integer, a float truncated, anything else absent. */
    static Long optInt(Object v) {
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof Double d) {
            return (long) (double) d;
        }
        if (v instanceof BigInteger b) {
            return b.doubleValue() >= 0 ? (long) b.doubleValue() : null;
        }
        return null;
    }

    static String requireWorkspace(Map<String, Object> p) {
        if (p.get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    static String requireAgentId(Map<String, Object> p) {
        if (p.get("agentId") instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: agentId");
    }

    Store store() {
        return store;
    }

    /** An effective setting value (null without a settings service). */
    Object settingValue(String path) {
        return setting(path);
    }

    private Object setting(String path) {
        return settings == null ? null : settings.effective(path);
    }

    // ---- create ---------------------------------------------------------------------------------

    /**
     * {@code derived_default_provider}: the trimmed {@code
     * model.defaultProvider} when it names a provider.
     */
    /**
     * {@code ProviderEnablement::is_disabled}: a registered, disableable
     * provider (by base id) is off when a saved {@code providers.enabled} map
     * says so, or when the map omits it and it is not the default provider.
     * Without a saved map every provider is on.
     */
    boolean providerDisabled(String providerId) {
        if (providerId == null) {
            return false;
        }
        int at = providerId.indexOf('@');
        String base = at > 0 && at < providerId.length() - 1
                ? providerId.substring(0, at)
                : providerId;
        var cfg = provider(base);
        if (cfg == null || !Boolean.TRUE.equals(cfg.get("canBeDisabled"))) {
            return false;
        }
        if (!(setting("providers.enabled") instanceof Map<?, ?> saved)) {
            return false;
        }
        if (saved.get(base) instanceof Boolean b) {
            return !b;
        }
        if (setting("model.defaultProvider") instanceof String def) {
            String d = SkillService.rustTrim(def);
            int dat = d.indexOf('@');
            String dbase = dat > 0 && dat < d.length() - 1
                    ? d.substring(0, dat)
                    : d;
            return !dbase.equals(base);
        }
        return true;
    }

    /** {@code enabled_provider_ids}: sorted registry ids that are not disabled. */
    List<String> enabledProviderIds() {
        return ProviderService.PROVIDERS
                .stream()
                .map(p -> (String) p.get("id"))
                .filter(id -> !providerDisabled(id))
                .sorted()
                .distinct()
                .toList();
    }

    String derivedDefaultProvider() {
        if (!(setting("model.defaultProvider") instanceof String raw)) {
            return null;
        }
        String id = SkillService.rustTrim(raw);
        if (id.contains("@")) {
            return id;
        }
        return provider(id) != null ? id : null;
    }

    static Map<String, Object> provider(String id) {
        for (var p : ProviderService.PROVIDERS) {
            if (id.equals(p.get("id"))) {
                return p;
            }
        }
        return null;
    }

    private Map<String, Object> featuresSnapshot() {
        var out = new LinkedHashMap<String, Object>();
        for (String k : FEATURE_KEYS) {
            Object v = setting("agentFeatures." + k);
            boolean on = v instanceof Boolean b ? b : false;
            if (k.equals("secretRequests") && !on) {
                continue;
            }
            out.put(k, on);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> create(Map<String, Object> p) {
        return create(p, null, null, null);
    }

    /**
     * The planned initial agent: its {@code agent.create} params, trimmed
     * prompt and image blocks.
     */
    record InitialPlan(Map<String, Object> params, String prompt, Object imageBlocks) {}

    /**
     * {@code workspace.create}'s initial agent: the session is always created
     * (flags {@code isInitialAgent} / {@code isFirstWorkspaceAgent}, the
     * prompt as {@code initialMessage}, a foreground agent), and its first
     * turn starts when there is a prompt or attachments.
     */
    public InitialAgents initialAgents() {
        return new InitialAgents() {
            @Override
            @SuppressWarnings("unchecked")
            public Object plan(Map<?, ?> ia, String repositoryPath,
                               boolean plainFolder) {
                String prompt = ia.get("prompt") instanceof String raw && !SkillService.rustTrim(raw).isEmpty()
                        ? SkillService.rustTrim(raw)
                        : null;
                var metadata = ia.get("metadata") instanceof Map<?, ?> m ? new LinkedHashMap<String, Object>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
                metadata.put("isInitialAgent", true);
                metadata.put("isFirstWorkspaceAgent", true);
                if (prompt != null) {
                    metadata.put("initialMessage", prompt);
                } else {
                    metadata.remove("initialMessage");
                }
                Object imageBlocks = ia.get("imageBlocks") != null ? ia.get("imageBlocks") : metadata.get("imageBlocks");
                var params = new LinkedHashMap<String, Object>();
                for (var k : List.of("name", "model", "provider", "reasoningEffort", "nameExplicitlySet", "rememberSpecialist",
                        "contextReferences", "fileBlocks", "placement")) {
                    if (ia.get(k) != null) {
                        params.put(k, ia.get(k));
                    }
                }
                if (ia.get("specialist") != null) {
                    params.put("specialistId", ia.get("specialist"));
                }
                if (imageBlocks != null) {
                    params.put("imageBlocks", imageBlocks);
                }
                params.put("metadata", metadata);
                params.put("isBackground", false);
                if (plainFolder && params.get("placement") != null) {
                    throw RpcException.invalidParams("invalid params: initialAgent.placement: remote agents need a workspace with a git repository to start from");
                }
                Path specWp = repositoryPath == null ? null : Path.of(repositoryPath);
                validatePlan(params, "workspace.create",
                        specWp != null && Files.isDirectory(specWp)
                                ? specWp
                                : null);
                return new InitialPlan(params, prompt, imageBlocks);
            }

            @Override
            public Map<String, Object> start(String workspaceId, Object plan) {
                var initial = (InitialPlan) plan;
                var params = new LinkedHashMap<String, Object>(initial.params());
                params.put("workspaceId", workspaceId);
                var created = create(params);
                @SuppressWarnings("unchecked")
                var agent = (Map<String, Object>) created.get("agent");
                boolean content = initial.prompt() != null || initial.imageBlocks() != null || params.get("fileBlocks") != null;
                if (content && agent != null) {
                    var send = new LinkedHashMap<String, Object>();
                    send.put("agentId", agent.get("id"));
                    send.put("workspaceId", workspaceId);
                    send.put("content", initial.prompt() == null ? "" : initial.prompt());
                    try {
                        sendMessage(send);
                    } catch (RuntimeException e) {
                        System.getLogger("intentd.agents").log(Level.WARNING, "workspace.create: failed to start initial agent turn: " + e.getMessage());
                    }
                }
                return created;
            }
        };
    }

    /**
     * The checks of {@code agent.create} that need no workspace (the
     * initial agent's are made before the workspace exists): model shape,
     * specialist, and an explicit, default or specialist provider that is
     * known and enabled.
     */
    void validatePlan(Map<String, Object> p, String method, Path specWp) {
        String model = optStr(p, "model");
        String providerId = optNonEmpty(p, "provider");
        String specialistId = optStr(p, "specialistId");
        optBoolStrict(p, "nameExplicitlySet");
        optBoolStrict(p, "rememberSpecialist");
        if (model != null && model.contains(":")) {
            throw RpcException.invalidParams("invalid params: model must be a bare model id without ':' (got \"" + model + "\"); pass the provider separately alongside the bare model");
        }
        if (model != null && SkillService.rustTrim(model).isEmpty()) {
            model = null;
        }
        String specialist = specialistId == null || specialists == null
                ? specialistId
                : specialists.canonicalIdOrErr(specialistId, specWp);
        if (providerId != null && !providerId.contains("@") && provider(providerId) == null) {
            var ids = new ArrayList<String>();
            for (var x : ProviderService.PROVIDERS) {
                ids.add((String) x.get("id"));
            }
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": unknown provider: "
                    + providerId
                    + " (known providers: "
                    + String.join(", ", ids)
                    + ")");
        }
        if (providerId == null
                && model == null
                && specialist != null
                && specialists != null
                && specialists.resolve(specialist, specWp) instanceof Map<?, ?> specDef
                && specDef.get("codingAgent") instanceof String coding
                && !coding.isEmpty()) {
            providerId = coding;
        }
        String effective = providerId != null ? providerId : derivedDefaultProvider();
        if (effective == null) {
            throw RpcException.invalidParams("invalid params: " + method + ": no default provider/model is configured — no explicit provider or model was given and model.defaultProvider is not set. Choose a provider in Settings > Agents, or pass an explicit provider/model.");
        }
        if (providerDisabled(effective)) {
            var prov = provider(effective);
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + effective
                    + "\" ("
                    + (prov == null ? effective : prov.get("displayName"))
                    + ") is not enabled — enable it in Settings > Providers, or choose an enabled provider or model.");
        }
    }

    /**
     * {@code agent_create_op} with the delegation fields the wire cannot set:
     * the parent agent, the task note and a forced {@code skipAutoCommit}.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> create(Map<String, Object> p, String parentAgentId, String taskNoteId,
            Boolean skipAutoCommitOverride) {
        if (p.get("agentId") != null) {
            throw RpcException.invalidParams("agentId: agent IDs are server-assigned and the field must be omitted");
        }
        String ws = requireWorkspace(p);
        String name = optStr(p, "name");
        String model = optStr(p, "model");
        Boolean nameExplicit = optBoolStrict(p, "nameExplicitlySet");
        boolean rememberSpecialist = Boolean.TRUE.equals(optBoolStrict(p, "rememberSpecialist"));
        String specialistId = optStr(p, "specialistId");
        String providerId = optNonEmpty(p, "provider");
        String effort = optStr(p, "reasoningEffort");
        Object metadata = p.get("metadata");
        Object contextReferences = p.get("contextReferences");
        Object imageBlocks = p.get("imageBlocks");
        Object fileBlocks = p.get("fileBlocks");
        Boolean isBackground = p.get("isBackground") instanceof Boolean b ? b : null;
        if (model != null && model.contains(":")) {
            throw RpcException.invalidParams("invalid params: model must be a bare model id without ':' (got \"" + model + "\"); pass the provider separately alongside the bare model");
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        boolean skipAutoCommit = git != null && !git.effectiveAutoCommit(ws);
        if (model != null && SkillService.rustTrim(model).isEmpty()) {
            model = null;
        }
        String method = "agent.create";
        // Specialist: canonical id (aliases resolved, unknown refused) and its display name as the default name.
        Path specWp = workspacePath(ws);
        String specialist = specialistId == null || specialists == null
                ? specialistId
                : specialists.canonicalIdOrErr(specialistId, specWp);
        boolean explicit = nameExplicit != null ? nameExplicit : name != null;
        if (name == null && specialist != null && specialists != null) {
            name = specialists.displayName(specialist, specWp);
        }
        if (name == null) {
            name = "Agent " + UUID.randomUUID()
                                  .toString()
                                  .replace("-", "")
                                  .substring(0, 6);
        }
        Map<String, Object> meta = metadata instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Long depth = meta != null && meta.get("delegationDepth") instanceof Long d
                ? d
                : null;
        String initialMessage = meta != null && meta.get("initialMessage") instanceof String im && !SkillService.rustTrim(im).isEmpty()
                ? im
                : null;
        if (contextReferences == null && meta != null) {
            contextReferences = meta.get("contextReferences") != null ? meta.get("contextReferences") : meta.get("contextRefs");
        }
        if (imageBlocks == null && meta != null) {
            imageBlocks = meta.get("imageBlocks");
        }
        if (fileBlocks == null && meta != null) {
            fileBlocks = meta.get("fileBlocks");
        }
        boolean background = isBackground != null
                ? isBackground
                : meta != null && meta.get("isBackground") instanceof Boolean b && b;
        // Provider: explicit (registered), else the settings default.
        if (providerId != null && !providerId.contains("@") && provider(providerId) == null) {
            var ids = new ArrayList<String>();
            for (var x : ProviderService.PROVIDERS) {
                ids.add((String) x.get("id"));
            }
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": unknown provider: "
                    + providerId
                    + " (known providers: "
                    + String.join(", ", ids)
                    + ")");
        }
        if (providerId == null
                && model == null
                && specialist != null
                && specialists != null
                && specialists.resolve(specialist, specWp) instanceof Map<?, ?> specDef
                && specDef.get("codingAgent") instanceof String coding
                && !coding.isEmpty()) {
            providerId = coding;
        }
        // A sub-agent without a provider (and no specialist pin) inherits its creator's (intent#8479).
        if (providerId == null && parentAgentId != null) {
            providerId = inheritableParentProvider(parentAgentId);
        }
        String effective = providerId != null ? providerId : derivedDefaultProvider();
        if (effective == null) {
            throw RpcException.invalidParams("invalid params: " + method + ": no default provider/model is configured — no explicit provider or model was given and model.defaultProvider is not set. Choose a provider in Settings > Agents, or pass an explicit provider/model.");
        }
        if (providerDisabled(effective)) {
            var prov = provider(effective);
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + effective
                    + "\" ("
                    + (prov == null ? effective : prov.get("displayName"))
                    + ") is not enabled — enable it in Settings > Providers, or choose an enabled provider or model.");
        }
        if (meta != null) {
            meta = new LinkedHashMap<>(meta);
            for (String k : List.of("specialistGeneratedBehaviorPrompt", "remotePlacement", "createdByPrincipalId", "backendParentWork")) {
                CatalogPage.swapRemove(meta, k);
            }
        }
        var remote = remoteAgents;
        if (p.containsKey("isolated") && p.get("isolated") != null && !(p.get("isolated") instanceof Boolean)) {
            throw RpcException.invalidParams("invalid params: isolated must be a boolean");
        }
        boolean isolated = Boolean.TRUE.equals(p.get("isolated"));
        if (isolated && p.get("placement") instanceof Map<?, ?> pm && "local".equals(pm.get("target"))) {
            throw new RpcException(RpcException.INVALID_PARAMS, "isolated-conflict: isolated: true cannot be combined with placement target \"local\"",
                    Map.of("code", "isolated-conflict"));
        }
        if (DaemonMode.orchestrator()) {
            // Every agent of an orchestrator runs on another machine.
            if (p.get("placement") instanceof Map<?, ?> pm && "local".equals(pm.get("target"))) {
                DaemonMode.refuse("placement target \"local\"");
            }
            if (remote == null) {
                DaemonMode.refuse("a local agent");
            }
        }
        // A remote agent's sub-agent with an open placement goes to its parent's machine first.
        // placement.target "e2b": a new sandbox of an E2B entry (nodes.md "Cloud machines").
        Admitted cloudEntry = remote == null ? null : remote.admitCloud(p.get("placement"), effective);
        // A cloud agent's sub-agent with no placement shares its parent's sandbox, unless isolated: true.
        boolean cloudChild = !isolated
                && remote != null
                && cloudEntry == null
                && parentAgentId != null
                && p.get("placement") == null
                && remote.cloudAgent(parentAgentId);
        Map<String, Object> machine;
        RemoteAgents.WALK_PROVIDER.set(effective);
        try {
            machine = remote == null || cloudEntry != null
                    ? null
                    : cloudChild
                            ? remote.admitCloudChild(ws, parentAgentId, effective)
                            : parentAgentId != null && remote.placed(parentAgentId)
                                    ? remote.admitChild(ws, p.get("placement"), parentAgentId)
                                    : isolated ? remote.admitIsolated(ws, p.get("placement")) : remote.admit(ws, p.get("placement"));
        } finally {
            RemoteAgents.WALK_PROVIDER.remove();
        }
        if (machine != null && machine.get("cloudAdmitted") instanceof Admitted walked) {
            // The walk admitted a cloud entry row: a new sandbox there.
            cloudEntry = walked;
            machine = null;
        }
        if (isolated && machine == null && cloudEntry == null) {
            throw new RpcException(RpcException.INTERNAL, "placement-unavailable: no isolated checkout place is available for this agent",
                    Map.of("code", "placement-unavailable", "reason", "no-isolated-place"));
        }
        if (machine != null && providers != null && !cloudChild) {
            // remote_launch_needs: the launch rules for the selected configuration on a machine.
            providers.remoteLaunchPlan(effective, false);
        }
        var s = new Session();
        s.id = "agent-" + UUID.randomUUID();
        s.workspaceId = ws;
        s.name = name;
        s.nameExplicitlySet = explicit;
        s.model = model;
        s.reasoningEffort = effort == null || SkillService.rustTrim(effort).isEmpty()
                ? null
                : effort;
        s.provider = effective;
        s.status = "Idle";
        s.skipAutoCommit = skipAutoCommitOverride != null ? skipAutoCommitOverride : skipAutoCommit;
        s.parentAgentId = parentAgentId;
        s.taskNoteId = taskNoteId;
        s.delegationDepth = depth;
        s.initialMessage = initialMessage;
        s.contextReferences = contextReferences;
        s.imageBlocks = imageBlocks;
        s.fileBlocks = fileBlocks;
        s.isBackground = background;
        s.metadata = meta != null ? meta : metadata;
        s.specialist = specialist;
        if (specialist != null && specialists != null) {
            var injection = specialists.promptInjection(specialist, specWp, w.flag("plain_folder"));
            var obj = s.metadata instanceof Map<?, ?> mm ? new LinkedHashMap<String, Object>((Map<String, Object>) mm) : new LinkedHashMap<String, Object>();
            if (injection != null) {
                boolean override = obj.get("behaviorPrompt") instanceof String bp && !SkillService.rustTrim(bp).isEmpty();
                if (!override && injection.behaviorPrompt() != null) {
                    obj.put("specialistGeneratedBehaviorPrompt", injection.behaviorPrompt());
                    obj.put("behaviorPrompt", injection.behaviorPrompt());
                }
                obj.put("specialistName", injection.name());
                if (injection.roleReminder() != null) {
                    obj.put("specialistRoleReminder", injection.roleReminder());
                } else {
                    CatalogPage.swapRemove(obj, "specialistRoleReminder");
                }
            }
            obj.put("specialistIsOrchestrator", specialists.isOrchestrator(specialist, specWp));
            s.metadata = obj;
        }
        s.harnessVersion = HARNESS_VERSION;
        s.harnessFeatures = featuresSnapshot();
        s.createdAt = Ids.now();
        s.updatedAt = s.createdAt;
        boolean taskGraph = Boolean.TRUE.equals(((Map<String, Object>) s.harnessFeatures).get("taskGraph"));
        boolean rememberNow = rememberSpecialist && manualForeground(s);
        store.tx(db -> {
            store.insertRow(db, "agent_session", row(s, taskGraph));
            if (rememberNow) {
                var pref = new LinkedHashMap<String, Object>();
                pref.put("specialistId", s.specialist);
                store.setSetting(db, "workspace.agentCreationPreferences:" + ws, Json.write(pref));
            }
            return null;
        });
        // Global usage stats (D2): count this session start; a parent makes it a sub-agent.
        var stats = runtime.usageStats;
        if (stats != null) {
            stats.recordSessionStarted(s.model, s.provider, derivedDefaultProvider(), s.parentAgentId != null);
        }
        if (machine != null) {
            remote.place(ws, s.id, machine, p.get("placement"),
                    isolated ? null : parentAgentId);
            if (cloudChild) {
                remote.markCloudChild(s.id, parentAgentId);
            }
        }
        if (cloudEntry != null) {
            remote.placeCloud(ws, s.id, cloudEntry);
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("name", s.name);
        events.publishSession("agent:created", ws, s.id, data);
        var out = new LinkedHashMap<String, Object>();
        out.put(
                "agent",
                lite(s, 0, null, null, null, null,
                        null, null));
        if (machine != null) {
            out.put("notice", "This agent runs on " + machine.get("name") + " and starts from the workspace's last commit; uncommitted changes are not carried.");
        }
        return out;
    }

    /**
     * {@code AgentLite} plus the effective permission policy after {@code
     * permissionPolicy}.
     */
    Map<String, Object> lite(
            Session s,
            long messageCount,
            String lastAgent,
            String lastUser,
            String digest,
            String role,
            String lastId,
            Object lastToolUse) {
        var m = AgentModel.lite(s, messageCount, lastAgent, lastUser, digest, role,
                lastId, lastToolUse);
        String policy = runtime.policyFor(s);
        // project_lite_with_flags_inner: the live activity overlay.
        boolean terminal = List.of("completed", "error", "deleted").contains(s.status);
        boolean responding = !terminal && runtime.isBusy(s.id);
        var live = responding ? runtime.liveTurn(s.id) : null;
        boolean waitingOnTool = live != null && hasUnresolvedToolUse(live);
        var waitingFor = new ArrayList<Object>();
        if (!terminal && runtime.watches != null) {
            for (var w : runtime.watches.waitingForParent(s.id)) {
                if (!waitingFor.contains(w.childAgentId())) {
                    waitingFor.add(w.childAgentId());
                }
            }
        }
        String streamAt = live != null ? live.lastActivityAt : null;
        var context = runtime.contextUsageFor(s.id, s.provider);
        boolean compactable = runtime.compactableFor(s.id);
        Preview preview = null;
        if (live != null) {
            synchronized (live) {
                preview = AgentPreview.liveResponseAndDigest(live.textBlocks(), !live.text.isEmpty() && !live.pendingThought);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        var placedFields = remoteAgents == null ? null : remoteAgents.fields(s.id);
        if (placedFields != null) {
            m = new LinkedHashMap<>(m);
            m.putAll(placedFields);
        }
        for (var e : m.entrySet()) {
            String k = e.getKey();
            Object v = e.getValue();
            switch (k) {
                case "isResponding" -> v = responding;
                case "isWaitingOnTool" -> v = waitingOnTool;
                case "isWaitingForOtherAgents" -> v = !waitingFor.isEmpty();
                case "waitingForAgentIds" -> v = waitingFor;
                case "turnInFlight" -> v = streamAt != null;
                case "lastActivity" -> {
                    if (streamAt != null && (v == null || streamAt.compareTo((String) v) >= 0)) {
                        v = streamAt;
                    }
                }
                default -> {}
            }
            out.put(k, v);
            if (k.equals("turnInFlight") && streamAt != null) {
                out.put("lastStreamActivityAt", streamAt);
            }
            if (k.equals("steerable")) {
                if (context != null) {
                    out.put("contextUsage", context);
                }
                if (compactable) {
                    out.put("compactable", true);
                }
            }
            if (k.equals("permissionPolicy")) {
                out.put("effectivePermissionPolicy", policy);
            }
        }
        if (preview != null) {
            if (preview.response() != null) {
                out.put("lastMessageRole", "assistant");
                out.put("lastAgentResponse", preview.response());
            }
            if (preview.digest() != null) {
                out.put("digest", preview.digest());
            }
        }
        var pr = providers;
        // The live process started with a profile's earlier saved settings (§5.54 activation).
        if (pr != null && pr.liveActivation.usesEarlierSettings(s.id)) {
            out.put("usingEarlierProfileSettings", true);
        }
        // provider_replacement_required: a named profile selection whose next turn would be refused.
        String reason = pr == null ? null : pr.replacementReason(s.provider);
        if (reason != null) {
            var r = new LinkedHashMap<String, Object>();
            r.put("providerRef", s.provider);
            r.put("reason", reason);
            out.put("providerReplacementRequired", r);
        }
        return out;
    }

    /**
     * {@code has_unresolved_tool_use}: a live tool_use block without its
     * tool_result.
     */
    static boolean hasUnresolvedToolUse(Transcript live) {
        List<Map<String, Object>> blocks;
        synchronized (live) {
            blocks = live.snapshotBlocks();
        }
        for (var b : blocks) {
            if (!"tool_use".equals(b.get("type")) || !(b.get("toolCallId") instanceof String id)) {
                continue;
            }
            boolean resolved = blocks.stream().anyMatch(c -> "tool_result".equals(c.get("type")) && id.equals(c.get("tool_use_id")));
            if (!resolved) {
                return true;
            }
        }
        return false;
    }

    static Map<String, Object> row(Session s, boolean taskGraph) {
        var r = new LinkedHashMap<String, Object>();
        r.put("id", s.id);
        r.put("workspace_id", s.workspaceId);
        r.put("backend_session_id", s.backendSessionId);
        r.put("acp_session_id", s.acpSessionId);
        r.put("name", s.name);
        r.put("name_explicitly_set", s.nameExplicitlySet ? 1L : 0L);
        r.put("model", s.model);
        r.put("provider", s.provider);
        r.put("status", s.status);
        r.put("is_active", s.isActive ? 1L : 0L);
        r.put("created_at", s.createdAt);
        r.put("updated_at", s.updatedAt);
        r.put("parent_agent_id", s.parentAgentId);
        r.put("specialist", s.specialist);
        r.put("task_note_id", s.taskNoteId);
        r.put("skip_auto_commit", s.skipAutoCommit ? 1L : 0L);
        r.put("completion_report", s.completionReport);
        r.put("completion_report_timestamp", s.completionReportTimestamp);
        r.put("attention_request_kind", s.attentionRequestKind);
        r.put("attention_request_reason", s.attentionRequestReason);
        r.put("attention_request_timestamp", s.attentionRequestTimestamp);
        r.put("delegation_depth", s.delegationDepth);
        r.put("initial_message", s.initialMessage);
        r.put("context_references", s.contextReferences == null ? null : Json.write(s.contextReferences));
        r.put("image_blocks", s.imageBlocks == null ? null : Json.write(s.imageBlocks));
        r.put("file_blocks", s.fileBlocks == null ? null : Json.write(s.fileBlocks));
        r.put("is_background", s.isBackground ? 1L : 0L);
        r.put("metadata", s.metadata == null ? null : Json.write(s.metadata));
        r.put("stop_reason", s.stopReason);
        r.put("stop_reason_timestamp", s.stopReasonTimestamp);
        r.put("stop_reason_error_code", s.stopReasonErrorCode);
        r.put("stop_reason_provider_id", s.stopReasonProviderId);
        r.put("reasoning_effort", s.reasoningEffort);
        r.put("effort_levels", s.effortLevels == null ? null : Json.write(s.effortLevels));
        r.put("task_graph_enabled", taskGraph ? 1L : 0L);
        r.put("harness_version", s.harnessVersion);
        r.put("harness_features", s.harnessFeatures == null ? null : Json.write(s.harnessFeatures));
        r.put("retired_at", s.retiredAt);
        r.put("notifications_muted", s.notificationsMuted ? 1L : 0L);
        r.put("pinned", s.pinned ? 1L : 0L);
        r.put("permission_policy", s.permissionPolicy);
        r.put("auto_approve_proposed_workspaces", s.autoApproveProposedWorkspaces ? 1L : 0L);
        r.put("goal", s.goal);
        r.put("goal_set_by", s.goalSetBy == null ? null : Json.write(s.goalSetBy));
        return r;
    }

    private static Object json(Object raw) {
        return raw instanceof String s ? Json.parse(s) : null;
    }

    /**
     * #4390: {@code agent.getCondensedTimeline} paginated condensed timeline
     * read.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> getCondensedTimeline(Map<String, Object> raw, Session s, String id) {
        if (raw.containsKey("limit") && raw.get("limit") != null && !(raw.get("limit") instanceof Long)) {
            throw RpcException.invalidParams("limit must be an integer");
        }
        if (raw.containsKey("aroundSeq")
                && raw.get("aroundSeq") != null
                && (!(raw.get("aroundSeq") instanceof Long seq) || seq < 0)) {
            throw RpcException.invalidParams("aroundSeq must be a non-negative integer");
        }
        if (raw.containsKey("includeInProgress") && raw.get("includeInProgress") != null && !(raw.get("includeInProgress") instanceof Boolean)) {
            throw RpcException.invalidParams("includeInProgress must be a boolean");
        }
        var conv = (Map<String, Object>) new Conversation(store, runtime).get(raw, s, id);
        var messages = conv.get("messages") instanceof List<?> l ? l : List.of();
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", id);
        out.put("items", messages);
        out.put("hasMore", Boolean.TRUE.equals(conv.get("hasMore")));
        if (conv.get("nextToken") != null) {
            out.put("nextToken", conv.get("nextToken"));
        }
        out.put("totalMessages", conv.getOrDefault("totalMessages", (long) messages.size()));
        return out;
    }

    /**
     * #4390: {@code agent.getCondensedGroup} lazy expansion of one condensed
     * group range.
     */
    private Map<String, Object> getCondensedGroup(Map<String, Object> raw, Session s, String id) {
        if (!(raw.get("startSeq") instanceof Long startSeq) || startSeq < 0) {
            throw RpcException.invalidParams("startSeq must be a non-negative integer");
        }
        if (!(raw.get("endSeq") instanceof Long endSeq) || endSeq < startSeq) {
            throw RpcException.invalidParams("endSeq must be an integer >= startSeq");
        }
        String detail = "headers";
        if (raw.get("detail") != null) {
            if (!(raw.get("detail") instanceof String d) || (!"headers".equals(d) && !"messages".equals(d))) {
                throw RpcException.invalidParams("detail must be \"headers\" or \"messages\"");
            }
            detail = d;
        }
        long limit = raw.get("limit") instanceof Long l && l > 0
                ? Math.min(l, 200L)
                : 50L;
        var rows = store.tx(db -> store.rows(db, "SELECT id, seq, role, content, metadata, created_at FROM agent_message WHERE agent_id = ? AND seq >= ? AND seq <= ? ORDER BY seq ASC LIMIT ?",
                id, startSeq, endSeq, limit + 1));
        boolean hasMore = rows.size() > limit;
        if (hasMore) {
            rows = rows.subList(0, (int) limit);
        }
        var messages = new ArrayList<Map<String, Object>>();
        for (var r : rows) {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", r.get("id"));
            m.put("seq", r.get("seq"));
            m.put("role", r.get("role"));
            m.put("content", r.get("content"));
            m.put("timestamp", r.get("created_at"));
            if (r.get("metadata") instanceof String ms && !ms.isEmpty()) {
                m.put("metadata", Json.parse(ms));
            }
            messages.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", id);
        out.put("startSeq", startSeq);
        out.put("endSeq", endSeq);
        out.put("detail", detail);
        out.put("items", messages);
        out.put("messages", messages);
        out.put("hasMore", hasMore);
        return out;
    }

    private static boolean bool(Object v) {
        return v instanceof Long l && l != 0;
    }

    @SuppressWarnings("unchecked")
    static Session fromRow(Map<String, Object> r) {
        var s = new Session();
        s.id = (String) r.get("id");
        s.workspaceId = (String) r.get("workspace_id");
        s.parentAgentId = (String) r.get("parent_agent_id");
        s.backendSessionId = (String) r.get("backend_session_id");
        s.acpSessionId = (String) r.get("acp_session_id");
        s.name = (String) r.get("name");
        s.nameExplicitlySet = bool(r.get("name_explicitly_set"));
        // normalize_compound_model on read.
        String model = (String) r.get("model");
        String provider = (String) r.get("provider");
        if (model != null && model.contains(":")) {
            String trimmed = model.replaceFirst("^:+", "");
            int colon = trimmed.indexOf(':');
            if (colon >= 0) {
                provider = trimmed.substring(0, colon);
                String rest = trimmed.substring(colon + 1);
                model = rest.isEmpty() ? null : rest;
            } else {
                model = trimmed.isEmpty() ? null : trimmed;
            }
        }
        s.model = model;
        s.provider = provider;
        s.reasoningEffort = (String) r.get("reasoning_effort");
        s.effortLevels = (List<Object>) json(r.get("effort_levels"));
        s.specialist = (String) r.get("specialist");
        s.status = (String) r.get("status");
        s.isActive = bool(r.get("is_active"));
        s.taskNoteId = (String) r.get("task_note_id");
        s.skipAutoCommit = bool(r.get("skip_auto_commit"));
        s.completionReport = (String) r.get("completion_report");
        s.completionReportTimestamp = (String) r.get("completion_report_timestamp");
        s.attentionRequestKind = (String) r.get("attention_request_kind");
        s.attentionRequestReason = (String) r.get("attention_request_reason");
        s.attentionRequestTimestamp = (String) r.get("attention_request_timestamp");
        s.delegationDepth = (Long) r.get("delegation_depth");
        s.initialMessage = (String) r.get("initial_message");
        s.contextReferences = json(r.get("context_references"));
        s.imageBlocks = json(r.get("image_blocks"));
        s.fileBlocks = json(r.get("file_blocks"));
        s.isBackground = bool(r.get("is_background"));
        s.metadata = r.get("metadata") instanceof String m && !m.isEmpty()
                ? Json.parse(m)
                : null;
        s.stopReason = (String) r.get("stop_reason");
        s.stopReasonTimestamp = (String) r.get("stop_reason_timestamp");
        s.stopReasonErrorCode = (String) r.get("stop_reason_error_code");
        s.stopReasonProviderId = (String) r.get("stop_reason_provider_id");
        s.retiredAt = (String) r.get("retired_at");
        s.notificationsMuted = bool(r.get("notifications_muted"));
        s.pinned = bool(r.get("pinned"));
        s.permissionPolicy = (String) r.get("permission_policy");
        s.autoApproveProposedWorkspaces = bool(r.get("auto_approve_proposed_workspaces"));
        s.goal = (String) r.get("goal");
        s.goalSetBy = json(r.get("goal_set_by"));
        s.harnessVersion = (String) r.get("harness_version");
        s.harnessFeatures = json(r.get("harness_features"));
        s.createdAt = (String) r.get("created_at");
        s.updatedAt = (String) r.get("updated_at");
        return s;
    }

    /**
     * {@code agent.getSession} (bounded): the session row with its stored
     * system prompt, {@code steerable}, {@code promptBreakdown} and the newest
     * slim message page trimmed to the 480 KB session budget. The router
     * ignores {@code workspaceId}, as intentd does.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> getSession(String id) {
        var s = load(id);
        if (s == null) {
            throw RpcException.notFound("Agent not found");
        }
        var promptRows = store.tx(db -> store.rows(db, "SELECT system_prompt, prompt_breakdown FROM agent_session_prompt WHERE agent_id = ?", id));
        var promptRow = promptRows.isEmpty() ? null : promptRows.getFirst();
        s.systemPrompt = promptRow == null ? null : (String) promptRow.get("system_prompt");
        s.pendingDeleteAt = pendingDeleteAt(id);
        s.messages = List.of();
        if (s.metadata instanceof Map<?, ?> md) {
            var copy = new LinkedHashMap<String, Object>((Map<String, Object>) md);
            for (String key : List.of("providerReturn", "manualChoice", "createdByPrincipalId")) {
                CatalogPage.swapRemove(copy, key);
            }
            s.metadata = copy;
        }
        var page = new Conversation(store, runtime).page(s, id, 50L, null, null, null,
                false);
        var out = AgentModel.sessionWire(s);
        out.put("steerable", runtime.steerable(id));
        Object breakdown;
        if (!List.of(
                "3.10",
                "3.12",
                "3.13",
                "3.14",
                "3.15",
                "3.16",
                "3.17",
                "3.18",
                "3.19",
                "3.20",
                "3.21",
                "3.22",
                "3.23",
                "3.24")
                .contains(s.harnessVersion)) {
            var m = new LinkedHashMap<String, Object>();
            m.put("available", false);
            m.put("reason", "harness-predates-breakdown");
            breakdown = m;
        } else if (promptRow != null && promptRow.get("prompt_breakdown") instanceof String raw && SerdeJson.parse(raw) instanceof Map<?, ?> stored) {
            var m = new LinkedHashMap<String, Object>((Map<String, Object>) stored);
            m.put("available", true);
            breakdown = m;
        } else {
            var m = new LinkedHashMap<String, Object>();
            m.put("available", false);
            m.put("reason", "not-recorded");
            breakdown = m;
        }
        out.put("promptBreakdown", breakdown);
        var messages = new ArrayList<Object>((List<Object>) page.get("messages"));
        long total = (Long) page.get("totalMessages");
        long head = ToolBlocks.serializedSize(out);
        var sizes = new ArrayList<Integer>();
        long sum = 0;
        for (Object m : messages) {
            long size = ToolBlocks.serializedSize(m) + 1;
            sizes.add((int) size);
            sum += size;
        }
        long budget = Math.max(0, ToolBlocks.SLIM_PAGE_BUDGET - head);
        int lo = sum <= budget ? 0 : Pagination.budgetPage(sizes, new Newest(), budget)[0];
        int pageLen = messages.size();
        messages.subList(0, lo).clear();
        long firstServed = Math.max(0, total - pageLen) + lo;
        Object nextToken = lo == 0 ? page.get("nextToken") : Pagination.remintBackward((int) firstServed);
        out.put("messagesTotal", total);
        out.put("messagesTruncated", messages.size() < total);
        out.put("messagesNextToken", nextToken);
        out.put("messages", messages);
        return out;
    }

    /**
     * {@code agent.rename}: trimmed non-empty name, explicit; {@code
     * skipIfExplicitlySet}.
     */
    Map<String, Object> rename(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("name") instanceof String raw)) {
            throw RpcException.invalidParams("Missing required parameter: name");
        }
        String name = SkillService.rustTrim(raw);
        if (name.isEmpty()) {
            throw RpcException.invalidParams("Name cannot be empty");
        }
        boolean skip = Boolean.TRUE.equals(p.get("skipIfExplicitlySet"));
        var s = load(id);
        if (s == null) {
            throw RpcException.internal("Agent \"" + id + "\" not found");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        if (skip && s.nameExplicitlySet) {
            out.put("name", s.name);
            out.put("skipped", true);
            return out;
        }
        String now = Ids.now();
        store.tx(db -> store.exec(db, "UPDATE agent_session SET name = ?, name_explicitly_set = 1, updated_at = ? WHERE id = ? AND workspace_id = ?",
                name, now, id, s.workspaceId));
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("name", name);
        data.put("nameExplicitlySet", true);
        events.publishSession("agent:renamed", s.workspaceId, id, data);
        out.put("name", name);
        return out;
    }

    private ModelCatalog models;

    public void useModels(ModelCatalog models) {
        this.models = models;
    }

    /** The model catalog (null until wired). */
    ModelCatalog modelCatalog() {
        return models;
    }

    /**
     * {@code ensure_bare_model_matches_provider}: reject a bare model id that
     * another provider's cached catalog claims while the requested provider's
     * own cached catalog lacks it (probe-free; no evidence passes).
     */
    void ensureBareModelMatchesProvider(String method, String providerId, String modelId) {
        if (modelId.equals("default") || models == null) {
            return;
        }
        var cfg = provider(providerId);
        String effective = cfg == null ? providerId : (String) cfg.get("id");
        Boolean requested = models.cachedCatalogClaims(effective, modelId);
        if (Boolean.TRUE.equals(requested)) {
            return;
        }
        var owners = new ArrayList<String>();
        for (var src : ModelCatalog.SOURCES) {
            if (Boolean.TRUE.equals(models.cachedCatalogClaims(src.id(), modelId))) {
                owners.add(src.id());
            }
        }
        if (!owners.isEmpty() && Boolean.FALSE.equals(requested)) {
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": model "
                    + modelId
                    + " does not belong to provider "
                    + effective
                    + " (providers with this model: "
                    + String.join(", ", owners)
                    + "); pass providerId to select the intended provider");
        }
    }

    /**
     * {@code ensure_provider_available}: enabled, then runnable (installed, or
     * an npx fallback with npx present). Sign-in verdicts are not cached yet.
     */
    void ensureProviderAvailable(String method, String providerId) {
        var cfg = provider(CompleteOnce.base(providerId));
        String display = cfg == null ? providerId : (String) cfg.get("displayName");
        if (providerDisabled(providerId)) {
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + providerId
                    + "\" ("
                    + display
                    + ") is not enabled — enable it in Settings > Providers, or choose an enabled provider or model.");
        }
        if (cfg == null) {
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + providerId
                    + "\" ("
                    + display
                    + ") is not available — it is not a registered provider.");
        }
        var paths = new LinkedHashMap<String, String>();
        if (setting("providers.paths") instanceof Map<?, ?> m) {
            m.forEach((k, v) -> {
                if (k instanceof String key && v instanceof String val) {
                    paths.put(key, val);
                }
            });
        }
        var a = ProviderDiscovery.availability(cfg, paths);
        if (a.gatedOff() != null) {
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + providerId
                    + "\" ("
                    + display
                    + ") is not available — "
                    + a.gatedOff()
                    + ".");
        }
        boolean npxFallback = cfg.get("fallbackNpxPackage") instanceof String || cfg.get("npxOnlyPackage") instanceof String;
        if (!(a.installed() || (npxFallback && ProviderDiscovery.findNpx() != null))) {
            throw RpcException.invalidParams("invalid params: "
                    + method
                    + ": provider \""
                    + providerId
                    + "\" ("
                    + display
                    + ") is not available — it is not installed. Choose an available provider in Settings > Agents, or install "
                    + display
                    + ".");
        }
    }

    /** {@code agent.setModel}: emits {@code agent:updated}. */
    @SuppressWarnings("unchecked")
    Map<String, Object> setModel(Map<String, Object> p) {
        String method = "agent.setModel";
        String id = requireAgentId(p);
        if (!(p.get("modelId") instanceof String modelId)) {
            throw RpcException.invalidParams("Missing required parameter: modelId");
        }
        Object rawProvider = p.get("providerId");
        if (rawProvider != null && !(rawProvider instanceof String)) {
            throw RpcException.invalidParams("agent.setModel: providerId must be a string");
        }
        String providerId = rawProvider instanceof String ps && !SkillService.rustTrim(ps).isEmpty()
                ? SkillService.rustTrim(ps)
                : null;
        if (!(p.get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.internal("Agent \"" + id + "\" not found");
        }
        String target;
        if (providerId != null) {
            if (!providerId.contains("@") && provider(providerId) == null) {
                var ids = new ArrayList<String>();
                for (var x : ProviderService.PROVIDERS) {
                    ids.add((String) x.get("id"));
                }
                throw RpcException.invalidParams("invalid params: "
                        + method
                        + ": unknown provider: "
                        + providerId
                        + " (known providers: "
                        + String.join(", ", ids)
                        + ")");
            }
            ensureBareModelMatchesProvider(method, providerId, modelId);
            String current = s.provider != null && !s.provider.isEmpty()
                    ? s.provider
                    : derivedDefaultProvider();
            if (!providerId.equals(current)) {
                ensureProviderAvailable(method, providerId);
            }
            target = providerId;
        } else {
            target = s.provider != null && !s.provider.isEmpty()
                    ? s.provider
                    : derivedDefaultProvider();
            if (target == null) {
                throw RpcException.invalidParams("invalid params: " + method + ": no default provider/model is configured — no explicit provider or model was given and model.defaultProvider is not set. Choose a provider in Settings > Agents, or pass an explicit provider/model.");
            }
            ensureBareModelMatchesProvider(method, target, modelId);
        }
        String choice = EventBus.uuidV7();
        String now = Ids.now();
        store.tx(
                db -> {
                    var rows = store.rows(db, "SELECT metadata FROM agent_session WHERE id = ? AND workspace_id = ?", id, s.workspaceId);
                    if (rows.isEmpty()) {
                        throw RpcException.internal("Agent \"" + id + "\" not found");
                    }
                    Map<String, Object> doc = rows.getFirst().get("metadata") instanceof String text && Json.parse(text) instanceof Map<?, ?> m
                            ? new LinkedHashMap<>((Map<String, Object>) m)
                            : new LinkedHashMap<>();
                    doc.put("manualChoice", choice);
                    // A manual choice is the new home provider: a pending return is dropped (§5.54).
                    doc.remove(ProviderReturn.METADATA_KEY);
                    store.exec(
                            db,
                            "UPDATE agent_session SET " + "reasoning_effort = CASE WHEN reasoning_effort_auto = 1 AND model IS NOT ? THEN NULL ELSE reasoning_effort END, " + "reasoning_effort_auto = CASE WHEN reasoning_effort_auto = 1 AND model IS NOT ? THEN 0 ELSE reasoning_effort_auto END, " + "model = ?, provider = ?, updated_at = ?, metadata = ?, resolved_model = NULL WHERE id = ? AND workspace_id = ?",
                            modelId,
                            modelId,
                            modelId,
                            target,
                            now,
                            Json.write(doc),
                            id,
                            s.workspaceId);
                    return null;
                });
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("modelId", modelId);
        events.publishSession("agent:updated", s.workspaceId, id, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("modelId", modelId);
        return out;
    }

    private static final List<String> UPDATE_FIELDS = List.of(
            "status",
            "isActive",
            "acpSessionId",
            "backendSessionId",
            "name",
            "nameExplicitlySet",
            "model",
            "reasoningEffort",
            "provider",
            "systemPrompt",
            "specialist",
            "taskNoteId",
            "skipAutoCommit",
            "completionReport",
            "completionReportTimestamp",
            "delegationDepth",
            "initialMessage",
            "contextReferences",
            "imageBlocks",
            "fileBlocks",
            "isBackground",
            "notificationsMuted",
            "pinned",
            "permissionPolicy",
            "autoApproveProposedWorkspaces");

    private static final List<String> STATUSES = List.of("pending", "active", "idle", "error", "deleted", "Idle",
            "Waiting", "Completed", "Processing");

    private static String optionalString(Object v, String field) {
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("invalid params: agent.update: `" + field + "` must be a string or null");
    }

    private static boolean bool(Object v, String field) {
        if (v instanceof Boolean b) {
            return b;
        }
        throw RpcException.invalidParams("invalid params: agent.update: `" + field + "` must be a boolean");
    }

    private static String serdeKind(Object v) {
        return switch (v) {
            case null -> "unit value";
            case Boolean b -> "boolean `" + b + "`";
            case Long l -> (l < 0 ? "integer `" : "integer `") + l + "`";
            case Double d -> "floating point `" + Json.write(d) + "`";
            case List<?> l -> "sequence";
            case Map<?, ?> m -> "map";
            default -> "value";
        };
    }

    /**
     * {@code agent.update}: a partial change set over the allow-listed
     * fields, the store's provider / acpSessionId invariants, preference-only
     * narrow writes, and {@code agent:renamed} (name alone) or
     * {@code agent:updated}.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> update(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!p.containsKey("changes")) {
            throw RpcException.invalidParams("Missing required parameter: changes");
        }
        if (!(p.get("changes") instanceof Map<?, ?> raw)) {
            throw RpcException.invalidParams("invalid params: agent.update: `changes` must be an object");
        }
        var changes = new LinkedHashMap<String, Object>((Map<String, Object>) raw);
        boolean remember;
        Object rs = changes.containsKey("rememberSpecialist") ? changes.get("rememberSpecialist") : null;
        CatalogPage.swapRemove(changes, "rememberSpecialist");
        if (rs == null) {
            remember = false;
        } else if (rs instanceof Boolean b) {
            remember = b;
        } else {
            throw RpcException.invalidParams("invalid params: agent.update: `rememberSpecialist` must be a boolean");
        }
        if (remember && !changes.containsKey("specialist")) {
            throw RpcException.invalidParams("invalid params: agent.update: remembering requires `specialist` in changes");
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.notFound("Agent not found");
        }
        var promptRows = store.tx(db -> store.rows(db, "SELECT system_prompt FROM agent_session_prompt WHERE agent_id = ?", id));
        s.systemPrompt = promptRows.isEmpty() ? null : (String) promptRows.getFirst().get("system_prompt");
        String priorModel = s.model;
        String priorPrompt = s.systemPrompt;
        String priorSpecialist = s.specialist;
        String storedProvider = s.provider;
        String storedAcp = s.acpSessionId;
        for (String key : changes.keySet()) {
            if (!UPDATE_FIELDS.contains(key)) {
                throw RpcException.invalidParams("invalid params: agent.update: unknown field `" + key + "` in `changes`");
            }
        }
        boolean onlyName = changes.containsKey("name");
        for (var e : changes.entrySet()) {
            String key = e.getKey();
            Object v = e.getValue();
            if (!key.equals("name")) {
                onlyName = false;
            }
            switch (key) {
                case "status" -> {
                    if (v instanceof String st) {
                        if (!STATUSES.contains(st)) {
                            throw RpcException.invalidParams("invalid params: agent.update: invalid status: unknown variant `" + st + "`, expected one of `pending`, `active`, `idle`, `error`, `deleted`, `Idle`, `Waiting`, `Completed`, `Processing`");
                        }
                        s.status = st;
                    } else {
                        throw RpcException.invalidParams("invalid params: agent.update: invalid status: invalid type: " + serdeKind(v) + ", expected string or map");
                    }
                }
                case "isActive" -> s.isActive = bool(v, "isActive");
                case "acpSessionId" -> s.acpSessionId = optionalString(v, "acpSessionId");
                case "backendSessionId" -> s.backendSessionId = optionalString(v, "backendSessionId");
                case "name" -> {
                    if (!(v instanceof String n)) {
                        throw RpcException.invalidParams("invalid params: agent.update: `name` must be a string");
                    }
                    s.name = n;
                    s.nameExplicitlySet = true;
                }
                case "nameExplicitlySet" -> s.nameExplicitlySet = bool(v, "nameExplicitlySet");
                case "model" -> s.model = optionalString(v, "model");
                case "reasoningEffort" -> {
                    String eff = optionalString(v, "reasoningEffort");
                    s.reasoningEffort = eff == null || SkillService.rustTrim(eff).isEmpty()
                            ? null
                            : eff;
                }
                case "provider" -> s.provider = optionalString(v, "provider");
                case "systemPrompt" -> s.systemPrompt = optionalString(v, "systemPrompt");
                case "specialist" -> {
                    String spec = optionalString(v, "specialist");
                    if (spec == null) {
                        if (s.metadata instanceof Map<?, ?> md) {
                            var copy = new LinkedHashMap<String, Object>((Map<String, Object>) md);
                            CatalogPage.swapRemove(copy, "specialistIsOrchestrator");
                            s.metadata = copy;
                        }
                    } else if (specialists != null) {
                        var wp = workspacePath(s.workspaceId);
                        spec = specialists.canonicalIdOrErr(spec, wp);
                        var copy = s.metadata instanceof Map<?, ?> md ? new LinkedHashMap<String, Object>((Map<String, Object>) md) : new LinkedHashMap<String, Object>();
                        copy.put("specialistIsOrchestrator", specialists.isOrchestrator(spec, wp));
                        s.metadata = copy;
                    }
                    s.specialist = spec;
                }
                case "taskNoteId" -> s.taskNoteId = optionalString(v, "taskNoteId");
                case "skipAutoCommit" -> s.skipAutoCommit = bool(v, "skipAutoCommit");
                case "completionReport" -> s.completionReport = optionalString(v, "completionReport");
                case "completionReportTimestamp" -> s.completionReportTimestamp = optionalString(v, "completionReportTimestamp");
                case "delegationDepth" -> {
                    if (v == null) {
                        s.delegationDepth = null;
                    } else if (v instanceof Long l) {
                        s.delegationDepth = l;
                    } else {
                        throw RpcException.invalidParams("invalid params: agent.update: `delegationDepth` must be an integer");
                    }
                }
                case "initialMessage" -> s.initialMessage = optionalString(v, "initialMessage");
                case "contextReferences" -> s.contextReferences = v;
                case "imageBlocks" -> {
                    if (v != null) {
                        Attachments.validate("agent.update", v, null);
                    }
                    s.imageBlocks = v;
                }
                case "fileBlocks" -> {
                    if (v != null) {
                        Attachments.validate("agent.update", null, v);
                    }
                    s.fileBlocks = v;
                }
                case "isBackground" -> s.isBackground = bool(v, "isBackground");
                case "notificationsMuted" -> s.notificationsMuted = bool(v, "notificationsMuted");
                case "pinned" -> s.pinned = bool(v, "pinned");
                case "permissionPolicy" -> {
                    if (v == null) {
                        s.permissionPolicy = null;
                    } else if (v instanceof String pol && List.of("interactive", "allow", "auto", "deny").contains(SkillService.rustTrim(pol)
                            .toLowerCase(Locale.ROOT))) {
                        s.permissionPolicy = SkillService.rustTrim(pol).toLowerCase(Locale.ROOT);
                    } else {
                        throw RpcException.invalidParams("invalid params: agent.update: `permissionPolicy` must be one of interactive, allow, auto, deny or null");
                    }
                }
                case "autoApproveProposedWorkspaces" -> s.autoApproveProposedWorkspaces = bool(v, "autoApproveProposedWorkspaces");
                default -> throw new IllegalStateException(key);
            }
        }
        if (!Objects.equals(s.systemPrompt, priorPrompt) || !Objects.equals(s.specialist, priorSpecialist)) {
            if (s.metadata instanceof Map<?, ?> md && md.containsKey("chiefPromptVersion")) {
                var copy = new LinkedHashMap<String, Object>((Map<String, Object>) md);
                CatalogPage.swapRemove(copy, "chiefPromptVersion");
                s.metadata = copy;
            }
        }
        boolean preferenceOnly = !changes.isEmpty() && changes.keySet()
                .stream()
                .allMatch(k -> List.of("notificationsMuted", "pinned", "permissionPolicy", "autoApproveProposedWorkspaces").contains(k));
        if (!preferenceOnly) {
            if (storedAcp != null && !Objects.equals(s.provider, storedProvider)
                    || storedAcp == null && s.acpSessionId != null && !Objects.equals(s.provider, storedProvider)) {
                throw RpcException.internal("agent provider is immutable once set (first real use)");
            }
            if (storedAcp != null && !storedAcp.equals(s.acpSessionId)) {
                throw RpcException.internal("acpSessionId is write-once");
            }
            s.updatedAt = Ids.now();
            boolean effort = changes.containsKey("reasoningEffort");
            store.tx(db -> {
                store.exec(
                        db,
                        "UPDATE agent_session SET backend_session_id=?, acp_session_id=?, name=?, name_explicitly_set=?, model=?, provider=?, status=?, is_active=?, " + "updated_at=?, specialist=?, task_note_id=?, skip_auto_commit=?, completion_report=?, completion_report_timestamp=?, " + "delegation_depth=?, initial_message=?, context_references=?, image_blocks=?, file_blocks=?, is_background=?, metadata=?, " + "reasoning_effort_auto=CASE WHEN ? THEN 0 WHEN reasoning_effort IS ? THEN reasoning_effort_auto ELSE 0 END, reasoning_effort=? " + "WHERE id=? AND workspace_id=?",
                        s.backendSessionId,
                        s.acpSessionId,
                        s.name,
                        s.nameExplicitlySet ? 1L : 0L,
                        s.model,
                        s.provider,
                        s.status,
                        s.isActive ? 1L : 0L,
                        s.updatedAt,
                        s.specialist,
                        s.taskNoteId,
                        s.skipAutoCommit ? 1L : 0L,
                        s.completionReport,
                        s.completionReportTimestamp,
                        s.delegationDepth,
                        s.initialMessage,
                        s.contextReferences == null ? null : Json.write(s.contextReferences),
                        s.imageBlocks == null ? null : Json.write(s.imageBlocks),
                        s.fileBlocks == null ? null : Json.write(s.fileBlocks),
                        s.isBackground ? 1L : 0L,
                        s.metadata == null ? null : Json.write(s.metadata),
                        effort ? 1L : 0L,
                        s.reasoningEffort,
                        s.reasoningEffort,
                        id,
                        s.workspaceId);
                if (changes.containsKey("notificationsMuted")) {
                    store.exec(db, "UPDATE agent_session SET notifications_muted = ? WHERE id = ?",
                            s.notificationsMuted ? 1L : 0L, id);
                }
                if (changes.containsKey("pinned")) {
                    store.exec(db, "UPDATE agent_session SET pinned = ? WHERE id = ?",
                            s.pinned ? 1L : 0L, id);
                }
                if (s.systemPrompt != null) {
                    store.exec(db, "INSERT INTO agent_session_prompt (agent_id, system_prompt) VALUES (?, ?) ON CONFLICT(agent_id) DO UPDATE SET " + "system_prompt = excluded.system_prompt, prompt_breakdown = NULL WHERE system_prompt IS NOT excluded.system_prompt",
                            id, s.systemPrompt);
                } else {
                    store.exec(db, "DELETE FROM agent_session_prompt WHERE agent_id = ? AND system_prompt IS NOT NULL", id);
                }
                return null;
            });
        } else {
            store.tx(db -> {
                if (changes.containsKey("notificationsMuted")) {
                    store.exec(db, "UPDATE agent_session SET notifications_muted = ? WHERE id = ?",
                            s.notificationsMuted ? 1L : 0L, id);
                }
                if (changes.containsKey("pinned")) {
                    store.exec(db, "UPDATE agent_session SET pinned = ? WHERE id = ?",
                            s.pinned ? 1L : 0L, id);
                }
                return null;
            });
        }
        if (remember && manualForeground(s) && !preferenceOnly) {
            var pref = new LinkedHashMap<String, Object>();
            pref.put("specialistId", s.specialist);
            store.tx(db -> {
                store.setSetting(db, "workspace.agentCreationPreferences:" + s.workspaceId, Json.write(pref));
                return null;
            });
        }
        if (changes.containsKey("permissionPolicy")) {
            store.tx(db -> store.exec(db, "UPDATE agent_session SET permission_policy = ? WHERE id = ?", s.permissionPolicy, id));
        }
        if (changes.containsKey("autoApproveProposedWorkspaces")) {
            store.tx(db -> store.exec(db, "UPDATE agent_session SET auto_approve_proposed_workspaces = ? WHERE id = ?",
                    s.autoApproveProposedWorkspaces ? 1L : 0L, id));
        }
        if (changes.containsKey("model") && !Objects.equals(s.model, priorModel)) {
            store.tx(db -> store.exec(db, "UPDATE agent_session SET resolved_model = NULL WHERE id = ?", id));
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.putAll(changes);
        if (changes.containsKey("permissionPolicy")) {
            data.put("permissionPolicy", s.permissionPolicy);
        }
        if (data.containsKey("name")) {
            data.put("nameExplicitlySet", s.nameExplicitlySet);
        }
        events.publishSession(onlyName ? "agent:renamed" : "agent:updated", s.workspaceId, id, data);
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE id = ?", id));
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("agent", liteOf(rows.getFirst()));
        return out;
    }

    /**
     * {@code agent.markSeen}: advance {@code metadata.lastSeenMessageId}
     * (never backward when both ids are in the transcript), a guarded single
     * key write without touching {@code updated_at}, and {@code agent:updated}.
     */
    Map<String, Object> markSeen(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("messageId") instanceof String raw)) {
            throw RpcException.invalidParams("Missing required parameter: messageId");
        }
        String ws = requireWorkspace(p);
        String messageId = SkillService.rustTrim(raw);
        if (messageId.isEmpty()) {
            throw RpcException.invalidParams("invalid params: messageId is required");
        }
        if (messageId.getBytes(StandardCharsets.UTF_8).length > 256) {
            throw RpcException.invalidParams("invalid params: messageId exceeds maximum length of 256");
        }
        for (int attempt = 0; attempt < 4; attempt++) {
            var s = load(id);
            if (s == null || !s.workspaceId.equals(ws)) {
                throw RpcException.notFound("not found: agent session " + id);
            }
            String current = s.metadata instanceof Map<?, ?> md && md.get("lastSeenMessageId") instanceof String c && !c.isEmpty()
                    ? c
                    : null;
            if (messageId.equals(current)) {
                var same = new LinkedHashMap<String, Object>();
                same.put("success", true);
                same.put("lastSeenMessageId", messageId);
                return same;
            }
            if (current != null) {
                Long newIdx = messageIndex(id, messageId);
                Long curIdx = messageIndex(id, current);
                if (newIdx != null && curIdx != null && newIdx < curIdx) {
                    var out = new LinkedHashMap<String, Object>();
                    out.put("success", true);
                    out.put("lastSeenMessageId", current);
                    return out;
                }
            }
            String expected = current;
            int wrote = store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(CASE WHEN metadata IS NULL OR NOT json_valid(metadata) THEN '{}' " + "WHEN json_type(metadata) = 'object' THEN metadata ELSE json_object('priorNonObjectMetadata', json(metadata)) END, " + "'$.lastSeenMessageId', ?) WHERE id = ? AND workspace_id = ? AND " + "-- bug #38: an empty stored marker counts as absent here too, as on the read side\n" + "(CASE WHEN metadata IS NOT NULL AND json_valid(metadata) AND json_type(metadata) = 'object' " + "THEN NULLIF(json_extract(metadata, '$.lastSeenMessageId'), '') END) IS ?",
                    messageId, id, ws, expected));
            if (wrote == 0) {
                continue;
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("agentId", id);
            data.put("lastSeenMessageId", messageId);
            events.publishSession("agent:updated", ws, id, data);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("lastSeenMessageId", messageId);
            return out;
        }
        throw RpcException.internal("agent.markSeen: seen-marker CAS did not settle after 4 attempts for agent " + id);
    }

    private Long messageIndex(String agentId, String messageId) {
        var rows = store.tx(db -> store.rows(db, "SELECT (SELECT COUNT(*) FROM agent_message p WHERE p.agent_id = m.agent_id AND p.seq < m.seq) AS idx FROM agent_message m WHERE m.agent_id = ? AND m.id = ?",
                agentId, messageId));
        return rows.isEmpty() ? null : (Long) rows.getFirst().get("idx");
    }

    private static boolean runningTurn(String status) {
        return List.of("pending", "active", "Processing").contains(status);
    }

    private static boolean terminalStatus(String status) {
        return List.of("Completed", "error", "deleted").contains(status);
    }

    /** {@code collect_retire_descendants}: every non-deleted descendant. */
    private List<Session> descendants(String root) {
        var seen = new HashSet<String>(List.of(root));
        var frontier = new ArrayList<String>(List.of(root));
        var out = new ArrayList<Session>();
        while (!frontier.isEmpty()) {
            String id = frontier.removeLast();
            for (var row : store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE parent_agent_id = ? ORDER BY created_at, id", id))) {
                var child = fromRow(row);
                if (!seen.add(child.id)) {
                    continue;
                }
                frontier.add(child.id);
                if (!"deleted".equals(child.status)) {
                    out.add(child);
                }
            }
        }
        return out;
    }

    /**
     * {@code agent.retire}: soft-retire the session (a guarded
     * {@code retired_at} write), stop its process, {@code agent:retired}, and
     * cascade to idle descendants; refused while a descendant runs a turn.
     */
    private final Map<String, Map<String, Object>> handOffIdempotency = new ConcurrentHashMap<>();

    /**
     * {@code agent.compact} (#4151): compact an idle agent's context and
     * optionally queue a follow-up message.
     */
    Map<String, Object> compact(Map<String, Object> p) {
        if (CallerAgent.id() != null) {
            throw RpcException.forbidden("agent.compact is not available to agents");
        }
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        var s = load(id);
        if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: cannot compact a retired agent");
        }
        if (!runtime.compactableFor(id)) {
            throw new RpcException(RpcException.INVALID_PARAMS, "agent does not advertise a compact command", Map.of("code", "no_compact_command"));
        }
        if (runningTurn(s.status)) {
            throw new RpcException(RpcException.INVALID_PARAMS, "agent is busy running a turn", Map.of("code", "agent_busy"));
        }
        String compactionId = EventBus.uuidV7();
        var sendParams = new LinkedHashMap<String, Object>();
        sendParams.put("workspaceId", s.workspaceId);
        sendParams.put("agentId", id);
        sendParams.put("message", "/compact");
        sendMessage(sendParams);
        String thenMessageId = null;
        if (p.get("thenMessage") instanceof Map<?, ?> tm && tm.get("message") instanceof String text && !text.isEmpty()) {
            var qp = new LinkedHashMap<String, Object>();
            qp.put("workspaceId", s.workspaceId);
            qp.put("agentId", id);
            qp.put("message", text);
            if (tm.get("noteIds") != null) {
                qp.put("noteIds", tm.get("noteIds"));
            }
            if (tm.get("contextReferences") != null) {
                qp.put("contextReferences", tm.get("contextReferences"));
            }
            Map<String, Object> qres = queueMessage(qp);
            if (qres.get("queuedMessage") instanceof Map<?, ?> qm && qm.get("id") instanceof String qid) {
                thenMessageId = qid;
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("compactionId", compactionId);
        if (thenMessageId != null) {
            out.put("thenMessageId", thenMessageId);
        }
        return out;
    }

    /**
     * {@code agent.handOff} (#4151): continue a large conversation in a fresh
     * successor and retire the source.
     */
    Map<String, Object> handOff(Map<String, Object> p) {
        if (CallerAgent.id() != null) {
            throw RpcException.forbidden("agent.handOff is not available to agents");
        }
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        String idemKey = p.get("idempotencyKey") instanceof String k && !k.isBlank()
                ? k.strip()
                : null;
        if (idemKey != null) {
            Map<String, Object> cached = handOffIdempotency.get(id + ":" + idemKey);
            if (cached != null) {
                return cached;
            }
        }
        var s = load(id);
        if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: cannot hand off a retired agent");
        }
        if (!(p.get("kickoffMessage") instanceof String kickoff) || kickoff.isBlank()) {
            throw RpcException.invalidParams("kickoffMessage is required");
        }
        var createParams = new LinkedHashMap<String, Object>();
        createParams.put("workspaceId", s.workspaceId);
        createParams.put("name", s.name);
        createParams.put("provider",
                p.get("provider") instanceof String pr && !pr.isBlank()
                        ? pr
                        : s.provider);
        if (p.get("model") instanceof String m && !m.isBlank()) {
            createParams.put("model", m);
        } else if (s.model != null) {
            createParams.put("model", s.model);
        }
        if (p.get("reasoningEffort") instanceof String re && !re.isBlank()) {
            createParams.put("reasoningEffort", re);
        } else if (s.reasoningEffort != null) {
            createParams.put("reasoningEffort", s.reasoningEffort);
        }
        if (s.specialist != null) {
            createParams.put("specialist", s.specialist);
        }
        if (p.get("placement") != null) {
            createParams.put("placement", p.get("placement"));
        }
        Map<String, Object> created = create(createParams);
        @SuppressWarnings("unchecked")
        Map<String, Object> successor = (Map<String, Object>) created.get("agent");
        String succId = String.valueOf(successor.get("id"));
        String now = Ids.now();

        // Transfer active PR monitors, completion watches, and task assignments.
        store.tx(db -> {
            store.exec(db, "UPDATE pr_monitor SET agent_id = ?, updated_at = ? WHERE agent_id = ? AND state = 'active'",
                    succId, now, id);
            store.exec(db, "UPDATE completion_watch SET parent_agent_id = ? WHERE parent_agent_id = ?",
                    succId, id);
            store.exec(db, "UPDATE completion_watch SET child_agent_id = ? WHERE child_agent_id = ?",
                    succId, id);
            store.exec(db, "UPDATE note SET metadata = json_set(COALESCE(metadata, '{}'), '$.assignedAgentId', ?) WHERE workspace_id = ? AND json_extract(metadata, '$.assignedAgentId') = ?",
                    succId, s.workspaceId, id);
            return null;
        });

        var sendParams = new LinkedHashMap<String, Object>();
        sendParams.put("workspaceId", s.workspaceId);
        sendParams.put("agentId", succId);
        sendParams.put("message", kickoff);
        sendMessage(sendParams);

        boolean retired = false;
        String skipReason = null;
        var activeChildren = descendants(id)
                .stream()
                .filter(c -> c.retiredAt == null && runningTurn(c.status))
                .toList();
        if (!activeChildren.isEmpty()) {
            skipReason = "active_children";
        } else {
            retireOne(s, "handed off to " + succId);
            retired = true;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("successor", successor);
        out.put("retired", retired);
        if (skipReason != null) {
            out.put("retirementSkippedReason", skipReason);
        }
        if (idemKey != null) {
            handOffIdempotency.put(id + ":" + idemKey, out);
        }
        return out;
    }

    Map<String, Object> retire(Map<String, Object> p) {
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        String reason = null;
        if (p.get("reason") != null) {
            if (!(p.get("reason") instanceof String r)) {
                throw RpcException.invalidParams("reason must be a string");
            }
            reason = r;
        }
        var s = load(id);
        if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        if (s.retiredAt != null) {
            return alreadyRetired(s.retiredAt);
        }
        terminateDesktop(id);
        var family = descendants(id);
        var active = family.stream()
                           .filter(c -> c.retiredAt == null && runningTurn(c.status))
                           .map(c -> c.name + " (" + c.id + ")")
                           .toList();
        if (!active.isEmpty()) {
            throw RpcException.invalidParams("invalid params: cannot retire: "
                    + active.size()
                    + " active child agent(s) still running a turn: "
                    + String.join(", ", active)
                    + ". Stop them or wait for them to finish, then retire again.");
        }
        String now = retireOne(s, reason);
        if (now == null) {
            var fresh = load(id);
            return alreadyRetired(fresh == null ? null : fresh.retiredAt);
        }
        String cascade = "parent " + s.name + " retired";
        for (var child : family) {
            var fresh = load(child.id);
            if (fresh == null
                    || fresh.retiredAt != null
                    || terminalStatus(fresh.status)
                    || runningTurn(fresh.status)) {
                continue;
            }
            retireOne(fresh, cascade);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("retiredAt", now);
        return out;
    }

    private static Map<String, Object> alreadyRetired(String at) {
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("retiredAt", at);
        out.put("alreadyRetired", true);
        return out;
    }

    /**
     * {@code retire_one_session}: the retirement timestamp, or null when
     * another writer won.
     */
    private String retireOne(Session s, String reason) {
        String now = Ids.now();
        int changed = store.tx(db -> store.exec(db, "UPDATE agent_session SET retired_at=?, updated_at=? WHERE id=? AND workspace_id=? AND retired_at IS NULL",
                now, now, s.id, s.workspaceId));
        if (changed == 0) {
            return null;
        }
        // Its private temp folder goes now, or when a still-running process ends; restore cancels it.
        AgentTmp.remove(s.id, Removal.RETIRED);
        if (runtime.isBusy(s.id)) {
            runtime.interrupt(s.id);
        }
        if (remoteAgents != null) {
            remoteAgents.finalStop(s.id, "agent-retired");
        }
        runtime.stop(s.id);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("agentName", s.name);
        data.put("retiredAt", now);
        if (reason != null) {
            data.put("reason", reason);
        }
        if (runtime.subscriptions != null) {
            runtime.subscriptions.removeForAgent(s.id);
        }
        if (runtime.hooks != null) {
            runtime.hooks.cancelAgentHooks(s.id);
        }
        secrets.clearAgent(s.id);
        events.publishSession("agent:retired", s.workspaceId, s.id, data);
        return now;
    }

    /**
     * {@code agent.restore}: clear {@code retiredAt}, {@code agent:restored},
     * then drain a waiting queue.
     */
    Map<String, Object> restore(Map<String, Object> p) {
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        var s = load(id);
        if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        if (s.retiredAt == null) {
            out.put("restored", false);
            return out;
        }
        String now = Ids.now();
        int changed = store.tx(db -> store.exec(db, "UPDATE agent_session SET retired_at=NULL, updated_at=? WHERE id=? AND workspace_id=? AND retired_at IS NOT NULL",
                now, id, s.workspaceId));
        if (changed == 0) {
            out.put("restored", false);
            return out;
        }
        AgentTmp.keep(id, Removal.RETIRED);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("agentName", s.name);
        events.publishSession("agent:restored", s.workspaceId, id, data);
        runtime.drain(load(id));
        out.put("restored", true);
        return out;
    }

    // ---- agent.delete -----------------------------------------------------------------------------

    /**
     * A scheduled agent delete inside its undo window (in memory, like
     * workspace deletes).
     */
    private record PendingDelete(String workspaceId, String deleteAt, ScheduledFuture<?> timer) {}

    private final Map<String, PendingDelete> pendingDeletes = new ConcurrentHashMap<>();

    private final ScheduledExecutorService deleteTimers = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual()
            .factory());

    /** The pending deletion deadline of an agent, or null. */
    String pendingDeleteAt(String agentId) {
        PendingDelete p = pendingDeletes.get(agentId);
        return p == null ? null : p.deleteAt();
    }

    /**
     * {@code agent.delete}: {@code undoDelayMs > 0} schedules the delete
     * (clamped to 60 s; a second schedule keeps the first deadline) with
     * {@code agent:delete-scheduled}; otherwise delete now. An unknown agent
     * is a successful no-op.
     */
    Map<String, Object> delete(Map<String, Object> p) {
        String id = requireAgentId(p);
        terminateDesktop(id);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        long delay = 0;
        Object raw = p.get("undoDelayMs");
        if (raw != null) {
            if (!(raw instanceof Long l) || l < 0) {
                throw RpcException.invalidParams("Invalid parameter: undoDelayMs must be a non-negative integer");
            }
            delay = l;
        }
        if (delay > 0) {
            var s = load(id);
            if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
                throw RpcException.notFound("not found: agent session " + id);
            }
            String deleteAt;
            synchronized (pendingDeletes) {
                PendingDelete existing = pendingDeletes.get(id);
                if (existing != null) {
                    deleteAt = existing.deleteAt();
                } else {
                    long ms = Math.min(delay, 60_000);
                    deleteAt = Ids.iso(Instant.now().plusMillis(ms));
                    var timer = deleteTimers.schedule(() -> {
                        if (pendingDeletes.remove(id) != null) {
                            try {
                                deleteNow(id, s.workspaceId);
                            } catch (RuntimeException e) {
                                System.getLogger("intentd.agents").log(Level.WARNING, "scheduled agent delete failed: " + e.getMessage());
                            }
                        }
                    },
                            ms, TimeUnit.MILLISECONDS);
                    pendingDeletes.put(id, new PendingDelete(s.workspaceId, deleteAt, timer));
                    var data = new LinkedHashMap<String, Object>();
                    data.put("agentId", id);
                    data.put("workspaceId", s.workspaceId);
                    data.put("deleteAt", deleteAt);
                    events.publishSession("agent:delete-scheduled", s.workspaceId, id, data);
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("scheduled", true);
            out.put("deleteAt", deleteAt);
            return out;
        }
        deleteNow(id, ws);
        return Map.of("success", true);
    }

    /**
     * {@code agent_delete_with_claim}: stop, remove every owned row, {@code
     * agent:deleted}.
     */
    private void deleteNow(String id, String ws) {
        var s = load(id);
        if (s != null && ws != null && !ws.equals(s.workspaceId)) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        PendingDelete pending = pendingDeletes.remove(id);
        if (pending != null) {
            pending.timer().cancel(false);
        }
        if (s == null) {
            return;
        }
        if (runtime.isBusy(id)) {
            runtime.interrupt(id);
        }
        if (remoteAgents != null) {
            remoteAgents.finalStop(id, "agent-deleted");
        }
        runtime.stop(id);
        queue.drop(id);
        secrets.clearAgent(id);
        pulls.forget(id);
        if (runtime.hooks != null) {
            runtime.hooks.abortAgentTasks(id);
        }
        store.tx(
                db -> {
                    store.exec(db, "DELETE FROM hook WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM agent_message_payload WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM agent_message WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM agent_queue WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM interrupted_agent WHERE agent_id = ? AND workspace_id = ?", id, s.workspaceId);
                    store.exec(db, "DELETE FROM agent_session WHERE id = ? AND workspace_id = ?", id, s.workspaceId);
                    return null;
                });
        AgentTmp.remove(id, Removal.DELETED);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("agentName", s.name);
        if (s.parentAgentId != null) {
            data.put("parentAgentId", s.parentAgentId);
        }
        if (runtime.subscriptions != null) {
            runtime.subscriptions.removeForAgent(id);
        }
        events.publishSession("agent:deleted", s.workspaceId, id, data);
    }

    /**
     * {@code agent.cancelDelete}: {@code {cancelled}}; an unknown agent is
     * {@code false}.
     */
    Map<String, Object> cancelDelete(Map<String, Object> p) {
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        var s = load(id);
        if (s == null) {
            return Map.of("cancelled", false);
        }
        if (ws != null && !ws.equals(s.workspaceId)) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        PendingDelete pending = pendingDeletes.remove(id);
        boolean cancelled = pending != null && pending.timer().cancel(false);
        if (cancelled) {
            var data = new LinkedHashMap<String, Object>();
            data.put("agentId", id);
            data.put("workspaceId", s.workspaceId);
            events.publishSession("agent:delete-cancelled", s.workspaceId, id, data);
        }
        return Map.of("cancelled", cancelled);
    }

    /**
     * {@code agent.summary}: status, message count, tool-call counts by name
     * (sorted), timestamps and the last assistant text; {@code workspaceId}
     * is required but not matched, as in intentd.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> summary(Map<String, Object> p) {
        requireWorkspace(p);
        String id = requireAgentId(p);
        var s = load(id);
        if (s == null) {
            throw RpcException.internal("Agent \"" + id + "\" not found");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT role, content FROM agent_message WHERE agent_id = ? ORDER BY seq", id));
        var counts = new TreeMap<String, Long>(Comparator.comparing((String k) -> k.getBytes(StandardCharsets.UTF_8), Arrays::compareUnsigned));
        String lastResponse = null;
        boolean sawAssistant = false;
        for (int i = rows.size() - 1; i >= 0; i--) {
            var r = rows.get(i);
            Object content = SerdeJson.parse((String) r.get("content"));
            if (content instanceof List<?> blocks) {
                for (Object b : blocks) {
                    if (b instanceof Map<?, ?> m && "tool_use".equals(m.get("type"))) {
                        counts.merge(m.get("name") instanceof String n ? n : "unknown", 1L,
                                Long::sum);
                    }
                }
            }
            if (!sawAssistant && "assistant".equals(r.get("role"))) {
                sawAssistant = true;
                var texts = new ArrayList<String>();
                if (content instanceof List<?> blocks) {
                    for (Object b : blocks) {
                        if (b instanceof Map<?, ?> m && "text".equals(m.get("type")) && m.get("text") instanceof String t) {
                            texts.add(t);
                        }
                    }
                }
                String trimmed = SkillService.rustTrim(String.join(" ", texts));
                lastResponse = trimmed.isEmpty() ? null : trimmed;
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", id);
        out.put("agentName", s.name);
        out.put("status", s.status);
        out.put("messageCount", (long) rows.size());
        out.put("toolCallCounts", new LinkedHashMap<String, Object>(counts));
        out.put("createdAt", s.createdAt);
        out.put("updatedAt", s.updatedAt);
        if (lastResponse != null) {
            out.put("lastResponse", lastResponse);
        }
        return out;
    }

    /**
     * {@code agent.listActive}: the busy agents across workspaces with their
     * {@code updated_at} as {@code startTime} (epoch ms); a busy agent whose
     * row is gone is skipped.
     */
    Map<String, Object> listActive() {
        var streams = new ArrayList<Object>();
        for (String id : runtime.busyAgents()
                                .stream()
                                .sorted()
                                .toList()) {
            var rows = store.tx(db -> store.rows(db, "SELECT workspace_id, updated_at FROM agent_session WHERE id = ?", id));
            if (rows.isEmpty()) {
                continue;
            }
            var r = rows.getFirst();
            long start;
            try {
                start = Instant.parse((String) r.get("updated_at")).toEpochMilli();
            } catch (RuntimeException e) {
                start = 0;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("agentId", id);
            m.put("sessionId", id);
            m.put("workspaceId", r.get("workspace_id"));
            m.put("startTime", start);
            streams.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("streams", streams);
        return out;
    }

    private final Map<String, Map<String, Object>> statsCache = new ConcurrentHashMap<>();

    /**
     * {@code agent.getSessionStats}: the Auggie CLI rollup for an Auggie
     * session (by its ACP session id; bug #39: intentd asks the CLI about the
     * Intent agent id for every provider, through npx when Auggie is not
     * installed), else transcript counts with {@code creditsUsed: null}; a
     * changed rollup emits {@code agent:session-stats-changed}.
     */
    Map<String, Object> sessionStats(Map<String, Object> p) {
        if (!(p.get("sessionId") instanceof String id)) {
            throw RpcException.invalidParams("Missing required parameter: sessionId");
        }
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        var s = load(id);
        if (s == null || (ws != null && !ws.equals(s.workspaceId))) {
            throw RpcException.notFound("Session not found");
        }
        Map<String, Object> stats = "auggie".equals(s.provider) && s.acpSessionId != null
                ? auggieStats(s.acpSessionId)
                : null;
        if (stats == null) {
            var rows = store.tx(db -> store.rows(db, "SELECT content FROM agent_message WHERE agent_id = ?", id));
            long tools = 0;
            for (var r : rows) {
                if (SerdeJson.parse((String) r.get("content")) instanceof List<?> blocks) {
                    for (Object b : blocks) {
                        if (b instanceof Map<?, ?> m && "tool_use".equals(m.get("type"))) {
                            tools++;
                        }
                    }
                }
            }
            stats = new LinkedHashMap<>();
            stats.put("creditsUsed", null);
            stats.put("messageCount", (long) rows.size());
            stats.put("toolCount", tools);
        }
        if (!stats.equals(statsCache.put(id, stats))) {
            var data = new LinkedHashMap<String, Object>();
            data.put("sessionId", id);
            data.put("agentId", id);
            data.put("stats", stats);
            events.publishSession("agent:session-stats-changed", s.workspaceId, id, data);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("stats", stats);
        return out;
    }

    private static byte[] readAll(InputStream in) {
        try (in) {
            return in.readAllBytes();
        } catch (IOException e) {
            return new byte[0];
        }
    }

    /**
     * {@code auggie session stats <id> --json} from an installed Auggie (15 s),
     * or null.
     */
    private static Map<String, Object> auggieStats(String acpSessionId) {
        Path bin = PathUtils.homeDir()
                .resolve(".augment")
                .resolve("bin")
                .resolve("auggie");
        if (!Files.isExecutable(bin)) {
            bin = null;
            for (String dir : System.getenv()
                    .getOrDefault("PATH", "")
                    .split(File.pathSeparator)) {
                if (!dir.isEmpty() && Files.isExecutable(Path.of(dir, "auggie"))) {
                    bin = Path.of(dir, "auggie");
                    break;
                }
            }
        }
        if (bin == null) {
            return null;
        }
        try {
            var proc = new ProcessBuilder(bin.toString(), "session", "stats", acpSessionId, "--json")
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .start();
            var outF = CompletableFuture.supplyAsync(() -> readAll(proc.getInputStream()), Thread::startVirtualThread);
            var errF = CompletableFuture.supplyAsync(() -> readAll(proc.getErrorStream()), Thread::startVirtualThread);
            if (!proc.waitFor(15, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                return null;
            }
            var out = outF.join();
            var err = errF.join();
            for (byte[] text : List.of(out, err)) {
                try {
                    if (SerdeJson.parse(SkillService.rustTrim(new String(text, StandardCharsets.UTF_8))) instanceof Map<?, ?> m) {
                        var stats = new LinkedHashMap<String, Object>();
                        stats.put("creditsUsed", m.get("creditsUsed") instanceof Number n ? n.doubleValue() : null);
                        stats.put("messageCount",
                                m.get("messageCount") instanceof Long l && l >= 0
                                        ? l
                                        : 0L);
                        stats.put("toolCount",
                                m.get("toolCount") instanceof Long l && l >= 0
                                        ? l
                                        : 0L);
                        return stats;
                    }
                } catch (RuntimeException e) {
                    // try stderr
                }
            }
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    private static final List<String> MESSAGE_ROLES = List.of("user", "assistant", "tool", "system");

    private static void validateRole(String role) {
        if (!MESSAGE_ROLES.contains(role)) {
            throw RpcException.invalidParams("invalid params: invalid message role `" + role + "` (expected one of user|assistant|tool|system)");
        }
    }

    /**
     * {@code strip_principal_attribution}: drop daemon-owned attribution keys
     * (swap-remove order).
     */
    @SuppressWarnings("unchecked")
    static Object stripPrincipalAttribution(Object metadata) {
        if (!(metadata instanceof Map<?, ?> m)) {
            return metadata;
        }
        var obj = new LinkedHashMap<String, Object>((Map<String, Object>) m);
        for (String key : List.of("submissionIds", "recoverySources", "fromPrincipalId", "humanAuthor", "mergedMessageMetadata")) {
            CatalogPage.swapRemove(obj, key);
        }
        return obj;
    }

    /** The wire {@code AgentMessage} of a stored row. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> wireMessage(
            String id,
            String agentId,
            long seq,
            String role,
            Object content,
            Object metadata,
            String createdAt) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("agentId", agentId);
        m.put("seq", seq);
        m.put("role", role);
        m.put("contentBlocks", content);
        if (metadata != null) {
            m.put("metadata", metadata);
        }
        if (metadata instanceof Map<?, ?> md && md.get("userAppMessageId") instanceof String app && !SkillService.rustTrim(app).isEmpty()) {
            m.put("appMessageId", SkillService.rustTrim(app));
        }
        m.put("timestamp", createdAt);
        return m;
    }

    /**
     * {@code agent.appendMessage}: one row (refused mid-turn); user rows get
     * the caller's attribution, other roles lose client-supplied stamps;
     * {@code agent:message} / {@code agent:last-message}.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> appendMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("role") instanceof String role)) {
            throw RpcException.invalidParams("Missing required parameter: role");
        }
        Object content = p.containsKey("contentBlocks") ? p.get("contentBlocks") : p.get("content");
        if (!p.containsKey("contentBlocks") && !p.containsKey("content")) {
            throw RpcException.invalidParams("Missing required parameter: contentBlocks");
        }
        Object rawMetadata = p.get("metadata");
        Object metadata = role.equals("user") ? stampPrincipalAttribution(rawMetadata) : stripPrincipalAttribution(rawMetadata);
        if (!role.equals("user") && metadata instanceof Map<?, ?> appended) {
            // strip_appended_attribution: a non-user row carries no sender at all.
            DaemonOnlyMetadata.stripCaller(appended);
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.notFound("Agent not found");
        }
        if (runtime.isBusy(id)) {
            throw RpcException.invalidParams("invalid params: agent.appendMessage: session " + id + " is busy — cannot mutate transcript during an active turn");
        }
        validateRole(role);
        String now = Ids.now();
        String messageId = EventBus.uuidV7();
        runtime.appendMessage(id, messageId, role, content, (Map<String, Object>) metadata,
                now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ? AND workspace_id = ?",
                now, id, s.workspaceId));
        var seqRows = store.tx(db -> store.rows(db, "SELECT seq FROM agent_message WHERE id = ? AND agent_id = ?", messageId, id));
        long seq = seqRows.isEmpty() ? 0 : (Long) seqRows.getFirst().get("seq");
        var event = new LinkedHashMap<String, Object>();
        event.put("id", messageId);
        event.put("role", role);
        event.put("content", content);
        event.put("metadata", metadata);
        runtime.publishMessageEvents(s.workspaceId, id, event, null);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put(
                "message",
                wireMessage(messageId, id, seq, role, content, metadata,
                        now));
        return out;
    }

    /**
     * {@code agent.replaceMessages}: replace the whole transcript (refused
     * mid-turn) with fresh ids and seqs, recompute the preview columns,
     * {@code agent:updated {replacedCount}}.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> replaceMessages(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!p.containsKey("messages")) {
            throw RpcException.invalidParams("Missing required parameter: messages");
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.notFound("Agent not found");
        }
        if (runtime.isBusy(id)) {
            throw RpcException.invalidParams("invalid params: agent.replaceMessages: session " + id + " is busy — cannot mutate transcript during an active turn");
        }
        if (!(p.get("messages") instanceof List<?> raw)) {
            throw RpcException.invalidParams("invalid params: agent.replaceMessages: `messages` must be an array");
        }
        record Parsed(String role, Object content, Object metadata,
                      String createdAt) {}
        var parsed = new ArrayList<Parsed>();
        String fallback = Ids.now();
        for (int i = 0; i < raw.size(); i++) {
            if (!(raw.get(i) instanceof Map<?, ?> obj)) {
                throw RpcException.invalidParams("invalid params: agent.replaceMessages: `messages[" + i + "]` must be an object");
            }
            if (!(obj.get("role") instanceof String role)) {
                throw RpcException.invalidParams("invalid params: agent.replaceMessages: `messages[" + i + "].role` is required");
            }
            validateRole(role);
            if (!obj.containsKey("contentBlocks") && !obj.containsKey("content")) {
                throw RpcException.invalidParams("invalid params: agent.replaceMessages: `messages[" + i + "].contentBlocks` is required");
            }
            Object content = obj.containsKey("contentBlocks") ? obj.get("contentBlocks") : obj.get("content");
            Object metadata = obj.get("metadata");
            if (metadata instanceof Map<?, ?> md) {
                var copy = new LinkedHashMap<String, Object>((Map<String, Object>) md);
                CatalogPage.swapRemove(copy, "humanAuthor");
                // Stored history keeps its sender, but not the mark that this daemon composed it.
                DaemonOnlyMetadata.stripHistory(copy);
                metadata = copy;
            }
            Object ts = obj.containsKey("timestamp") ? obj.get("timestamp") : obj.get("createdAt");
            String createdAt;
            if (ts == null) {
                createdAt = fallback;
            } else if (ts instanceof String t) {
                createdAt = t;
            } else {
                throw RpcException.invalidParams("invalid params: agent.replaceMessages: `messages[" + i + "].timestamp` must be a string");
            }
            parsed.add(new Parsed(role, content, metadata, createdAt));
        }
        store.tx(db -> store.exec(db, "DELETE FROM agent_message WHERE agent_id = ?", id));
        var inserted = new ArrayList<Object>();
        String assistantPreview = null;
        String userPreview = null;
        String lastRole = null;
        String lastId = null;
        Object lastTool = null;
        for (int i = 0; i < parsed.size(); i++) {
            var m = parsed.get(i);
            String messageId = EventBus.uuidV7();
            runtime.appendMessage(id, messageId, m.role(), m.content(),
                    (Map<String, Object>) m.metadata(), m.createdAt());
            if (m.role().equals("user") || m.role().equals("assistant")) {
                if (m.role().equals("assistant")) {
                    assistantPreview = AgentPreview.previewColumn("assistant", m.content());
                } else {
                    userPreview = AgentPreview.previewColumn("user", m.content());
                }
                lastRole = m.role();
                lastId = messageId;
                lastTool = AgentPreview.lastToolUse(m.content());
            }
            inserted.add(wireMessage(messageId, id, i, m.role(),
                    m.content(), m.metadata(), m.createdAt()));
        }
        String ap = assistantPreview;
        String up = userPreview;
        String lr = lastRole;
        String li = lastId;
        String lt = lastTool == null ? null : Json.write(lastTool);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET last_assistant_preview = ?, last_user_preview = ?, last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? WHERE id = ?",
                ap, up, lr, li, lt, id));
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", id);
        data.put("replacedCount", (long) inserted.size());
        events.publishSession("agent:updated", s.workspaceId, id, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("messages", inserted);
        return out;
    }

    /**
     * {@code agent.getCreationPreferences}: the workspace's remembered
     * specialist ({@code {}} when none).
     */
    Object creationPreferences(Map<String, Object> p) {
        String ws = requireWorkspace(p);
        store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        var raw = store.tx(db -> store.getSetting(db, "workspace.agentCreationPreferences:" + ws));
        if (raw.isEmpty()) {
            return new LinkedHashMap<String, Object>();
        }
        try {
            return SerdeJson.parse(raw.get());
        } catch (RuntimeException e) {
            throw RpcException.internal("decode agent creation preferences: " + e.getMessage());
        }
    }

    /** {@code is_manual_foreground_agent}. */
    private static boolean manualForeground(Session s) {
        boolean agentCreated = s.metadata instanceof Map<?, ?> md && List.of("createdByAgentId", "sponsorAgentId", "taskNoteId")
                .stream()
                .anyMatch(k -> md.get(k) != null);
        return s.parentAgentId == null
                && s.taskNoteId == null
                && !s.isBackground
                && !agentCreated;
    }

    Session load(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE id = ?", id));
        if (rows.isEmpty()) {
            return null;
        }
        var s = fromRow(rows.getFirst());
        // session_poisoned surfaced as sessionCorrupted (monorepo#940).
        s.sessionCorrupted = runtime.sessionPoisoned(s.id, s.status, s.stopReason);
        return s;
    }

    Map<String, Object> liteOf(Map<String, Object> row) {
        var s = fromRow(row);
        s.sessionCorrupted = runtime.sessionPoisoned(s.id, s.status, s.stopReason);
        s.pendingDeleteAt = pendingDeleteAt(s.id);
        long count = row.get("message_count") instanceof Long l ? l : 0;
        var assistant = AgentPreview.decodeColumn(row.get("last_assistant_preview"));
        var preview = assistant == null ? new Preview(null, null) : AgentPreview.lastResponseAndDigest(assistant);
        var user = AgentPreview.decodeColumn(row.get("last_user_preview"));
        Object toolUse = null;
        if (row.get("last_tool_use_preview") instanceof String raw) {
            try {
                toolUse = Json.parse(raw);
            } catch (RuntimeException e) {
                // corrupt: degrade to none
            }
        }
        return lite(
                s,
                count,
                preview.response(),
                user == null ? null : AgentPreview.userText(user),
                preview.digest(),
                (String) row.get("last_message_role"),
                (String) row.get("last_message_id"),
                toolUse);
    }

    // ---- permissions ----------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    Map<String, Object> respondPermission(Map<String, Object> p) {
        if (!(p.get("requestId") instanceof String requestId)) {
            throw RpcException.invalidParams("Missing required parameter: requestId");
        }
        if (p.get("outcome") == null) {
            throw RpcException.invalidParams("Missing required parameter: outcome");
        }
        Map<String, Object> outcome = null;
        if (p.get("outcome") instanceof Map<?, ?> o) {
            if ("selected".equals(o.get("outcome")) && o.get("optionId") instanceof String id) {
                outcome = new LinkedHashMap<>();
                outcome.put("outcome", "selected");
                outcome.put("optionId", id);
            } else if ("cancelled".equals(o.get("outcome"))) {
                outcome = new LinkedHashMap<>();
                outcome.put("outcome", "cancelled");
            }
        }
        if (outcome == null) {
            throw RpcException.invalidParams("invalid params: agent.respondPermission: malformed `outcome` (expected { outcome: \"selected\", optionId } or { outcome: \"cancelled\" })");
        }
        return Map.of("resolved", runtime.respondPermission(requestId, outcome));
    }

    Map<String, Object> pendingPermissions(Map<String, Object> p) {
        String agentId = p.get("agentId") instanceof String a ? a : null;
        var out = new ArrayList<Object>();
        for (var pending : runtime.pendingPermissions.values()) {
            if (agentId == null || agentId.equals(pending.data().get("sessionId"))) {
                out.add(pending.data());
            }
        }
        return Map.of("requests", out);
    }

    // ---- sendMessage ----------------------------------------------------------------------------

    /**
     * {@code Error::SteerUnsupported}: -32602 with {@code { code:
     * "steer-unsupported", agentId }}.
     */
    static RpcException steerUnsupported(String agentId) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "steer-unsupported");
        data.put("agentId", agentId);
        return new RpcException(-32602, "agent " + agentId + " cannot be steered: its provider does not support steering a running turn", data);
    }

    /**
     * {@code steer_prompt}: the content inside the same {@code Context:} block
     * an ordinary turn gives its hints; per-turn decorations are not repeated.
     */
    static String steerPrompt(String workspaceId, String content, Map<String, Object> hints) {
        String ctx = TurnContext.stdinContext(workspaceId, hints);
        return Harness.latest().composeTurnPrompt(new TurnEnvelope(null, null, null, ctx, null, null,
                null, null, null, content));
    }

    /**
     * {@code persist_steer_row}: the steered user row ({@code
     * messageMetadata.delivery: "steer"}) with its {@code agent:message},
     * correlated to the running turn; no new turn starts.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> persistSteerRow(Session s, String messageId, String content,
            Object imageBlocks, Object fileBlocks, Object metadata) {
        var md = metadata instanceof Map<?, ?> m ? new LinkedHashMap<String, Object>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
        md.put("delivery", "steer");
        if (!md.containsKey("recoverySources") && !md.containsKey("submissionIds")) {
            md.put("submissionIds", new ArrayList<Object>(List.of(messageId)));
        }
        var blocks = Attachments.userBlocks(content, imageBlocks, fileBlocks);
        String turnId = runtime.currentTurnId(s.id);
        var message = runtime.appendMessage(s.id, messageId, "user", blocks, md,
                Ids.now());
        runtime.publishMessageEvents(s.workspaceId, s.id, message, turnId);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("messageId", messageId);
        if (md.get("recoverySources") != null) {
            out.put("recoverySources", md.get("recoverySources"));
        } else if (md.get("submissionIds") != null) {
            out.put("submissionIds", md.get("submissionIds"));
        } else {
            out.put("submissionIds", new ArrayList<Object>(List.of(messageId)));
        }
        if (turnId != null) {
            out.put("turnId", turnId);
        }
        return out;
    }

    /** The newest interrupt messageId per agent (interrupt_ids). */
    private final Map<String, String> interruptIds = new ConcurrentHashMap<>();

    // ---- Unsloth (PROTOCOL §5.37, §5.5 switch confirmation) -----------------------------------

    static final String CONFIRM_UNSLOTH_SWITCH = "confirmUnslothModelSwitch";

    /** {@code unsloth.status}. */
    Map<String, Object> unslothStatus() {
        int attachedCount = runtime.agentsWithProvider("unsloth").size();
        var byModel = runtime.unslothAgentsByModel(null);
        var statuses = runtime.unsloth.statuses();
        var servers = new ArrayList<Object>();
        for (var st : statuses) {
            var row = unslothRow(st);
            row.put("attachedAgentCount", byModel.getOrDefault(st.repoId(), 0));
            servers.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        if (statuses.isEmpty()) {
            out.put("running", false);
            out.put("attachedAgentCount", attachedCount);
            out.put("servers", servers);
            out.put("stopByModel", true);
            return out;
        }
        out.put("running", true);
        out.putAll(unslothRow(statuses.getFirst()));
        out.put("attachedAgentCount", attachedCount);
        out.put("servers", servers);
        out.put("stopByModel", true);
        return out;
    }

    private static LinkedHashMap<String, Object> unslothRow(ServerStatus st) {
        var row = new LinkedHashMap<String, Object>();
        row.put("repoId", st.repoId());
        row.put("port", (long) st.port());
        row.put("pid", st.pid());
        row.put("uptimeSecs", st.uptimeSecs());
        row.put("phase", st.phase());
        row.put("cpuPercent", st.cpuPercent());
        row.put("memoryBytes", st.memoryBytes());
        return row;
    }

    /**
     * {@code unsloth.stop}: one model's server, or every server when {@code
     * repoId} is absent.
     */
    Map<String, Object> unslothStop(Map<String, Object> p) {
        Object repo = p.get("repoId");
        if (repo != null && !(repo instanceof String)) {
            throw RpcException.invalidParams("repoId must be a string");
        }
        boolean stopped = repo instanceof String r ? runtime.unsloth.stopModel(r) : runtime.unsloth.stopAll();
        return Map.of("stopped", stopped);
    }

    /**
     * {@code admit_unsloth_model_switch}: the metadata to persist without the
     * confirmation flag, or a -32602 {@code unsloth-model-switch-confirmation-required}
     * refusal when this user send's turn would stop a server other agents use.
     */
    @SuppressWarnings("unchecked")
    Object admitUnslothModelSwitch(Session s, Object metadata) {
        boolean confirmed = false;
        if (metadata instanceof Map<?, ?> m && m.containsKey(CONFIRM_UNSLOTH_SWITCH)) {
            var rest = new LinkedHashMap<>((Map<String, Object>) m);
            confirmed = Boolean.TRUE.equals(rest.remove(CONFIRM_UNSLOTH_SWITCH));
            metadata = rest.isEmpty() ? null : rest;
        }
        boolean userOrigin = CallerAgent.id() == null && !(metadata instanceof Map<?, ?> md && md.get("fromAgentId") != null);
        if (confirmed || !userOrigin) {
            return metadata;
        }
        if (remoteAgents != null && remoteAgents.placed(s.id)) {
            return metadata;
        }
        String selection = s.provider != null && !s.provider.isEmpty()
                ? s.provider
                : setting("model.defaultProvider") instanceof String d ? SkillService.rustTrim(d) : null;
        String base = selection == null
                ? null
                : selection.contains("@") ? selection.substring(0, selection.indexOf('@')) : selection;
        String requested = s.model;
        if (requested == null || !"unsloth".equals(base)) {
            return metadata;
        }
        var unloaded = runtime.unsloth.planFor(requested, runtime.unslothAgentsByModel(s.id));
        if (unloaded.isEmpty()) {
            return metadata;
        }
        var agents = new ArrayList<Map<String, Object>>();
        for (var e : runtime.agentsWithProvider("unsloth")) {
            if (e.getKey().equals(s.id) || e.getValue() == null || !unloaded.contains(e.getValue())) {
                continue;
            }
            var other = load(e.getKey());
            if (other == null) {
                continue;
            }
            String title = store.tx(db -> store.findWorkspace(db, other.workspaceId))
                                .map(WorkspaceRow::title)
                                .orElse(null);
            var row = new LinkedHashMap<String, Object>();
            row.put("agentId", e.getKey());
            row.put("agentName", other.name);
            row.put("workspaceId", other.workspaceId);
            row.put("workspaceTitle", title);
            agents.add(row);
        }
        if (agents.isEmpty()) {
            return metadata;
        }
        agents.sort(Comparator.comparing(a -> (String) a.get("agentId")));
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "unsloth-model-switch-confirmation-required");
        data.put("currentModel", unloaded.getFirst());
        data.put("requestedModel", requested);
        data.put("unloadedModels", unloaded);
        data.put("agents", agents);
        int count = agents.size();
        throw new RpcException(RpcException.INVALID_PARAMS, "starting Unsloth model "
                + requested
                + " stops the server for "
                + String.join(", ", unloaded)
                + " to free memory, unloading the model for "
                + count
                + " other agent"
                + (count == 1 ? "" : "s")
                + "; resend with messageMetadata."
                + CONFIRM_UNSLOTH_SWITCH
                + " to continue",
                data);
    }

    /**
     * {@code persist_browser_sender}: an accepted human submission on a client
     * connection records its sending client (null without a hello, which
     * clears an older preference) for the agent's new browser tabs.
     */
    private void recordBrowserSender(String agentId, Map<String, Object> result, String clientId) {
        String submission = result.get("submissionIds") instanceof List<?> ids && !ids.isEmpty() && ids.getFirst() instanceof String first
                ? first
                : result.get("messageId") instanceof String m ? m : null;
        if (submission == null) {
            return;
        }
        try {
            store.tx(db -> store.exec(db, "INSERT OR IGNORE INTO agent_browser_sender (agent_id, submission_id, received_order, client_id) " + "SELECT ?, ?, ?, (SELECT id FROM client WHERE id = ?) WHERE EXISTS (SELECT 1 FROM agent_session WHERE id = ?)",
                    agentId, submission, EventBus.uuidV7(), clientId, agentId));
        } catch (RuntimeException e) {
            System.getLogger("intentd.agents").log(Level.WARNING, "could not persist browser sender preference: " + e.getMessage());
        }
    }

    Map<String, Object> sendMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("content") instanceof String content)) {
            throw RpcException.invalidParams("Missing required parameter: content");
        }
        String ws = requireWorkspace(p);
        // Conversation goal (§5.5): a recognized /goal command runs before every send side effect.
        String goalStatement = ConversationGoals.commandStatement(p, content);
        if (goalStatement != null) {
            return goals.command(ws, id, goalStatement);
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.invalidParams("invalid params: unknown agent id: " + id);
        }
        // ensure_turn_provider_selectable: a removed profile or a disabled provider refuses the
        // turn here, structured, before anything persists (PROTOCOL §5.54).
        if (providers != null) {
            String selection = s.provider != null && !s.provider.isEmpty()
                    ? s.provider
                    : setting("model.defaultProvider") instanceof String d ? SkillService.rustTrim(d) : null;
            providers.ensureSelectable(selection);
        }
        // A user send that would make a managed Unsloth server unload another agent's model needs
        // the user's confirmation first (admit_unsloth_model_switch).
        Object admittedMetadata = admitUnslothModelSwitch(s, p.get("messageMetadata"));
        String messageId = p.get("messageId") instanceof String m ? m : "user-msg-" + UUID.randomUUID();
        Map<String, Object> metadata = stampPrincipalAttribution(admittedMetadata);
        metadata = stampDirectCorrelation(metadata, messageId);
        Object imageBlocks = p.get("imageBlocks");
        Object fileBlocks = p.get("fileBlocks");
        Attachments.validate("agent.sendMessage", imageBlocks, fileBlocks);
        var blocks = Attachments.userBlocks(content, imageBlocks, fileBlocks);
        // priority (PROTOCOL §5.5): "interrupt" preempts a running turn and streams at once (queued
        // at the front when the slot is lost); "steer" joins a running turn the adapter can steer
        // (refused on a busy session that cannot); anything else is a normal send.
        Object priority = p.get("priority");
        boolean interrupt = "interrupt".equals(priority);
        if ("steer".equals(priority)) {
            // steer_send_message: a busy session that cannot steer refuses; a running turn the
            // adapter steers takes the content; anything else is an ordinary send.
            String target = runtime.steerTarget(id);
            if (target.equals("unsupported")) {
                throw steerUnsupported(id);
            }
            if (target.equals("live")) {
                var hints = new LinkedHashMap<String, Object>();
                if (p.get("stdinContext") instanceof String ctx) {
                    hints.put("stdinContext", ctx);
                }
                if (p.get("contextReferences") != null) {
                    hints.put("contextReferences", p.get("contextReferences"));
                }
                String steerText = steerPrompt(s.workspaceId, content, hints);
                runtime.splitTurnForSteer(id);
                if (runtime.deliverSteer(id, steerText, imageBlocks, fileBlocks, p.get("noteIds"))) {
                    return persistSteerRow(s, messageId, content, imageBlocks, fileBlocks, metadata);
                }
            }
        }
        if (interrupt) {
            // The duplicate-delivery guard: the same interrupt messageId preempts once.
            if (p.get("messageId") instanceof String mid && mid.equals(interruptIds.put(id, mid))) {
                var dup = new LinkedHashMap<String, Object>();
                dup.put("success", true);
                dup.put("queued", false);
                dup.put("messageId", mid);
                dup.put("submissionIds", new ArrayList<Object>(List.of(mid)));
                dup.put("deduplicated", true);
                return dup;
            }
            if (runtime.isBusy(id)) {
                var by = new LinkedHashMap<String, Object>();
                by.put("kind", "user");
                runtime.interrupt(id, "preempted_by_message", by);
            }
        }
        String now = Ids.now();
        queue.nextSubmissionOrder();
        boolean quarantine = quarantined(s);
        if (quarantine || !runtime.tryBegin(id)) {
            // send_message_claimed: the slot is taken (or the session is quarantined), so the send queues.
            var queued = queue.enqueue(id, messageId, content, imageBlocks, fileBlocks, metadata,
                    interrupt, true);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("queued", true);
            if (quarantine) {
                out.put("quarantined", true);
            }
            out.put("queuedMessage", queued.entry().toValue(queued.position()));
            out.put("turnId", queued.entry().turnId);
            queued.entry().attachCorrelation(out);
            queue.persistAndPublish(id, s.workspaceId);
            return out;
        }
        String turnId = "user-msg-" + UUID.randomUUID();
        List<Object> attached;
        try {
            attached = Attachments.promptBlocks(store, imageBlocks, fileBlocks);
        } catch (RuntimeException e) {
            runtime.releaseClaim(id);
            throw e;
        }
        var message = runtime.appendMessage(id, messageId, "user", blocks, metadata, now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ?", now, id));
        runtime.publishMessageEvents(s.workspaceId, id, message, turnId);
        // note_reference_blocks: each noteIds entry by reference, after the attachments.
        attached = new ArrayList<>(attached);
        attached.addAll(TurnContext.noteReferenceBlocks(store, s.workspaceId, p.get("noteIds")));
        if (!attached.isEmpty()) {
            runtime.pendingAttachments.put(id, attached);
        }
        // Only the first turn of a send carries its hints (queued turns run without them).
        var hints = new LinkedHashMap<String, Object>();
        if (p.get("stdinContext") instanceof String ctx) {
            hints.put("stdinContext", ctx);
        }
        if (p.get("contextReferences") != null) {
            hints.put("contextReferences", p.get("contextReferences"));
        }
        if (!hints.isEmpty()) {
            runtime.pendingTurnOptions.put(id, hints);
        }
        runtime.startTurn(s, content, turnId);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("messageId", messageId);
        out.put("submissionIds", new ArrayList<Object>(List.of(messageId)));
        out.put("turnId", turnId);
        return out;
    }

    /**
     * intentd's {@code deliver_parent_wake}: an internal message (event
     * subscription, watch, hook) delivered through the normal send path with
     * its metadata and no principal stamp. A busy agent gets it queued
     * (non-user origin) and drained at turn end; an idle one runs a turn.
     */
    /** Drops every secret held for a workspace's agents (archive, delete, retire). */
    public void clearWorkspaceSecrets(String workspaceId) {
        secrets.clearWorkspace(workspaceId);
        var m = secrets.machine;
        if (m != null) {
            Thread.ofVirtual().start(() -> m.forgetAll(workspaceId));
        }
    }

    /**
     * {@code move_queued_message_front}: a queued notice jumps ahead of earlier
     * entries.
     */
    void moveQueuedToFront(String agentId, String workspaceId, String submissionId) {
        var m = queue.take(agentId, submissionId);
        if (m != null) {
            queue.requeueFront(agentId, m);
            queue.persistAndPublish(agentId, workspaceId);
        }
    }

    Map<String, Object> deliverWake(String workspaceId, String agentId, String content,
            Map<String, Object> metadata, String messageId) {
        content = annotateSender(content, metadata);
        var s = load(agentId);
        if (s == null) {
            throw RpcException.notFound("not found: agent " + agentId);
        }
        String id = messageId != null ? messageId : "user-msg-" + UUID.randomUUID();
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", content);
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        queue.nextSubmissionOrder();
        // The archived gate: a wake to an agent of an archived workspace parks in its queue and is
        // delivered by the unarchive drain kick (or folded into a later user send).
        if (workspaceArchived(s.workspaceId) || quarantined(s) || !runtime.tryBegin(agentId)) {
            var queued = queue.enqueue(agentId, id, content, null, null, metadata,
                    false, false);
            queue.persistAndPublish(agentId, s.workspaceId);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("queued", true);
            out.put("turnId", queued.entry().turnId);
            return out;
        }
        String now = Ids.now();
        String turnId = "user-msg-" + UUID.randomUUID();
        var message = runtime.appendMessage(agentId, id, "user", blocks, metadata, now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ?", now, agentId));
        runtime.publishMessageEvents(s.workspaceId, agentId, message, turnId);
        runtime.startTurn(s, content, turnId);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("messageId", id);
        out.put("turnId", turnId);
        return out;
    }

    /**
     * {@code stamp_principal_attribution}: a user send's metadata carries the
     * bound caller's {@code fromPrincipalId}; client-supplied correlation,
     * author and agent-sender keys are dropped. Non-object metadata is
     * refused.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> stampPrincipalAttribution(Object raw) {
        String principal = Caller.principalId();
        Map<String, Object> obj;
        if (raw == null) {
            if (principal == null) {
                return null;
            }
            obj = new LinkedHashMap<>();
        } else if (raw instanceof Map<?, ?> m) {
            obj = new LinkedHashMap<>((Map<String, Object>) m);
        } else {
            throw RpcException.invalidParams("invalid params: messageMetadata must be an object");
        }
        // A person's (or nobody's) send cannot name another workspace or the Assistant (intentd#4037).
        DaemonOnlyMetadata.dropComposedSender(obj, null);
        if (obj.containsKey("mergedMessageMetadata")) {
            if (!(obj.get("mergedMessageMetadata") instanceof List<?> entries)) {
                throw RpcException.invalidParams("invalid params: mergedMessageMetadata must be an array of objects or null");
            }
            var stamped = new ArrayList<Object>();
            for (Object e : entries) {
                if (e instanceof Map<?, ?> contribution) {
                    var c = new LinkedHashMap<>((Map<String, Object>) contribution);
                    c.remove("mergedMessageMetadata");
                    stampObject(c, principal);
                    stamped.add(c);
                } else if (e == null) {
                    stamped.add(null);
                } else {
                    throw RpcException.invalidParams("invalid params: mergedMessageMetadata must be an array of objects or null");
                }
            }
            obj.put("mergedMessageMetadata", stamped);
        }
        stampObject(obj, principal);
        return obj;
    }

    private static void stampObject(Map<String, Object> obj, String principal) {
        obj.remove("submissionIds");
        obj.remove("recoverySources");
        obj.remove("humanAuthor");
        if (principal != null) {
            obj.remove("fromAgentId");
            obj.remove("fromAgentName");
            obj.put("fromPrincipalId", principal);
        } else {
            obj.remove("fromPrincipalId");
        }
    }

    /** {@code stamp_direct_correlation}: the row's own id as its submission. */
    static Map<String, Object> stampDirectCorrelation(Map<String, Object> metadata, String id) {
        var out = metadata == null ? new LinkedHashMap<String, Object>() : metadata;
        out.remove("recoverySources");
        out.put("submissionIds", new ArrayList<Object>(List.of(id)));
        return out;
    }

    // ---- queue ----------------------------------------------------------------------------------

    /**
     * {@code AGENT_QUEUE_DEFAULT_LIMIT} / {@code MAX_LIMIT} / {@code
     * PAGE_BUDGET_BYTES}.
     */
    static final int QUEUE_DEFAULT_LIMIT = 50;

    static final int QUEUE_MAX_LIMIT = 200;
    static final int QUEUE_PAGE_BUDGET = 480_000;

    /**
     * {@code agent.getQueue}: the shared snapshot with authors, paged by an
     * opaque offset token; an agent of another workspace is not found.
     */
    Map<String, Object> getQueue(Map<String, Object> p) {
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        Long limit = null;
        if (p.get("limit") != null) {
            if (!(p.get("limit") instanceof Long l)) {
                throw RpcException.invalidParams("limit must be an integer");
            }
            limit = l;
        }
        String token = null;
        if (p.get("nextToken") != null) {
            if (!(p.get("nextToken") instanceof String t)) {
                throw RpcException.invalidParams("nextToken must be a string");
            }
            token = t;
        }
        var session = load(id);
        if (ws != null && (session == null || !ws.equals(session.workspaceId))) {
            if (session == null) {
                throw RpcException.notFound("not found: agent session " + id);
            }
            throw RpcException.notFound("not found: agent session " + id);
        }
        var entries = queue.snapshot(id);
        if (session != null) {
            queue.attachAuthors(session.workspaceId, entries);
        }
        var scope = new ArrayList<Object>(List.of("agent.getQueue", id));
        int size = (int) (limit == null ? QUEUE_DEFAULT_LIMIT : Math.min(Math.max(limit, 1), QUEUE_MAX_LIMIT));
        int start = 0;
        if (token != null) {
            Object c;
            try {
                c = Json.parse(token);
            } catch (RuntimeException e) {
                c = null;
            }
            if (c instanceof Map<?, ?> cursor
                    && Long.valueOf(1).equals(cursor.get("version"))
                    && scope.equals(cursor.get("scope"))
                    && cursor.get("offset") instanceof Long off
                    && off >= 0) {
                start = (int) Math.min(off, Integer.MAX_VALUE);
            } else {
                throw RpcException.invalidParams("invalid params: invalid or mismatched nextToken");
            }
        }
        int total = entries.size();
        var window = entries.subList(Math.min(start, total), Math.min(total, start + size));
        int kept = fitRowsToBudget(window, QUEUE_PAGE_BUDGET);
        int end = start + kept;
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queueLength", (long) total);
        out.put("queue", new ArrayList<Object>(window.subList(0, kept)));
        if (end < total) {
            var next = new LinkedHashMap<String, Object>();
            next.put("version", 1L);
            next.put("scope", scope);
            next.put("offset", (long) end);
            out.put("nextToken", Json.write(next));
        } else {
            out.put("nextToken", null);
        }
        return out;
    }

    /**
     * {@code fit_rows_to_budget}: how many rows fit the byte budget (at least
     * one).
     */
    static int fitRowsToBudget(List<? extends Object> rows, int budget) {
        long total = 2;
        for (int i = 0; i < rows.size(); i++) {
            long size = Json.write(rows.get(i)).getBytes(StandardCharsets.UTF_8).length + 1;
            if (i > 0 && total + size > budget) {
                return i;
            }
            total += size;
        }
        return rows.size();
    }

    /**
     * {@code agent.queueMessage}: enqueue a user message, then drain an idle
     * agent.
     */
    Map<String, Object> queueMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("content") instanceof String content)) {
            throw RpcException.invalidParams("Missing required parameter: content");
        }
        String messageId = null;
        if (p.containsKey("messageId")) {
            if (!(p.get("messageId") instanceof String m) || m.isEmpty()) {
                throw RpcException.invalidParams("messageId must be a nonempty string");
            }
            messageId = m;
        }
        Object rawMetadata = p.get("messageMetadata");
        if (rawMetadata != null && !(rawMetadata instanceof Map<?, ?>)) {
            throw RpcException.invalidParams("messageMetadata must be an object");
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.invalidParams("invalid params: unknown agent id: " + id);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: agent " + id + " is retired; restore it with agent.restore before interacting");
        }
        Map<String, Object> metadata = stampPrincipalAttribution(rawMetadata);
        Attachments.validate("agent.queueMessage", p.get("imageBlocks"), p.get("fileBlocks"));
        var queued = queue.enqueue(
                id,
                messageId != null ? messageId : "user-msg-" + UUID.randomUUID(),
                content,
                p.get("imageBlocks"),
                p.get("fileBlocks"),
                metadata,
                false,
                true);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queuedMessage", queued.entry().toValue(queued.position()));
        out.put("turnId", queued.entry().turnId);
        queue.persistAndPublish(id, s.workspaceId);
        runtime.drain(s);
        return out;
    }

    /**
     * {@code agent.sendQueuedMessageNow}: deliver one queued entry at once. A
     * busy turn is preempted ({@code preempted_by_message}, by the user); the
     * entry's row keeps its id and is stored before {@code
     * agent:queue:processing}. When the slot is lost to a racing send the
     * entry goes back to the head of the queue. With {@code mode: "steer"} a
     * running turn the adapter steers takes the entry ({@code
     * steer_queued_message_now}).
     */
    /**
     * {@code send_queued_messages_now}: deliver the selected queued entries
     * now as one turn, preempting a running one; requeued in front when the
     * slot cannot be taken.
     */
    Map<String, Object> sendQueuedMessagesNow(Map<String, Object> p) {
        String id = requireAgentId(p);
        requireWorkspace(p);
        Object raw = p.get("messageIds");
        if (raw == null) {
            throw RpcException.invalidParams("messageIds is required");
        }
        if (!(raw instanceof List<?> list)) {
            throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(raw) + ", expected a sequence");
        }
        var ids = new ArrayList<String>();
        for (Object o : list) {
            if (!(o instanceof String str)) {
                throw RpcException.invalidParams("invalid type: " + RepoConfigFile.unexpected(o) + ", expected a string");
            }
            ids.add(str);
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.notFound("not found: agent session " + id);
        }
        var taken = new ArrayList<QueuedMessage>();
        for (String mid : ids) {
            var e = queue.take(id, mid);
            if (e == null) {
                for (int i = taken.size() - 1; i >= 0; i--) {
                    queue.requeueFront(id, taken.get(i));
                }
                queue.finishDraining(id);
                queue.persistAndPublish(id, s.workspaceId);
                throw RpcException.invalidParams("invalid params: queued message not found");
            }
            taken.add(e);
        }
        if (taken.isEmpty()) {
            throw RpcException.invalidParams("invalid params: queued message not found");
        }
        var by = new LinkedHashMap<String, Object>();
        by.put("kind", "user");
        if (runtime.isBusy(id)) {
            runtime.interrupt(id, "preempted_by_message", by);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        if (!runtime.tryBegin(id)) {
            for (int i = taken.size() - 1; i >= 0; i--) {
                taken.get(i).userOrigin = true;
                queue.requeueFront(id, taken.get(i));
            }
            queue.finishDraining(id);
            queue.persistAndPublish(id, s.workspaceId);
            out.put("queued", true);
            out.put("messageIds", ids);
            return out;
        }
        String turnId = taken.getFirst().turnId;
        runtime.flush(s, taken);
        out.put("queued", false);
        out.put("messageIds", ids);
        out.put("turnId", turnId);
        return out;
    }

    Map<String, Object> sendQueuedMessageNow(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("messageId") instanceof String messageId)) {
            throw RpcException.invalidParams("Missing required parameter: messageId");
        }
        requireWorkspace(p);
        Object mode = p.get("mode");
        if (mode != null && !"interrupt".equals(mode) && !"steer".equals(mode)) {
            throw RpcException.invalidParams("mode must be \"interrupt\" or \"steer\"");
        }
        var s = load(id);
        if (s == null) {
            throw RpcException.invalidParams("invalid params: unknown agent id: " + id);
        }
        if (s.retiredAt != null) {
            throw RpcException.invalidParams("invalid params: agent " + id + " is retired; restore it with agent.restore before interacting");
        }
        if ("steer".equals(mode)) {
            // steer_queued_message_now: idle takes the ordinary send-now path; a session that cannot
            // steer refuses (the entry stays); no turn to take it keeps it queued; a running turn the
            // adapter steers takes it, else it goes back to the queue front.
            String target = runtime.steerTarget(id);
            if (target.equals("unsupported")) {
                throw steerUnsupported(id);
            }
            if (target.equals("queue")) {
                for (var m : queue.snapshot(id)) {
                    if (messageId.equals(m.get("id"))) {
                        var out = new LinkedHashMap<String, Object>();
                        out.put("success", true);
                        out.put("queued", true);
                        out.put("queuedMessage", m);
                        return out;
                    }
                }
                throw RpcException.invalidParams("invalid params: queued message not found: " + messageId);
            }
            if (target.equals("live")) {
                var steered = queue.take(id, messageId);
                if (steered == null) {
                    throw RpcException.invalidParams("invalid params: queued message not found: " + messageId);
                }
                if (!steered.persisted) {
                    runtime.splitTurnForSteer(id);
                }
                if (!steered.persisted && runtime.deliverSteer(id, steerPrompt(s.workspaceId, steered.content, null),
                        steered.imageBlocks, steered.fileBlocks, null)) {
                    queue.finishDraining(id);
                    queue.persistAndPublish(id, s.workspaceId);
                    AgentRuntime.stampQueuedMessageId(steered);
                    return persistSteerRow(s, steered.id, steered.content, steered.imageBlocks, steered.fileBlocks, steered.messageMetadata);
                }
                steered.userOrigin = true;
                int position = queue.requeueFront(id, steered);
                var restored = steered.copy().toValue(position);
                queue.finishDraining(id);
                queue.persistAndPublish(id, s.workspaceId);
                var out = new LinkedHashMap<String, Object>();
                out.put("success", true);
                out.put("queued", true);
                out.put("queuedMessage", restored);
                return out;
            }
        }
        var entry = queue.take(id, messageId);
        if (entry == null) {
            throw RpcException.invalidParams("invalid params: queued message not found: " + messageId);
        }
        AgentRuntime.annotateDequeueWait(entry);
        AgentRuntime.stampQueuedMessageId(entry);
        queue.persist(id);
        var by = new LinkedHashMap<String, Object>();
        by.put("kind", "user");
        if (runtime.isBusy(id)) {
            runtime.interrupt(id, "preempted_by_message", by);
        }
        if (!runtime.tryBegin(id)) {
            entry.userOrigin = true;
            int position = queue.requeueFront(id, entry);
            var restored = entry.copy().toValue(position);
            queue.persistAndPublish(id, s.workspaceId);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("queued", true);
            out.put("queuedMessage", restored);
            return out;
        }
        if (entry.persisted) {
            queue.publishProcessing(id, s.workspaceId, List.of(entry));
        } else {
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", entry.content);
            var blocks = new ArrayList<Map<String, Object>>();
            blocks.add(block);
            @SuppressWarnings("unchecked")
            Map<String, Object> md = entry.messageMetadata instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
            var message = runtime.appendMessage(id, entry.id, "user", blocks, md,
                    Ids.now());
            queue.publishProcessing(id, s.workspaceId, List.of(entry));
            runtime.publishMessageEvents(s.workspaceId, id, message, entry.turnId);
        }
        queue.finishDraining(id);
        queue.publishUpdated(id, s.workspaceId);
        runtime.startTurn(s, entry.content, entry.turnId);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("messageId", entry.id);
        out.put("turnId", entry.turnId);
        return out;
    }

    /**
     * {@code agent.editQueuedMessage}: republishes the queue; releasing a draft
     * lets the queue drain.
     */
    Map<String, Object> editQueuedMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("messageId") instanceof String messageId)) {
            throw RpcException.invalidParams("Missing required parameter: messageId");
        }
        if (!(p.get("content") instanceof String content)) {
            throw RpcException.invalidParams("Missing required parameter: content");
        }
        Boolean editing = p.get("editing") instanceof Boolean b ? b : null;
        var edited = queue.edit(id, messageId, content, editing);
        var s = load(id);
        if (s != null) {
            queue.persistAndPublish(id, s.workspaceId);
            if (edited.wasEditing() && !edited.nowEditing()) {
                runtime.drain(s);
            }
        } else {
            queue.persist(id);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queuedMessage", edited.value());
        return out;
    }

    /**
     * {@code agent.removeQueuedMessage}: idempotent; republishes only when
     * something was removed.
     */
    Map<String, Object> removeQueuedMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("messageId") instanceof String messageId)) {
            throw RpcException.invalidParams("Missing required parameter: messageId");
        }
        if (queue.remove(id, messageId)) {
            var s = load(id);
            if (s != null) {
                queue.persistAndPublish(id, s.workspaceId);
            } else {
                queue.persist(id);
            }
        }
        return Map.of("success", true);
    }

    // ---- get / list -----------------------------------------------------------------------------

    Map<String, Object> get(Map<String, Object> p) {
        String id = requireAgentId(p);
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE id = ?", id));
        if (rows.isEmpty() || (ws != null && !ws.equals(rows.getFirst().get("workspace_id")))) {
            throw RpcException.notFound("Agent not found");
        }
        var out = new LinkedHashMap<String, Object>();
        var lite = liteOf(rows.getFirst());
        if (remoteAgents != null) {
            remoteAgents.overlaySetupOutput(lite, id);
        }
        out.put("agent", lite);
        return out;
    }

    Map<String, Object> list(Map<String, Object> p) {
        String ws = requireWorkspace(p);
        boolean includeRetired = Boolean.TRUE.equals(p.get("includeRetired"));
        boolean retiredOnly = Boolean.TRUE.equals(p.get("retiredOnly"));
        if (includeRetired && retiredOnly) {
            throw RpcException.invalidParams("includeRetired and retiredOnly are mutually exclusive");
        }
        String where = retiredOnly ? " AND retired_at IS NOT NULL" : includeRetired ? "" : " AND retired_at IS NULL";
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE workspace_id = ?" + where + " ORDER BY created_at", ws));
        var agents = new ArrayList<Object>();
        long top = 0;
        long delegated = 0;
        long background = 0;
        for (var r : rows) {
            var lite = liteOf(r);
            for (String k : List.of("harnessFeatures", "effortLevels", "contextReferences", "fileBlocks", "stats")) {
                lite.remove(k);
            }
            agents.add(lite);
        }
        var all = store.tx(db -> store.rows(db, "SELECT parent_agent_id, is_background, retired_at FROM agent_session WHERE workspace_id = ?", ws));
        long retired = 0;
        for (var r : all) {
            if (r.get("retired_at") != null) {
                retired++;
                continue;
            }
            if (bool(r.get("is_background"))) {
                background++;
            } else if (r.get("parent_agent_id") != null) {
                delegated++;
            } else {
                top++;
            }
        }
        var scope = new LinkedHashMap<String, Object>();
        scope.put("topLevel", top);
        scope.put("delegated", delegated);
        scope.put("background", background);
        var orphaned = new LinkedHashMap<String, Object>();
        orphaned.put("total", 0L);
        orphaned.put("running", 0L);
        var delegatedCounts = new LinkedHashMap<String, Object>();
        delegatedCounts.put("running", 0L);
        delegatedCounts.put("byParent", new LinkedHashMap<String, Object>());
        delegatedCounts.put("orphaned", orphaned);
        var out = new LinkedHashMap<String, Object>();
        out.put("agents", agents);
        out.put("retiredCount", retired);
        out.put("scopeCounts", scope);
        out.put("delegatedCounts", delegatedCounts);
        out.put("nextToken", null);
        return out;
    }
}
