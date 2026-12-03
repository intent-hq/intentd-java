package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentPreview.Preview;
import dev.intentapp.intentd.service.Pagination.Newest;
import dev.intentapp.intentd.store.Store;

/**
 * Agent sessions (intentd {@code agent_ops.rs} / {@code agent_manager.rs}),
 * first slice: {@code agent.create} (explicit provider / model or the
 * settings default provider; no initial message), {@code agent.get} and
 * {@code agent.list} over the stored rows, and {@code agent:created}. Live
 * sessions (spawn, turns) come in the next slices.
 */
public final class AgentService {
    static final String HARNESS_VERSION = "3.20";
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

    private final Store store;
    private final EventBus events;
    private volatile SettingsService settings;
    private volatile GitService git;
    final AgentRuntime runtime;

    /** The note service the agent's {@code ws.note.*} bindings read through. */
    public void useNotes(NoteService notes) {
        runtime.notes = notes;
    }

    /**
     * The event-subscription registry ({@code ws.event.subscribe}, the delete /
     * retire teardown).
     */
    public void useSubscriptions(EventSubscriptions subscriptions) {
        runtime.subscriptions = subscriptions;
    }

    /** The comment service the agent's {@code ws.comment.list} reads through. */
    public void useComments(CommentService comments) {
        runtime.comments = comments;
    }

    private final AgentQueue queue;

    public AgentService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        this.runtime = new AgentRuntime(store, events);
        this.queue = new AgentQueue(store, events);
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
    }

    private SpecialistService specialists;

    public void useSpecialists(SpecialistService specialists) {
        this.specialists = specialists;
    }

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
        router.register("agent.sendMessage", (p, c) -> sendMessage(p.raw()));
        router.register("agent.respondPermission", (p, c) -> respondPermission(p.raw()));
        router.register("agent.pendingPermissions", (p, c) -> pendingPermissions(p.raw()));
        router.register("agent.getQueue", (p, c) -> getQueue(p.raw()));
        router.register("agent.getConversation",
                (p, c) -> {
                    String id = requireAgentId(p.raw());
                    return new Conversation(store, runtime).get(p.raw(), load(id), id);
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
        router.register("agent.setModel", (p, c) -> setModel(p.raw()));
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
        router.register("agent.delete", (p, c) -> delete(p.raw()));
        router.register("agent.cancelDelete", (p, c) -> cancelDelete(p.raw()));
        router.register("agent.retire", (p, c) -> retire(p.raw()));
        router.register("agent.restore", (p, c) -> restore(p.raw()));
        router.register("agent.markSeen", (p, c) -> markSeen(p.raw()));
        router.register("agent.update", (p, c) -> update(p.raw()));
        router.register("agent.queueMessage", (p, c) -> queueMessage(p.raw()));
        router.register("agent.removeQueuedMessage", (p, c) -> removeQueuedMessage(p.raw()));
        router.register("agent.editQueuedMessage", (p, c) -> editQueuedMessage(p.raw()));
        router.register("agent.sendQueuedMessageNow", (p, c) -> sendQueuedMessageNow(p.raw()));
        router.register("agent.stop",
                (p, c) -> {
                    runtime.interrupt(requireAgentId(p.raw()));
                    return Map.of("success", true);
                });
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

    private Object setting(String path) {
        return settings == null ? null : settings.effective(path);
    }

    // ---- create ---------------------------------------------------------------------------------

    /**
     * {@code derived_default_provider}: the trimmed {@code
     * model.defaultProvider} when it names a provider.
     */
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
        String effective = providerId != null ? providerId : derivedDefaultProvider();
        if (effective == null) {
            throw RpcException.invalidParams("invalid params: " + method + ": no default provider/model is configured — no explicit provider or model was given and model.defaultProvider is not set. Choose a provider in Settings > Agents, or pass an explicit provider/model.");
        }
        if (setting("providers.enabled") instanceof Map<?, ?> enabled && Boolean.FALSE.equals(enabled.get(effective))) {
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
        s.skipAutoCommit = skipAutoCommit;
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
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("name", s.name);
        events.publishSession("agent:created", ws, s.id, data);
        var out = new LinkedHashMap<String, Object>();
        out.put(
                "agent",
                lite(s, 0, null, null, null, null,
                        null, null));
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
        var out = new LinkedHashMap<String, Object>();
        m.forEach((k, v) -> {
            out.put(k, v);
            if (k.equals("permissionPolicy")) {
                out.put("effectivePermissionPolicy", policy);
            }
        });
        return out;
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
        r.put("reasoning_effort", s.reasoningEffort);
        r.put("effort_levels", s.effortLevels == null ? null : Json.write(s.effortLevels));
        r.put("task_graph_enabled", taskGraph ? 1L : 0L);
        r.put("harness_version", s.harnessVersion);
        r.put("harness_features", s.harnessFeatures == null ? null : Json.write(s.harnessFeatures));
        r.put("retired_at", s.retiredAt);
        r.put("notifications_muted", s.notificationsMuted ? 1L : 0L);
        r.put("pinned", s.pinned ? 1L : 0L);
        r.put("permission_policy", s.permissionPolicy);
        r.put("goal", s.goal);
        r.put("goal_set_by", s.goalSetBy == null ? null : Json.write(s.goalSetBy));
        return r;
    }

    private static Object json(Object raw) {
        return raw instanceof String s ? Json.parse(s) : null;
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
        s.retiredAt = (String) r.get("retired_at");
        s.notificationsMuted = bool(r.get("notifications_muted"));
        s.pinned = bool(r.get("pinned"));
        s.permissionPolicy = (String) r.get("permission_policy");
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
        out.put("steerable", false);
        Object breakdown;
        if (!List.of("3.10", "3.12", "3.13", "3.14", "3.15", "3.16",
                "3.17", "3.18", "3.19", "3.20")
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
        var cfg = provider(providerId);
        String display = cfg == null ? providerId : (String) cfg.get("displayName");
        if (setting("providers.enabled") instanceof Map<?, ?> enabled && Boolean.FALSE.equals(enabled.get(providerId))) {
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
            "permissionPolicy");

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
                case "imageBlocks" -> s.imageBlocks = v;
                case "fileBlocks" -> s.fileBlocks = v;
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
                .allMatch(k -> List.of("notificationsMuted", "pinned", "permissionPolicy").contains(k));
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
        if (runtime.isBusy(s.id)) {
            runtime.interrupt(s.id);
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
        runtime.stop(id);
        queue.drop(id);
        store.tx(
                db -> {
                    store.exec(db, "DELETE FROM agent_message_payload WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM agent_message WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM agent_queue WHERE agent_id = ?", id);
                    store.exec(db, "DELETE FROM interrupted_agent WHERE agent_id = ? AND workspace_id = ?", id, s.workspaceId);
                    store.exec(db, "DELETE FROM agent_session WHERE id = ? AND workspace_id = ?", id, s.workspaceId);
                    return null;
                });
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
        return rows.isEmpty() ? null : fromRow(rows.getFirst());
    }

    private Map<String, Object> liteOf(Map<String, Object> row) {
        var s = fromRow(row);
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

    Map<String, Object> sendMessage(Map<String, Object> p) {
        String id = requireAgentId(p);
        if (!(p.get("content") instanceof String content)) {
            throw RpcException.invalidParams("Missing required parameter: content");
        }
        String ws = requireWorkspace(p);
        var s = load(id);
        if (s == null) {
            throw RpcException.invalidParams("invalid params: unknown agent id: " + id);
        }
        String messageId = p.get("messageId") instanceof String m ? m : "user-msg-" + UUID.randomUUID();
        Map<String, Object> metadata = stampPrincipalAttribution(p.get("messageMetadata"));
        metadata = stampDirectCorrelation(metadata, messageId);
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", content);
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        String now = Ids.now();
        queue.nextSubmissionOrder();
        if (!runtime.tryBegin(id)) {
            // send_message_claimed: the slot is taken, so the send queues.
            var queued = queue.enqueue(id, messageId, content, null, null, metadata,
                    false, true);
            var out = new LinkedHashMap<String, Object>();
            out.put("success", true);
            out.put("queued", true);
            out.put("queuedMessage", queued.entry().toValue(queued.position()));
            out.put("turnId", queued.entry().turnId);
            queued.entry().attachCorrelation(out);
            queue.persistAndPublish(id, s.workspaceId);
            return out;
        }
        String turnId = "user-msg-" + UUID.randomUUID();
        var message = runtime.appendMessage(id, messageId, "user", blocks, metadata, now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ?", now, id));
        runtime.publishMessageEvents(s.workspaceId, id, message, turnId);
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
    Map<String, Object> deliverWake(String workspaceId, String agentId, String content,
            Map<String, Object> metadata, String messageId) {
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
        if (!runtime.tryBegin(agentId)) {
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
        var queued = queue.enqueue(
                id,
                messageId != null ? messageId : "user-msg-" + UUID.randomUUID(),
                content,
                null,
                null,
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
     * entry goes back to the head of the queue. Steering ({@code mode:
     * "steer"}) is not ported and delivers like {@code "interrupt"}.
     */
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
        if (!entry.persisted) {
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", entry.content);
            var blocks = new ArrayList<Map<String, Object>>();
            blocks.add(block);
            @SuppressWarnings("unchecked")
            Map<String, Object> md = entry.messageMetadata instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
            var message = runtime.appendMessage(id, entry.id, "user", blocks, md,
                    Ids.now());
            runtime.publishMessageEvents(s.workspaceId, id, message, entry.turnId);
        }
        queue.publishProcessing(id, s.workspaceId, List.of(entry));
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
        out.put("agent", liteOf(rows.getFirst()));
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
