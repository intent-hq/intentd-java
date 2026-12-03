package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentPreview.Preview;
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
        router.register("agent.create", (p, c) -> create(p.raw()));
        router.register("agent.get", (p, c) -> get(p.raw()));
        router.register("agent.list", (p, c) -> list(p.raw()));
        router.register("agent.sendMessage", (p, c) -> sendMessage(p.raw()));
        router.register("agent.respondPermission", (p, c) -> respondPermission(p.raw()));
        router.register("agent.pendingPermissions", (p, c) -> pendingPermissions(p.raw()));
        router.register("agent.getQueue", (p, c) -> getQueue(p.raw()));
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
        optBoolStrict(p, "rememberSpecialist");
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
        // Name: caller's, else "Agent <6 hex>".
        boolean explicit = nameExplicit != null ? nameExplicit : name != null;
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
        s.harnessVersion = HARNESS_VERSION;
        s.harnessFeatures = featuresSnapshot();
        s.createdAt = Ids.now();
        s.updatedAt = s.createdAt;
        boolean taskGraph = Boolean.TRUE.equals(((Map<String, Object>) s.harnessFeatures).get("taskGraph"));
        store.tx(db -> {
            store.insertRow(db, "agent_session", row(s, taskGraph));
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

    Session load(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE id = ?", id));
        return rows.isEmpty() ? null : fromRow(rows.getFirst());
    }

    private Map<String, Object> liteOf(Map<String, Object> row) {
        var s = fromRow(row);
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
