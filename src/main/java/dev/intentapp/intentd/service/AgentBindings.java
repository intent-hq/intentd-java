package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer.Bindings;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentRpc.CallSpec;
import dev.intentapp.intentd.service.Desktop.Failure;
import dev.intentapp.intentd.service.Discussions.Target;
import dev.intentapp.intentd.service.SecretRequests.ScriptSecretRun;
import dev.intentapp.intentd.service.TurnAttachments.Attachment;
import dev.intentapp.intentd.service.TurnAttachments.Policy;

/**
 * The daemon side of an agent's {@code workspace_api} frames (intent-acp
 * {@code bindings::dispatch_binding}): routes {@code ns.method} to the
 * services and reshapes results like the Rust bindings. Namespaces not ported
 * yet answer like intentd's unknown method.
 */
final class AgentBindings implements Bindings {
    private final AgentRuntime runtime;
    private final Session session;

    AgentBindings(AgentRuntime runtime, Session session) {
        this.runtime = runtime;
        this.session = session;
    }

    /** The effective agent features (null: secrets off, as for a hook). */
    private volatile Features features;

    AgentBindings features(Features f) {
        this.features = f;
        return this;
    }

    /** {@code secret_requests_effective}. */
    boolean secretsEffective() {
        var f = features;
        return f != null
                && f.secretRequests()
                && f.hostExec()
                && session.parentAgentId == null
                && !session.isBackground
                && !WorkspaceService.CHIEF_ID.equals(session.workspaceId);
    }

    @Override
    public Object dispatch(String method, Object args) {
        Map<?, ?> a = args instanceof Map<?, ?> m ? m : Map.of();
        int dot = method.indexOf('.');
        String ns = dot < 0 ? method : method.substring(0, dot);
        String rest = dot < 0 ? "" : method.substring(dot + 1);
        return switch (ns) {
            case "note" -> note(rest, a);
            case "task" -> task(rest, a);
            case "comment" -> comment(rest, a);
            case "workspace" -> workspace(rest, a);
            case "git" -> git(rest, a);
            case "file" -> file(rest, a);
            case "event" -> agentVisible(event(rest, a));
            case "hook" -> hook(rest, a);
            case "host" -> host(rest, a);
            case "terminal" -> terminal(rest, a);
            case "search" -> search(rest, a);
            case "script" -> script(rest, a);
            case "crossWorkspace" -> crossWorkspace(rest, a);
            case "primitive" -> primitive(rest, a);
            case "app" -> app(rest, args);
            case "rpc" -> rpc(rest, args);
            case "secret" -> secret(rest, a);
            case "discussion" -> discussion(rest, a);
            case "pr" -> pr(rest, a);
            case "browser" -> browser(rest, a);
            case "desktop" -> desktop(rest, args);
            case "mcp" -> mcp(rest, a);
            case "agent" -> {
                Object out = agent(rest, a);
                Object copy = out == null ? null : Json.parse(Json.write(out));
                stripAgentHiddenFields(copy);
                yield copy;
            }
            default -> throw new HostError("host: unknown method `" + method + "`");
        };
    }

    /**
     * {@code ws.mcp.*} ({@code bindings/mcp.rs}): the user's MCP servers in this
     * daemon's hub; the settings gates are checked live on every call.
     */
    private Object mcp(String method, Map<?, ?> a) {
        McpService hub = runtime.mcp;
        if (hub == null || !List.of("listServers", "listTools", "callTool", "listEvents", "subscribeEvent", "listEventSubscriptions",
                "unsubscribeEvent")
                .contains(method)) {
            throw new HostError("host: unknown method `mcp." + method + "`");
        }
        String ws = session.workspaceId;
        try {
            return switch (method) {
                case "listServers" -> hub.agentListServers(ws);
                case "listTools" -> hub.agentListTools(ws, reqStr(a, "serverId", null));
                case "listEvents" -> {
                    McpEventsService ev = hub.eventsService();
                    yield ev != null ? ev.agentListEvents(ws, reqStr(a, "serverId", null)) : hub.agentListEvents(ws, reqStr(a, "serverId", null));
                }
                case "subscribeEvent" -> {
                    McpEventsService ev = hub.eventsService();
                    if (ev == null) {
                        throw new HostError("mcp events service is not available");
                    }
                    yield ev.agentSubscribeEvent(ws, session.id, a);
                }
                case "listEventSubscriptions" -> {
                    McpEventsService ev = hub.eventsService();
                    if (ev == null) {
                        throw new HostError("mcp events service is not available");
                    }
                    yield ev.agentListEventSubscriptions(ws, session.id, Boolean.TRUE.equals(a.get("includeInactive")));
                }
                case "unsubscribeEvent" -> {
                    McpEventsService ev = hub.eventsService();
                    if (ev == null) {
                        throw new HostError("mcp events service is not available");
                    }
                    yield ev.agentUnsubscribeEvent(ws, session.id, reqStr(a, "subscriptionId", null));
                }
                default -> {
                    String server = reqStr(a, "serverId", null);
                    String tool = reqStr(a, "toolName", null);
                    Object args = a.get("args") == null ? new LinkedHashMap<String, Object>() : a.get("args");
                    Long timeout = null;
                    if (a.get("timeoutMs") != null) {
                        if (!(a.get("timeoutMs") instanceof Long ms) || ms <= 0) {
                            throw new HostError("timeoutMs must be a positive integer");
                        }
                        timeout = ms;
                    }
                    yield hub.agentCallTool(ws, session.id, server, tool, args, timeout);
                }
            };
        } catch (HostError e) {
            throw e;
        } catch (RuntimeException e) {
            throw new HostError(errorText(McpService.asRpc(e)));
        }
    }

    // ---- discussion (bindings/discussion.rs) -------------------------------------------------------

    /**
     * {@code bindings/pr.rs}: {@code ws.pr.snapshot}.
     */
    /**
     * {@code ws.desktop.*} ({@code bindings/desktop.rs}): agent identity comes
     * from the session, never from arguments.
     */
    private Object desktop(String method, Object args) {
        var d = runtime.desktop;
        if (d == null || !List.of(
                "startControl",
                "endControl",
                "listDisplay",
                "screenshot",
                "move",
                "click",
                "type",
                "keypress",
                "scroll",
                "drag",
                "focusWindow",
                "batch",
                "uiTree",
                "clickElement",
                "setValue",
                "pressMenu")
                .contains(method)) {
            throw new HostError("Unknown desktop method: " + method);
        }
        try {
            DesktopControl.validateAction(method, args);
            Object res = d.agentOp(session.workspaceId, session.id, method, args,
                    features == null || features.desktopControl());
            return attachDesktopInlineImage(method, res);
        } catch (Failure e) {
            throw new HostError(e.text());
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    @SuppressWarnings("unchecked")
    private static Object attachDesktopInlineImage(String method, Object res) {
        if (!(res instanceof Map<?, ?> rawMap)) {
            return res;
        }
        Map<String, Object> map = (Map<String, Object>) rawMap;
        Map<String, Object> shot = "screenshot".equals(method)
                ? map
                : ("batch".equals(method) && map.get("screenshot") instanceof Map<?, ?> sm
                        ? (Map<String, Object>) sm
                        : null);
        if (shot == null || !(shot.get("displays") instanceof List<?> displays) || displays.isEmpty()) {
            return res;
        }
        if (!(displays.getFirst() instanceof Map<?, ?> d0Raw)) {
            return res;
        }
        Map<String, Object> d0 = (Map<String, Object>) d0Raw;
        if (Boolean.TRUE.equals(d0.get("unchanged"))) {
            return res;
        }
        Object mimeObj = d0.get("mimeType");
        if (!("image/jpeg".equals(mimeObj) || "image/png".equals(mimeObj))) {
            return res;
        }
        if (!(d0.get("data") instanceof String data) || data.isEmpty()) {
            return res;
        }
        d0.remove("data");
        String metaText = Json.write(map);
        var textItem = new LinkedHashMap<String, Object>();
        textItem.put("type", "text");
        textItem.put("text", metaText);
        var imgItem = new LinkedHashMap<String, Object>();
        imgItem.put("type", "image");
        imgItem.put("mimeType", mimeObj);
        imgItem.put("data", data);
        map.put("__mcpContentItems", List.of(textItem, imgItem));
        return map;
    }

    /**
     * {@code ws.browser.*} ({@code bindings/browser.rs}): {@code exec} and
     * {@code listTabs} go through the agent browser path, {@code clients}
     * reads the routing snapshot, {@code docs} returns a topic.
     */
    private Object browser(String method, Map<?, ?> a) {
        var tabs = runtime.browserTabs;
        if (tabs == null || !List.of("exec", "listTabs", "clients", "docs").contains(method)) {
            throw new HostError("host: unknown method `browser." + method + "`");
        }
        try {
            switch (method) {
                case "exec" -> {
                    if (!(a.get("actions") instanceof List<?> actions)) {
                        throw new HostError("actions parameter is required and must be an array");
                    }
                    if (actions.isEmpty()) {
                        throw new HostError("actions array cannot be empty");
                    }
                    String tabId = a.get("tabId") instanceof String s ? s : null;
                    try {
                        return tabs.agentExec(session.workspaceId, actions, tabId, session.id);
                    } catch (RpcException e) {
                        String m = errorText(e);
                        if (m.contains(" did not accept or answer the request within ")) {
                            m += ". Call ws.browser.clients() to see this client's live connections and which one received the request.";
                        }
                        throw new HostError(m);
                    }
                }
                case "listTabs" -> {
                    var action = new LinkedHashMap<String, Object>();
                    action.put("action", "listTabs");
                    Object scope = a.get("scope");
                    if (scope != null) {
                        if (!(scope instanceof String)) {
                            throw new HostError("scope must be \"mine\", \"unclaimed\" or \"all\"");
                        }
                        action.put("scope", scope);
                    }
                    Object envelope = tabs.agentExec(session.workspaceId, List.of(action), null, session.id);
                    if (envelope instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("success"))) {
                        return m.get("result");
                    }
                    throw new HostError(envelope instanceof Map<?, ?> m && m.get("error") instanceof String err
                            ? err
                            : "browser.listTabs failed");
                }
                case "clients" -> {
                    return tabs.clientsState(session.workspaceId);
                }
                default -> {
                    String topic = a.get("topic") instanceof String t ? t : "";
                    String doc = WorkspaceApiDocs.browserDoc(topic);
                    if (doc == null) {
                        throw new HostError("Unknown topic: " + topic + ". Available topics: overview, capture, examples");
                    }
                    return doc;
                }
            }
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    private Object pr(String method, Map<?, ?> a) {
        var reader = runtime.service.prSnapshot;
        var monitors = runtime.service.prMonitors;
        if (reader == null || monitors == null || !List.of("snapshot", "monitor", "unmonitor", "monitors").contains(method)) {
            throw new HostError("host: unknown method `pr." + method + "`");
        }
        if (method.equals("monitors")) {
            try {
                return monitors.list(session.workspaceId, session.id);
            } catch (RpcException e) {
                throw new HostError(errorText(e));
            }
        }
        if (a.get("gitRootId") != null
                || a.get("target") != null
                || a.containsKey("gitRootId")
                || a.containsKey("target")) {
            throw new HostError("unsupported: Addressed review monitoring unavailable");
        }
        long number = switch (a.get("prNumber")) {
            case Long l -> l;
            case Double d when d == Math.rint(d) && !Double.isInfinite(d) ->
                    (long) d.doubleValue();
            case null, default -> throw new HostError("prNumber is required and must be a number");
        };
        if (number <= 0) {
            throw new HostError("prNumber is required and must be a number");
        }
        Object repo = a.get("repo");
        if (repo != null && !(repo instanceof String)) {
            throw new HostError("repo must be an \"owner/name\" string");
        }
        try {
            return switch (method) {
                case "monitor" -> monitors.start(session.workspaceId, session.id, number, (String) repo);
                case "unmonitor" -> monitors.stop(session.workspaceId, session.id, number, (String) repo);
                default -> {
                    var snap = reader.snapshot(session.workspaceId, number, (String) repo);
                    // A sub-agent of the caller monitors the PR: steer the caller to its report.
                    var hint = monitors.subAgentHint(session.workspaceId, session.id, number, (String) repo);
                    if (hint != null) {
                        snap.put("subAgentMonitor", hint);
                    }
                    yield snap;
                }
            };
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    private Object discussion(String method, Map<?, ?> a) {
        var d = runtime.service.discussions;
        if (d == null) {
            throw new HostError("host: unknown method `discussion." + method + "`");
        }
        int limit = 50;
        if (a.get("limit") != null) {
            if (!(a.get("limit") instanceof Long l) || l < 1 || l > 100) {
                throw new HostError("limit must be an integer from 1 to 100");
            }
            limit = l.intValue();
        }
        int lim = limit;
        try {
            return CallerAgent.runAs(session.id, () -> switch (method) {
                case "conversations" -> d.conversations(session.workspaceId, discussionOptional(a, "beforeId"), lim);
                case "list" -> d.history(session.workspaceId, reqStr(a, "conversationId", null), discussionCursor(a, "beforeSequence"),
                        discussionCursor(a, "afterSequence"), lim);
                case "react" -> {
                    if (!(a.get("active") instanceof Boolean active)) {
                        throw new HostError("active must be a boolean");
                    }
                    yield d.react(session.workspaceId, reqStr(a, "conversationId", null), reqStr(a, "messageId", null),
                            reqStr(a, "reaction", null), active);
                }
                case "send" -> {
                    var t = new Target();
                    try {
                        t.recipientAgentIds = Discussions.stringArray(a.get("recipientAgentIds"), "recipientAgentIds must be an array of strings");
                        t.principalMentions = Discussions.mentions(a.get("principalMentions"), "principalId", "invalid principalMentions");
                        t.agentMentions = Discussions.mentions(a.get("agentMentions"), "agentId", "invalid agentMentions");
                    } catch (RpcException e) {
                        throw new HostError(e.getMessage());
                    }
                    t.conversationId = reqStr(a, "conversationId", null);
                    t.replyToMessageId = discussionOptional(a, "replyToMessageId");
                    yield d.send(session.workspaceId, reqStr(a, "messageId", null),
                            reqStr(a, "body", null), t);
                }
                default -> throw new HostError("host: unknown method `discussion." + method + "`");
            });
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    private static String discussionOptional(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof String s) || s.isBlank()) {
            throw new HostError(key + " must be a nonblank string");
        }
        return s;
    }

    private static Long discussionCursor(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof Long l)) {
            throw new HostError(key + " must be an integer");
        }
        return l;
    }

    // ---- secret (bindings/secret.rs) -------------------------------------------------------------

    static final String SECRET_REQUEST_QUEUED = "Secret request queued: the user sees a masked input card when this turn ends. End your turn now. You will get a message when the user provides or declines it; never ask for the value in chat.";
    static final String SECRET_REQUEST_REPEATED = "A request for this secret was already waiting for the user; its card is shown again when this turn ends. End your turn and wait for the user's answer.";

    private Object secret(String method, Map<?, ?> a) {
        if (!secretsEffective()) {
            throw new HostError("host: " + SECRET_REQUESTS_UNAVAILABLE);
        }
        var secrets = runtime.service.secrets;
        try {
            return switch (method) {
                case "request" -> {
                    if (!(a.get("name") instanceof String name)) {
                        throw new HostError("`name` is required and must be a string");
                    }
                    if (!(a.get("reason") instanceof String reason)) {
                        throw new HostError("`reason` is required and must be a string");
                    }
                    var ticket = secrets.request(session.workspaceId, session.id, name, reason);
                    String requestId = (String) ticket.get("requestId");
                    var payload = new LinkedHashMap<String, Object>();
                    payload.put("requestId", requestId);
                    payload.put("agentId", session.id);
                    payload.put("name", ticket.get("name"));
                    payload.put("reason", ticket.get("reason"));
                    runtime.pending.attachments.register(
                            session.id,
                            new Attachment(TurnAttachments.newId(), Policy.AT_TURN_END, SecretRequests.MIME, "intent-secret-request://" + requestId,
                                    name, Json.write(payload)));
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    out.put("requestId", requestId);
                    out.put("message", Boolean.TRUE.equals(ticket.get("created")) ? SECRET_REQUEST_QUEUED : SECRET_REQUEST_REPEATED);
                    yield out;
                }
                case "list" -> {
                    var listing = secrets.list(session.workspaceId, session.id);
                    listing.remove("answeredRequests");
                    yield listing;
                }
                case "forget" -> {
                    if (!(a.get("name") instanceof String name)) {
                        throw new HostError("name is required");
                    }
                    yield secrets.forget(session.workspaceId, session.id, name);
                }
                default -> throw new HostError("host: unknown method `secret." + method + "`");
            };
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    // ---- file attribution (record_agent_file_mutation, monorepo#939) --------------------------------

    static final long ATTACHMENT_COPY_MAX_BYTES = 200L * 1024 * 1024;

    /**
     * {@code file_get_attachment} / {@code file_ops::get_attachment}: copy a
     * registered attachment of this workspace from its store into the agent's
     * checkout under {@code destDir} (default {@code .intent/attachments},
     * git-ignored), skipped when an identical copy is there; {@code {path,
     * fileName, size, uploadedAt, mimeType?}} with the path relative to the
     * checkout.
     */
    private Map<String, Object> getAttachment(String attachmentId, String destDir) {
        var record = runtime.store.tx(db -> runtime.store.findAttachment(db, attachmentId)).orElse(null);
        if (record == null || !record.workspaceId().equals(session.workspaceId)) {
            throw RpcException.notFound("unknown attachment id: " + attachmentId);
        }
        Path root = workspaceRoot();
        if (root == null) {
            throw RpcException.internal("workspace has no resolved filesystem root");
        }
        Path src = FileService.resolveWithin(root.toString(), record.storedPath());
        long srcLen;
        try {
            if (!Files.isRegularFile(src)) {
                throw new IOException("gone");
            }
            srcLen = Files.size(src);
        } catch (IOException e) {
            throw RpcException.internal("attachment file was deleted from the workspace store: \""
                    + record.fileName()
                    + "\" (uploaded "
                    + record.uploadedAt()
                    + ") no longer exists on disk. Continue without this file — do not retry the download.");
        }
        if (srcLen > ATTACHMENT_COPY_MAX_BYTES) {
            throw RpcException.invalidParams("attachment-exceeds-cap: " + srcLen + " bytes; limit " + ATTACHMENT_COPY_MAX_BYTES);
        }
        String dir = destDir == null ? ".intent/attachments" : destDir;
        Path dirFull = FileService.resolveWithin(root.toString(), dir);
        String rel = dir.replaceAll("/+$", "") + "/" + record.fileName();
        Path dest = FileService.resolveWithin(root.toString(), rel);
        try {
            Files.createDirectories(dirFull);
            Path marker = dirFull.resolve(".gitignore");
            if (!Files.exists(marker)) {
                Files.writeString(marker, "*\n");
            }
            boolean identical = Files.isRegularFile(dest) && Files.size(dest) == srcLen && Arrays.equals(Files.readAllBytes(src), Files.readAllBytes(dest));
            if (!identical) {
                try {
                    Files.copy(src, dest, StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException e) {
                    Files.deleteIfExists(dest);
                    throw RpcException.internal("failed to copy attachment \"" + record.fileName() + "\": " + e.getMessage());
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("path", rel);
            out.put("fileName", record.fileName());
            out.put("size", Files.size(dest));
            out.put("uploadedAt", record.uploadedAt());
            if (record.mimeType() != null) {
                out.put("mimeType", record.mimeType());
            }
            return out;
        } catch (IOException e) {
            throw RpcException.internal(e.getMessage());
        }
    }

    private Path workspaceRoot() {
        var w = runtime.store.tx(db -> runtime.store.findWorkspace(db, session.workspaceId)).orElse(null);
        return w == null ? null : GitService.worktreePath(w);
    }

    /**
     * An agent's workspace-api file mutation lands on tracked_changes like an
     * ACP write.
     */
    private void trackMutation(String path, String action) {
        var tracking = runtime.fileTracking;
        Path root = workspaceRoot();
        if (tracking == null || root == null || path == null) {
            return;
        }
        Path p = Path.of(path);
        Path abs = (p.isAbsolute() ? p : root.resolve(p)).normalize();
        if (!abs.startsWith(root) || abs.equals(root)) {
            return;
        }
        try {
            tracking.record(session.workspaceId, session.id, null,
                    root.relativize(abs).toString(), action);
        } catch (RuntimeException e) {
            // best-effort attribution
        }
    }

    // ---- agent.create (bindings/agent.rs create / create_top_level) ------------------------------

    static final List<String> CREATE_OPTIONS = List.of(
            "name",
            "message",
            "model",
            "specialist",
            "provider",
            "reasoningEffort",
            "taskNoteId",
            "isBackground",
            "behaviorPrompt",
            "idempotencyKey",
            "messageMetadata",
            "topLevel",
            "placement");
    static final long DEFAULT_MAX_TOP_LEVEL_AGENTS = 20;

    private static String createStr(Map<String, Object> a, String key) {
        return a.get(key) instanceof String v ? v : null;
    }

    private Map<String, Object> createParams(Map<String, Object> a, String name, Map<String, Object> metadata,
            boolean background) {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", session.workspaceId);
        p.put("name", name);
        if (createStr(a, "model") != null) {
            p.put("model", createStr(a, "model"));
        }
        if (createStr(a, "specialist") != null) {
            p.put("specialistId", createStr(a, "specialist"));
        }
        if (createStr(a, "provider") != null) {
            p.put("provider", createStr(a, "provider"));
        }
        if (createStr(a, "reasoningEffort") != null) {
            p.put("reasoningEffort", createStr(a, "reasoningEffort"));
        }
        p.put("isBackground", background);
        p.put("metadata", metadata);
        if (a.get("placement") != null) {
            p.put("placement", a.get("placement"));
        }
        return p;
    }

    /**
     * The kickoff's sender stamp: the explicit metadata, attributed to this
     * agent.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> kickoffMetadata(Map<String, Object> a) {
        var md = a.get("messageMetadata") instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
        md.putIfAbsent("type", "agent_message");
        md.put("fromAgentId", session.id);
        md.put("fromAgentName", session.name);
        return md;
    }

    private void placementCheck(Map<String, Object> a) {
        if (a.containsKey("placement")) {
            if (a.get("placement") == null) {
                throw new HostError("placement must be an object such as { target: \"remote\", os: \"macos\" }; omit it for a local agent");
            }
            if (!(a.get("placement") instanceof Map<?, ?>)) {
                throw new HostError("placement must be an object such as { target: \"remote\", os: \"macos\" }; omit it for a local agent");
            }
        }
    }

    /**
     * {@code create}: a sub-agent of the caller, watched, started with {@code
     * message}.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> createChild(Map<String, Object> a) {
        String name = createStr(a, "name");
        if (name == null) {
            throw new HostError("name is required");
        }
        String message = createStr(a, "message");
        if (message == null) {
            throw new HostError("message is required");
        }
        placementCheck(a);
        var svc = runtime.service;
        var me = svc.load(session.id);
        long depth = me != null && me.delegationDepth != null
                ? me.delegationDepth
                : 0;
        long maxDepth = svc.maxDelegationDepth();
        if (depth >= maxDepth) {
            throw new HostError("Cannot create sub-agent: maximum delegation depth (" + maxDepth + ") reached. You are at depth " + depth + ". Please complete this task directly instead of delegating further.");
        }
        String taskNoteId = createStr(a, "taskNoteId");
        boolean background = !(a.get("isBackground") instanceof Boolean b) || b;
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("initialMessage", message);
        metadata.put("isBackground", background);
        metadata.put("createdByAgentId", session.id);
        metadata.put("delegationDepth", depth + 1);
        if (createStr(a, "behaviorPrompt") != null) {
            metadata.put("behaviorPrompt", createStr(a, "behaviorPrompt"));
        }
        if (taskNoteId != null) {
            metadata.put("taskNoteId", taskNoteId);
        }
        var created = svc.create(createParams(a, name, metadata, background), session.id, taskNoteId, null);
        var agent = (Map<String, Object>) created.get("agent");
        String childId = (String) agent.get("id");
        if (taskNoteId != null) {
            var ap = new LinkedHashMap<String, Object>();
            ap.put("workspaceId", session.workspaceId);
            ap.put("noteId", taskNoteId);
            ap.put("agentId", childId);
            ap.put("force", true);
            try {
                runtime.router.call("task.assignAgent", ap, null);
            } catch (RuntimeException e) {
                // intentd ignores the assignment result
            }
        }
        String subscriptionId = null;
        if (runtime.watches != null) {
            try {
                subscriptionId = runtime.watches.register(session.workspaceId, session.workspaceId,
                        session.id, session.name, childId, true);
                runtime.watches.publishSubscriptionsChanged(session.workspaceId, session.id);
            } catch (RuntimeException e) {
                // intentd logs and continues without the watch
            }
        }
        try {
            svc.deliverWake(session.workspaceId, childId, message, kickoffMetadata(a), null);
        } catch (RuntimeException e) {
            // intentd logs a failed kickoff and still returns the agent
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("id", childId);
        out.put("agentId", childId);
        out.put("name", agent.get("name"));
        out.put("subscriptionId", subscriptionId);
        return out;
    }

    /** {@code create_top_level}: an independent peer, sponsored by the caller. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> createTopLevel(Map<String, Object> a) {
        String name = createStr(a, "name");
        if (name == null) {
            throw new HostError("name is required");
        }
        String message = createStr(a, "message");
        if (message == null) {
            throw new HostError("message is required");
        }
        if (createStr(a, "taskNoteId") != null) {
            throw new HostError("topLevel: true cannot be combined with taskNoteId — a top-level agent is independent; use ws.agent.delegate (or create without topLevel) to assign a task");
        }
        var svc = runtime.service;
        var me = svc.load(session.id);
        if (me == null) {
            throw new HostError("create with topLevel: true could not verify the caller's session (required for the foreground-caller check): not found: agent session " + session.id);
        }
        if (me.isBackground) {
            throw new HostError("create with topLevel: true is only available to foreground top-level agents — background agents cannot create independent top-level agents; use ws.agent.create or ws.agent.delegate to start sub-agents instead");
        }
        long cap = DEFAULT_MAX_TOP_LEVEL_AGENTS;
        Object raw = runtime.setting.apply("agents.maxTopLevelAgents");
        if (raw instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() >= 0) {
            cap = (long) n.doubleValue();
        }
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT COUNT(*) AS n FROM agent_session WHERE workspace_id = ? AND status <> 'deleted' AND retired_at IS NULL AND parent_agent_id IS NULL AND COALESCE(delegation_depth, 0) = 0",
                session.workspaceId));
        long live = rows.isEmpty() ? 0 : (Long) rows.getFirst().get("n");
        if (live >= cap) {
            throw new HostError("Cannot create top-level agent: the workspace already has " + live + " live top-level agents, at the `agents.maxTopLevelAgents` cap (" + cap + "). Retire or delete an agent, or raise the cap in settings.");
        }
        placementCheck(a);
        String kickoff = "[You were spawned as an independent top-level agent by " + me.name + " (" + session.id + ") (your sponsor). You are a co-equal peer, not a sub-agent: you have no parent and no obligation to report progress or status to your sponsor — `ws.agent.reportToParent` does not apply to you. Use `ws.agent.list` to discover the other agents in this workspace and `ws.agent.send` to reach them.]\n\n" + message;
        boolean background = a.get("isBackground") instanceof Boolean b && b;
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("initialMessage", kickoff);
        metadata.put("isBackground", background);
        metadata.put("sponsorAgentId", session.id);
        if (createStr(a, "behaviorPrompt") != null) {
            metadata.put("behaviorPrompt", createStr(a, "behaviorPrompt"));
        }
        var created = svc.create(createParams(a, name, metadata, background), null, null, null);
        var agent = (Map<String, Object>) created.get("agent");
        String id = (String) agent.get("id");
        try {
            svc.deliverWake(session.workspaceId, id, kickoff, kickoffMetadata(a), null);
        } catch (RuntimeException e) {
            // intentd logs a failed kickoff and still returns the agent
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("id", id);
        out.put("agentId", id);
        out.put("name", agent.get("name"));
        out.put("sponsorAgentId", session.id);
        return out;
    }

    // ---- rpc (bindings/rpc.rs) --------------------------------------------------------------------

    static final String RPC_ASSISTANT_ONLY = "ws.rpc is only available to the top-level Assistant agent";

    @SuppressWarnings("unchecked")
    private Object rpc(String method, Object raw) {
        Map<String, Object> a = raw instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
        if (!WorkspaceService.CHIEF_ID.equals(session.workspaceId) || session.parentAgentId != null) {
            throw new HostError("host: " + RPC_ASSISTANT_ONLY);
        }
        var surface = runtime.service.rpc;
        Duration remaining = WorkspaceMcpServer.remainingBudget();
        Duration budget = remaining != null ? remaining : WorkspaceMcpServer.evalBudget();
        try {
            return switch (method) {
                case "info", "methods", "backends" -> {
                    var args = new LinkedHashMap<String, Object>(a);
                    args.put("budgetMs", budget.toMillis());
                    yield surface.describe(session.workspaceId, method, args);
                }
                case "call" -> {
                    if (!(a.get("method") instanceof String m) || m.strip().isEmpty()) {
                        throw new HostError("method is required");
                    }
                    var spec = new CallSpec(m, a.get("params"),
                            a.get("backend") instanceof String b ? b : null);
                    yield surface.call(session.workspaceId, session.id, List.of(spec), false,
                            a.get("title") instanceof String t ? t : null, budget);
                }
                case "batch" -> {
                    if (!(a.get("calls") instanceof List<?> calls)) {
                        throw new HostError("calls must be an array of { method, params?, backend? }");
                    }
                    var specs = new ArrayList<CallSpec>();
                    for (int i = 0; i < calls.size(); i++) {
                        if (!(calls.get(i) instanceof Map<?, ?> c)) {
                            throw new HostError("calls[" + i + "]: invalid type: " + jsonTypeName(calls.get(i)) + ", expected struct AgentRpcCallSpec");
                        }
                        if (!(c.get("method") instanceof String m)) {
                            throw new HostError(c.containsKey("method") ? "calls[" + i + "]: invalid type: " + jsonTypeName(c.get("method")) + ", expected a string" : "calls[" + i + "]: missing field `method`");
                        }
                        Object backend = c.get("backend");
                        if (backend != null && !(backend instanceof String)) {
                            throw new HostError("calls[" + i + "]: invalid type: " + jsonTypeName(backend) + ", expected a string");
                        }
                        specs.add(new CallSpec(m, c.get("params"), backend));
                    }
                    yield surface.call(session.workspaceId, session.id, specs, true,
                            a.get("title") instanceof String t ? t : null, budget);
                }
                default -> throw new HostError("host: unknown method `rpc." + method + "`");
            };
        } catch (RpcException e) {
            throw new HostError(AppBindings.domainText(e));
        }
    }

    // ---- app (bindings/app) ---------------------------------------------------------------------

    private Object app(String method, Object raw) {
        return new AppBindings(runtime, this, session.workspaceId, session.id, (m, p) -> CallerAgent.runAs(session.id, () -> runtime.router.call(m, p, null)))
                .dispatch(method, raw);
    }

    // ---- crossWorkspace (bindings/cross_workspace.rs) --------------------------------------------

    static final int NOTE_READ_BUDGET_BYTES = 480_000;
    static final long CONV_DEFAULT_READ_LIMIT = 20;
    static final long CONV_MAX_READ_LIMIT = 100;
    static final int READ_PAGE_WALK_CAP = 100;

    private Map<String, Object> wsRow(String id) {
        return new CrossWorkspace(runtime.store).wsRow(id);
    }

    static boolean areRelatives(Map<String, Object> a, Map<String, Object> b) {
        return CrossWorkspace.areRelatives(a, b);
    }

    private Map<String, Object> visibleWorkspace(String id) {
        return new CrossWorkspace(runtime.store).visibleWorkspace(id);
    }

    private boolean visibleSiblings(Map<String, Object> a, Map<String, Object> b) {
        return new CrossWorkspace(runtime.store).visibleSiblings(a, b);
    }

    private boolean crossWorkspaceSearchEnabled() {
        if (!Boolean.TRUE.equals(runtime.setting.apply("agentFeatures.crossWorkspaceSearch"))) {
            return false;
        }
        var guests = runtime.store.tx(db -> runtime.store.rows(db, "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND role <> 'owner' LIMIT 1", session.workspaceId));
        return guests.isEmpty();
    }

    /** {@code lineage_relative_op}. */
    private Map<String, Object> lineageTarget(String target, boolean allowSelf) {
        var current = wsRow(session.workspaceId);
        if (current == null) {
            throw new HostError("not found: workspace " + session.workspaceId);
        }
        String refusal = allowSelf ? "not found: workspace " + target + " is not a parent, child or sibling of this workspace; ws.crossWorkspace lineage reads cover only direct relatives and siblings" : "not found: workspace " + target + " is not a parent or child of this workspace; ws.crossWorkspace lineage messaging covers only direct relatives";
        var t = visibleWorkspace(target);
        if (t == null) {
            throw new HostError(refusal);
        }
        if (allowSelf && (current.get("id").equals(t.get("id")) || crossWorkspaceSearchEnabled())) {
            return t;
        }
        if (!(areRelatives(current, t) || (allowSelf && visibleSiblings(current, t)))) {
            throw new HostError(refusal);
        }
        return t;
    }

    private static String targetWorkspace(Map<?, ?> a) {
        return reqStr(a, "targetWorkspaceId", "targetWorkspaceId is required");
    }

    private Object crossWorkspace(String method, Map<?, ?> a) {
        return switch (method) {
            case "listSiblings" -> cwListSiblings(a);
            case "readNote" -> cwReadNote(a);
            case "listNotes" -> cwListNotes(a);
            case "listAgents" -> {
                Object out = cwListAgents(a);
                stripAgentHiddenFields(out);
                yield out;
            }
            case "readConversation" -> {
                Object out = cwReadConversation(a);
                stripAgentHiddenFields(out);
                yield out;
            }
            case "send" -> cwSend(a);
            case "search" -> {
                try {
                    var result = new CrossWorkspace(runtime.store, crossWorkspaceSearchEnabled()).searchSiblings(session.workspaceId, CrossWorkspace.parseSearch(a));
                    insertWorkspaceLinks(result);
                    yield result;
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            default -> throw new HostError("host: unknown method `crossWorkspace." + method + "`");
        };
    }

    private Object cwListSiblings(Map<?, ?> a) {
        Object raw = a.get("includeRetired");
        if (a.containsKey("includeRetired") && !(raw instanceof Boolean)) {
            throw new HostError("invalid params: `includeRetired` must be a boolean");
        }
        List<Map<String, Object>> rows;
        try {
            rows = new CrossWorkspace(runtime.store).listSiblings(session.workspaceId, Boolean.TRUE.equals(raw));
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
        var out = new ArrayList<Object>();
        for (var row : rows) {
            String[] links = workspaceLinks((String) row.get("id"), (String) row.get("title"));
            row.put("link", links[0]);
            row.put("markdownLink", links[1]);
            out.add(row);
        }
        return out;
    }

    private Object cwListNotes(Map<?, ?> a) {
        String target = reqStr(a, "targetWorkspaceId", "workspaceId is required");
        List<Map<String, Object>> rows;
        try {
            rows = new CrossWorkspace(runtime.store, crossWorkspaceSearchEnabled()).listNotes(session.workspaceId, target);
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
        var out = new ArrayList<Object>();
        for (var row : rows) {
            if (row.get("id") instanceof String nid && !SkillService.rustTrim(nid).isEmpty()) {
                String[] links = noteLinks(target, nid, row.get("title") instanceof String t ? t : "");
                row.put("link", links[0]);
                row.put("markdownLink", links[1]);
            }
            out.add(row);
        }
        return out;
    }

    private Object cwReadNote(Map<?, ?> a) {
        String both = "Both workspaceId and noteId are required";
        String target = reqStr(a, "targetWorkspaceId", both);
        String noteId = reqStr(a, "noteId", both);
        Long startLine = optPositiveLine(a, "startLine");
        Long maxLines = optPositiveLine(a, "maxLines");
        Long startOffset = optPositiveLine(a, "startOffset");
        try {
            return new CrossWorkspace(runtime.store, crossWorkspaceSearchEnabled()).readNote(session.workspaceId, target, noteId, startLine, maxLines, startOffset);
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> agentsOf(String ws) {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", ws);
        var listed = (Map<String, Object>) rpc("agent.list", p);
        var out = new ArrayList<Map<String, Object>>();
        if (listed.get("agents") instanceof List<?> l) {
            for (Object o : l) {
                out.add((Map<String, Object>) o);
            }
        }
        return out;
    }

    private static String lastActivity(Map<String, Object> agent) {
        return agent.get("lastActivity") instanceof String s ? s : (String) agent.get("updatedAt");
    }

    @SuppressWarnings("unchecked")
    private Object cwListAgents(Map<?, ?> a) {
        String targetId = targetWorkspace(a);
        boolean includeCompleted = Boolean.TRUE.equals(a.get("includeCompleted"));
        var target = lineageTarget(targetId, true);
        String tid = (String) target.get("id");
        var agents = new ArrayList<Map<String, Object>>();
        for (var ag : agentsOf(tid)) {
            Object st = ag.get("status");
            if ("deleted".equals(st)
                    || (!includeCompleted && ("completed".equals(st) || "error".equals(st)))) {
                continue;
            }
            agents.add(ag);
        }
        agents.sort((x, y) -> String.valueOf(lastActivity(y)).compareTo(String.valueOf(lastActivity(x))));
        var rows = new ArrayList<Object>();
        for (var ag : agents) {
            String name = ag.get("name") instanceof String n ? n : "";
            String link = "intent://local/" + tid + "/agent/" + ag.get("id");
            var row = new LinkedHashMap<String, Object>();
            row.put("id", ag.get("id"));
            row.put("name", name);
            row.put("status", ag.get("status"));
            row.put("lastActivity", lastActivity(ag));
            row.put("link", link);
            row.put("markdownLink", markdownLink(SkillService.rustTrim(name).isEmpty() ? "Agent" : name, link));
            if (ag.get("parentAgentId") != null) {
                row.put("parentAgentId", ag.get("parentAgentId"));
            }
            if (ag.get("metadata") instanceof Map<?, ?> md && md.get("taskNoteId") != null) {
                row.put("taskNoteId", md.get("taskNoteId"));
            }
            rows.add(row);
        }
        String title = SkillService.rustTrim(target.get("title") instanceof String t ? t : "");
        var out = new LinkedHashMap<String, Object>();
        out.put("workspaceId", tid);
        out.put("workspaceTitle", title.isEmpty() ? "Untitled" : title);
        out.put("agents", rows);
        return out;
    }

    private static Map<String, Object> withoutToolCalls(Map<String, Object> message) {
        if (message.get("contentBlocks") instanceof List<?> blocks) {
            var kept = new ArrayList<Object>();
            for (Object b : blocks) {
                Object type = b instanceof Map<?, ?> m ? m.get("type") : null;
                if (!"tool_use".equals(type) && !"tool_result".equals(type)) {
                    kept.add(b);
                }
            }
            var copy = new LinkedHashMap<>(message);
            copy.put("contentBlocks", kept);
            return copy;
        }
        return message;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> conversationPage(String agentId, String ws, long limit,
            String token) {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", ws);
        p.put("agentId", agentId);
        p.put("limit", limit);
        if (token != null) {
            p.put("nextToken", token);
        }
        p.put("projection", "slim");
        p.put("includeInProgress", false);
        return (Map<String, Object>) rpc("agent.getConversation", p);
    }

    @SuppressWarnings("unchecked")
    private Object cwReadConversation(Map<?, ?> a) {
        String targetId = targetWorkspace(a);
        String agentId = reqStr(a, "agentId", "agentId is required");
        var target = lineageTarget(targetId, true);
        String tid = (String) target.get("id");
        var getP = new LinkedHashMap<String, Object>();
        getP.put("agentId", agentId);
        getP.put("workspaceId", tid);
        var got = (Map<String, Object>) rpc("agent.get", getP);
        var agent = got.get("agent") instanceof Map<?, ?> m ? (Map<String, Object>) m : got;
        if (!tid.equals(agent.get("workspaceId"))) {
            throw new HostError("agent " + agentId + " not found in workspace " + tid);
        }
        return readConversationWindow(
                tid,
                target.get("title"),
                agent,
                agentId,
                a,
                a.get("lastN") instanceof Long n ? n : null,
                a.get("startTurn") instanceof Long n ? n : null,
                a.get("endTurn") instanceof Long n ? n : null);
    }

    /**
     * {@code read_conversation_for_agent}: a turn window (lastN or
     * startTurn..endTurn) of the slim conversation, tool blocks dropped unless
     * asked for.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> readConversationWindow(
            String tid,
            Object title,
            Map<String, Object> agent,
            String agentId,
            Map<?, ?> a,
            Long lastN,
            Long startTurn,
            Long endTurn) {
        boolean includeToolCalls = Boolean.TRUE.equals(a.get("includeToolCalls"));
        if (lastN != null && lastN < 1) {
            throw new HostError("limit must be a positive integer");
        }
        boolean turnRange = startTurn != null || endTurn != null;
        long firstLimit = turnRange
                ? 1
                : lastN == null ? CONV_DEFAULT_READ_LIMIT : Math.min(lastN, CONV_MAX_READ_LIMIT);
        var first = conversationPage(agentId, tid, firstLimit, null);
        var rows = new ArrayList<Object>(first.get("messages") instanceof List<?> l ? l : List.of());
        long total = first.get("totalMessages") instanceof Long t ? t : rows.size();
        String next = first.get("nextToken") instanceof String s ? s : null;
        long winStart;
        long winEnd;
        if (turnRange) {
            long start = Math.max(1, startTurn == null ? 1 : startTurn) - 1;
            long end = Math.min(endTurn == null ? total : Math.min(endTurn, total),
                    start + CONV_MAX_READ_LIMIT);
            if (end < start + 1) {
                throw new HostError("endTurn must be greater than or equal to startTurn");
            }
            winStart = start;
            winEnd = end;
        } else {
            winStart = Math.max(0, total - firstLimit);
            winEnd = total;
        }
        long covered = rows.size();
        int keep = (int) Math.min(Math.max(0, winEnd - Math.max(0, total - covered)),
                rows.size());
        rows = new ArrayList<>(rows.subList(0, keep));
        int guard = 0;
        while (Math.max(0, total - covered) > winStart && next != null) {
            if (++guard > READ_PAGE_WALK_CAP) {
                break;
            }
            long missing = Math.max(0, total - covered) - winStart;
            var page = conversationPage(agentId, tid, Math.min(missing, 200), next);
            var older = page.get("messages") instanceof List<?> l ? l : List.of();
            if (older.isEmpty()) {
                break;
            }
            covered += older.size();
            var merged = new ArrayList<Object>(older);
            merged.addAll(rows);
            keep = (int) Math.min(Math.max(0, winEnd - Math.max(0, total - covered)),
                    merged.size());
            rows = new ArrayList<>(merged.subList(0, keep));
            next = page.get("nextToken") instanceof String s ? s : null;
        }
        long suffixStart = Math.max(0, total - covered);
        int localStart = (int) Math.min(Math.max(0, winStart - suffixStart), rows.size());
        var selected = rows.subList(localStart, rows.size());
        var messages = new ArrayList<Object>();
        for (Object o : selected) {
            var m = (Map<String, Object>) o;
            var kept = includeToolCalls ? m : withoutToolCalls(m);
            if (!(kept.get("contentBlocks") instanceof List<?> b) || !b.isEmpty()) {
                messages.add(kept);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("workspaceId", tid);
        out.put("workspaceTitle", title);
        out.put("agentId", agentId);
        out.put("agentName", agent.get("name"));
        out.put("status", agent.get("status"));
        out.put("sessionStatus", agent.get("status"));
        out.put("totalMessages", total);
        out.put("returnedMessages", (long) messages.size());
        out.put("startTurn", Math.max(winStart, suffixStart) + 1);
        out.put("endTurn", winEnd);
        out.put("includeToolCalls", includeToolCalls);
        out.put("taskNoteId", agent.get("metadata") instanceof Map<?, ?> md ? md.get("taskNoteId") : null);
        out.put("createdAt", agent.get("createdAt"));
        out.put("updatedAt", agent.get("updatedAt"));
        out.put("lastActivity", agent.get("lastActivity"));
        out.put("messages", messages);
        return out;
    }

    private Object cwSend(Map<?, ?> a) {
        String targetId = targetWorkspace(a);
        String agentId = reqStr(a, "agentId", "agentId is required");
        if (!(a.get("message") instanceof String message) || SkillService.rustTrim(message).isEmpty()) {
            throw new HostError("message must be a non-empty string");
        }
        Object pr = a.get("priority");
        String priority;
        if (pr == null || "queue".equals(pr)) {
            priority = null;
        } else if ("interrupt".equals(pr)) {
            priority = "interrupt";
        } else {
            throw new HostError("priority must be \"queue\" or \"interrupt\"");
        }
        String messageId = "user-msg-" + UUID.randomUUID();
        var target = lineageTarget(targetId, true);
        String tid = (String) target.get("id");
        var current = wsRow(session.workspaceId);
        boolean isChild = !tid.equals(session.workspaceId) && session.workspaceId.equals(target.get("parent_workspace_id"));
        boolean isParent = !tid.equals(session.workspaceId) && current != null && tid.equals(current.get("parent_workspace_id"));
        if (!isChild && !isParent) {
            throw new HostError("workspace " + tid + " is not a parent or child of this workspace; ws.crossWorkspace lineage messaging covers only direct relatives (siblings are read-only; use ws.agent.send within this workspace)");
        }
        var refusal = pendingSendRefusal(agentId);
        if (refusal != null) {
            return refusal;
        }
        var caller = runtime.store.tx(db -> runtime.store.rows(db, "SELECT name, workspace_id, status FROM agent_session WHERE id = ?", session.id));
        if (caller.isEmpty() || !session.workspaceId.equals(caller.getFirst()
                .get("workspace_id"))
                || "deleted".equals(caller.getFirst().get("status"))) {
            throw new HostError("invalid params: caller agent " + session.id + " is not an active agent of this workspace");
        }
        var targetAgent = runtime.store.tx(db -> runtime.store.rows(db, "SELECT name, workspace_id, status FROM agent_session WHERE id = ?", agentId));
        if (targetAgent.isEmpty() || !tid.equals(targetAgent.getFirst().get("workspace_id"))) {
            throw new HostError("not found: agent " + agentId + " not found in workspace " + tid);
        }
        if ("deleted".equals(targetAgent.getFirst().get("status"))) {
            throw new HostError("invalid params: agent " + agentId + " is deleted");
        }
        String currentTitle = current == null ? "" : SkillService.rustTrim(String.valueOf(current.get("title")));
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", "lineage_message");
        metadata.put("fromAgentId", session.id);
        metadata.put("fromAgentName", caller.getFirst().get("name")
                + ", workspace "
                + session.workspaceId
                + " \""
                + (currentTitle.isEmpty() ? "Untitled" : currentTitle)
                + "\"");
        metadata.put("fromWorkspaceId", session.workspaceId);
        // Per-message provenance: only composed sends keep it.
        metadata.put("senderVerified", true);
        Map<String, Object> outcome;
        try {
            outcome = CallerAgent.runAs(session.id, () -> DaemonOnlyMetadata.composed(() -> runtime.service.sendFromAgent(tid, agentId, message, messageId, priority, metadata,
                    session.id)));
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", agentId);
        out.put("agentName", targetAgent.getFirst().get("name"));
        out.put("workspaceId", tid);
        out.put("workspaceTitle", target.get("title"));
        out.putAll(outcome);
        out.putIfAbsent("messageId", messageId);
        return out;
    }

    // ---- script (bindings/script.rs) -------------------------------------------------------------

    static final long RUN_TIMEOUT_MARGIN_SECS = 5;

    /** {@code type_name}. */
    static String jsonTypeName(Object v) {
        return switch (v) {
            case null -> "null";
            case Boolean b -> "boolean";
            case Number n -> "number";
            case String str -> "string";
            case List<?> l -> "array";
            default -> "object";
        };
    }

    /**
     * {@code plain_text}: escapes and carriage-return redraws removed from
     * every string.
     */
    static Object plainText(Object v) {
        if (v instanceof String str) {
            return HookService.cleanTerminalText(str);
        }
        if (v instanceof List<?> l) {
            var out = new ArrayList<Object>();
            for (Object o : l) {
                out.add(plainText(o));
            }
            return out;
        }
        if (v instanceof Map<?, ?> m) {
            var out = new LinkedHashMap<Object, Object>();
            for (var e : m.entrySet()) {
                out.put(e.getKey(), plainText(e.getValue()));
            }
            return out;
        }
        return v;
    }

    private Object monitorCall(Supplier<Object> call) {
        if (runtime.scriptMonitors == null) {
            throw new HostError("internal error: script monitors are not available");
        }
        try {
            return CallerAgent.runAs(session.id, call::get);
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    private Map<String, Object> scriptParams(Map<?, ?> a) {
        var params = new LinkedHashMap<String, Object>();
        params.put("workspaceId", session.workspaceId);
        params.put("scriptId", reqStr(a, "scriptId", "scriptId is required"));
        // A remote agent's machine run (remoteScripts: 1).
        if (a.get("remoteAgentId") != null) {
            params.put("remoteAgentId", a.get("remoteAgentId"));
        }
        return params;
    }

    private Object script(String method, Map<?, ?> a) {
        String ws = session.workspaceId;
        switch (method) {
            case "listPage" -> {
                var params = new LinkedHashMap<String, Object>();
                for (var e : a.entrySet()) {
                    params.put(String.valueOf(e.getKey()), e.getValue());
                }
                params.put("view", "summary");
                params.put("workspaceId", ws);
                return rpc("script.list", params);
            }
            case "get" -> {
                var params = new LinkedHashMap<String, Object>();
                params.put("workspaceId", ws);
                params.put("scriptId", reqStr(a, "scriptId", null));
                return rpc("script.get", params);
            }
            case "monitor" -> {
                String id = reqStr(a, "scriptId", null);
                return monitorCall(() -> runtime.scriptMonitors.monitor(ws, session.id, id, a));
            }
            case "monitors" -> {
                return monitorCall(() -> runtime.scriptMonitors.list(ws, session.id));
            }
            case "unmonitor" -> {
                String id = reqStr(a, "monitorId", null);
                return monitorCall(() -> runtime.scriptMonitors.cancel(ws, id, session.id, false));
            }
            case "monitorDetails" -> {
                String id = reqStr(a, "monitorId", null);
                return monitorCall(() -> runtime.scriptMonitors.get(ws, id, session.id));
            }
            case "monitorsPage" -> {
                var options = new LinkedHashMap<String, Object>();
                a.forEach((k, v) -> options.put(String.valueOf(k), v));
                options.put("view", "summary");
                return monitorCall(() -> runtime.scriptMonitors.listView(ws, session.id, options));
            }
            case "list" -> {
                if (a.containsKey("view") && "summary".equals(a.get("view"))) {
                    throw new HostError("use script.listPage for summary pages");
                }
                var all = new ArrayList<Object>();
                String cursor = null;
                do {
                    var params = new LinkedHashMap<String, Object>();
                    params.put("workspaceId", ws);
                    params.put("view", "full");
                    params.put("limit", 200L);
                    if (a.containsKey("archive")) {
                        params.put("archive", a.get("archive"));
                    }
                    if (cursor != null) {
                        params.put("cursor", cursor);
                    }
                    var page = (Map<?, ?>) rpc("script.list", params);
                    if (page.get("scripts") instanceof List<?> l) {
                        all.addAll(l);
                    }
                    cursor = page.get("nextCursor") instanceof String c ? c : null;
                } while (cursor != null);
                return all;
            }
            case "archive", "restore" -> {
                Object ids = a.get("scriptIds");
                if (!(ids instanceof List<?> l) || !l.stream().allMatch(String.class::isInstance)) {
                    throw new HostError("Invalid scriptIds: invalid type: "
                            + (ids == null ? "null" : jsonTypeName(ids))
                            + ", expected a sequence");
                }
                var params = new LinkedHashMap<String, Object>();
                params.put("workspaceId", ws);
                params.put("scriptIds", ids);
                return rpc("script." + method, params);
            }
            case "create" -> {
                if (a.containsKey("remoteAuthor")) {
                    throw new HostError("remote-script-author-readonly: remoteAuthor is set by the backend");
                }
                if (a.containsKey("secretEnv")) {
                    throw new HostError("secretEnv is not supported by ws.script.create; pass secretEnv per run to ws.host.exec or command-mode ws.script.start / ws.script.run");
                }
                String req = "name, command, and mode are required.";
                String name = reqStr(a, "name", req);
                String command = reqStr(a, "command", req);
                String mode = reqStr(a, "mode", req);
                if (!mode.equals("service") && !mode.equals("command")) {
                    throw new HostError("mode must be \"service\" or \"command\".");
                }
                var params = new LinkedHashMap<String, Object>();
                params.put("workspaceId", ws);
                params.put("name", name);
                params.put("command", command);
                params.put("mode", mode);
                Object env = a.get("env");
                if (env instanceof Map<?, ?> m) {
                    var copy = new LinkedHashMap<String, Object>();
                    for (var e : m.entrySet()) {
                        if (!(e.getValue() instanceof String)) {
                            throw new HostError("env."
                                    + e.getKey()
                                    + " must be a string (got "
                                    + jsonTypeName(e.getValue())
                                    + ")");
                        }
                        copy.put(String.valueOf(e.getKey()), e.getValue());
                    }
                    params.put("env", copy);
                } else if (env != null) {
                    throw new HostError("env must be an object of string values (got " + jsonTypeName(env) + ")");
                }
                if (a.containsKey("purpose")) {
                    Object v = a.get("purpose");
                    if (!(v instanceof String pv) || !(pv.equals("saved") || pv.equals("oneOff"))) {
                        String got = v instanceof String pv ? "unknown variant `" + pv + "`, expected `saved` or `oneOff`" : "invalid type: " + jsonTypeName(v) + ", expected a string";
                        throw new HostError("Invalid purpose: " + got);
                    }
                    params.put("purpose", v);
                }
                for (String k : List.of("cwd", "category", "scriptId")) {
                    if (optStr(a, k) != null) {
                        params.put(k, optStr(a, k));
                    }
                }
                if (a.get("autoStart") instanceof Boolean b) {
                    params.put("autoStart", b);
                }
                return rpc("script.create", params);
            }
            case "remove", "stop" -> {
                return rpc("script." + method, scriptParams(a));
            }
            case "start", "restart" -> {
                Object secretEnv = a.get("secretEnv");
                if (secretEnv != null && method.equals("restart")) {
                    throw new HostError("secretEnv is not supported by ws.script.restart; use ws.script.start(scriptId, { secretEnv }) on a command-mode script");
                }
                var params = scriptParams(a);
                String sid = (String) params.get("scriptId");
                Object reply;
                if (secretEnv != null) {
                    if (!secretsEffective()) {
                        throw new HostError("script: secretEnv is unavailable — " + SECRET_REQUESTS_UNAVAILABLE);
                    }
                    ScriptSecretRun secretRun;
                    try {
                        secretRun = runtime.service.secrets.resolveScriptSecretEnv(ws, session.id, secretEnv);
                    } catch (RpcException e) {
                        throw new HostError(errorText(e));
                    }
                    if (secretRun != null && runtime.scripts != null) {
                        try {
                            reply = CallerAgent.runAs(session.id, () -> runtime.scripts.startWithSecrets(ws, sid, secretRun));
                        } catch (RpcException e) {
                            throw new HostError(errorText(e));
                        }
                    } else {
                        reply = rpc("script." + method, params);
                    }
                } else {
                    reply = rpc("script." + method, params);
                }
                if (reply instanceof Map<?, ?> rm
                        && rm.get("runId") instanceof String run
                        && !run.isEmpty()
                        && runtime.scriptMonitors != null) {
                    @SuppressWarnings("unchecked")
                    var out = new LinkedHashMap<String, Object>((Map<String, Object>) rm);
                    try {
                        var monitor = CallerAgent.runAs(session.id, () -> runtime.scriptMonitors.startMonitor(ws, session.id, sid, run));
                        if (monitor != null) {
                            out.put("autoMonitor", monitor);
                        }
                    } catch (RpcException e) {
                        out.put("autoMonitorError", errorText(e));
                    }
                    return out;
                }
                return reply;
            }
            case "output" -> {
                var params = scriptParams(a);
                if (a.get("maxLines") instanceof Long n) {
                    params.put("maxLines", n);
                }
                return plainText(rpc("script.output", params));
            }
            case "status" -> {
                var params = scriptParams(a);
                return rpc("script.status", params);
            }
            case "run" -> {
                var params = scriptParams(a);
                String sid = (String) params.get("scriptId");
                Long maxLines = a.get("maxLines") instanceof Long n ? n : null;
                if (maxLines != null) {
                    params.put("maxLines", maxLines);
                }
                Duration budget = WorkspaceMcpServer.evalBudget();
                long ceiling = Math.max(1, budget.toSeconds() - RUN_TIMEOUT_MARGIN_SECS);
                Long requested = a.get("timeoutSeconds") instanceof Long n
                        ? n
                        : a.get("timeout") instanceof Long n2 ? n2 : null;
                long timeout;
                if (requested != null && requested > ceiling) {
                    throw new HostError("ws.script.run: timeoutSeconds "
                            + requested
                            + " exceeds what one workspace_api call can wait for (ceiling "
                            + ceiling
                            + "s, budget "
                            + budget.toSeconds()
                            + "s). Start the script with ws.script.start(scriptId), carry its nonempty runId into ws.script.monitor with required ttlMs, and inspect the result. Wait only on success. Handle run-finished immediately; attribute ws.script.output only when status-before/output/status-after preserve that runId, otherwise unavailable. Follow already-monitored owner instructions; never silently rearm.");
                }
                timeout = requested != null && requested > 0
                        ? requested
                        : ceiling;
                params.put("timeoutSeconds", timeout);
                Object secretEnv = a.get("secretEnv");
                if (secretEnv != null) {
                    if (!secretsEffective()) {
                        throw new HostError("script: secretEnv is unavailable — " + SECRET_REQUESTS_UNAVAILABLE);
                    }
                    ScriptSecretRun secretRun;
                    try {
                        secretRun = runtime.service.secrets.resolveScriptSecretEnv(ws, session.id, secretEnv);
                    } catch (RpcException e) {
                        throw new HostError(errorText(e));
                    }
                    if (secretRun != null && runtime.scripts != null) {
                        try {
                            return plainText(CallerAgent.runAs(session.id, () -> runtime.scripts.runWithSecrets(ws, sid, maxLines, timeout, secretRun)));
                        } catch (RpcException e) {
                            throw new HostError(errorText(e));
                        }
                    }
                }
                return plainText(rpc("script.run", params));
            }
            default -> throw new HostError("host: unknown method `script." + method + "`");
        }
    }

    // ---- search (bindings/search.rs) -------------------------------------------------------------

    static final int SEARCH_DEFAULT_LIMIT = 10;
    static final int SEARCH_MAX_LIMIT = 20;

    static String[] messageLinks(String ws, String agentId, String messageId,
            String agentName) {
        String link = "intent://local/" + ws + "/agent/" + agentId + "/message/" + messageId;
        String label = SkillService.rustTrim(agentName).isEmpty() ? "Agent" : agentName;
        return new String[] {link, markdownLink(label, link)};
    }

    private static String searchFilter(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s && !SkillService.rustTrim(s).isEmpty()) {
            return SkillService.rustTrim(s);
        }
        throw new HostError(key + " must be a non-empty string");
    }

    private Object search(String method, Map<?, ?> a) {
        if (!method.equals("workspace")) {
            throw new HostError("host: unknown method `search." + method + "`");
        }
        Object q = a.get("query");
        if (q != null && !(q instanceof String)) {
            throw new HostError("query must be a string");
        }
        String query = q == null ? "" : SkillService.rustTrim((String) q);
        if (query.isEmpty()) {
            throw new HostError("query must be a non-empty string");
        }
        boolean notes = true;
        boolean messages = true;
        Object in = a.get("in");
        if ("notes".equals(in)) {
            messages = false;
        } else if ("messages".equals(in)) {
            notes = false;
        } else if (in != null) {
            throw new HostError("in must be \"notes\" or \"messages\"");
        }
        String agentId = searchFilter(a, "agentId");
        String role = searchFilter(a, "role");
        if (role != null && !role.equals("user") && !role.equals("assistant")) {
            throw new HostError("role must be \"user\" or \"assistant\"");
        }
        if (!messages && (agentId != null || role != null)) {
            throw new HostError("agentId and role filter messages; they cannot be used with in: \"notes\"");
        }
        int limit = SEARCH_DEFAULT_LIMIT;
        Object l = a.get("limit");
        if (l != null) {
            if (!(l instanceof Long n) || n < 1 || n > SEARCH_MAX_LIMIT) {
                throw new HostError("limit must be an integer from 1 to " + SEARCH_MAX_LIMIT);
            }
            limit = n.intValue();
        }
        String ws = session.workspaceId;
        var out = new LinkedHashMap<String, Object>();
        boolean truncated = false;
        if (notes) {
            var params = new LinkedHashMap<String, Object>();
            params.put("query", query);
            params.put("workspaceId", ws);
            params.put("limit", (long) limit + 1);
            params.put("includeArchived", true);
            var reply = (Map<?, ?>) rpc("search.notes", params);
            var rows = new ArrayList<Object>();
            truncated |= searchShape(
                    reply,
                    limit,
                    rows,
                    m -> {
                        String noteId = m.get("noteId") instanceof String sId ? sId : "";
                        String title = m.get("title") instanceof String t ? t : "";
                        String[] links = noteLinks(ws, noteId, title);
                        var row = new LinkedHashMap<String, Object>();
                        row.put("noteId", noteId);
                        row.put("title", title);
                        row.put("preview", m.get("preview"));
                        row.put("updatedAt", m.get("updatedAt"));
                        row.put("isArchived", m.get("isArchived"));
                        row.put("link", links[0]);
                        row.put("markdownLink", links[1]);
                        return row;
                    });
            out.put("notes", rows);
        }
        if (messages) {
            var params = new LinkedHashMap<String, Object>();
            params.put("workspaceId", ws);
            params.put("query", query);
            if (agentId != null) {
                params.put("agentId", agentId);
            }
            if (role != null) {
                params.put("role", role);
            }
            params.put("limit", (long) limit + 1);
            var reply = (Map<?, ?>) rpc("search.messages", params);
            var rows = new ArrayList<Object>();
            truncated |= searchShape(
                    reply,
                    limit,
                    rows,
                    m -> {
                        var row = new LinkedHashMap<String, Object>();
                        row.put("agentId", m.get("agentId"));
                        row.put("agentName", m.get("agentName"));
                        row.put("messageId", m.get("messageId"));
                        row.put("role", m.get("role"));
                        row.put("timestamp", m.get("timestamp"));
                        row.put("preview", m.get("preview"));
                        if (m.get("agentId") instanceof String aid
                                && !SkillService.rustTrim(aid).isEmpty()
                                && m.get("messageId") instanceof String mid
                                && !SkillService.rustTrim(mid).isEmpty()) {
                            String name = m.get("agentName") instanceof String n ? n : "";
                            String[] links = messageLinks(ws, aid, mid, name);
                            row.put("link", links[0]);
                            row.put("markdownLink", links[1]);
                        }
                        return row;
                    });
            out.put("messages", rows);
        }
        if (truncated) {
            out.put("truncated", true);
        }
        return out;
    }

    /** {@code shape}: the first {@code limit} rows; whether more exist. */
    private static boolean searchShape(Map<?, ?> reply, int limit,
            List<Object> rows, Function<Map<?, ?>, Object> row) {
        List<?> matches = reply.get("matches") instanceof List<?> l ? l : List.of();
        boolean cut = Boolean.TRUE.equals(reply.get("truncated")) || reply.get("nextToken") instanceof String;
        for (int i = 0; i < Math.min(limit, matches.size()); i++) {
            rows.add(row.apply(matches.get(i) instanceof Map<?, ?> m ? m : Map.of()));
        }
        return cut || matches.size() > limit;
    }

    // ---- terminal (bindings/terminal.rs) ---------------------------------------------------------

    private Object terminal(String method, Map<?, ?> a) {
        var params = new LinkedHashMap<String, Object>();
        params.put("workspaceId", session.workspaceId);
        switch (method) {
            case "list" -> {
                Object listed = rpc("terminal.list", params);
                return listed instanceof Map<?, ?> m && m.containsKey("terminals")
                        ? m.get("terminals")
                        : listed;
            }
            case "readOutput" -> {
                params.put("terminalId", reqStr(a, "terminalId", "terminalId is required"));
                if (a.get("maxLines") instanceof Long n) {
                    params.put("maxLines", n);
                }
                return rpc("terminal.readOutput", params);
            }
            default -> throw new HostError("host: unknown method `terminal." + method + "`");
        }
    }

    // ---- primitive (bindings/primitive.rs) -------------------------------------------------------

    private Object primitive(String method, Map<?, ?> a) {
        var params = new LinkedHashMap<String, Object>();
        params.put("workspaceId", session.workspaceId);
        switch (method) {
            case "addReference" -> {
                params.put("noteId", reqStr(a, "noteId", null));
                params.put("semanticId", reqStr(a, "semanticId", null));
                params.put("description", reqStr(a, "description", null));
                if (optStr(a, "snapshot") != null) {
                    params.put("snapshot", optStr(a, "snapshot"));
                }
                return noteRpc("primitive.addReference", params);
            }
            case "addCli" -> {
                params.put("noteId", reqStr(a, "noteId", null));
                params.put("command", reqStr(a, "command", null));
                params.put("description", reqStr(a, "description", null));
                if (optStr(a, "workingDirectory") != null) {
                    params.put("workingDirectory", optStr(a, "workingDirectory"));
                }
                return noteRpc("primitive.addCli", params);
            }
            case "addPatch" -> {
                params.put("noteId", reqStr(a, "noteId", null));
                params.put("filePath", reqStr(a, "filePath", null));
                params.put("diff", reqStr(a, "diff", null));
                params.put("description", reqStr(a, "description", null));
                return noteRpc("primitive.addPatch", params);
            }
            case "addAgentAction" -> {
                String noteId = reqStr(a, "noteId", null);
                String agentId = reqStr(a, "agentId", null);
                String goal = reqStr(a, "goal", null);
                String description = reqStr(a, "description", null);
                try {
                    return CallerAgent.runAs(session.id, () -> runtime.primitives.addAgentAction(session.workspaceId, noteId, agentId, goal, description));
                } catch (RpcException e) {
                    if (e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"))) {
                        throw new HostError("not found: note " + noteId);
                    }
                    throw new HostError(errorText(e));
                }
            }
            default -> throw new HostError("host: unknown method `primitive." + method + "`");
        }
    }

    // ---- host (bindings/host.rs) -----------------------------------------------------------------

    static final String SECRET_REQUESTS_UNAVAILABLE = "ws.secret is not available here (agentFeatures.secretRequests and agentFeatures.hostExec must be on, for a top-level agent's own turn outside the Assistant workspace; background hooks never get secrets)";

    private Object host(String method, Map<?, ?> a) {
        if (!method.equals("exec")) {
            throw new HostError("host: unknown method `host." + method + "`");
        }
        var args = new LinkedHashMap<Object, Object>(a);
        try {
            if (a.get("secretEnv") != null) {
                if (!secretsEffective()) {
                    throw new HostError("host: secretEnv is unavailable — " + SECRET_REQUESTS_UNAVAILABLE);
                }
                return runtime.service.secrets.exec(session.workspaceId, session.id, args, x -> runtime.hostExec.runForWorkspace(session.workspaceId, x));
            }
            args.remove("secretEnv");
            return runtime.hostExec.runForWorkspace(session.workspaceId, args);
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    // ---- hook (bindings/hook.rs) -----------------------------------------------------------------

    /** {@code FIRST_RUN_REPLY_RESERVE}. */
    static final long FIRST_RUN_REPLY_RESERVE_MS = 5000;

    private Object hook(String method, Map<?, ?> a) {
        HookService hooks = runtime.hooks;
        if (hooks == null) {
            throw new HostError("internal error: background hooks are not available");
        }
        String ws = session.workspaceId;
        try {
            return CallerAgent.runAs(session.id, () -> switch (method) {
                case "schedule" -> {
                    var params = new LinkedHashMap<String, Object>();
                    for (var e : a.entrySet()) {
                        params.put(String.valueOf(e.getKey()), e.getValue());
                    }
                    Duration left = WorkspaceMcpServer.remainingBudget();
                    if (left != null) {
                        params.put(HookService.HOOK_VALIDATION_BUDGET_PARAM, Math.max(0, left.toMillis() - FIRST_RUN_REPLY_RESERVE_MS));
                    }
                    yield hooks.schedule(ws, session.id, params);
                }
                case "list" -> hooks.list(ws, Boolean.TRUE.equals(a.get("includeRetired")));
                case "get" -> {
                    if (!(a.get("hookId") instanceof String id)) {
                        throw new HostError("hookId is required");
                    }
                    int offset = 0;
                    Object o = a.get("codeOffset");
                    if (o != null) {
                        if (!(o instanceof Long n) || n < 0 || n > Integer.MAX_VALUE) {
                            throw new HostError("codeOffset must be a non-negative integer");
                        }
                        offset = n.intValue();
                    }
                    yield hooks.get(ws, id, offset);
                }
                case "cancel" -> {
                    if (!(a.get("hookId") instanceof String id)) {
                        throw new HostError("hookId is required");
                    }
                    yield hooks.cancel(ws, id, session.id);
                }
                case "runNow" -> {
                    if (!(a.get("hookId") instanceof String id)) {
                        throw new HostError("hookId is required");
                    }
                    yield hooks.runNow(ws, id);
                }
                default -> throw new HostError("hook: unknown method `hook." + method + "`");
            });
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    // ---- helpers (bindings/mod.rs) ---------------------------------------------------------------

    /** {@code map_err}: an RPC error as intent_core's Error display. */
    static String errorText(RpcException e) {
        if (e.code() == RpcException.INTERNAL && "Internal error".equals(e.getMessage())) {
            return "internal error: " + e.detail();
        }
        if (e.code() == -32003
                && e.data() instanceof Map<?, ?> d
                && "forbidden".equals(d.get("code"))
                && d.get("detail") instanceof String detail) {
            return "forbidden: " + detail;
        }
        return e.getMessage();
    }

    private Object rpc(String method, Map<String, Object> params) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    /**
     * A note call: intentd's binding sees the store's {@code NotFound("note
     * {id}")}, rendered "not found: note {id}", where the RPC says "Note not
     * found".
     */
    private Object noteRpc(String method, Map<String, Object> params) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            if (e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"))) {
                throw new HostError("not found: note " + params.get("noteId"));
            }
            throw new HostError(errorText(e));
        }
    }

    static String reqStr(Map<?, ?> a, String key,
                         String message) {
        if (a.get(key) instanceof String s) {
            return s;
        }
        throw new HostError(message != null ? message : key + " is required");
    }

    static String optStr(Map<?, ?> a, String key) {
        return a.get(key) instanceof String s ? s : null;
    }

    static List<String> optVecStr(Map<?, ?> a, String key) {
        if (a.get(key) instanceof List<?> l) {
            var out = new ArrayList<String>();
            for (Object o : l) {
                if (o instanceof String s) {
                    out.add(s);
                }
            }
            return out;
        }
        if (a.get(key) instanceof String s) {
            var out = new ArrayList<String>();
            for (String t : s.split(",", -1)) {
                String tt = SkillService.rustTrim(t);
                if (!tt.isEmpty()) {
                    out.add(tt);
                }
            }
            return out;
        }
        return null;
    }

    static Long reqI64(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                throw new HostError(key + " must be an integer");
            }
        }
        throw new HostError(key + " is required");
    }

    /** {@code markdown_link}. */
    static String markdownLink(String label, String url) {
        var out = new StringBuilder("[");
        label.codePoints().forEach(c -> {
            if (c == '[' || c == ']' || c == '\\') {
                out.append('\\');
            }
            out.appendCodePoint(c);
        });
        return out.append("](")
                  .append(url)
                  .append(')')
                  .toString();
    }

    static String[] noteLinks(String ws, String noteId, String title) {
        String link = "intent://local/" + ws + "/note/" + noteId;
        String label = SkillService.rustTrim(title).isEmpty() ? "Untitled" : title;
        return new String[] {link, markdownLink(label, link)};
    }

    static String[] taskLinks(String ws, String taskNoteId, String text) {
        String link = "intent://local/" + ws + "/task/" + taskNoteId;
        String label = SkillService.rustTrim(text).isEmpty() ? "Untitled" : text;
        return new String[] {link, markdownLink(label, link)};
    }

    private Map<String, Object> wsParams() {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", session.workspaceId);
        return p;
    }

    // ---- ws.note.* (bindings/note.rs) ------------------------------------------------------------

    static final int MAX_MUTATION_ECHO_BYTES = 1024 * 1024;

    @SuppressWarnings("unchecked")
    static Object boundMutationEcho(Object result) {
        if (result instanceof Map<?, ?> m) {
            var obj = (Map<String, Object>) m;
            long echoed = 0;
            for (String k : List.of("oldContent", "newContent")) {
                if (obj.get(k) instanceof String s) {
                    echoed += s.getBytes(StandardCharsets.UTF_8).length;
                }
            }
            if (echoed > MAX_MUTATION_ECHO_BYTES) {
                obj.remove("oldContent");
                obj.remove("newContent");
                obj.put("contentOmitted", true);
            }
        }
        return result;
    }

    private Object note(String method, Map<?, ?> a) {
        return switch (method) {
            case "read" -> noteRead(a);
            case "create" -> noteCreate(a);
            case "list" -> noteList(a);
            case "listTasks" -> noteListTasks(a);
            case "setContent" -> boundMutationEcho(noteSetContent(a));
            case "add" -> boundMutationEcho(noteAdd(a));
            case "edit" -> boundMutationEcho(noteEdit(a));
            case "editLines" -> boundMutationEcho(noteEditLines(a));
            case "updateMetadata" -> noteUpdateMetadata(a);
            case "move" -> noteMove(a);
            case "saveAsset" -> saveAsset(a);
            case "readAsset" -> readAsset(a);
            case "delete" -> {
                var p = wsParams();
                p.put("noteId", reqStr(a, "id", "Note ID is required"));
                yield noteRpc("note.delete", p);
            }
            default -> throw new HostError("host: unknown method `note." + method + "`");
        };
    }

    static Long optPositiveLine(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        Long parsed = null;
        if (v instanceof Long l) {
            parsed = l;
        } else if (v instanceof String s) {
            try {
                parsed = Long.parseLong(SkillService.rustTrim(s));
            } catch (NumberFormatException e) {
                parsed = null;
            }
        }
        if (parsed == null || parsed < 1) {
            throw new HostError(key + " must be a positive integer");
        }
        return parsed;
    }

    @SuppressWarnings("unchecked")
    private Object noteRead(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        Long start = optPositiveLine(a, "startLine");
        Long max = optPositiveLine(a, "maxLines");
        boolean windowed = start != null || max != null;
        long first = start == null ? 1 : start;
        Map<String, Object> note;
        try {
            note = CallerAgent.runAs(session.id, () -> runtime.notes.fullNote(session.workspaceId, id));
        } catch (IllegalArgumentException e) {
            throw new HostError(e.getMessage());
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
        String content = note.get("content") instanceof String c ? c : "";
        String[] lines = content.split("\n", -1);
        int total = content.isEmpty() ? 0 : lines.length;
        var rendered = new StringBuilder();
        String raw;
        long[] page = null;
        if (windowed) {
            if (first > Math.max(total, 1)) {
                throw new HostError("startLine (" + first + ") exceeds total lines in note (" + total + ")");
            }
            long end = first - 1;
            var rawSb = new StringBuilder();
            if (total > 0) {
                long take = max == null ? Long.MAX_VALUE : max;
                long i = 0;
                for (long idx = first - 1;
                     idx < lines.length && i < take;
                     idx++, i++) {
                    long number = idx + 1;
                    if (number > first) {
                        rawSb.append('\n');
                    }
                    rawSb.append(lines[(int) idx]);
                    if (i > 0) {
                        rendered.append('\n');
                    }
                    rendered.append(String.format("%4d | %s", number, lines[(int) idx]));
                    end = number;
                }
            }
            page = new long[] {first, end};
            raw = rawSb.toString();
        } else {
            if (total > 0) {
                for (int i = 0; i < lines.length; i++) {
                    if (i > 0) {
                        rendered.append('\n');
                    }
                    rendered.append(String.format("%4d | %s", i + 1, lines[i]));
                }
            }
            raw = content;
        }
        Map<String, Object> meta = note.get("metadata") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Map<String, Object> task = meta != null && meta.get("task") instanceof Map<?, ?> t
                ? (Map<String, Object>) t
                : null;
        if (task != null) {
            rendered.append("\n\n--- Task Metadata ---\n");
            rendered.append("Status: ").append(task.get("status"));
            if (task.get("acceptanceCriteria") instanceof List<?> ac && !ac.isEmpty()) {
                rendered.append("\nAcceptance Criteria:\n");
                var items = new ArrayList<String>();
                for (Object c : ac) {
                    items.add("  - " + c);
                }
                rendered.append(String.join("\n", items));
            }
            if (task.get("assignedAgentIds") instanceof List<?> ids && !ids.isEmpty()) {
                var strs = new ArrayList<String>();
                for (Object o : ids) {
                    strs.add(String.valueOf(o));
                }
                rendered.append("\nAssigned Agents: ").append(String.join(", ", strs));
            }
            if (task.get("estimatedEffort") instanceof String e) {
                rendered.append("\nEstimated Effort: ").append(e);
            }
            if (task.get("blockedReason") instanceof String r) {
                rendered.append("\nBlocked Reason: ").append(r);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("id", note.get("id"));
        out.put("title", note.get("title"));
        out.put("tags", note.get("tags"));
        out.put("parentId", note.get("parentId"));
        out.put("content", rendered.toString());
        out.put("rawContent", raw);
        out.put("totalLines", (long) total);
        out.put("imageCount", 0L);
        out.put("images", new ArrayList<>());
        if (page != null) {
            out.put("startLine", page[0]);
            out.put("endLine", page[1]);
            out.put("truncated", page[0] > 1 || page[1] < total);
            out.put("rev", note.get("rev"));
            out.put("updatedAt", note.get("updatedAt"));
        }
        if (task != null) {
            out.put("isTask", true);
            out.put("taskStatus", task.get("status"));
            out.put("taskMetadata", task);
            out.put("dependencies", new ArrayList<>());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteCreate(Map<?, ?> a) {
        String title = reqStr(a, "title", "Title and content are required");
        String content = reqStr(a, "content", "Title and content are required");
        var p = wsParams();
        p.put("title", title);
        p.put("content", content);
        List<String> tags = optVecStr(a, "tags");
        if (tags != null) {
            p.put("tags", new ArrayList<Object>(tags));
        }
        String parentId = optStr(a, "parentId");
        if (parentId != null && !SkillService.rustTrim(parentId).isEmpty()) {
            p.put("parentId", parentId);
        }
        String key = optStr(a, "idempotencyKey");
        p.put("idempotencyKey",
                key != null && !SkillService.rustTrim(key).isEmpty()
                        ? key
                        : UUID.randomUUID().toString());
        var r = (Map<String, Object>) rpc("note.create", p);
        Map<String, Object> note = r.get("note") instanceof Map<?, ?> n ? (Map<String, Object>) n : r;
        String noteId = String.valueOf(note.get("id"));
        String noteTitle = note.get("title") instanceof String t ? t : title;
        String[] links = noteLinks(session.workspaceId, noteId, noteTitle);
        var out = new LinkedHashMap<String, Object>();
        out.put("id", noteId);
        out.put("title", noteTitle);
        out.put("tags", note.get("tags"));
        out.put("link", links[0]);
        out.put("markdownLink", links[1]);
        out.put("convertedCount", r.getOrDefault("convertedCount", 0L));
        out.put("createdTaskNoteIds", r.getOrDefault("createdTaskNoteIds", new ArrayList<>()));
        out.put("createdTasks", r.getOrDefault("createdTasks", new ArrayList<>()));
        out.put("warnings", r.getOrDefault("warnings", new ArrayList<>()));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteList(Map<?, ?> a) {
        // intentd's list_notes returns every note; the RPC is paged.
        var notes = new ArrayList<Object>();
        String token = null;
        do {
            var p = wsParams();
            p.put("projection", "slim");
            p.put("limit", 500L);
            if (token != null) {
                p.put("nextToken", token);
            }
            var page = (Map<String, Object>) rpc("note.list", p);
            if (page.get("notes") instanceof List<?> l) {
                notes.addAll(l);
            }
            token = page.get("nextToken") instanceof String t && !t.isEmpty()
                    ? t
                    : null;
        } while (token != null);
        String tag = optStr(a, "tag");
        var out = new ArrayList<Object>();
        for (Object o : notes) {
            var n = (Map<String, Object>) o;
            List<?> tags = n.get("tags") instanceof List<?> t ? t : List.of();
            if (tag != null && !tags.contains(tag)) {
                continue;
            }
            String[] links = noteLinks(session.workspaceId, String.valueOf(n.get("id")),
                    n.get("title") instanceof String t ? t : "");
            var row = new LinkedHashMap<String, Object>();
            row.put("id", n.get("id"));
            row.put("title", n.get("title"));
            row.put("tags", n.get("tags"));
            row.put("createdAt", n.get("createdAt"));
            row.put("updatedAt", n.get("updatedAt"));
            row.put("link", links[0]);
            row.put("markdownLink", links[1]);
            out.add(row);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteListTasks(Map<?, ?> a) {
        var p = wsParams();
        p.put("noteId", reqStr(a, "id", "Note ID is required"));
        Object raw = noteRpc("note.listTasks", p);
        List<Object> rows = raw instanceof Map<?, ?> m && m.get("tasks") instanceof List<?> l
                ? (List<Object>) l
                : raw instanceof List<?> l2 ? (List<Object>) l2 : List.of();
        var out = new ArrayList<Object>();
        for (Object o : rows) {
            var row = new LinkedHashMap<String, Object>((Map<String, Object>) o);
            if (row.get("taskNoteId") instanceof String tid && !SkillService.rustTrim(tid).isEmpty()) {
                String[] links = taskLinks(session.workspaceId, tid, row.get("text") instanceof String t ? t : "");
                row.put("link", links[0]);
                row.put("markdownLink", links[1]);
            }
            out.add(row);
        }
        return out;
    }

    private Object noteSetContent(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        if (!(a.get("content") instanceof String content)) {
            throw new HostError("Content is required. Use updateMetadata to change only title/tags.");
        }
        boolean confirm = Boolean.TRUE.equals(a.get("confirmReplacement")) || "true".equals(a.get("confirmReplacement"));
        var p = wsParams();
        p.put("noteId", id);
        p.put("content", content);
        p.put("confirmReplacement", confirm);
        return noteRpc("note.setContent", p);
    }

    private Object noteAdd(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        String content = reqStr(a, "content", "Content is required");
        var p = wsParams();
        p.put("noteId", id);
        p.put("content", content);
        if (optStr(a, "heading") != null) {
            p.put("heading", optStr(a, "heading"));
        }
        if (optStr(a, "position") != null) {
            p.put("position", optStr(a, "position"));
        }
        return noteRpc("note.add", p);
    }

    private Object noteEdit(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        if (!(a.get("old") instanceof String old) || old.isEmpty()) {
            throw new HostError("old is required and cannot be empty");
        }
        if (!(a.get("new") instanceof String nw)) {
            throw new HostError("new is required");
        }
        var p = wsParams();
        p.put("noteId", id);
        p.put("old", old);
        p.put("new", nw);
        return noteRpc("note.edit", p);
    }

    private Object noteEditLines(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        long start;
        long end;
        try {
            start = reqI64(a, "start");
        } catch (HostError e) {
            throw new HostError("start must be a positive integer");
        }
        try {
            end = reqI64(a, "end");
        } catch (HostError e) {
            throw new HostError("end must be a positive integer");
        }
        if (start < 1) {
            throw new HostError("start must be a positive integer");
        }
        if (end < 1) {
            throw new HostError("end must be a positive integer");
        }
        if (start > end) {
            throw new HostError("start cannot be greater than end");
        }
        if (!(a.get("content") instanceof String content)) {
            throw new HostError("content is required");
        }
        var p = wsParams();
        p.put("noteId", id);
        p.put("start", start);
        p.put("end", end);
        p.put("content", content);
        return noteRpc("note.editLines", p);
    }

    private Object noteUpdateMetadata(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        String title = optStr(a, "title");
        List<String> tags = optVecStr(a, "tags");
        if (title == null && tags == null) {
            throw new HostError("At least one of title or tags must be provided");
        }
        var p = wsParams();
        p.put("noteId", id);
        if (title != null) {
            p.put("title", title);
        }
        if (tags != null) {
            p.put("tags", new ArrayList<Object>(tags));
        }
        return noteRpc("note.updateMetadata", p);
    }

    private Object noteMove(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        if (!a.containsKey("parentId")) {
            throw new HostError("parentId is required (note ID or null)");
        }
        Object rawParent = a.get("parentId");
        if (rawParent != null && (!(rawParent instanceof String s) || SkillService.rustTrim(s).isEmpty())) {
            throw new HostError("parentId must be a non-empty note ID or null");
        }
        var p = wsParams();
        p.put("noteId", id);
        p.put("parentId", rawParent);
        return noteRpc("note.move", p);
    }

    // ---- ws.task.* (bindings/task.rs) ------------------------------------------------------------

    static final List<String> VALID_TASK_STATUSES = List.of("not_started", "waiting", "discussion_needed", "blocked", "in_progress", "review_required",
            "complete", "cancelled");

    private static String invalidStatus(String status) {
        return "Invalid status: " + status + ". Must be one of: " + String.join(", ", VALID_TASK_STATUSES);
    }

    /** A task RPC: its result is the service result, as in intentd's bindings. */
    private Object taskRpc(String method, Map<String, Object> params) {
        return rpc(method, params);
    }

    private Object task(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "updateStatus" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                p.put("taskText", reqStr(a, "taskText", "Task text is required to identify the task"));
                String status = reqStr(a, "status", "Status must be 'done', 'todo', or 'in-progress'");
                if (!List.of("done", "todo", "in-progress").contains(status)) {
                    throw new HostError("Status must be 'done', 'todo', or 'in-progress'");
                }
                p.put("status", status);
                return taskRpc("task.updateStatus", p);
            }
            case "updateNoteStatus" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String status = reqStr(a, "status", null);
                if (!VALID_TASK_STATUSES.contains(status)) {
                    throw new HostError(invalidStatus(status));
                }
                p.put("status", status);
                return taskRpc("task.updateNoteStatus", p);
            }
            case "update" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                long line;
                try {
                    line = reqI64(a, "line");
                } catch (HostError e) {
                    throw new HostError("Line number is required");
                }
                if (line < 1) {
                    throw new HostError("Line number must be a positive integer");
                }
                String text = optStr(a, "text");
                String status = optStr(a, "status");
                String expected = optStr(a, "expected");
                if (text == null && status == null) {
                    throw new HostError("Either text or status (or both) must be provided");
                }
                if (status != null && !List.of("todo", "in-progress", "done").contains(status)) {
                    throw new HostError("Status must be 'todo', 'in-progress', or 'done'");
                }
                p.put("line", line);
                putOpt(p, "text", text);
                putOpt(p, "status", status);
                putOpt(p, "expected", expected);
                return taskRpc("task.update", p);
            }
            case "getMyTask" -> {
                p.put("taskNoteId", reqStr(a, "taskNoteId", null));
                return taskRpc("task.getMyTask", p);
            }
            case "markAsTask" -> {
                p.put("noteId", reqStr(a, "noteId", null));
                String status = reqStr(a, "status", null);
                if (!VALID_TASK_STATUSES.contains(status)) {
                    throw new HostError(invalidStatus(status));
                }
                p.put("status", status);
                List<String> criteria = optVecStr(a, "acceptanceCriteria");
                p.put("acceptanceCriteria", new ArrayList<Object>(criteria == null ? List.of() : criteria));
                putOpt(p, "effort", optStr(a, "effort"));
                putList(p, "dependsOn", optVecStr(a, "dependsOn"));
                putList(p, "conflictsWith", optVecStr(a, "conflictsWith"));
                return taskRpc("task.markAsTask", p);
            }
            case "setRelations" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                putList(p, "dependsOn", optVecStr(a, "dependsOn"));
                putList(p, "conflictsWith", optVecStr(a, "conflictsWith"));
                return taskRpc("task.setRelations", p);
            }
            case "convertBlocks" -> {
                p.put("noteId", reqStr(a, "noteId", null));
                return taskRpc("task.convertBlocks", p);
            }
            case "createPrerequisite" -> {
                p.put("dependentNoteId", reqStr(a, "dependentNoteId", null));
                p.put("title", reqStr(a, "title", null));
                putOpt(p, "content", optStr(a, "content"));
                putOpt(p, "status", optStr(a, "status"));
                Object raw = taskRpc("task.createPrerequisite", p);
                if (raw instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    var out = new LinkedHashMap<String, Object>((Map<String, Object>) m);
                    String[] links = taskLinks(session.workspaceId, String.valueOf(out.get("prerequisiteNoteId")),
                            out.get("title") instanceof String t ? t : "");
                    out.put("link", links[0]);
                    out.put("markdownLink", links[1]);
                    return out;
                }
                return raw;
            }
            case "assignAgent" -> {
                String noteId = reqStr(a, "noteId", null);
                String agentId = reqStr(a, "agentId", null);
                if (!TaskWriteService.isAgentId(agentId)) {
                    throw new HostError(TaskWriteService.invalidAgentIdMessage(agentId, noteId));
                }
                p.put("noteId", noteId);
                p.put("agentId", agentId);
                if (a.get("force") instanceof Boolean b) {
                    p.put("force", b);
                }
                return taskRpc("task.assignAgent", p);
            }
            default -> throw new HostError("host: unknown method `task." + method + "`");
        }
    }

    private static void putOpt(Map<String, Object> p, String key, String value) {
        if (value != null) {
            p.put(key, value);
        }
    }

    private static void putList(Map<String, Object> p, String key, List<String> value) {
        if (value != null) {
            p.put(key, new ArrayList<Object>(value));
        }
    }

    // ---- ws.comment.* (bindings/comment.rs) ------------------------------------------------------

    private static String nonBlank(Map<?, ?> a, String key,
            String message) {
        String v = reqStr(a, key, message);
        if (SkillService.rustTrim(v).isEmpty()) {
            throw new HostError(message);
        }
        return v;
    }

    private Object comment(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "add" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String text = nonBlank(a, "comment", "Comment text is required and must be non-empty");
                String context = nonBlank(a, "searchContext", "searchContext is required and must be non-empty");
                String target = nonBlank(a, "commentTarget", "commentTarget is required and must be non-empty");
                p.put("searchContext", context);
                p.put("commentTarget", target);
                p.put("comment", text);
                putOpt(p, "type", optStr(a, "type"));
                putOpt(p, "author", optStr(a, "author"));
                putOpt(p, "authorType", optStr(a, "authorType"));
                String key = optStr(a, "idempotencyKey");
                p.put("idempotencyKey",
                        key != null && !SkillService.rustTrim(key).isEmpty()
                                ? key
                                : UUID.randomUUID().toString());
                return rpc("comment.add", p);
            }
            case "list" -> {
                String noteId = reqStr(a, "noteId", "Note ID is required");
                String since = optStr(a, "since");
                String authorType = optStr(a, "authorType");
                String status = optStr(a, "status");
                boolean include = a.get("includeComments") instanceof Boolean b && b;
                if (authorType != null && !authorType.equals("user") && !authorType.equals("agent")) {
                    throw new HostError("Invalid 'authorType': " + authorType + ". Must be 'user' or 'agent'.");
                }
                if (status != null && !List.of("open", "resolved", "pending").contains(status)) {
                    throw new HostError("Invalid 'status': " + status + ". Must be 'open', 'resolved', or 'pending'.");
                }
                try {
                    return CallerAgent.runAs(session.id, () -> runtime.comments.fullList(session.workspaceId, noteId, since, authorType, status, include));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "getThread" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String thread = optStr(a, "threadId");
                String commentId = optStr(a, "commentId");
                if (thread == null && commentId == null) {
                    throw new HostError("Either threadId or commentId must be provided");
                }
                putOpt(p, "threadId", thread);
                putOpt(p, "commentId", commentId);
                return rpc("comment.getThread", p);
            }
            case "respond" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String thread = optStr(a, "threadId");
                String commentId = optStr(a, "commentId");
                if (thread == null && commentId == null) {
                    throw new HostError("Either threadId or commentId must be provided");
                }
                String text = nonBlank(a, "comment", "Comment text is required and must be non-empty");
                String kind = optStr(a, "type");
                String original = optStr(a, "suggestionOriginal");
                String proposed = optStr(a, "suggestionProposed");
                if ("suggestion".equals(kind) && (original == null || proposed == null)) {
                    throw new HostError("For type='suggestion', both suggestionOriginal and suggestionProposed are required");
                }
                putOpt(p, "threadId", thread);
                putOpt(p, "commentId", commentId);
                p.put("comment", text);
                putOpt(p, "type", kind);
                putOpt(p, "author", optStr(a, "author"));
                putOpt(p, "authorType", optStr(a, "authorType"));
                putOpt(p, "suggestionOriginal", original);
                putOpt(p, "suggestionProposed", proposed);
                return rpc("comment.respond", p);
            }
            case "delete" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                p.put("commentId", reqStr(a, "commentId", "Comment ID is required"));
                return rpc("comment.delete", p);
            }
            default -> throw new HostError("host: unknown method `comment." + method + "`");
        }
    }

    // ---- ws.event.* (bindings/event.rs) ----------------------------------------------------------

    static final List<String> AGENT_HIDDEN_FIELDS = List.of("notificationsMuted", "autoApproveProposedWorkspaces");

    /**
     * What an agent may see of a result: intent_core's {@code
     * redact_self_queue_events} for the caller, then {@code
     * strip_agent_hidden_fields}. Works on a deep copy.
     */
    Object agentVisible(Object result) {
        Object copy = result == null ? null : Json.parse(Json.write(result));
        redactSelfQueueEvents(copy, session.id);
        stripAgentHiddenFields(copy);
        return copy;
    }

    @SuppressWarnings("unchecked")
    static void redactSelfQueueEvents(Object value, String agentId) {
        if (value instanceof List<?> rows) {
            for (Object row : rows) {
                redactSelfQueueEvents(row, agentId);
            }
            return;
        }
        if (!(value instanceof Map<?, ?> m)) {
            return;
        }
        var obj = (Map<String, Object>) m;
        Object type = obj.get("type") != null ? obj.get("type") : obj.get("eventType");
        boolean queueEvent = type instanceof String t && t.startsWith("agent:queue:");
        Object target = null;
        if (obj.get("data") instanceof Map<?, ?> d && d.get("agentId") instanceof String id) {
            target = id;
        } else if (obj.get("sessionId") instanceof String sid) {
            target = sid;
        } else if (obj.get("actor") instanceof Map<?, ?> actor && actor.get("id") instanceof String aid) {
            target = aid;
        }
        if (queueEvent && agentId.equals(target)) {
            Long count = null;
            if (obj.get("data") instanceof Map<?, ?> d) {
                if (d.get("queueLength") instanceof Long n && n >= 0) {
                    count = n;
                } else {
                    Object q = d.get("queue") != null ? d.get("queue") : d.get("queuedMessages");
                    if (q instanceof List<?> list) {
                        count = (long) list.size();
                    }
                }
            }
            var projected = new LinkedHashMap<String, Object>();
            projected.put("agentId", agentId);
            if (count != null) {
                projected.put("queueLength", count);
            }
            obj.put("data", projected);
            obj.remove("metadata");
            return;
        }
        for (Object child : obj.values()) {
            redactSelfQueueEvents(child, agentId);
        }
    }

    static void stripAgentHiddenFields(Object value) {
        if (value instanceof Map<?, ?> m) {
            for (String key : AGENT_HIDDEN_FIELDS) {
                m.remove(key);
            }
            for (Object child : m.values()) {
                stripAgentHiddenFields(child);
            }
        } else if (value instanceof List<?> l) {
            for (Object child : l) {
                stripAgentHiddenFields(child);
            }
        }
    }

    private Object event(String method, Map<?, ?> a) {
        var p = wsParams();
        Long minutes = a.get("minutesAgo") instanceof Long m ? m : null;
        switch (method) {
            case "agentActivity" -> {
                String agentId = optStr(a, "agentId");
                if (agentId != null) {
                    p.put("actorType", "agent");
                    p.put("actorId", agentId);
                    p.put("minutesAgo",
                            minutes == null || minutes == 0
                                    ? 30L
                                    : minutes);
                    return rpc("event.query", p);
                }
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                return rpc("event.agentActivity", p);
            }
            case "workspaceSummary" -> {
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                return rpc("event.workspaceSummary", p);
            }
            case "query" -> {
                putOpt(p, "eventType", optStr(a, "eventType"));
                putOpt(p, "actorType", optStr(a, "actorType"));
                putOpt(p, "actorId", optStr(a, "actorId"));
                putOpt(p, "path", optStr(a, "path"));
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                if (a.get("limit") instanceof Long l) {
                    p.put("limit", l);
                }
                if (a.get("paginate") instanceof Boolean b) {
                    p.put("paginate", b);
                }
                putOpt(p, "nextToken", optStr(a, "pageToken"));
                return rpc("event.query", p);
            }
            case "subscribe" -> {
                List<String> types = optVecStr(a, "eventTypes");
                if (types == null || types.isEmpty()) {
                    throw new HostError("eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" " + "or specific types like \"file:changed\". Agent events are not subscribable — use " + "ws.agent.watch(agentId) instead.");
                }
                Boolean excludeSelf = a.get("excludeSelf") instanceof Boolean b ? b : null;
                Long window = a.get("batchWindow") instanceof Long l ? l : null;
                try {
                    return runtime.subscriptions.subscribe(session.workspaceId, session.id, types, excludeSelf, window);
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "unsubscribe" -> {
                String id = reqStr(a, "subscriptionId", "subscriptionId is required");
                if (id.isEmpty()) {
                    throw new HostError("internal error: subscriptionId is required");
                }
                if (!runtime.subscriptions.unsubscribe(id)) {
                    throw new HostError("internal error: Subscription not found");
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("subscriptionId", id);
                return out;
            }
            default -> throw new HostError("host: unknown method `event." + method + "`");
        }
    }

    // ---- ws.agent.* (bindings/agent.rs) ----------------------------------------------------------

    static final String SELF_QUEUE_DELIVERY_MESSAGE = "Your queued messages will be delivered after the current turn. " + "Their contents cannot be read early; queueLength reports the pending count.";
    static final int STATUS_QUEUE_PREVIEW_MAX_CHARS = 200;

    /**
     * An agent RPC: a not-found agent is the store's "not found: agent session
     * {id}".
     */
    private Object agentRpc(String method, Map<String, Object> params, String agentId) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            if (e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"))) {
                throw new HostError("not found: agent session " + agentId);
            }
            throw new HostError(errorText(e));
        }
    }

    /** {@code agent_links}. */
    static String[] agentLinks(String ws, String agentId, String name) {
        String link = "intent://local/" + ws + "/agent/" + agentId;
        String label = SkillService.rustTrim(name).isEmpty() ? "Agent" : name;
        return new String[] {link, markdownLink(label, link)};
    }

    /** {@code insert_agent_links}. */
    @SuppressWarnings("unchecked")
    static void insertAgentLinks(String ws, Object row) {
        if (!(row instanceof Map<?, ?> m)) {
            return;
        }
        var obj = (Map<String, Object>) m;
        Map<?, ?> nested = obj.get("agent") instanceof Map<?, ?> n ? n : null;
        Object id = obj.get("agentId") != null
                ? obj.get("agentId")
                : obj.get("id") != null
                        ? obj.get("id")
                        : nested != null ? nested.get("id") : null;
        if (!(id instanceof String agentId) || SkillService.rustTrim(agentId).isEmpty()) {
            return;
        }
        Object name = obj.get("agentName") != null
                ? obj.get("agentName")
                : obj.get("name") != null
                        ? obj.get("name")
                        : nested != null ? nested.get("name") : null;
        String[] links = agentLinks(ws, agentId, name instanceof String s ? s : "");
        obj.put("link", links[0]);
        obj.put("markdownLink", links[1]);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requireActiveTarget(String agentId) {
        var p = wsParams();
        p.put("agentId", agentId);
        var r = (Map<String, Object>) agentRpc("agent.get", p, agentId);
        var agent = (Map<String, Object>) Json.parse(Json.write(r.get("agent")));
        if (agent.get("retiredAt") != null) {
            throw new HostError("agent " + agentId + " is retired");
        }
        return agent;
    }

    /**
     * {@code present_queue}: delivery order, compact entries, renumbered
     * positions.
     */
    @SuppressWarnings("unchecked")
    static List<Object> presentQueue(List<Object> raw) {
        var entries = new ArrayList<Map<String, Object>>();
        for (Object o : raw) {
            entries.add((Map<String, Object>) o);
        }
        entries.sort(Comparator.comparingInt(e -> {
            boolean editing = Boolean.TRUE.equals(e.get("editing"));
            boolean interrupt = Boolean.TRUE.equals(e.get("interruptPriority"));
            return editing ? 2 : interrupt ? 0 : 1;
        }));
        var out = new ArrayList<Object>();
        for (int i = 0; i < entries.size(); i++) {
            var e = entries.get(i);
            var row = new LinkedHashMap<String, Object>();
            for (String k : List.of("id", "content", "queuedAt", "turnId", "author")) {
                if (e.containsKey(k)) {
                    row.put(k, e.get(k));
                }
            }
            row.put("position", (long) i);
            for (String k : List.of("interruptPriority", "editing", "requeuedAfterFailure")) {
                if (Boolean.TRUE.equals(e.get(k))) {
                    row.put(k, true);
                }
            }
            if (e.get("messageMetadata") instanceof Map<?, ?> md && md.get("fromAgentId") instanceof String from) {
                row.put("fromAgentId", from);
                if (md.get("fromAgentName") instanceof String name) {
                    row.put("fromAgentName", name);
                }
            }
            out.add(row);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object[] fetchQueueWithCount(String agentId) {
        var p = wsParams();
        p.put("agentId", agentId);
        var v = (Map<String, Object>) agentRpc("agent.getQueue", p, agentId);
        List<Object> raw = v.get("queue") instanceof List<?> l ? new ArrayList<>((List<Object>) l) : new ArrayList<>();
        long count = v.get("queueLength") instanceof Long n && n >= 0
                ? n
                : raw.size();
        return new Object[] {presentQueue((List<Object>) Json.parse(Json.write(raw))), count};
    }

    static Object truncateEntryContent(Object entry) {
        if (entry instanceof Map<?, ?> m && m.get("content") instanceof String c && c.codePointCount(0, c.length()) > STATUS_QUEUE_PREVIEW_MAX_CHARS) {
            @SuppressWarnings("unchecked")
            var obj = (Map<String, Object>) m;
            obj.put("content", c.substring(0, c.offsetByCodePoints(0, STATUS_QUEUE_PREVIEW_MAX_CHARS)) + "…");
        }
        return entry;
    }

    private static String optStrStrict(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw new HostError(key + " must be a string, got: " + Json.write(v));
    }

    static final List<String> DELEGATE_OPTIONS = List.of(
            "taskNoteId",
            "noteId",
            "taskText",
            "agentInstructions",
            "specialist",
            "model",
            "provider",
            "reasoningEffort",
            "behaviorPrompt",
            "waitMode",
            "skipAutoCommit",
            "isolation",
            "force",
            "placement",
            "tasks",
            "greedy");
    static final List<String> PLACEMENT_MEMBERS = List.of("target", "checkout", "os", "arch", "nodeId", "exclusive",
            "cloudMachineId");

    /** {@code misplaced_member}. */
    static String misplacedMember(Map<?, ?> params) {
        for (String member : PLACEMENT_MEMBERS) {
            if (params.containsKey(member)) {
                return "`" + member + "` belongs inside `placement`, e.g. { placement: { " + member + ": ... } }";
            }
        }
        return null;
    }

    /** {@code check_option_keys}. */
    static void checkOptions(Map<?, ?> params, String what,
            List<String> accepted) {
        String misplaced = misplacedMember(params);
        if (misplaced != null) {
            throw new HostError(misplaced);
        }
        for (Object k : params.keySet()) {
            if (!accepted.contains(k)) {
                throw new HostError("unknown option `"
                        + k
                        + "` for "
                        + what
                        + "; accepted options: "
                        + String.join(", ", accepted));
            }
        }
    }

    /** {@code pending_send_refusal}: one pending message per sender and target. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> pendingSendRefusal(String target) {
        List<Object> queue;
        try {
            queue = (List<Object>) fetchQueueWithCount(target)[0];
        } catch (HostError e) {
            return null;
        }
        String pending = null;
        for (Object o : queue) {
            var e = (Map<String, Object>) o;
            if (!Boolean.TRUE.equals(e.get("editing")) && session.id.equals(e.get("fromAgentId")) && e.get("id") instanceof String id) {
                pending = id;
                break;
            }
        }
        if (pending == null) {
            return null;
        }
        var shown = new ArrayList<Object>();
        for (Object e : queue) {
            shown.add(truncateEntryContent(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", false);
        out.put("refused", true);
        out.put("agentId", target);
        out.put("error", "send refused: only one pending message per target is allowed, and you already have a pending " + "message (id: " + pending + ") in this agent's queue");
        out.put("pendingMessageId", pending);
        out.put("queueLength", (long) queue.size());
        out.put("queue", shown);
        out.put("instruction", "Only one pending message per target is allowed. Either keep your existing entry as-is, "
                + "or re-send ONE message combining everything you want to say with `replacePending: true` in the "
                + "options-object third argument — it sends the new message and retracts your pending entry in a single "
                + "call (the entry is only removed after the new message is accepted, so nothing is lost if the send "
                + "fails; the result reports `replaced`/`replaceOutcome`). Manual removeQueuedMessage + re-send still "
                + "works but is NOT atomic (the pending entry is gone even if the re-send then fails). Either way the "
                + "re-sent message lands at the END of the queue.");
        return out;
    }

    /** {@code delivery_outcome}. */
    static String deliveryOutcome(Map<String, Object> obj) {
        boolean ok = Boolean.TRUE.equals(obj.get("ok")) || Boolean.TRUE.equals(obj.get("success"));
        if (!ok) {
            return null;
        }
        Map<?, ?> flags = obj.get("result") instanceof Map<?, ?> inner ? inner : obj;
        if (Boolean.TRUE.equals(flags.get("queued"))) {
            return "queued";
        }
        if (flags.get("turnId") != null || Boolean.TRUE.equals(flags.get("deduplicated"))) {
            return "delivered";
        }
        return null;
    }

    /** {@code project_specialist_row}. */
    static Map<String, Object> projectSpecialistRow(Map<String, Object> def) {
        var row = new LinkedHashMap<String, Object>();
        for (String k : List.of("id", "name", "description")) {
            row.put(k,
                    def.containsKey(k) && def.get(k) != null
                            ? def.get(k)
                            : "");
        }
        if (Boolean.TRUE.equals(def.get("hidden"))) {
            row.put("hidden", true);
        }
        if (def.get("aliases") instanceof List<?> aliases && !aliases.isEmpty()) {
            row.put("aliases", new ArrayList<Object>(aliases));
        }
        if (def.get("resolvedProvider") instanceof String provider && def.get("resolvedModel") instanceof String model) {
            var dm = new LinkedHashMap<String, Object>();
            dm.put("provider", provider);
            dm.put("model", model);
            if (def.get("resolvedReasoningEffort") instanceof String effort) {
                dm.put("reasoningEffort", effort);
            }
            row.put("defaultModel", dm);
        }
        var options = new ArrayList<Object>();
        if (def.get("modelOptions") instanceof List<?> opts) {
            for (Object o : opts) {
                if (!(o instanceof Map<?, ?> opt) || !(opt.get("model") instanceof String model)) {
                    continue;
                }
                var out = new LinkedHashMap<String, Object>();
                if (opt.get("provider") instanceof String provider) {
                    out.put("provider", provider);
                }
                out.put("model", model);
                if (opt.get("hint") instanceof String hint && !hint.isEmpty()) {
                    out.put("hint", hint);
                }
                if (opt.get("reasoningEffort") instanceof String effort) {
                    out.put("reasoningEffort", effort);
                }
                options.add(out);
            }
        }
        row.put("modelOptions", options);
        return row;
    }

    @SuppressWarnings("unchecked")
    private Object agent(String method, Map<?, ?> a) {
        switch (method) {
            case "list" -> {
                String scope = optStrStrict(a, "scope");
                if (scope != null && !scope.equals("top-level") && !scope.equals("subagents")) {
                    throw new HostError("invalid scope \"" + scope + "\": valid values are \"top-level\" (agents with no " + "parent) and \"subagents\" (agents with a parent)");
                }
                String parent = optStrStrict(a, "parentAgentId");
                if ("top-level".equals(scope) && parent != null) {
                    throw new HostError("parentAgentId cannot be combined with scope \"top-level\": top-level agents have " + "no parent. Drop one of the two filters (parentAgentId alone already returns only that " + "agent's sub-agents).");
                }
                boolean includeCompleted = a.get("includeCompleted") instanceof Boolean b && b;
                var r = (Map<String, Object>) rpc("agent.list", wsParams());
                var out = new ArrayList<Object>();
                for (Object o : (List<Object>) r.get("agents")) {
                    var row = (Map<String, Object>) o;
                    String status = String.valueOf(row.get("status"));
                    Object rowParent = row.get("parentAgentId");
                    boolean terminal = status.equals("completed") || status.equals("error") || status.equals("deleted");
                    if (terminal && !includeCompleted) {
                        continue;
                    }
                    if ("top-level".equals(scope) && rowParent != null) {
                        continue;
                    }
                    if ("subagents".equals(scope) && rowParent == null) {
                        continue;
                    }
                    if (parent != null && !parent.equals(rowParent)) {
                        continue;
                    }
                    var copy = (Map<String, Object>) Json.parse(Json.write(row));
                    insertAgentLinks(session.workspaceId, copy);
                    out.add(copy);
                }
                return out;
            }
            case "status" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                var out = requireActiveTarget(id);
                Object[] q = fetchQueueWithCount(id);
                boolean self = id.equals(session.id);
                var queue = new ArrayList<Object>();
                if (!self) {
                    for (Object e : (List<Object>) q[0]) {
                        queue.add(truncateEntryContent(e));
                    }
                }
                out.put("queueLength", q[1]);
                out.put("queue", queue);
                if (self) {
                    out.put("queueNotice", SELF_QUEUE_DELIVERY_MESSAGE);
                }
                insertAgentLinks(session.workspaceId, out);
                return out;
            }
            case "getQueue" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                Object[] q = fetchQueueWithCount(id);
                var out = new LinkedHashMap<String, Object>();
                if (id.equals(session.id)) {
                    out.put("ok", false);
                    out.put("refused", true);
                    out.put("agentId", id);
                    out.put("error", SELF_QUEUE_DELIVERY_MESSAGE);
                    out.put("queueLength", q[1]);
                    out.put("queue", new ArrayList<>());
                    return out;
                }
                var queue = (List<Object>) q[0];
                out.put("ok", true);
                out.put("agentId", id);
                out.put("queueLength", (long) queue.size());
                out.put("queue", queue);
                return out;
            }
            case "summary" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                return agentRpc("agent.summary", p, id);
            }
            case "readConversation" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                if (a.get("lastN") instanceof Long n) {
                    p.put("limit", n);
                }
                putOpt(p, "nextToken", optStr(a, "pageToken"));
                p.put("projection", "slim");
                p.put("includeInProgress", true);
                return agentRpc("agent.getConversation", p, id);
            }
            case "getMessageBlock" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                p.put("messageId", reqStr(a, "messageId", "messageId is required"));
                p.put("blockId", reqStr(a, "blockId", "blockId is required"));
                Object off = a.get("offset");
                if (off != null) {
                    if (!(off instanceof Long n) || n < 0) {
                        throw new HostError("offset must be a non-negative integer");
                    }
                    p.put("offset", n);
                }
                Object mb = a.get("maxBytes");
                if (mb != null) {
                    if (!(mb instanceof Long n) || n < 1) {
                        throw new HostError("maxBytes must be a positive integer");
                    }
                    p.put("maxBytes", n);
                }
                return agentRpc("agent.getMessageBlock", p, id);
            }
            case "subscribe" -> {
                List<String> types = optVecStr(a, "eventTypes");
                if (types == null || types.isEmpty()) {
                    throw new HostError("eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" " + "or specific types like \"file:changed\". Agent events are not subscribable — use " + "ws.agent.watch(agentId) instead.");
                }
                Boolean excludeSelf = a.get("excludeSelf") instanceof Boolean b ? b : null;
                Long window = a.get("batchWindow") instanceof Long l ? l : null;
                Map<String, Object> v;
                try {
                    v = runtime.subscriptions.subscribe(session.workspaceId, session.id, types, excludeSelf, window);
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "unsubscribe" -> {
                String id = reqStr(a, "subscriptionId", "subscriptionId is required");
                if (!runtime.subscriptions.unsubscribe(id)) {
                    throw new HostError("internal error: Subscription not found");
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("subscriptionId", id);
                return out;
            }
            case "create" -> {
                checkOptions(a, "ws.agent.create", CREATE_OPTIONS);
                var input = (Map<String, Object>) Json.parse(Json.write(a));
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> Boolean.TRUE.equals(input.get("topLevel")) ? createTopLevel(input) : createChild(input));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                insertAgentLinks(session.workspaceId, v);
                var where = new LinkedHashMap<String, Object>();
                where.put("target", "local");
                v.put("runsOn", where);
                return v;
            }
            case "delegate" -> {
                checkOptions(a, "ws.agent.delegate", DELEGATE_OPTIONS);
                if (a.get("tasks") instanceof List<?> entries) {
                    for (Object e : entries) {
                        if (e instanceof Map<?, ?> m) {
                            String misplaced = misplacedMember(m);
                            if (misplaced != null) {
                                throw new HostError(misplaced);
                            }
                        }
                        if (!(e instanceof String) && !(e instanceof Map<?, ?> m2 && m2.get("taskNoteId") instanceof String)) {
                            throw new HostError("tasks entries must be task note id strings or { taskNoteId, specialist?, " + "model?, provider?, reasoningEffort?, placement? } objects, got: " + Json.write(e));
                        }
                    }
                }
                var input = (Map<String, Object>) Json.parse(Json.write(a));
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.delegate(session.workspaceId, input, session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                insertAgentLinks(session.workspaceId, v);
                if (v.get("agentId") instanceof String) {
                    var where = new LinkedHashMap<String, Object>();
                    where.put("target", "local");
                    v.put("runsOn", where);
                }
                return v;
            }
            case "send" -> {
                String target = reqStr(a, "agentId", "agentId is required");
                String message = reqStr(a, "message", "message is required");
                boolean replacePending = a.get("replacePending") instanceof Boolean b && b;
                String priority = optStr(a, "priority");
                if (priority == null) {
                    priority = "interrupt";
                } else if (priority.equals("queue")) {
                    priority = "normal";
                }
                if (callerRetired()) {
                    throw new HostError("host: this agent session is retired — the session is inert and no further " + "workspace_api calls run (only the user can restore it via agent.restore)");
                }
                String messageId = "user-msg-" + UUID.randomUUID();
                String pendingId = null;
                var refusal = pendingSendRefusal(target);
                if (refusal != null) {
                    if (!replacePending) {
                        return refusal;
                    }
                    pendingId = (String) refusal.get("pendingMessageId");
                }
                Object metadata = a.get("messageMetadata");
                String fprio = priority;
                Map<String, Object> result;
                try {
                    result = CallerAgent.runAs(
                            session.id,
                            () -> runtime.service.sendFromAgent(session.workspaceId, target, message, messageId, fprio, metadata,
                                    session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                Map<String, Object> replaceReport = null;
                if (replacePending) {
                    if (pendingId != null) {
                        boolean removed = runtime.service.removeOwnedQueued(target, pendingId, session.id);
                        replaceReport = new LinkedHashMap<>();
                        replaceReport.put("replaced", removed);
                        replaceReport.put(removed ? "replacedMessageId" : "replaceOutcome", removed ? pendingId : "drained");
                    } else {
                        replaceReport = new LinkedHashMap<>();
                        replaceReport.put("replaced", false);
                        replaceReport.put("replaceOutcome", "none");
                    }
                }
                String sub = runtime.watches == null ? null : runtime.watches.senderWatch(session.workspaceId, session.id, target);
                if (sub != null) {
                    result.put("subscriptionId", sub);
                    result.put("message", "You will be notified when the agent responds.");
                }
                result.putIfAbsent("ok", true);
                result.put("agentId", target);
                result.putIfAbsent("messageId", messageId);
                String delivery = deliveryOutcome(result);
                if (delivery != null) {
                    result.put("delivery", delivery);
                }
                if (replaceReport != null) {
                    result.putAll(replaceReport);
                }
                return result;
            }
            case "sendToTask" -> {
                String taskNoteId = reqStr(a, "taskNoteId", "taskNoteId is required");
                String message = reqStr(a, "message", "message is required");
                boolean replacePending = a.get("replacePending") instanceof Boolean b && b;
                String priority = optStr(a, "priority");
                if (priority == null) {
                    priority = "interrupt";
                } else if (priority.equals("queue")) {
                    priority = "normal";
                }
                if (callerRetired()) {
                    throw new HostError("host: this agent session is retired — the session is inert and no further " + "workspace_api calls run (only the user can restore it via agent.restore)");
                }
                String guardTarget = null;
                String pendingId = null;
                try {
                    guardTarget = runtime.service.firstAssignee(session.workspaceId, taskNoteId);
                } catch (RpcException e) {
                    guardTarget = null;
                }
                if (guardTarget != null) {
                    var refusal = pendingSendRefusal(guardTarget);
                    if (refusal != null) {
                        if (!replacePending) {
                            refusal.put("taskNoteId", taskNoteId);
                            return refusal;
                        }
                        pendingId = (String) refusal.get("pendingMessageId");
                    } else {
                        guardTarget = null;
                    }
                }
                Object metadata = a.get("messageMetadata");
                String messageId = "user-msg-" + UUID.randomUUID();
                String fprio = priority;
                Map<String, Object> result;
                try {
                    result = CallerAgent.runAs(
                            session.id,
                            () -> runtime.service.sendToTask(session.workspaceId, taskNoteId, message, messageId, fprio, metadata,
                                    session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                String target = result.get("agentId") instanceof String t ? t : null;
                Map<String, Object> replaceReport = null;
                if (replacePending) {
                    replaceReport = new LinkedHashMap<>();
                    if (pendingId != null && guardTarget != null && guardTarget.equals(target)) {
                        boolean removed = runtime.service.removeOwnedQueued(target, pendingId, session.id);
                        replaceReport.put("replaced", removed);
                        replaceReport.put(removed ? "replacedMessageId" : "replaceOutcome", removed ? pendingId : "drained");
                    } else if (pendingId != null && guardTarget != null) {
                        replaceReport.put("replaced", false);
                        replaceReport.put("replaceOutcome", "reassigned");
                    } else {
                        replaceReport.put("replaced", false);
                        replaceReport.put("replaceOutcome", "none");
                    }
                }
                if (target != null && runtime.watches != null) {
                    String sub = runtime.watches.senderWatch(session.workspaceId, session.id, target);
                    if (sub != null) {
                        result.put("subscriptionId", sub);
                        result.put("message", "You will be notified when the agent responds.");
                    }
                }
                result.putIfAbsent("ok", true);
                result.put("taskNoteId", taskNoteId);
                String delivery = deliveryOutcome(result);
                if (delivery != null) {
                    result.put("delivery", delivery);
                }
                if (replaceReport != null) {
                    result.putAll(replaceReport);
                }
                return result;
            }
            case "wakeOrCreate" -> {
                String taskNoteId = reqStr(a, "taskNoteId", "taskNoteId is required");
                String context = reqStr(a, "contextMessage", "contextMessage is required");
                var depthRow = runtime.store.tx(db -> runtime.store.rows(db, "SELECT delegation_depth FROM agent_session WHERE id = ? AND workspace_id = ?",
                        session.id, session.workspaceId));
                long depth = !depthRow.isEmpty() && depthRow.getFirst().get("delegation_depth") instanceof Number d
                        ? d.longValue()
                        : 0;
                if (!depthRow.isEmpty() && depth >= AgentService.MAX_DELEGATION_DEPTH) {
                    throw new HostError("Cannot delegate task: maximum delegation depth (" + AgentService.MAX_DELEGATION_DEPTH + ") reached. You are at depth " + depth + ". Please complete this task directly instead of delegating further.");
                }
                Map<String, Object> create = null;
                Object options = a.get("options");
                if (options != null) {
                    if (!(options instanceof Map<?, ?> om)) {
                        throw new HostError("wakeOrCreate options must be an object");
                    }
                    for (Object k : om.keySet()) {
                        if (!"create".equals(k)) {
                            throw new HostError("wakeOrCreate options accept only `create`, not `" + k + "`");
                        }
                    }
                    if (om.get("create") instanceof Map<?, ?> cm) {
                        checkOptions(cm, "wakeOrCreate options.create", AgentService.WAKE_CREATE_OPTIONS);
                        create = (Map<String, Object>) Json.parse(Json.write(cm));
                    } else if (om.get("create") != null) {
                        throw new HostError("invalid wakeOrCreate options.create: invalid type: " + Json.write(om.get("create")) + ", expected struct AgentWakeCreateOptions");
                    }
                }
                Object metadata = a.get("messageMetadata");
                String model = optStr(a, "model");
                String effort = optStr(a, "reasoningEffort");
                var fcreate = create;
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(
                            session.id,
                            () -> runtime.service.wakeOrCreate(session.workspaceId, taskNoteId, context, model, effort, metadata,
                                    fcreate, session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                v.put("taskNoteId", taskNoteId);
                insertAgentLinks(session.workspaceId, v);
                if (v.get("agentId") instanceof String) {
                    var where = new LinkedHashMap<String, Object>();
                    where.put("target", "local");
                    v.put("runsOn", where);
                }
                return v;
            }
            case "stop", "delete" -> {
                boolean delete = method.equals("delete");
                checkOptions(a, "ws.agent." + method,
                        delete ? List.of("agentId") : List.of("agentId", "reason"));
                String target = reqStr(a, "agentId", "agentId is required");
                String reason = optStrStrict(a, "reason");
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.endDescendant(session.id, target, delete, reason));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "retire" -> {
                for (Object k : a.keySet()) {
                    if (!"reason".equals(k)) {
                        throw new HostError("ws.agent.retire: unknown option `" + k + "`");
                    }
                }
                Object rawReason = a.get("reason");
                if (rawReason != null && !(rawReason instanceof String)) {
                    throw new HostError("ws.agent.retire: reason must be a string");
                }
                String reason = rawReason instanceof String s && !s.isEmpty()
                        ? s
                        : null;
                String trimmed = reason == null ? null : reason.trim();
                if (trimmed != null && !trimmed.isEmpty()) {
                    if (looksLikeAgentId(trimmed) || trimmed.equals(session.id) || agentExistsInWorkspace(trimmed)) {
                        throw new HostError(retireAgentIdReasonError(trimmed));
                    }
                }
                var p = wsParams();
                p.put("agentId", session.id);
                if (reason != null) {
                    p.put("reason", reason);
                }
                var v = (Map<String, Object>) agentRpc("agent.retire", p, session.id);
                var out = new LinkedHashMap<String, Object>(v);
                out.putIfAbsent("ok", true);
                out.put("agentId", session.id);
                out.put("retired", true);
                if (reason != null) {
                    out.put("reason", reason);
                }
                return out;
            }
            case "retireChild" -> {
                for (Object k : a.keySet()) {
                    if (!"agentId".equals(k) && !"reason".equals(k)) {
                        throw new HostError("ws.agent.retireChild: unknown option `" + k + "`");
                    }
                }
                String target = reqStr(a, "agentId", "agentId is required");
                if (target.trim().isEmpty()) {
                    throw new HostError("agentId is required");
                }
                Object rawReason = a.get("reason");
                if (rawReason != null && !(rawReason instanceof String)) {
                    throw new HostError("ws.agent.retireChild: reason must be a string");
                }
                String reason = rawReason instanceof String s && !s.isEmpty()
                        ? s
                        : null;
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.retireChild(session.id, target, reason));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                var out = new LinkedHashMap<String, Object>(v);
                out.putIfAbsent("ok", true);
                out.put("agentId", target);
                out.put("retired", true);
                if (reason != null) {
                    out.put("reason", reason);
                }
                return out;
            }
            case "removeQueuedMessage" -> {
                String target = reqStr(a, "agentId", "agentId is required");
                String messageId = reqStr(a, "messageId", "messageId is required");
                var gp = wsParams();
                gp.put("agentId", target);
                agentRpc("agent.get", gp, target);
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.removeOwnedQueuedOp(target, messageId, session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                v.put("agentId", target);
                return v;
            }
            case "listSpecialists" -> {
                var p = wsParams();
                p.put("includeProject", true);
                var r = (Map<String, Object>) rpc("specialist.list", p);
                if (!(r.get("specialists") instanceof List<?> specs)) {
                    throw new HostError("specialist.list returned invalid shape");
                }
                var out = new ArrayList<Object>();
                for (Object o : specs) {
                    out.add(projectSpecialistRow((Map<String, Object>) o));
                }
                return out;
            }
            case "resolveBlocker" -> {
                String reason = reqStr(a, "reason", "reason is required");
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.resolveBlocker(session.workspaceId, session.id, reason));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "machineModels" -> {
                var remote = runtime.service.remoteAgents;
                if (remote == null) {
                    throw new HostError("host: unknown method `agent.machineModels`");
                }
                var params = new LinkedHashMap<String, Object>();
                for (String k : List.of("nodeId", "provider", "model")) {
                    if (a.get(k) != null) {
                        params.put(k, a.get(k));
                    }
                }
                try {
                    return remote.machines().models(params);
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "diagnostics" -> {
                Long stale = a.get("staleRespondingAfterMs") instanceof Long l ? l : null;
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(
                            session.id,
                            () -> new AgentDiagnostics(runtime.store, runtime.service, runtime).run(session.workspaceId, a.get("agentId") instanceof String s ? s : null,
                                    a.get("taskNoteId") instanceof String t ? t : null, stale, null));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "snapshot" -> {
                var me = runtime.service.load(session.id);
                if (me == null || !me.workspaceId.equals(session.workspaceId)) {
                    throw new HostError("not found: agent session " + session.id);
                }
                return runtime.agentSnapshot(me);
            }
            case "requestDiscussion", "reportBlocker" -> {
                String reason = reqStr(a, "reason", "reason is required");
                String kind = method.equals("reportBlocker") ? "blocker" : "discussion";
                Map<String, Object> v;
                try {
                    // The daemon's provider-stall blocker prefixes are reserved (intent#7182).
                    if (AgentRuntime.isDaemonStallBlockerReason(reason.strip())) {
                        throw RpcException.invalidParams("invalid params: reason uses a prefix reserved for daemon-raised provider-stall blockers");
                    }
                    v = CallerAgent.runAs(session.id, () -> runtime.service.requestAttention(session.workspaceId, kind, reason, session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "reportToParent" -> {
                if (!a.containsKey("report")) {
                    throw new HostError("report is required");
                }
                Object report = a.get("report");
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.service.reportToParent(session.workspaceId, report, session.id));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "watch" -> {
                String target = reqStr(a, "agentId", "agentId is required");
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.watches.watch(session.workspaceId, session.id, target));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "unwatch" -> {
                String sub = optStr(a, "subscriptionId");
                String target = optStr(a, "agentId");
                if (sub != null && sub.isEmpty()) {
                    sub = null;
                }
                if (target != null && target.isEmpty()) {
                    target = null;
                }
                if (sub == null && target == null) {
                    throw new HostError("subscriptionId or agentId is required");
                }
                String fsub = sub;
                String ftarget = target;
                Map<String, Object> v;
                try {
                    v = CallerAgent.runAs(session.id, () -> runtime.watches.unwatch(session.id, fsub, ftarget));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            default -> throw new HostError("host: unknown method `agent." + method + "`");
        }
    }

    // ---- ws.workspace.* (bindings/workspace.rs) --------------------------------------------------

    static final int WORKSPACE_STATUS_MESSAGE_MAX_LENGTH = 500;

    private Map<String, Object> workspaceRow(String id) {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT id, title, status, status_message, " + "status_image_asset_id, branch, repository_name, tags, plain_folder, parent_workspace_id, path, " + "worktree_path, repository_path, created_at FROM workspace WHERE id = ?",
                id));
        return rows.isEmpty() ? null : rows.getFirst();
    }

    private static Map<String, Object> relativeRow(Map<String, Object> w) {
        String title = SkillService.rustTrim(String.valueOf(w.get("title") == null ? "" : w.get("title")));
        var row = new LinkedHashMap<String, Object>();
        row.put("id", w.get("id"));
        row.put("title", title.isEmpty() ? "Untitled" : title);
        row.put("status", w.get("status"));
        String[] links = workspaceLinks((String) w.get("id"), (String) row.get("title"));
        row.put("link", links[0]);
        row.put("markdownLink", links[1]);
        return row;
    }

    /** {@code insert_workspace_links} on every search match. */
    @SuppressWarnings("unchecked")
    static void insertWorkspaceLinks(Map<String, Object> result) {
        if (result.get("matches") instanceof List<?> rows) {
            for (Object o : rows) {
                var row = (Map<String, Object>) o;
                if (row.get("id") instanceof String id && row.get("title") instanceof String title) {
                    String[] links = workspaceLinks(id, title);
                    row.put("link", links[0]);
                    row.put("markdownLink", links[1]);
                }
            }
        }
    }

    static String[] workspaceLinks(String id, String title) {
        String link = "intent://local/workspace/" + id;
        String label = SkillService.rustTrim(title).isEmpty() ? "Untitled" : title;
        return new String[] {link, markdownLink(label, link)};
    }

    private List<Object> visibleChildren(String parentId) {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT id, title, status FROM workspace WHERE " + "parent_workspace_id = ? AND status != 'Deleted' ORDER BY created_at, id", parentId));
        var out = new ArrayList<Object>();
        for (var r : rows) {
            out.add(relativeRow(r));
        }
        return out;
    }

    /**
     * {@code workspace_setup_status_resolved}: the live state, else the latest
     * setup events.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> setupStatus(String ws) {
        Map<String, Object> live = runtime.setupState == null ? null : runtime.setupState.apply(ws);
        if (live != null && !"unknown".equals(live.get("state"))) {
            return new LinkedHashMap<>(live);
        }
        var started = runtime.store.tx(db -> runtime.store.rows(db, "SELECT timestamp, data_json FROM event WHERE " + "workspace_id = ? AND event_type = 'workspace:setup:started' ORDER BY timestamp DESC LIMIT 1", ws));
        var completed = runtime.store.tx(db -> runtime.store.rows(db, "SELECT timestamp, data_json FROM event WHERE " + "workspace_id = ? AND event_type = 'workspace:setup:completed' ORDER BY timestamp DESC LIMIT 1",
                ws));
        Map<String, Object> s0 = started.isEmpty() ? null : started.getFirst();
        Map<String, Object> c0 = completed.isEmpty() ? null : completed.getFirst();
        if (s0 != null && c0 != null && String.valueOf(s0.get("timestamp")).compareTo(String.valueOf(c0.get("timestamp"))) > 0) {
            c0 = null;
        }
        var out = new LinkedHashMap<String, Object>();
        if (s0 == null && c0 == null) {
            out.put("state", "unknown");
            return out;
        }
        if (c0 == null) {
            out.put("state", "failed");
        } else if (s0 == null) {
            out.put("state", "skipped");
        } else {
            Map<String, Object> data = c0.get("data_json") instanceof String dj && Json.parse(dj) instanceof Map<?, ?> m
                    ? (Map<String, Object>) m
                    : Map.of();
            Long code = data.get("exitCode") instanceof Long l && l >= 0
                    ? l
                    : null;
            out.put("state",
                    Boolean.TRUE.equals(data.get("ranScript")) && Long.valueOf(0).equals(code)
                            ? "completed"
                            : "failed");
            if (code != null) {
                out.put("exitCode", code);
            }
        }
        if (s0 != null) {
            out.put("startedAt", s0.get("timestamp"));
        }
        if (c0 != null) {
            out.put("finishedAt", c0.get("timestamp"));
        }
        return out;
    }

    private void chiefGuard(String method) {
        if (WorkspaceService.CHIEF_ID.equals(session.workspaceId)) {
            throw new HostError("ws.workspace." + method + " is not available in the Assistant workspace");
        }
    }

    @SuppressWarnings("unchecked")
    private Object workspace(String method, Map<?, ?> a) {
        String ws = session.workspaceId;
        switch (method) {
            case "retrySetup" -> {
                // A remote agent's own retry, forwarded from its machine (nodeProtocol 22).
                var p = new LinkedHashMap<String, Object>();
                p.put("workspaceId", ws);
                p.put("agentId", session.id);
                try {
                    return CallerAgent.runAs(session.id, () -> runtime.router.call("agent.retrySetup", p, null));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "info" -> {
                var w = workspaceRow(ws);
                if (w == null && !WorkspaceService.CHIEF_ID.equals(ws)) {
                    throw new HostError("not found: workspace " + ws);
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("id", ws);
                out.put("path", workspacePath());
                return out;
            }
            case "details" -> {
                var w = workspaceRow(ws);
                var out = new LinkedHashMap<String, Object>();
                if (w == null) {
                    out.put("id", ws);
                    out.put("title", "(untitled)");
                    out.put("hasTitle", false);
                    out.put("status", "Active");
                    out.put("statusMessage", null);
                    out.put("statusImageAssetId", null);
                    out.put("branch", null);
                    out.put("repositoryName", null);
                    out.put("tags", new ArrayList<>());
                    out.put("setupStatus", setupStatus(ws));
                    return out;
                }
                String title = SkillService.rustTrim(w.get("title") == null ? "" : String.valueOf(w.get("title")));
                String statusMessage = w.get("status_message") instanceof String sm ? SkillService.rustTrim(sm) : "";
                out.put("id", w.get("id"));
                out.put("title", title.isEmpty() ? "(untitled)" : title);
                out.put("hasTitle", !title.isEmpty() && !title.equals(ws));
                out.put("status", w.get("status"));
                out.put("statusMessage", statusMessage.isEmpty() ? null : statusMessage);
                out.put("statusImageAssetId", w.get("status_image_asset_id"));
                if (!(w.get("plain_folder") instanceof Number pf && pf.longValue() != 0)) {
                    out.put("branch", w.get("branch"));
                }
                out.put("repositoryName", w.get("repository_name"));
                out.put("tags",
                        w.get("tags") instanceof String t && Json.parse(t) instanceof List<?> l
                                ? l
                                : new ArrayList<>());
                out.put("setupStatus", setupStatus(ws));
                Map<String, Object> parent = null;
                if (w.get("parent_workspace_id") instanceof String pid) {
                    var pr = workspaceRow(pid);
                    if (pr != null && !"Deleted".equals(pr.get("status"))) {
                        parent = relativeRow(pr);
                    }
                }
                out.put("parent", parent);
                out.put("children", visibleChildren(ws));
                var siblings = new ArrayList<Object>();
                if (parent != null) {
                    for (Object o : visibleChildren((String) parent.get("id"))) {
                        if (!ws.equals(((Map<String, Object>) o).get("id"))) {
                            siblings.add(o);
                        }
                    }
                }
                out.put("siblings", siblings);
                return out;
            }
            case "setTitle" -> {
                String title = reqStr(a, "title", "title is required");
                String trimmed = SkillService.rustTrim(title);
                if (trimmed.isEmpty()) {
                    throw new HostError("title is required");
                }
                for (Object k : a.keySet()) {
                    if (!"title".equals(k) && !"userRequested".equals(k)) {
                        throw new HostError("unknown setTitle option `" + k + "`; the only option is userRequested");
                    }
                }
                Object ur = a.get("userRequested");
                if (ur != null && !(ur instanceof Boolean)) {
                    throw new HostError("invalid params: `userRequested` must be a boolean");
                }
                boolean userRequested = Boolean.TRUE.equals(ur);
                var w = workspaceRow(ws);
                if (w == null) {
                    throw new HostError("not found: workspace " + ws);
                }
                String existing = SkillService.rustTrim(w.get("title") == null ? "" : String.valueOf(w.get("title")));
                var out = new LinkedHashMap<String, Object>();
                if (!userRequested && !existing.isEmpty() && !existing.equals(ws)) {
                    out.put("ok", true);
                    out.put("skipped", true);
                    out.put("title", existing);
                    out.put("branch", w.get("branch"));
                    out.put("hint", "The workspace already has a title. Only if the user explicitly asked to rename it, " + "call setTitle(title, { userRequested: true }).");
                    return out;
                }
                var p = wsParams();
                p.put("title", trimmed);
                var r = (Map<String, Object>) rpc("workspace.update", p);
                var updated = r.get("workspace") instanceof Map<?, ?> uw ? (Map<String, Object>) uw : r;
                out.put("ok", true);
                out.put("title", updated.get("title"));
                out.put("branch", updated.get("branch"));
                return out;
            }
            case "setStatusMessage" -> {
                Object raw = a.get("statusMessage");
                if (raw != null && !(raw instanceof String)) {
                    throw new HostError("statusMessage must be a string or null");
                }
                String trimmed = SkillService.rustTrim(raw == null ? "" : (String) raw);
                if (trimmed.codePointCount(0, trimmed.length()) > WORKSPACE_STATUS_MESSAGE_MAX_LENGTH) {
                    throw new HostError("statusMessage must be " + WORKSPACE_STATUS_MESSAGE_MAX_LENGTH + " characters or fewer");
                }
                Object dn = a.get("done");
                if (dn != null && !(dn instanceof Boolean)) {
                    throw new HostError("invalid params: `done` must be a boolean");
                }
                boolean done = Boolean.TRUE.equals(dn);
                var p = wsParams();
                p.put("statusMessage", trimmed);
                p.put("workDone", done && !trimmed.isEmpty());
                var r = (Map<String, Object>) rpc("workspace.update", p);
                var updated = r.get("workspace") instanceof Map<?, ?> uw ? (Map<String, Object>) uw : r;
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("statusMessage", updated.get("statusMessage"));
                out.put("workDone", Boolean.TRUE.equals(updated.get("workDone")));
                return out;
            }
            case "setAgentName" -> {
                String name = reqStr(a, "name", "name is required");
                var p = wsParams();
                p.put("agentId", session.id);
                p.put("name", name);
                p.put("skipIfExplicitlySet", true);
                return agentRpc("agent.rename", p, session.id);
            }
            case "getPrimaryClient" -> {
                var r = (Map<String, Object>) rpc("workspace.getPrimaryClient", wsParams());
                return r.get("primaryClient");
            }
            case "setPrimaryClient" -> {
                chiefGuard("setPrimaryClient");
                if (!a.containsKey("clientId")) {
                    throw new HostError("clientId is required: pass a non-empty clientId string to pin or null to clear");
                }
                Object raw = a.get("clientId");
                String clientId;
                if (raw == null) {
                    clientId = null;
                } else if (raw instanceof String s && !s.trim().isEmpty()) {
                    clientId = s;
                } else {
                    throw new HostError("clientId must be a non-empty string or null");
                }
                var p = wsParams();
                p.put("clientId", clientId);
                var r = (Map<String, Object>) rpc("workspace.setPrimaryClient", p);
                return r.get("primaryClient");
            }
            case "archive" -> {
                chiefGuard("archive");
                var r = (Map<String, Object>) rpc("agent.list", wsParams());
                var blocking = new ArrayList<String>();
                for (Object o : (List<Object>) r.get("agents")) {
                    var ag = (Map<String, Object>) o;
                    if (session.id.equals(ag.get("id"))) {
                        continue;
                    }
                    boolean running = Boolean.TRUE.equals(ag.get("isResponding")) || List.of("pending", "active", "Processing", "Waiting").contains(ag.get("status"));
                    if (running) {
                        blocking.add(ag.get("name") + " (" + ag.get("id") + ")");
                    }
                }
                if (!blocking.isEmpty()) {
                    throw new HostError("Cannot archive: "
                            + blocking.size()
                            + " other agent(s) running or queued in this "
                            + "workspace: "
                            + String.join(", ", blocking)
                            + ". Wait for them to finish or stop them first.");
                }
                var ar = (Map<String, Object>) rpc("workspace.archive", wsParams());
                var updated = ar.get("workspace") instanceof Map<?, ?> uw ? (Map<String, Object>) uw : ar;
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("status", updated.get("status"));
                out.put("archivedAt", updated.get("archivedAt"));
                return out;
            }
            case "unarchive" -> {
                chiefGuard("unarchive");
                var ur2 = (Map<String, Object>) rpc("workspace.unarchive", wsParams());
                var updated = ur2.get("workspace") instanceof Map<?, ?> uw ? (Map<String, Object>) uw : ur2;
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("status", updated.get("status"));
                return out;
            }
            case "setStatusImage" -> {
                chiefGuard("setStatusImage");
                if (!a.containsKey("image")) {
                    throw new HostError("image is required: pass { data, mimeType, originalName? } to set or null to clear");
                }
                Object image = a.get("image");
                var out = new LinkedHashMap<String, Object>();
                if (image == null) {
                    var p = wsParams();
                    p.put("statusImageAssetId", null);
                    rpc("workspace.update", p);
                    out.put("ok", true);
                    out.put("statusImageAssetId", null);
                    return out;
                }
                if (!(image instanceof Map<?, ?> img)) {
                    throw new HostError("image must be an object { data, mimeType, originalName? } or null");
                }
                if (!(img.get("data") instanceof String data) || SkillService.rustTrim(data).isEmpty()) {
                    throw new HostError("image.data (base64) is required");
                }
                if (!(img.get("mimeType") instanceof String mime) || SkillService.rustTrim(mime).isEmpty()) {
                    throw new HostError("image.mimeType is required");
                }
                if (!mime.startsWith("image/")) {
                    throw new HostError("image.mimeType must be an image/* type, got `" + mime + "`");
                }
                var sp = wsParams();
                sp.put("data", data);
                sp.put("mimeType", mime);
                putOpt(sp, "originalName", img.get("originalName") instanceof String on ? on : null);
                var saved = (Map<String, Object>) rpc("note.saveAsset", sp);
                var up = wsParams();
                up.put("statusImageAssetId", saved.get("assetId"));
                rpc("workspace.update", up);
                out.put("ok", true);
                out.put("statusImageAssetId", saved.get("assetId"));
                out.put("url", saved.get("url"));
                return out;
            }
            case "context" -> throw new HostError("ws.workspace.context is not yet available in this daemon port");
            case "timeline" -> throw new HostError("ws.workspace.timeline is not yet available in this daemon port");
            case "referenceDocs" -> throw new HostError("ws.workspace.referenceDocs is not yet available in this daemon port");
            case "emitNotification" -> throw new HostError("ws.workspace.emitNotification is not yet available in this daemon port");
            default -> throw new HostError("host: unknown method `workspace." + method + "`");
        }
    }

    // ---- assets (bindings/note.rs read_asset / save_asset) -----------------------------------------

    static final List<String> SUPPORTED_ASSET_MIME_TYPES = List.of(
            "image/png",
            "image/jpeg",
            "image/jpg",
            "image/gif",
            "image/webp",
            "image/svg+xml",
            "image/bmp",
            "image/tiff",
            "video/mp4",
            "video/webm");

    @SuppressWarnings("unchecked")
    private Map<String, Object> saveAsset(Map<?, ?> a) {
        String data = reqStr(a, "data", null);
        String mimeType = reqStr(a, "mimeType", null);
        if (!SUPPORTED_ASSET_MIME_TYPES.contains(mimeType)) {
            throw new HostError("mimeType must be one of: " + String.join(", ", SUPPORTED_ASSET_MIME_TYPES));
        }
        var p = wsParams();
        p.put("data", data);
        p.put("mimeType", mimeType);
        putOpt(p, "originalName", optStr(a, "originalName"));
        return (Map<String, Object>) rpc("note.saveAsset", p);
    }

    /**
     * {@code read_asset}: raster images also become a native MCP image block
     * ({@code __mcpContentItems}).
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> readAsset(Map<?, ?> a) {
        String asset = reqStr(a, "asset", "Asset ID or URL is required");
        var p = wsParams();
        p.put("asset", asset);
        var r = new LinkedHashMap<String, Object>((Map<String, Object>) rpc("note.readAsset", p));
        String mime = switch (String.valueOf(r.get("mimeType"))) {
            case "image/png" -> "image/png";
            case "image/jpeg", "image/jpg" -> "image/jpeg";
            case "image/gif" -> "image/gif";
            case "image/webp" -> "image/webp";
            default -> null;
        };
        if (mime != null) {
            var meta = new LinkedHashMap<String, Object>();
            meta.put("assetId", r.get("assetId"));
            meta.put("mimeType", mime);
            meta.put("sizeKb", r.get("sizeKb"));
            var text = new LinkedHashMap<String, Object>();
            text.put("type", "text");
            text.put("text", Json.write(meta));
            var image = new LinkedHashMap<String, Object>();
            image.put("type", "image");
            image.put("mimeType", mime);
            image.put("data", r.get("data"));
            r.put("__mcpContentItems", new ArrayList<Object>(List.of(text, image)));
        }
        return r;
    }

    // ---- ws.git.* (bindings/git.rs) --------------------------------------------------------------

    /**
     * {@code ws.git.commit} and {@code listRoots}. Without a {@code files}
     * list the commit takes the paths attributed to the agent (intentd's
     * auto-commit attribution, in {@code GitService}).
     */
    @SuppressWarnings("unchecked")
    private Object git(String method, Map<?, ?> a) {
        switch (method) {
            case "commit" -> {
                String message = reqStr(a, "message", "message is required");
                var p = wsParams();
                p.put("message", message);
                List<String> files = optVecStr(a, "files");
                if (files != null) {
                    p.put("files", new ArrayList<Object>(files));
                }
                if (a.get("userRequested") instanceof Boolean b) {
                    p.put("userRequested", b);
                }
                String root = optStr(a, "gitRootId");
                if (root != null && !SkillService.rustTrim(root).isEmpty()) {
                    p.put("gitRootId", root);
                }
                var r = (Map<String, Object>) rpc("git.agentCommit", p);
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("hash", r.get("hash"));
                out.put("files", r.get("files"));
                out.put("fileCount", r.get("fileCount"));
                if (r.get("pushed") != null) {
                    out.put("pushed", r.get("pushed"));
                }
                return out;
            }
            case "listRoots" -> {
                var r = (Map<String, Object>) rpc("gitRoot.list", wsParams());
                return r.get("gitRoots") != null ? r.get("gitRoots") : new ArrayList<>();
            }
            case "registerRoot" -> {
                String path = reqStr(a, "path", "path is required");
                var g = runtime.service == null ? null : runtime.service.git;
                if (g == null) {
                    throw new HostError("git roots are not available");
                }
                return g.registerRoot(session.workspaceId, path, session.id);
            }
            case "unregisterRoot" -> {
                String path = reqStr(a, "path", "path is required");
                var g = runtime.service == null ? null : runtime.service.git;
                if (g == null) {
                    throw new HostError("git roots are not available");
                }
                return g.unregisterRoot(session.workspaceId, path);
            }
            default -> throw new HostError("host: unknown method `git." + method + "`");
        }
    }

    // ---- ws.file.* (bindings/file.rs) ------------------------------------------------------------

    /**
     * {@code ws.file.*} over the file RPCs (whole-file reads, like the
     * binding), {@code getAttachment} (a copy into the agent's checkout, from
     * the backend for a remote agent) and {@code pull}.
     */
    private Object file(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "read" -> {
                p.put("path", reqStr(a, "path", "path is required"));
                return rpc("file.read", p);
            }
            case "write" -> {
                p.put("path", reqStr(a, "path", "path and content are required"));
                p.put("content", reqStr(a, "content", "path and content are required"));
                Object out = rpc("file.write", p);
                trackMutation((String) p.get("path"), "modify");
                return out;
            }
            case "list" -> {
                String path = optStr(a, "path");
                p.put("path", path == null ? "." : path);
                return rpc("file.list", p);
            }
            case "delete", "mkdir" -> {
                p.put("path", reqStr(a, "path", "path is required"));
                Object out = rpc("file." + method, p);
                if (method.equals("delete")) {
                    trackMutation((String) p.get("path"), "delete");
                }
                return out;
            }
            case "rename" -> {
                p.put("oldPath", reqStr(a, "oldPath", "Both oldPath and newPath are required"));
                p.put("newPath", reqStr(a, "newPath", "Both oldPath and newPath are required"));
                Object out = rpc("file.rename", p);
                String oldPath = (String) p.get("oldPath");
                String newPath = (String) p.get("newPath");
                Path root = workspaceRoot();
                if (root != null && Files.isDirectory(root.resolve(newPath))) {
                    try (var walk = Files.walk(root.resolve(newPath))) {
                        for (var f : walk.filter(Files::isRegularFile).toList()) {
                            String rel = root.resolve(newPath)
                                             .relativize(f)
                                             .toString();
                            trackMutation(oldPath + "/" + rel, "delete");
                            trackMutation(newPath + "/" + rel, "create");
                        }
                    } catch (IOException | RuntimeException e) {
                        // best-effort attribution
                    }
                } else {
                    trackMutation(oldPath, "delete");
                    trackMutation(newPath, "create");
                }
                return out;
            }
            case "getAttachment" -> {
                String attachmentId = reqStr(a, "attachmentId", "attachmentId is required");
                try {
                    return getAttachment(attachmentId, optStr(a, "destDir"));
                } catch (RpcException e) {
                    boolean notFound = e.data() instanceof Map<?, ?> d && "not-found".equals(d.get("code"));
                    throw new HostError(notFound ? "not found: " + e.getMessage() : errorText(e));
                }
            }
            case "publish" -> {
                String relPath = reqStr(a, "path", "path is required");
                return publishFile(relPath, optStr(a, "originalName"), optStr(a, "mimeType"));
            }
            case "pull" -> {
                String from = reqStr(a, "fromAgentId", "fromAgentId and path are required");
                String path = reqStr(a, "path", "fromAgentId and path are required");
                String to = optStr(a, "to");
                try {
                    var out = runtime.service.pulls.pullHere(session.workspaceId, session.id, from, path, to);
                    trackMutation(String.valueOf(out.get("path")), "create");
                    return out;
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            default -> throw new HostError("host: unknown method `file." + method + "`");
        }
    }

    // ---- frame context ---------------------------------------------------------------------------

    private Map<String, Object> publishFile(String relPath, String originalName, String mimeType) {
        Path wsRoot = workspaceRoot();
        if (wsRoot == null) {
            throw new HostError("workspace has no folder");
        }
        Path root;
        Path target;
        try {
            root = wsRoot.toRealPath();
            Path raw = Path.of(relPath);
            if (raw.isAbsolute()) {
                throw new HostError("path must be relative to the workspace root");
            }
            target = root.resolve(raw).toRealPath();
            if (!target.startsWith(root) || !Files.isRegularFile(target)) {
                throw new HostError("file not found in workspace: " + relPath);
            }
            long size = Files.size(target);
            if (size > 50L * 1024 * 1024) {
                throw new HostError("file exceeds the 50 MiB publish limit");
            }
            byte[] bytes = Files.readAllBytes(target);
            String fileName = originalName != null && !originalName.isBlank()
                    ? originalName.strip()
                    : target.getFileName().toString();
            String mime = mimeType != null && !mimeType.isBlank()
                    ? mimeType.strip()
                    : AssetService.mimeFromExtension(fileName);
            String b64 = Base64.getEncoder().encodeToString(bytes);
            var sp = new LinkedHashMap<String, Object>();
            sp.put("workspaceId", session.workspaceId);
            sp.put("data", b64);
            sp.put("mimeType", mime);
            sp.put("originalName", fileName);
            try {
                @SuppressWarnings("unchecked")
                var saved = (Map<String, Object>) rpc("note.saveAsset", sp);
                var out = new LinkedHashMap<String, Object>(saved);
                out.putIfAbsent("mimeType", mime);
                out.putIfAbsent("sizeBytes", size);
                out.putIfAbsent("originalName", fileName);
                return out;
            } catch (RpcException e) {
                // Non-media general files (PDF, CSV, ZIP, etc.): write directly to workspace assets dir.
                int dot = fileName.lastIndexOf('.');
                String ext = dot > 0 && dot < fileName.length() - 1
                        ? "." + fileName.substring(dot + 1)
                                        .toLowerCase(Locale.ROOT)
                                        .replaceAll("[^a-z0-9]", "")
                        : ".bin";
                String hash8 = String.format("%08x", Arrays.hashCode(bytes));
                String assetId = AssetService.toBase36(System.currentTimeMillis()) + "-" + hash8 + ext;
                Path assetsDir = root.resolve(".intent").resolve("assets");
                Files.createDirectories(assetsDir);
                Files.write(assetsDir.resolve(assetId), bytes);
                var meta = new LinkedHashMap<String, Object>();
                meta.put("mimeType", mime);
                meta.put("originalName", fileName);
                Files.writeString(assetsDir.resolve(assetId + ".meta.json"), Json.write(meta), StandardCharsets.UTF_8);
                var out = new LinkedHashMap<String, Object>();
                out.put("assetId", assetId);
                out.put("url", "workspace-asset://" + session.workspaceId + "/" + assetId);
                out.put("mimeType", mime);
                out.put("sizeBytes", size);
                out.put("originalName", fileName);
                return out;
            }
        } catch (IOException e) {
            throw new HostError("file.publish failed: " + e.getMessage());
        }
    }

    private static boolean looksLikeAgentId(String trimmed) {
        if (trimmed.length() < 38 || !trimmed.regionMatches(true, 0, "agent-", 0, 6)) {
            return false;
        }
        try {
            UUID.fromString(trimmed.substring(6));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static String retireAgentIdReasonError(String reason) {
        return "cannot retire: reason \""
                + reason
                + "\" looks like an agent ID. ws.agent.retire(reason?) only retires the calling agent itself "
                + "(its argument is a reason string, not a target agent ID). "
                + "To retire a finished/idle sub-agent, use ws.agent.retireChild(agentId, reason?) "
                + "(or ws.agent.stop(agentId, { reason? }) to force-stop and retire a running one; "
                + "use ws.agent.delete(agentId) only to remove it).";
    }

    private boolean agentExistsInWorkspace(String candidateId) {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?", candidateId, session.workspaceId));
        return !rows.isEmpty();
    }

    @Override
    public boolean callerRetired() {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT retired_at FROM agent_session WHERE id = ?", session.id));
        return !rows.isEmpty() && rows.getFirst().get("retired_at") != null;
    }

    @Override
    public Object setting(String path) {
        return runtime.setting.apply(path);
    }

    @Override
    public String workspacePath() {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT path, worktree_path, repository_path FROM workspace WHERE id = ?", session.workspaceId));
        if (rows.isEmpty()) {
            return null;
        }
        for (String col : List.of("path", "worktree_path", "repository_path")) {
            if (rows.getFirst().get(col) instanceof String p && !p.isEmpty()) {
                return p;
            }
        }
        return null;
    }

    @Override
    public boolean plainFolder() {
        var w = runtime.store.tx(db -> runtime.store.findWorkspace(db, session.workspaceId)).orElse(null);
        return w != null && w.flag("plain_folder");
    }
}
