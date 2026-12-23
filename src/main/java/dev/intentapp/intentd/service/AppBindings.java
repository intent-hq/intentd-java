package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;

import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CrossWorkspace.Search;

/**
 * The {@code ws.app.*} bindings (intentd {@code bindings/app}). Every
 * namespace but {@code question} runs only in the Assistant workspace.
 */
final class AppBindings {
    static final String ASSISTANT_ONLY = "ws.app.* is only available in the Assistant workspace";
    static final long MAX_HIGHLIGHT_DURATION_MS = 30_000;
    private static final List<String> ASSISTANT_NAMESPACES = List.of("workspaces", "agents", "chats", "proposal", "settings", "mcp",
            "specialists", "ui");

    /** A daemon call as the binding sees it: the result, or the raised error. */
    interface Rpc {
        Object call(String method, Map<String, Object> params);
    }

    private final AgentRuntime runtime;
    private final AgentBindings bindings;
    private final String workspaceId;
    private final String agentId;
    private final Rpc rpc;

    AppBindings(AgentRuntime runtime, AgentBindings bindings, String workspaceId,
                String agentId, Rpc rpc) {
        this.runtime = runtime;
        this.bindings = bindings;
        this.workspaceId = workspaceId;
        this.agentId = agentId;
        this.rpc = rpc;
    }

    @SuppressWarnings("unchecked")
    Object dispatch(String method, Object raw) {
        Map<?, ?> a = raw instanceof Map<?, ?> m ? m : Map.of();
        int dot = method.indexOf('.');
        String ns = dot < 0 ? method : method.substring(0, dot);
        String rest = dot < 0 ? "" : method.substring(dot + 1);
        var args = (Map<String, Object>) a;
        if (ns.equals("question")) {
            return switch (rest) {
                case "ask" -> runtime.pending.ask(agentId, args);
                case "list" -> runtime.pending.listQuestions(agentId);
                case "dismiss" -> runtime.pending.dismissOwnQuestions(workspaceId, agentId);
                default -> throw new HostError("host: unknown method `app.question." + rest + "`");
            };
        }
        if (!ASSISTANT_NAMESPACES.contains(ns)) {
            throw new HostError("host: unknown method `app." + method + "`");
        }
        if (!WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw new HostError(ASSISTANT_ONLY);
        }
        return switch (ns) {
            case "proposal" -> switch (rest) {
                        case "show" -> show(args);
                        default -> unknown(method);
                    };
            case "ui" -> switch (rest) {
                        case "navigate" -> navigate(args);
                        case "highlight" -> highlight(args);
                        case "targets" -> uiTargets();
                        default -> unknown(method);
                    };
            case "specialists" -> switch (rest) {
                        case "list" -> specialistsList();
                        case "get" -> specialistsGet(args);
                        case "propose" -> specialistsPropose(args);
                        default -> unknown(method);
                    };
            case "agents" -> {
                Object out = switch (rest) {
                    case "list" -> agentsList(args);
                    case "readConversation" -> agentsReadConversation(args);
                    case "getMessageBlock" -> agentsGetMessageBlock(args);
                    case "send" -> agentsSend(args);
                    case "ask" -> agentsAsk(args);
                    case "waitFor" -> agentsWaitFor(args);
                    default -> unknown(method);
                };
                Object copy = out == null ? null : Json.parse(Json.write(out));
                AgentBindings.stripAgentHiddenFields(copy);
                yield copy;
            }
            case "chats" -> {
                Object out = switch (rest) {
                    case "list" -> chatsList(args);
                    case "readConversation" -> chatsReadConversation(args);
                    case "getMessageBlock" -> chatsGetMessageBlock(args);
                    case "rename" -> chatsRename(args);
                    case "delete" -> chatsDelete(args);
                    case "cancelDelete" -> chatsCancelDelete(args);
                    default -> unknown(method);
                };
                Object copy = out == null ? null : Json.parse(Json.write(out));
                AgentBindings.stripAgentHiddenFields(copy);
                yield copy;
            }
            case "mcp" -> switch (rest) {
                        case "listServers" -> daemon("mcp.servers.list", new LinkedHashMap<>());
                        case "createServer" -> mcpCreate(args);
                        case "updateServer" -> mcpUpdate(args);
                        case "setServerEnabled" -> {
                            String id = required(args, "serverId");
                            if (!(args.get("enabled") instanceof Boolean enabled)) {
                                throw new HostError("enabled is required and must be a boolean");
                            }
                            var p = new LinkedHashMap<String, Object>();
                            p.put("serverId", id);
                            p.put("enabled", enabled);
                            yield daemon("mcp.servers.toggle", p);
                        }
                        case "getServerStatus" -> mcpStatus(required(args, "serverId"));
                        default -> unknown(method);
                    };
            case "workspaces" -> switch (rest) {
                        case "list" -> workspacesList(args);
                        case "get" -> workspacesGet(args);
                        case "search" -> workspacesSearch(raw);
                        case "transfer" -> throw new HostError("unsupported: ws.app.workspaces.transfer is not available in this daemon yet");
                        case "create" -> workspacesCreate(raw);
                        case "archive" -> bulkCard(List.of(requiredId(args)), false, true);
                        case "delete" -> bulkCard(List.of(requiredId(args)), true, true);
                        case "open" -> workspacesOpen(args);
                        case "bulkArchive" -> bulkCard(idsArg(args), false, false);
                        case "bulkDelete" -> bulkCard(idsArg(args), true, false);
                        default -> unknown(method);
                    };
            case "settings" -> switch (rest) {
                        case "list" -> settingsList(args);
                        case "get" -> settingsGet(args);
                        case "propose" -> settingsPropose(raw);
                        default -> unknown(method);
                    };
            default -> throw new HostError("unsupported: ws.app." + ns + " is not available in this daemon yet");
        };
    }

    private static Object unknown(String method) {
        throw new HostError("host: unknown method `app." + method + "`");
    }

    /** The daemon error as intentd's {@code Error} renders it ({@code Display}). */
    static String domainText(RpcException e) {
        String text = AgentBindings.errorText(e);
        if (e.code() == RpcException.INVALID_PARAMS
                && !isNotFound(e)
                && !text.startsWith("invalid params: ")
                && !text.startsWith("not found: ")) {
            return "invalid params: " + text;
        }
        return text;
    }

    static boolean isNotFound(RpcException e) {
        return e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"));
    }

    private Object call(String method, Map<String, Object> params, Function<RpcException, String> onError) {
        try {
            return rpc.call(method, params);
        } catch (RpcException e) {
            throw new HostError(onError.apply(e));
        }
    }

    // ---- proposal ------------------------------------------------------------------------------

    /** {@code proposal_result}: the card as text and as a proposal resource item. */
    static Map<String, Object> proposalResult(Map<String, Object> proposal) {
        String name = proposal.get("preview") instanceof Map<?, ?> p && p.get("title") instanceof String t
                ? t
                : "Proposal";
        var wrapped = new LinkedHashMap<String, Object>();
        wrapped.put("ok", true);
        wrapped.put("proposal", proposal);
        var text = new LinkedHashMap<String, Object>();
        text.put("type", "text");
        text.put("text", Json.writePretty(wrapped));
        var resource = new LinkedHashMap<String, Object>();
        resource.put("uri", ToolBlocks.proposalResourceUri(proposal));
        resource.put("name", name);
        resource.put("mimeType", ToolBlocks.PROPOSAL_MIME);
        resource.put("text", Json.write(proposal));
        var item = new LinkedHashMap<String, Object>();
        item.put("type", "resource");
        item.put("resource", resource);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("proposal", proposal);
        out.put("__mcpContentItems", new ArrayList<Object>(List.of(text, item)));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object show(Map<String, Object> args) {
        if (!args.containsKey("proposal")) {
            throw new HostError("`proposal` is required");
        }
        Object proposal = args.get("proposal");
        if (proposal instanceof Map<?, ?> m && "rpc-call".equals(m.get("kind"))) {
            throw new HostError("Invalid proposal: `rpc-call` cards come only from ws.rpc.call / ws.rpc.batch");
        }
        if (!ToolBlocks.isValidProposal(proposal)) {
            throw new HostError("Invalid proposal: must have `kind` (one of workspace-create, workspace-transfer, settings-change, specialist-edit, bulk-op), `preview.title`, and `payload`");
        }
        return proposalResult((Map<String, Object>) proposal);
    }

    // ---- ui ------------------------------------------------------------------------------------

    private static String requiredTrimmed(Map<String, Object> args, String field) {
        if (!(args.get(field) instanceof String v)) {
            throw new HostError(field + " is required and must be a string");
        }
        if (v.strip().isEmpty()) {
            throw new HostError(field + " cannot be empty");
        }
        return v.strip();
    }

    /** {@code opt_i64}: an integer, or a string that parses as one. */
    static Long optLong(Map<String, Object> args, String key) {
        Object v = args.get(key);
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof Integer i) {
            return (long) i;
        }
        if (v instanceof Double d
                && d == Math.rint(d)
                && !Double.isInfinite(d)
                && Math.abs(d) < 9.2e18) {
            return d.longValue();
        }
        if (v instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static Long duration(Map<String, Object> args) {
        Long d = optLong(args, "durationMs");
        if (d != null && (d <= 0 || d > MAX_HIGHLIGHT_DURATION_MS)) {
            throw new HostError("durationMs must be between 1 and " + MAX_HIGHLIGHT_DURATION_MS);
        }
        return d;
    }

    private Object navigate(Map<String, Object> args) {
        String route = requiredTrimmed(args, "route");
        String highlightId = args.get("highlightId") instanceof String s ? s : null;
        Long duration = duration(args);
        if (highlightId == null) {
            int hash = route.indexOf('#');
            if (hash >= 0) {
                String h = route.substring(hash + 1);
                while (h.startsWith("#")) {
                    h = h.substring(1);
                }
                highlightId = h.strip();
            }
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("route", route);
        payload.put("workspaceId", workspaceId);
        if (highlightId != null && !highlightId.isEmpty()) {
            payload.put("highlightId", highlightId);
        }
        if (duration != null) {
            payload.put("durationMs", duration);
        }
        if (agentId != null) {
            payload.put("agentId", agentId);
        }
        runtime.events.publish("app:ui-navigate", workspaceId, new LinkedHashMap<>(payload));
        payload.put("ok", true);
        return payload;
    }

    private Object highlight(Map<String, Object> args) {
        String id = requiredTrimmed(args, "id");
        Long duration = duration(args);
        var payload = new LinkedHashMap<String, Object>();
        payload.put("id", id);
        payload.put("workspaceId", workspaceId);
        if (duration != null) {
            payload.put("durationMs", duration);
        }
        runtime.events.publish("app:ui-highlight", workspaceId, new LinkedHashMap<>(payload));
        payload.put("ok", true);
        return payload;
    }

    private static Object uiTargets() {
        try (InputStream in = AppBindings.class.getResourceAsStream("/dev/intentapp/intentd/app/ui-targets.json")) {
            if (in == null) {
                throw new HostError("internal error: bundled app UI targets are missing");
            }
            return Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new HostError("internal error: " + e.getMessage());
        }
    }

    // ---- specialists ---------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Object withoutBundled(Object specialist) {
        if (specialist instanceof Map<?, ?> m) {
            var copy = new LinkedHashMap<>((Map<String, Object>) m);
            copy.remove("bundled");
            return copy;
        }
        return specialist;
    }

    private Object specialistsList() {
        var r = call("specialist.list", new LinkedHashMap<>(),
                e -> "specialist.list failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !(m.get("specialists") instanceof List<?> list)) {
            throw new HostError("specialists.list returned invalid shape");
        }
        var out = new ArrayList<Object>();
        list.forEach(s -> out.add(withoutBundled(s)));
        return out;
    }

    private Map<?, ?> specialistGet(String id, boolean byText) {
        var p = new LinkedHashMap<String, Object>();
        p.put("id", id);
        var r = call("specialist.get", p,
                e -> (byText ? domainText(e).contains("not found") : isNotFound(e))
                        ? "Specialist not found: " + id
                        : "specialist.get failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !m.containsKey("specialist")) {
            throw new HostError("specialists.get returned invalid shape");
        }
        return m;
    }

    private Object specialistsGet(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) {
            throw new HostError("Specialist id is required");
        }
        return withoutBundled(specialistGet(id, false).get("specialist"));
    }

    private static String nonEmpty(Object v) {
        return v instanceof String s && !s.strip().isEmpty()
                ? s.strip()
                : null;
    }

    @SuppressWarnings("unchecked")
    private Object specialistsPropose(Map<String, Object> args) {
        Object opValue = args.containsKey("action") ? args.get("action") : args.get("operation");
        String operation = opValue instanceof String s
                ? s
                : args.containsKey("create")
                        ? "create"
                        : args.containsKey("edit")
                                ? "edit"
                                : args.containsKey("delete") ? "delete" : null;
        if (operation == null) {
            throw new HostError("propose() requires action/operation to be create, edit, or delete");
        }
        var payload = new LinkedHashMap<>(args);
        if (args.get(operation) instanceof Map<?, ?> op) {
            ((Map<String, Object>) op).forEach(payload::put);
        }
        String id = nonEmpty(payload.get("id"));
        String name = nonEmpty(payload.get("name"));
        Object promptRaw = payload.containsKey("prompt") ? payload.get("prompt") : payload.get("behaviorPrompt");
        String prompt = promptRaw instanceof String s ? s : null;
        Map<String, Object> current = new LinkedHashMap<>();
        if (operation.equals("edit") || operation.equals("delete")) {
            if (id == null) {
                throw new HostError("Specialist not found: (missing id)");
            }
            Object sp = specialistGet(id, true).get("specialist");
            current = sp instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
        }
        String draftId = id != null ? id : nonEmpty(current.get("id"));
        if (draftId == null) {
            throw new HostError("Specialist id is required");
        }
        String draftName = name != null
                ? name
                : nonEmpty(current.get("name")) != null ? nonEmpty(current.get("name")) : "";
        String draftPrompt = prompt != null
                ? prompt
                : current.get("behaviorPrompt") instanceof String s ? s : "";
        if (!operation.equals("delete")) {
            if (draftName.isEmpty()) {
                throw new HostError("Specialist name is required");
            }
            if (draftPrompt.strip().isEmpty()) {
                throw new HostError("Specialist prompt is required");
            }
        }
        String description = nonEmpty(payload.get("description")) != null
                ? nonEmpty(payload.get("description"))
                : nonEmpty(current.get("description")) != null ? nonEmpty(current.get("description")) : "Custom specialist";
        String model = nonEmpty(payload.get("model")) != null
                ? nonEmpty(payload.get("model"))
                : nonEmpty(current.get("model")) != null ? nonEmpty(current.get("model")) : "";
        boolean editable = !operation.equals("delete");
        var fields = new ArrayList<Object>();
        fields.add(field("name", "Name", draftName, current.get("name"), editable,
                false));
        fields.add(field("description", "Description", description, current.get("description"), editable,
                true));
        fields.add(field("model", "Model", model, current.get("model"), editable,
                false));
        fields.add(field("prompt", "Prompt", draftPrompt, current.get("behaviorPrompt"), editable,
                true));
        String verb = switch (operation) {
            case "create" -> "Create";
            case "edit" -> "Edit";
            case "delete" -> "Delete";
            default -> "Modify";
        };
        var pl = new LinkedHashMap<String, Object>();
        pl.put("operation", operation);
        pl.put("id", draftId);
        pl.put("name", draftName);
        pl.put("description", description);
        pl.put("model", model);
        pl.put("prompt", draftPrompt);
        pl.put("behaviorPrompt", draftPrompt);
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", verb + " specialist: " + (draftName.isEmpty() ? draftId : draftName));
        preview.put("summary", operation.equals("delete") ? "Deletes the file-based specialist or removes a user override for a built-in specialist." : "Review and edit the specialist fields before applying.");
        preview.put("fields", fields);
        preview.put("warnings", operation.equals("delete") ? new ArrayList<Object>(List.of("Applying this proposal dispatches the same delete action used by the specialist editor.")) : null);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "specialist-edit");
        proposal.put("applyToolCallId", "specialist-edit-" + UUID.randomUUID());
        proposal.put("payload", pl);
        proposal.put("preview", preview);
        return proposalResult(proposal);
    }

    private static Map<String, Object> field(String key, String label, String value,
            Object before, boolean editable, boolean multiline) {
        var f = new LinkedHashMap<String, Object>();
        f.put("key", key);
        f.put("label", label);
        if (before instanceof String) {
            f.put("before", before);
            f.put("after", value);
        } else {
            f.put("value", value);
        }
        f.put("editable", editable);
        if (multiline) {
            f.put("multiline", true);
        }
        return f;
    }

    // ---- agents (bindings/app/agents.rs) ---------------------------------------------------------

    static final long DEFAULT_LIST_LIMIT = 50;
    static final long MAX_LIST_LIMIT = 200;
    static final long DEFAULT_READ_LIMIT = 20;
    static final long MAX_READ_LIMIT = 100;

    /** {@code map_err}: the domain error's text. */
    private Object daemon(String method, Map<String, Object> params) {
        return call(method, params, AppBindings::domainText);
    }

    private static String str(Map<String, Object> args, String key) {
        return args.get(key) instanceof String s ? s : null;
    }

    private static String required(Map<String, Object> args, String key) {
        String v = str(args, key);
        if (v == null) {
            throw new HostError(key + " is required");
        }
        return v;
    }

    static long normalizeOffset(Long v) {
        if (v == null) {
            return 0;
        }
        if (v < 0) {
            throw new HostError("cursor must be a non-negative integer offset");
        }
        return v;
    }

    static long normalizeLimit(Long v, long def, long max) {
        if (v == null) {
            return def;
        }
        if (v < 1) {
            throw new HostError("limit must be a positive integer");
        }
        return Math.min(v, max);
    }

    /** {@code page_threads}: newest activity first, then an offset page. */
    static Map<String, Object> pageThreads(List<Map<String, Object>> threads, long cursor, long limit,
            String rowsKey) {
        var sorted = new ArrayList<>(threads);
        sorted.sort((a, b) -> threadTimestamp(b).compareTo(threadTimestamp(a)));
        int total = sorted.size();
        var page = sorted.stream()
                         .skip(cursor)
                         .limit(limit)
                         .toList();
        var out = new LinkedHashMap<String, Object>();
        out.put(rowsKey, new ArrayList<Object>(page));
        out.put("total", (long) total);
        out.put("returned", (long) page.size());
        if (cursor + page.size() < total) {
            out.put("nextCursor", cursor + page.size());
        }
        return out;
    }

    private static String threadTimestamp(Map<String, Object> t) {
        Object v = t.containsKey("lastActivity")
                ? t.get("lastActivity")
                : t.containsKey("updatedAt") ? t.get("updatedAt") : t.get("createdAt");
        return v instanceof String s ? s : "";
    }

    @SuppressWarnings("unchecked")
    private Object agentsList(Map<String, Object> args) {
        String filter = str(args, "workspaceId");
        boolean includeCompleted = Boolean.TRUE.equals(args.get("includeCompleted"));
        long cursor = normalizeOffset(optLong(args, "cursor"));
        long limit = normalizeLimit(optLong(args, "limit"), DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT);
        var workspaces = new ArrayList<Map<String, Object>>();
        if (filter != null) {
            if (WorkspaceService.CHIEF_ID.equals(filter)) {
                throw new HostError("Assistant workspace has no agent threads");
            }
            var p = new LinkedHashMap<String, Object>();
            p.put("workspaceId", filter);
            var r = (Map<String, Object>) daemon("workspace.get", p);
            workspaces.add((Map<String, Object>) r.get("workspace"));
        } else {
            var p = new LinkedHashMap<String, Object>();
            p.put("includeArchived", true);
            var r = (Map<String, Object>) daemon("workspace.list", p);
            if (r.get("workspaces") instanceof List<?> l) {
                for (Object w : l) {
                    var m = (Map<String, Object>) w;
                    if (!WorkspaceService.CHIEF_ID.equals(m.get("id")) && !"deleted".equalsIgnoreCase(String.valueOf(m.get("status")))) {
                        workspaces.add(m);
                    }
                }
            }
        }
        var threads = new ArrayList<Map<String, Object>>();
        for (var w : workspaces) {
            String wid = (String) w.get("id");
            var p = new LinkedHashMap<String, Object>();
            p.put("workspaceId", wid);
            var r = (Map<String, Object>) daemon("agent.list", p);
            if (!(r.get("agents") instanceof List<?> agents)) {
                continue;
            }
            for (Object o : agents) {
                var a = (Map<String, Object>) o;
                String status = String.valueOf(a.get("status"));
                boolean terminal = status.equals("completed") || status.equals("error") || status.equals("deleted");
                if (!includeCompleted && terminal) {
                    continue;
                }
                String name = a.get("name") instanceof String n ? n : "";
                String[] links = AgentBindings.agentLinks(wid, (String) a.get("id"), name);
                var t = new LinkedHashMap<String, Object>();
                t.put("workspaceId", wid);
                t.put("workspaceTitle", w.get("title"));
                t.put("agentId", a.get("id"));
                t.put("agentName", a.get("name"));
                t.put("status", a.get("status"));
                t.put("sessionStatus", a.get("status"));
                t.put("messageCount", a.get("messageCount"));
                t.put("taskNoteId", a.get("metadata") instanceof Map<?, ?> md ? md.get("taskNoteId") : null);
                t.put("createdAt", a.get("createdAt"));
                t.put("updatedAt", a.get("updatedAt"));
                t.put("lastActivity", a.get("lastActivity"));
                t.put("link", links[0]);
                t.put("markdownLink", links[1]);
                threads.add(t);
            }
        }
        return pageThreads(threads, cursor, limit, "threads");
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object>[] workspaceAndAgent(Map<String, Object> args) {
        String wid = required(args, "workspaceId");
        String aid = required(args, "agentId");
        if (WorkspaceService.CHIEF_ID.equals(wid)) {
            throw new HostError("Workspace not found: " + wid);
        }
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", wid);
        var w = (Map<String, Object>) ((Map<String, Object>) daemon("workspace.get", p)).get("workspace");
        var ap = new LinkedHashMap<String, Object>();
        ap.put("agentId", aid);
        ap.put("workspaceId", wid);
        var got = (Map<String, Object>) daemon("agent.get", ap);
        var agent = got.get("agent") instanceof Map<?, ?> m ? (Map<String, Object>) m : got;
        return new Map[] {w, agent};
    }

    private Object agentsReadConversation(Map<String, Object> args) {
        var wa = workspaceAndAgent(args);
        String wid = (String) args.get("workspaceId");
        String aid = (String) args.get("agentId");
        Long lastN = optLong(args, "lastN");
        Long startTurn = optLong(args, "startTurn");
        Long endTurn = optLong(args, "endTurn");
        if (lastN == null && startTurn == null && endTurn == null) {
            lastN = null;
        }
        return bindings.readConversationWindow(wid, wa[0].get("title"), wa[1], aid, args,
                lastN, startTurn, endTurn);
    }

    private Object agentsGetMessageBlock(Map<String, Object> args) {
        String wid = required(args, "workspaceId");
        String aid = required(args, "agentId");
        if (WorkspaceService.CHIEF_ID.equals(wid)) {
            throw new HostError("Workspace not found: " + wid);
        }
        String messageId = required(args, "messageId");
        String blockId = required(args, "blockId");
        workspaceAndAgent(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", aid);
        p.put("messageId", messageId);
        p.put("blockId", blockId);
        p.put("workspaceId", wid);
        return daemon("agent.getMessageBlock", p);
    }

    private String sendPriority(Map<String, Object> args) {
        Object pr = args.get("priority");
        if (pr == null || "interrupt".equals(pr)) {
            return "interrupt";
        }
        if ("queue".equals(pr)) {
            return "normal";
        }
        throw new HostError("priority must be \"interrupt\" or \"queue\"");
    }

    private record Sent(Map<String, Object> result, String targetWorkspace, String targetName) {}

    /**
     * {@code app_agents_send_op}: an "Assistant" message linked to its source
     * message.
     */
    private Sent sendAsAssistant(Map<String, Object> args) {
        if (agentId == null) {
            throw new HostError("No agent context available. This tool must be called by an agent.");
        }
        String target = required(args, "agentId");
        String message = required(args, "message");
        if (message.strip().isEmpty()) {
            throw new HostError("message must not be empty");
        }
        String priority = sendPriority(args);
        if (agentId.equals(target)) {
            throw new HostError("invalid params: Assistant cannot send a message to itself");
        }
        var store = runtime.store;
        var caller = store.tx(db -> store.rows(db, "SELECT status, retired_at, workspace_id, last_message_id FROM agent_session WHERE id = ?", agentId));
        if (caller.isEmpty()
                || "deleted".equals(caller.getFirst().get("status"))
                || caller.getFirst().get("retired_at") != null
                || !WorkspaceService.CHIEF_ID.equals(caller.getFirst()
                        .get("workspace_id"))) {
            throw new HostError("invalid params: caller agent " + agentId + " is not an active Assistant agent");
        }
        if (!(caller.getFirst().get("last_message_id") instanceof String sourceId)) {
            throw new HostError("invalid params: Assistant conversation has no persisted source message to link");
        }
        var t = store.tx(db -> store.rows(db, "SELECT name, status, workspace_id FROM agent_session WHERE id = ?", target));
        if (t.isEmpty()) {
            throw new HostError("not found: agent session " + target);
        }
        if ("deleted".equals(t.getFirst().get("status"))) {
            throw new HostError("invalid params: agent " + target + " is deleted");
        }
        String targetWs = (String) t.getFirst().get("workspace_id");
        if (WorkspaceService.CHIEF_ID.equals(targetWs)) {
            throw new HostError("invalid params: Assistant messages can only target agents outside the Assistant workspace");
        }
        String sourceUrl = "intent://local/" + workspaceId + "/agent/" + agentId + "/message/" + sourceId;
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", "chief_message");
        metadata.put("fromAgentId", agentId);
        metadata.put("fromAgentName", "Assistant");
        metadata.put("fromWorkspaceId", workspaceId);
        metadata.put("sourceMessageId", sourceId);
        metadata.put("sourceUrl", sourceUrl);
        String messageId = "user-msg-" + UUID.randomUUID();
        Map<String, Object> outcome;
        try {
            outcome = CallerAgent.runAs(agentId, () -> DaemonOnlyMetadata.composed(() -> runtime.service.sendFromAgent(targetWs, target, message, messageId, priority, metadata,
                    agentId)));
        } catch (RpcException e) {
            throw new HostError(domainText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("agentId", target);
        out.put("agentName", t.getFirst().get("name"));
        out.put("workspaceId", targetWs);
        out.put("sourceMessageId", sourceId);
        out.put("sourceUrl", sourceUrl);
        out.putAll(outcome);
        return new Sent(out, targetWs,
                (String) t.getFirst().get("name"));
    }

    private Object agentsSend(Map<String, Object> args) {
        return sendAsAssistant(args).result();
    }

    private Object agentsAsk(Map<String, Object> args) {
        var sent = sendAsAssistant(args);
        String target = (String) args.get("agentId");
        var store = runtime.store;
        var c = store.tx(db -> store.rows(db, "SELECT name FROM agent_session WHERE id = ?", agentId));
        String callerName = c.isEmpty() ? "" : String.valueOf(c.getFirst().get("name"));
        String sub;
        try {
            sub = runtime.watches.register(workspaceId, sent.targetWorkspace(), agentId, callerName, target,
                    true);
        } catch (RpcException e) {
            throw new HostError(domainText(e));
        }
        runtime.watches.publishSubscriptionsChanged(workspaceId, agentId);
        var r = new LinkedHashMap<String, Object>();
        r.put("agentId", target);
        r.put("agentName", sent.targetName());
        r.put("workspaceId", sent.targetWorkspace());
        r.put("subscriptionId", sub);
        r.put("groupId", null);
        var watch = new LinkedHashMap<String, Object>();
        watch.put("ok", true);
        watch.put("waitMode", "immediate");
        watch.put("results", new ArrayList<Object>(List.of(r)));
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("send", sent.result());
        out.put("watch", watch);
        return out;
    }

    /** {@code app_agents_wait_op}: completion watches on several agents. */
    private Object agentsWaitFor(Map<String, Object> args) {
        if (agentId == null) {
            throw new HostError("No agent context available. This tool must be called by an agent.");
        }
        Object raw = args.get("agentIds");
        if (raw == null) {
            throw new HostError("agentIds is required (an array of agent ids)");
        }
        if (!(raw instanceof List<?> items) || items.stream().anyMatch(i -> !(i instanceof String))) {
            throw new HostError("agentIds must be an array of agent id strings");
        }
        if (items.isEmpty()) {
            throw new HostError("agentIds must contain at least one agent id");
        }
        Object wm = args.get("waitMode");
        if (wm != null && !"immediate".equals(wm) && !"after_all".equals(wm)) {
            throw new HostError("invalid waitMode " + Json.write(wm) + " (expected \"immediate\" or \"after_all\")");
        }
        String waitMode = wm == null ? "immediate" : (String) wm;
        var targets = new ArrayList<String>();
        for (Object i : items) {
            String id = ((String) i).strip();
            if (!id.isEmpty() && !targets.contains(id)) {
                targets.add(id);
            }
        }
        if (targets.isEmpty()) {
            throw new HostError("invalid params: agentIds must contain at least one agent id");
        }
        if (targets.contains(agentId)) {
            throw new HostError("invalid params: agentIds must not include the caller agent itself");
        }
        var store = runtime.store;
        var c = store.tx(db -> store.rows(db, "SELECT name, status, workspace_id FROM agent_session WHERE id = ?", agentId));
        if (!c.isEmpty() && "deleted".equals(c.getFirst().get("status"))) {
            throw new HostError("invalid params: caller agent " + agentId + " is deleted");
        }
        String callerName = c.isEmpty() ? "" : String.valueOf(c.getFirst().get("name"));
        String home = c.isEmpty() ? workspaceId : (String) c.getFirst().get("workspace_id");
        var watches = runtime.watches;
        var resolved = new ArrayList<String[]>();
        for (String target : targets) {
            var t = store.tx(db -> store.rows(db, "SELECT name, status, workspace_id FROM agent_session WHERE id = ?", target));
            if (t.isEmpty()) {
                throw new HostError("invalid params: unknown agent id: " + target);
            }
            if ("deleted".equals(t.getFirst().get("status"))) {
                throw new HostError("invalid params: agent " + target + " is deleted");
            }
            String tws = (String) t.getFirst().get("workspace_id");
            try {
                CompletionWatches.checkWatchScope(home, tws);
            } catch (RpcException e) {
                throw new HostError(domainText(e));
            }
            if ("idle".equals(t.getFirst().get("status")) && !watches.idleTargetWaiting(target)) {
                throw new HostError("invalid params: agent " + target + " is idle with nothing pending (no active hooks, no PR monitors, no event subscriptions, no queued messages, no outgoing waits, no unresolved attention request or pending questions, no interrupted turn) — it has no future completion to watch. Wake it instead: agent.send delivers a message and auto-arms a completion watch on the sender, or agent.wakeOrCreate resumes its task");
            }
            if (watches.waitingForParent(target)
                       .stream()
                       .anyMatch(w -> w.childAgentId().equals(agentId))) {
                throw new HostError("invalid params: agent " + target + " is already waiting on you (" + agentId + "): it holds a live completion watch on your completion, so watching it back would create a mutual wait where each agent waits for the other to settle. Finish your work and settle instead — agent.reportToParent (if it delegated you) or agent.send delivers your result and wakes it");
            }
            if (watches.forParent(agentId)
                       .stream()
                       .anyMatch(w -> w.childAgentId().equals(target))) {
                throw new HostError("invalid params: already waiting on agent " + target + ": a completion watch for this (caller, target) pair is already active — at most one active watch per pair (cancel it via agent.cancelSubscriptions to re-register)");
            }
            resolved.add(new String[] {target, String.valueOf(t.getFirst().get("name")), tws});
        }
        var results = new ArrayList<Object>();
        String gid = waitMode.equals("after_all") ? watches.getOrCreateGroup(home, agentId) : null;
        for (String[] r : resolved) {
            String sub;
            if (gid != null) {
                watches.enrollChild(gid, r[0]);
                sub = watches.registerGrouped(home, r[2], agentId, callerName, r[0], gid);
            } else {
                sub = watches.register(home, r[2], agentId, callerName, r[0], true);
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("agentId", r[0]);
            row.put("agentName", r[1]);
            row.put("workspaceId", r[2]);
            row.put("subscriptionId", sub);
            row.put("groupId", gid);
            results.add(row);
        }
        watches.publishSubscriptionsChanged(home, agentId);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("waitMode", waitMode);
        out.put("results", results);
        return out;
    }

    // ---- chats (bindings/app/chats.rs) -----------------------------------------------------------

    static final long DELETE_GRACE_MS = 15_000;

    /** {@code target_chat}: a live Assistant chat. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> targetChat(Map<String, Object> args) {
        String id = required(args, "agentId");
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", id);
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        var got = (Map<String, Object>) daemon("agent.get", p);
        var agent = got.get("agent") instanceof Map<?, ?> m ? (Map<String, Object>) m : got;
        if (!WorkspaceService.CHIEF_ID.equals(agent.get("workspaceId")) || "deleted".equals(agent.get("status"))) {
            throw new HostError("Assistant chat not found");
        }
        return agent;
    }

    @SuppressWarnings("unchecked")
    private Object chatsList(Map<String, Object> args) {
        long cursor = normalizeOffset(optLong(args, "cursor"));
        long limit = normalizeLimit(optLong(args, "limit"), DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT);
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        var r = (Map<String, Object>) daemon("agent.list", p);
        var chats = new ArrayList<Map<String, Object>>();
        if (r.get("agents") instanceof List<?> agents) {
            for (Object o : agents) {
                var a = (Map<String, Object>) o;
                if (!WorkspaceService.CHIEF_ID.equals(a.get("workspaceId")) || "deleted".equals(a.get("status"))) {
                    continue;
                }
                String name = a.get("name") instanceof String n ? n : "";
                String[] links = AgentBindings.agentLinks(WorkspaceService.CHIEF_ID, (String) a.get("id"), name);
                var row = new LinkedHashMap<String, Object>();
                row.put("agentId", a.get("id"));
                row.put("agentName", a.get("name"));
                row.put("status", a.get("status"));
                row.put("messageCount", a.get("messageCount"));
                row.put("createdAt", a.get("createdAt"));
                row.put("updatedAt", a.get("updatedAt"));
                row.put("lastActivity",
                        a.get("lastActivity") != null ? a.get("lastActivity") : a.get("updatedAt"));
                row.put("isCurrent", a.get("id").equals(agentId));
                row.put("link", links[0]);
                row.put("markdownLink", links[1]);
                if (a.get("pendingDeleteAt") != null) {
                    row.put("pendingDeleteAt", a.get("pendingDeleteAt"));
                }
                chats.add(row);
            }
        }
        return pageThreads(chats, cursor, limit, "chats");
    }

    @SuppressWarnings("unchecked")
    private Object chatsReadConversation(Map<String, Object> args) {
        var agent = targetChat(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        var w = (Map<String, Object>) ((Map<String, Object>) daemon("workspace.get", p)).get("workspace");
        return bindings.readConversationWindow(
                WorkspaceService.CHIEF_ID,
                w.get("title"),
                agent,
                (String) agent.get("id"),
                args,
                optLong(args, "lastN"),
                optLong(args, "startTurn"),
                optLong(args, "endTurn"));
    }

    private Object chatsGetMessageBlock(Map<String, Object> args) {
        String messageId = required(args, "messageId");
        String blockId = required(args, "blockId");
        var agent = targetChat(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", agent.get("id"));
        p.put("messageId", messageId);
        p.put("blockId", blockId);
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        return daemon("agent.getMessageBlock", p);
    }

    private Object chatsRename(Map<String, Object> args) {
        String name = required(args, "name").strip();
        if (name.isEmpty()) {
            throw new HostError("name must not be empty");
        }
        var agent = targetChat(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", agent.get("id"));
        p.put("name", name);
        return daemon("agent.rename", p);
    }

    @SuppressWarnings("unchecked")
    private Object chatsDelete(Map<String, Object> args) {
        if (agentId == null) {
            throw new HostError("No agent context available. This tool must be called by an agent.");
        }
        String id = required(args, "agentId");
        if (id.equals(agentId)) {
            throw new HostError("Cannot delete the current Assistant chat");
        }
        var agent = targetChat(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", agent.get("id"));
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        p.put("undoDelayMs", DELETE_GRACE_MS);
        var r = (Map<String, Object>) daemon("agent.delete", p);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("scheduled", true);
        out.put("deleteAt", r.get("deleteAt"));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object chatsCancelDelete(Map<String, Object> args) {
        var agent = targetChat(args);
        var p = new LinkedHashMap<String, Object>();
        p.put("agentId", agent.get("id"));
        p.put("workspaceId", WorkspaceService.CHIEF_ID);
        var r = (Map<String, Object>) daemon("agent.cancelDelete", p);
        var out = new LinkedHashMap<String, Object>();
        out.put("cancelled", r.get("cancelled"));
        return out;
    }

    // ---- mcp (bindings/app/mcp.rs) ---------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Map<String, Object> configArg(Map<String, Object> args) {
        if (!(args.get("config") instanceof Map<?, ?> config)) {
            throw new HostError("config is required and must be an object");
        }
        if (config.containsKey("enabled") && !(config.get("enabled") instanceof Boolean)) {
            throw new HostError("config.enabled must be a boolean");
        }
        return new LinkedHashMap<>((Map<String, Object>) config);
    }

    private Object mcpStatus(String id) {
        var p = new LinkedHashMap<String, Object>();
        p.put("serverId", id);
        return daemon("mcp.servers.getStatus", p);
    }

    private static Map<String, Object> serverWithStatus(Object serverResult, Object statusResult) {
        if (!(serverResult instanceof Map<?, ?> sr) || !(sr.get("server") instanceof Map<?, ?> server)) {
            throw new HostError("mcp server API returned no server configuration");
        }
        if (!(statusResult instanceof Map<?, ?> st) || !(st.get("status") instanceof Map<?, ?> status)) {
            throw new HostError("mcp server API returned no status");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("server", server);
        out.put("status", status);
        return out;
    }

    private Object mcpCreate(Map<String, Object> args) {
        var config = configArg(args);
        boolean enabled = !(config.get("enabled") instanceof Boolean b) || b;
        config.put("enabled", enabled);
        var p = new LinkedHashMap<String, Object>();
        p.put("config", config);
        Object created = daemon("mcp.servers.create", p);
        if (!(created instanceof Map<?, ?> c && c.get("server") instanceof Map<?, ?> server && server.get("id") instanceof String id)) {
            throw new HostError("mcp.servers.create returned no server id");
        }
        Object status;
        if (enabled) {
            var t = new LinkedHashMap<String, Object>();
            t.put("serverId", id);
            t.put("enabled", true);
            status = daemon("mcp.servers.toggle", t);
        } else {
            status = mcpStatus(id);
        }
        return serverWithStatus(created, status);
    }

    private Object mcpUpdate(Map<String, Object> args) {
        String id = required(args, "serverId");
        var p = new LinkedHashMap<String, Object>();
        p.put("serverId", id);
        p.put("config", configArg(args));
        Object updated = daemon("mcp.servers.update", p);
        return serverWithStatus(updated, mcpStatus(id));
    }

    // ---- workspaces (bindings/app/workspaces.rs) -------------------------------------------------

    /** Every workspace row as the wire lists it (archived and retired included). */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> allWorkspaces(boolean includeRetired) {
        var p = new LinkedHashMap<String, Object>();
        p.put("includeArchived", true);
        p.put("includeRetired", includeRetired);
        var r = (Map<String, Object>) daemon("workspace.list", p);
        var out = new ArrayList<Map<String, Object>>();
        if (r.get("workspaces") instanceof List<?> l) {
            l.forEach(w -> out.add((Map<String, Object>) w));
        }
        return out;
    }

    private static String s(Map<String, Object> w, String key) {
        return w.get(key) instanceof String v ? v : null;
    }

    /** {@code summarize_workspace}. */
    static Map<String, Object> summarize(Map<String, Object> w) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", w.get("id"));
        String title = s(w, "title");
        m.put("title",
                title == null || title.isEmpty()
                        ? "Untitled"
                        : title);
        m.put("status", w.get("status"));
        m.put("statusMessage", w.get("statusMessage"));
        m.put("branch", w.get("branch") == null ? "" : w.get("branch"));
        m.put("baseRef", w.get("baseRef"));
        m.put("repositoryPath", w.get("repositoryPath"));
        m.put("repositoryOwner", w.get("repositoryOwner"));
        m.put("repositoryName", w.get("repositoryName"));
        m.put("worktreePath", w.get("worktreePath"));
        m.put("tags", w.get("tags") instanceof List<?> t ? t : new ArrayList<Object>());
        m.put("createdAt", w.get("createdAt"));
        m.put("updatedAt", w.get("updatedAt"));
        m.put("lastActivity", w.get("lastActivity"));
        return m;
    }

    static boolean repoEq(String o1, String n1, String o2,
                          String n2) {
        return o1 != null
                && n1 != null
                && o2 != null
                && n2 != null
                && o1.equalsIgnoreCase(o2)
                && n1.equalsIgnoreCase(n2);
    }

    /** {@code repo_filter_matches}. */
    static boolean repoFilterMatches(Map<String, Object> w, String owner, String name) {
        String ro = s(w, "repositoryOwner");
        String rn = s(w, "repositoryName");
        if (owner == null && name == null) {
            return true;
        }
        if (owner != null && name != null) {
            return ro != null
                    && !ro.isEmpty()
                    && rn != null
                    && !rn.isEmpty()
                    && repoEq(owner, name, ro, rn);
        }
        if (owner != null) {
            return ro != null && owner.equalsIgnoreCase(ro);
        }
        return rn != null && name.equalsIgnoreCase(rn);
    }

    private static List<String> strings(Object v) {
        var out = new ArrayList<String>();
        if (v instanceof List<?> l) {
            l.forEach(x -> {
                if (x instanceof String str) {
                    out.add(str);
                }
            });
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object workspacesList(Map<String, Object> args) {
        Map<String, Object> f = args.get("filter") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        String query = f == null
                ? null
                : str(f, "query") != null ? str(f, "query") : str(f, "search");
        List<String> statuses = null;
        if (f != null && f.get("status") instanceof List<?> l) {
            statuses = new ArrayList<>();
            for (Object o : l) {
                if (o instanceof String st) {
                    statuses.add(st.toLowerCase(Locale.ROOT));
                }
            }
        } else if (f != null && f.get("status") instanceof String st) {
            statuses = List.of(st.toLowerCase(Locale.ROOT));
        }
        String repoPath = f == null ? null : str(f, "repositoryPath");
        String owner = f == null ? null : str(f, "repositoryOwner");
        String name = f == null ? null : str(f, "repositoryName");
        String tag = f == null ? null : str(f, "tag");
        List<String> tags = f == null || !(f.get("tags") instanceof List<?>)
                ? null
                : strings(f.get("tags"));
        boolean includeDeleted = f != null && Boolean.TRUE.equals(f.get("includeDeleted"));
        boolean includeRetired = false;
        if (f != null && f.containsKey("includeRetired")) {
            if (!(f.get("includeRetired") instanceof Boolean b)) {
                throw new HostError("invalid params: `includeRetired` must be a boolean");
            }
            includeRetired = b;
        }
        var results = new ArrayList<Map<String, Object>>();
        for (var w : allWorkspaces(includeRetired)) {
            if (WorkspaceService.CHIEF_ID.equals(w.get("id"))) {
                continue;
            }
            String status = String.valueOf(w.get("status")).toLowerCase(Locale.ROOT);
            if (!includeDeleted && status.equals("deleted") && statuses == null) {
                continue;
            }
            if (statuses != null && !statuses.contains(status)) {
                continue;
            }
            if (repoPath != null && !repoPath.equals(w.get("repositoryPath"))) {
                continue;
            }
            if (!repoFilterMatches(w, owner, name)) {
                continue;
            }
            var wsTags = strings(w.get("tags"));
            if (tag != null && !wsTags.contains(tag)) {
                continue;
            }
            if (tags != null && !wsTags.containsAll(tags)) {
                continue;
            }
            if (query != null) {
                String q = query.toLowerCase(Locale.ROOT);
                boolean hit = false;
                for (String k : List.of("id", "title", "statusMessage", "branch", "repositoryPath", "repositoryOwner",
                        "repositoryName")) {
                    String v = s(w, k);
                    if (v != null && v.toLowerCase(Locale.ROOT).contains(q)) {
                        hit = true;
                        break;
                    }
                }
                if (!hit) {
                    continue;
                }
            }
            results.add(summarize(w));
        }
        if (args.containsKey("sort") && args.get("sort") != null) {
            Object sort = args.get("sort");
            String by;
            String order;
            if (sort instanceof String st) {
                order = st.startsWith("-") ? "desc" : "asc";
                by = st.replaceFirst("^-+", "");
            } else {
                Map<?, ?> so = sort instanceof Map<?, ?> m ? m : Map.of();
                by = so.get("by") instanceof String b ? b : "updatedAt";
                order = so.get("order") instanceof String o ? o : "desc";
            }
            results.sort(
                    (a, b) -> {
                        String l = a.get(by) instanceof String x ? x.toLowerCase(Locale.ROOT) : "";
                        String r = b.get(by) instanceof String x ? x.toLowerCase(Locale.ROOT) : "";
                        int c = l.compareTo(r);
                        return order.equals("asc") ? c : -c;
                    });
        }
        return results;
    }

    /**
     * {@code search}: free text and/or a PR across every workspace, optionally
     * one repository.
     */
    private Object workspacesSearch(Object raw) {
        Map<?, ?> args = raw instanceof String q
                ? Map.of("query", q)
                : raw instanceof Map<?, ?> m ? m : Map.of();
        String[] repository = null;
        Object r = args.get("repository");
        if (r != null) {
            if (!(r instanceof String rs)) {
                throw new HostError("repository must be an \"owner/name\" string");
            }
            String t = rs.strip();
            int slash = t.indexOf('/');
            String owner = slash < 0 ? "" : t.substring(0, slash);
            String name = slash < 0 ? "" : t.substring(slash + 1);
            if (name.toLowerCase(Locale.ROOT).endsWith(".git")) {
                name = name.substring(0, name.length() - 4);
            }
            if (!validRepoPart(owner) || !validRepoPart(name)) {
                throw new HostError("repository `" + t + "` must be \"owner/name\"");
            }
            repository = new String[] {owner.strip().toLowerCase(Locale.ROOT), name.strip().toLowerCase(Locale.ROOT)};
        }
        Search search;
        try {
            search = CrossWorkspace.parseSearch(args);
        } catch (RpcException e) {
            throw new HostError(e.getMessage());
        }
        try {
            var result = new CrossWorkspace(runtime.store).searchAll(search, repository);
            AgentBindings.insertWorkspaceLinks(result);
            return result;
        } catch (RpcException e) {
            throw new HostError(domainText(e));
        }
    }

    private static boolean validRepoPart(String part) {
        return !part.isEmpty()
                && !part.contains("/")
                && !part.contains(" ")
                && !part.contains("#");
    }

    @SuppressWarnings("unchecked")
    private Object workspacesGet(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) {
            throw new HostError("id is required");
        }
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", id);
        var w = (Map<String, Object>) ((Map<String, Object>) daemon("workspace.get", p)).get("workspace");
        if (WorkspaceService.CHIEF_ID.equals(w.get("id"))) {
            throw new HostError("Workspace not found: " + id);
        }
        return summarize(w);
    }

    /** {@code assert_mutable_workspace_id}. */
    static void assertMutable(String id) {
        if (id.isEmpty()) {
            throw new HostError("workspace id is required");
        }
        if (id.equals(WorkspaceService.CHIEF_ID)) {
            throw new HostError("The Assistant virtual workspace cannot be modified");
        }
    }

    private static String requiredId(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) {
            throw new HostError("id is required");
        }
        assertMutable(id);
        return id;
    }

    private static List<String> idsArg(Map<String, Object> args) {
        if (!(args.get("ids") instanceof List<?> ids) || ids.isEmpty()) {
            throw new HostError("ids must be a non-empty array");
        }
        var out = new ArrayList<String>();
        for (Object o : ids) {
            if (!(o instanceof String id)) {
                throw new HostError("all ids must be strings");
            }
            assertMutable(id);
            out.add(id);
        }
        return out;
    }

    /**
     * {@code archive} / {@code delete} / {@code bulk_archive} / {@code
     * bulk_delete}: a bulk-op card.
     */
    private Object bulkCard(List<String> ids, boolean delete, boolean single) {
        var all = allWorkspaces(true);
        var items = new ArrayList<Object>();
        for (String id : ids) {
            var w = all.stream()
                       .filter(x -> id.equals(x.get("id")))
                       .findFirst()
                       .orElseThrow(() -> new HostError("Workspace not found: " + id));
            String summary = s(w, "repositoryName") != null
                    ? s(w, "repositoryName")
                    : s(w, "repositoryPath") != null ? s(w, "repositoryPath") : String.valueOf(w.get("status"));
            String title = s(w, "title");
            var item = new LinkedHashMap<String, Object>();
            item.put("id", id);
            item.put("title",
                    title == null || title.isEmpty()
                            ? id
                            : title);
            item.put("summary", summary);
            item.put("selected", true);
            item.put("metadata", summarize(w));
            items.add(item);
        }
        int count = ids.size();
        String verb = delete ? "Delete" : "Archive";
        var payload = new LinkedHashMap<String, Object>();
        payload.put("operation", delete ? "workspace.bulkDelete" : "workspace.bulkArchive");
        payload.put("ids", new ArrayList<Object>(ids));
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", single ? verb + " 1 workspace" : verb
                + " "
                + count
                + " workspace"
                + (count == 1 ? "" : "s"));
        preview.put("summary", "Review the selected workspaces before " + (delete ? "deleting" : "archiving") + " them.");
        preview.put("applyLabel", verb);
        preview.put("bulkItems", items);
        if (delete) {
            preview.put("warnings", new ArrayList<Object>(List.of("Deleting workspaces is destructive. Confirm the selected workspaces before applying.")));
        }
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "bulk-op");
        proposal.put("applyToolCallId", "bulk-op-" + UUID.randomUUID());
        proposal.put("payload", payload);
        proposal.put("preview", preview);
        return proposalResult(proposal);
    }

    private Object workspacesOpen(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) {
            throw new HostError("id is required");
        }
        assertMutable(id);
        boolean newWindow = Boolean.TRUE.equals(args.get("openInNewWindow"));
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", id);
        daemon("workspace.get", p);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", id);
        data.put("openInNewWindow", newWindow);
        if (agentId != null) {
            data.put("agentId", agentId);
        }
        runtime.events.publish("app:workspace-open", workspaceId, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("queued", true);
        return out;
    }

    // ---- workspace-create card -------------------------------------------------------------------

    private static String sv(Map<?, ?> params, String key) {
        return params.get(key) instanceof String v && !v.strip().isEmpty()
                ? v.strip()
                : null;
    }

    static String stripGitSuffix(String s) {
        return s.length() >= 4 && s.substring(s.length() - 4).equalsIgnoreCase(".git")
                ? s.substring(0, s.length() - 4)
                : s;
    }

    private static String stripPrefixCi(String s, String prefix) {
        return s.length() >= prefix.length() && s.substring(0, prefix.length()).equalsIgnoreCase(prefix)
                ? s.substring(prefix.length())
                : null;
    }

    static boolean isOwnerRepoShorthand(String s) {
        String[] parts = s.split("/", -1);
        // Bug fix over intentd: "./repo" and "../repo" are relative paths, not owner "." or "..".
        if (parts.length != 2
                || parts[0].isEmpty()
                || parts[1].isEmpty()
                || parts[0].equals(".")
                || parts[0].equals("..")) {
            return false;
        }
        for (String part : parts) {
            for (char c : part.toCharArray()) {
                if (!(c < 128 && (Character.isLetterOrDigit(c) || "_.-".indexOf(c) >= 0))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static List<String> nonEmptySegments(String path, String splitRegex) {
        var out = new ArrayList<String>();
        for (String seg : path.split(splitRegex)) {
            if (!seg.isEmpty()) {
                out.add(seg);
            }
        }
        return out;
    }

    /** {@code repository_to_github_url}. */
    static String repositoryToGithubUrl(String repository) {
        String t = stripGitSuffix(repository.strip());
        if (isOwnerRepoShorthand(t)) {
            return "https://github.com/" + t;
        }
        String rest = stripPrefixCi(t, "https://github.com/");
        if (rest == null) {
            rest = stripPrefixCi(t, "http://github.com/");
        }
        if (rest != null) {
            String path = rest.split("[?#]", -1)[0];
            var segs = nonEmptySegments(path, "/");
            return segs.size() >= 2 ? "https://github.com/" + segs.get(0) + "/" + stripGitSuffix(segs.get(1)) : null;
        }
        rest = stripPrefixCi(t, "git@github.com:");
        if (rest != null) {
            var segs = nonEmptySegments(rest, "/");
            if (segs.size() >= 2) {
                return "https://github.com/" + segs.get(0) + "/" + stripGitSuffix(segs.get(1));
            }
        }
        return null;
    }

    /** {@code repository_to_local_path}. */
    static String repositoryToLocalPath(String repository) {
        String t = repository.strip();
        if (t.isEmpty()) {
            return null;
        }
        boolean drive = t.length() >= 3
                && t.charAt(0) < 128
                && Character.isLetter(t.charAt(0))
                && t.charAt(1) == ':'
                && (t.charAt(2) == '/' || t.charAt(2) == '\\');
        if (t.startsWith("~")
                || t.startsWith("./")
                || t.startsWith("/")
                || drive
                || !t.contains("/")) {
            return t;
        }
        return null;
    }

    /** {@code parse_github_pr_or_issue_url}: (repo url, pr number or null). */
    static Object[] parseGithubPrOrIssueUrl(String url) {
        String rest = stripPrefixCi(url.strip(), "https://");
        if (rest == null || rest.indexOf('/') < 0) {
            return null;
        }
        String host = rest.substring(0, rest.indexOf('/'));
        String path = rest.substring(rest.indexOf('/') + 1);
        if (!host.equalsIgnoreCase("github.com") && !host.equalsIgnoreCase("www.github.com")) {
            return null;
        }
        var segs = nonEmptySegments(path.split("[?#]", -1)[0], "/");
        if (segs.size() < 4 || !(segs.get(2).equals("pull") || segs.get(2).equals("issues"))) {
            return null;
        }
        long n;
        try {
            n = Long.parseUnsignedLong(segs.get(3));
        } catch (NumberFormatException e) {
            return null;
        }
        if (n == 0) {
            return null;
        }
        return new Object[] {
            "https://github.com/" + segs.get(0) + "/" + stripGitSuffix(segs.get(1)),
            segs.get(2).equals("pull") ? n : null
        };
    }

    /** {@code lookup_known_repo_local_path}: a unique local checkout of the repo. */
    private String knownRepoLocalPath(String githubUrl) {
        var wanted = GitRemoteUrl.github(githubUrl);
        if (wanted == null) {
            return null;
        }
        var strict = new TreeSet<String>();
        var nameOnly = new TreeSet<String>();
        var basenameOnly = new TreeSet<String>();
        for (var w : allWorkspaces(false)) {
            if ("deleted".equalsIgnoreCase(String.valueOf(w.get("status")))) {
                continue;
            }
            String path = s(w, "repositoryPath");
            if (path == null
                    || path.isEmpty()
                    || path.contains("/.clones/")
                    || path.contains("\\.clones\\")) {
                continue;
            }
            String owner = s(w, "repositoryOwner") == null || s(w, "repositoryOwner").isEmpty()
                    ? null
                    : s(w, "repositoryOwner");
            String name = s(w, "repositoryName") == null || s(w, "repositoryName").isEmpty()
                    ? null
                    : s(w, "repositoryName");
            String[] parts = path.split("[/\\\\]");
            String basename = parts.length == 0 ? null : parts[parts.length - 1];
            if (name != null && repoEq(wanted.owner(), stripGitSuffix(name), wanted.owner(),
                    wanted.name())) {
                if (owner != null && repoEq(owner, stripGitSuffix(name), wanted.owner(),
                        wanted.name())) {
                    strict.add(path);
                } else if (owner == null) {
                    nameOnly.add(path);
                }
            } else if (owner == null && basename != null && repoEq(wanted.owner(), stripGitSuffix(basename), wanted.owner(),
                    wanted.name())) {
                basenameOnly.add(path);
            }
        }
        if (strict.size() == 1) {
            return strict.first();
        }
        if (!strict.isEmpty()) {
            return null;
        }
        if (nameOnly.size() == 1) {
            return nameOnly.first();
        }
        return basenameOnly.size() == 1 ? basenameOnly.first() : null;
    }

    private static boolean baseRefResolves(Path repo, String ref, String remote) {
        if (ref.isEmpty()) {
            return true;
        }
        for (String spec : List.of("refs/remotes/" + remote + "/" + ref, "refs/heads/" + ref, ref)) {
            if (GitCli.run(repo, "rev-parse", "--verify", "-q", spec + "^{commit}").ok()) {
                return true;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private Object workspacesCreate(Object raw) {
        var params = raw instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
        String titleSuffix = params.get("title") instanceof String t ? ": " + t : "";
        Map<?, ?> initialAgent = params.get("initialAgent") instanceof Map<?, ?> ia ? ia : null;
        String repository = sv(params, "repository");
        String ownerNameUrl = sv(params, "repositoryOwner") != null && sv(params, "repositoryName") != null
                ? "https://github.com/" + sv(params, "repositoryOwner") + "/" + stripGitSuffix(sv(params, "repositoryName"))
                : null;
        Object[] ghParsed = sv(params, "githubUrl") == null ? null : parseGithubPrOrIssueUrl(sv(params, "githubUrl"));
        Object[] prParsed = sv(params, "prUrl") == null ? null : parseGithubPrOrIssueUrl(sv(params, "prUrl"));
        String githubUrl = ghParsed != null
                ? (String) ghParsed[0]
                : sv(params, "githubUrl");
        if (githubUrl == null && repository != null) {
            githubUrl = repositoryToGithubUrl(repository);
        }
        if (githubUrl == null) {
            githubUrl = ownerNameUrl;
        }
        if (githubUrl == null && prParsed != null) {
            githubUrl = (String) prParsed[0];
        }
        Long prNumber = ghParsed != null ? (Long) ghParsed[1] : null;
        if (prNumber == null
                && ghParsed == null
                && prParsed != null
                && prParsed[0].equals(githubUrl)) {
            prNumber = (Long) prParsed[1];
        }
        String repoPath = sv(params, "repositoryPath") != null ? sv(params, "repositoryPath") : sv(params, "repoPath");
        if (repoPath == null && githubUrl == null && repository != null) {
            repoPath = repositoryToLocalPath(repository);
        }
        String repoType = githubUrl != null
                ? "github"
                : params.get("environmentConfig") instanceof Map<?, ?> ? "remote" : "local";
        String initialPrompt = initialAgent != null && sv(initialAgent, "prompt") != null
                ? sv(initialAgent, "prompt")
                : sv(params, "initialMessage") != null
                        ? sv(params, "initialMessage")
                        : sv(params, "initialPrompt") != null ? sv(params, "initialPrompt") : sv(params, "prompt");
        String clonePath = sv(params, "clonePath") != null
                ? sv(params, "clonePath")
                : githubUrl != null ? repoPath : null;
        String branch = sv(params, "branch") != null ? sv(params, "branch") : sv(params, "baseRef");
        boolean isNewRepo = Boolean.TRUE.equals(params.get("isNewRepo"));
        String scope = sv(params, "scope");
        String specialist = initialAgent != null && sv(initialAgent, "specialist") != null
                ? sv(initialAgent, "specialist")
                : sv(params, "specialist");
        if (repoPath == null && githubUrl != null) {
            String known = knownRepoLocalPath(githubUrl);
            if (known != null) {
                repoPath = known;
                if (clonePath == null) {
                    clonePath = known;
                }
            }
        }
        var warnings = new ArrayList<Object>();
        String resolvedDefault = null;
        String localRepo = repoPath != null && Files.exists(Path.of(repoPath))
                ? repoPath
                : null;
        if (branch != null && localRepo != null) {
            String canonical = WorkspaceService.canonicaliseBaseRef(branch);
            String remote = sv(params, "remote") != null ? sv(params, "remote") : "origin";
            var path = Path.of(localRepo);
            if (GitCli.run(path, "rev-parse", "--git-dir").ok() && !baseRefResolves(path, canonical, remote)) {
                warnings.add("Base branch '" + branch + "' does not exist in " + localRepo + "; the default branch will be preselected in the dialog");
            }
        } else if (branch == null && localRepo != null) {
            try {
                resolvedDefault = WorkspaceService.repoDefaultBranch(Path.of(localRepo));
                branch = resolvedDefault;
            } catch (RuntimeException e) {
                branch = "main";
            }
        } else if (branch == null) {
            branch = "main";
        }
        params.remove("title");
        params.remove("statusMessage");
        if (githubUrl != null) {
            params.put("githubUrl", githubUrl);
        }
        if (prNumber != null) {
            params.put("prNumber", prNumber);
        }
        if (repoPath != null) {
            params.put("repositoryPath", repoPath);
        }
        if (clonePath != null) {
            params.put("clonePath", clonePath);
        }
        if (resolvedDefault != null) {
            params.put("baseRef", resolvedDefault);
        }
        var wc = new LinkedHashMap<String, Object>();
        if (initialPrompt != null) {
            wc.put("initialPrompt", initialPrompt);
        }
        if (repoPath != null) {
            wc.put("repoPath", repoPath);
        }
        wc.put("repoType", repoType);
        if (githubUrl != null) {
            wc.put("githubUrl", githubUrl);
        }
        if (prNumber != null) {
            wc.put("prNumber", prNumber);
        }
        if (clonePath != null) {
            wc.put("clonePath", clonePath);
        }
        wc.put("branch", branch == null ? "main" : branch);
        wc.put("isNewRepo", isNewRepo);
        if (scope != null) {
            wc.put("scope", scope);
        }
        if (specialist != null) {
            wc.put("specialist", specialist);
        }
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", "Create workspace" + titleSuffix);
        preview.put("summary", "Review and adjust workspace creation details before creating a new space.");
        preview.put("workspaceCreate", wc);
        if (!warnings.isEmpty()) {
            preview.put("warnings", warnings);
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("operation", "workspace.create");
        payload.put("params", params);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "workspace-create");
        String proposalId = "workspace-create-" + UUID.randomUUID();
        proposal.put("applyToolCallId", proposalId);
        proposal.put("payload", payload);
        proposal.put("preview", preview);
        Map<String, Object> extraFields = tryAutoApproveWorkspaceCreate(proposal, params, proposalId);
        Object res = proposalResult(proposal);
        if (!extraFields.isEmpty() && res instanceof Map<?, ?> rm) {
            @SuppressWarnings("unchecked")
            var out = new LinkedHashMap<String, Object>((Map<String, Object>) rm);
            out.putAll(extraFields);
            if (out.get("__mcpContentItems") instanceof List<?> items
                    && !items.isEmpty()
                    && items.getFirst() instanceof Map<?, ?> first
                    && first.get("text") instanceof String text) {
                try {
                    if (Json.parse(text) instanceof Map<?, ?> body) {
                        @SuppressWarnings("unchecked")
                        var merged = new LinkedHashMap<String, Object>((Map<String, Object>) body);
                        merged.putAll(extraFields);
                        @SuppressWarnings("unchecked")
                        var firstCopy = new LinkedHashMap<String, Object>((Map<String, Object>) first);
                        firstCopy.put("text", Json.writePretty(merged));
                        var itemsCopy = new ArrayList<Object>(items);
                        itemsCopy.set(0, firstCopy);
                        out.put("__mcpContentItems", itemsCopy);
                    }
                } catch (RuntimeException ignored) {
                    // keep original text
                }
            }
            return out;
        }
        return res;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> tryAutoApproveWorkspaceCreate(Map<String, Object> proposal, Map<String, Object> createParams, String proposalId) {
        var extra = new LinkedHashMap<String, Object>();
        if (agentId == null || runtime.service == null) {
            return extra;
        }
        var session = runtime.service.load(agentId);
        if (session == null
                || !session.autoApproveProposedWorkspaces
                || session.isBackground
                || session.parentAgentId != null
                || (session.metadata instanceof Map<?, ?> md && md.get("createdByAgentId") != null)) {
            return extra;
        }
        var callParams = new LinkedHashMap<String, Object>(createParams);
        var origin = new LinkedHashMap<String, Object>();
        origin.put("kind", "proposal");
        origin.put("proposalId", proposalId);
        origin.put("agentId", agentId);
        origin.put("sourceWorkspaceId", workspaceId);
        callParams.put("origin", origin);
        callParams.put("idempotencyKey", proposalId);
        try {
            Object created = rpc.call("workspace.create", callParams);
            proposal.put("autoApproved", true);
            String createdId = created instanceof Map<?, ?> cm && cm.get("workspace") instanceof Map<?, ?> wm && wm.get("id") instanceof String wid
                    ? wid
                    : null;
            if (createdId != null && runtime.pending != null) {
                try {
                    runtime.pending.recordAutoApprovedProposal(workspaceId, agentId, proposalId, createdId);
                } catch (RuntimeException e) {
                    extra.put("resolveWarning", "workspace " + createdId + " was created (auto-approved) but the proposal could not be marked applied: " + e.getMessage());
                }
            }
            extra.put("autoApproved", true);
            extra.put("outcome", "applied");
            if (created instanceof Map<?, ?> cm) {
                if (cm.get("workspace") instanceof Map<?, ?> wm) {
                    var wsOut = new LinkedHashMap<String, Object>();
                    for (String k : List.of("id", "title", "branch", "path")) {
                        if (wm.get(k) != null) {
                            wsOut.put(k, wm.get(k));
                        }
                    }
                    if (createdId != null) {
                        String title = wm.get("title") instanceof String t ? t : createdId;
                        String link = "intent://local/workspace/" + createdId;
                        wsOut.put("link", link);
                        wsOut.put("markdownLink", "[" + title + "](" + link + ")");
                    }
                    extra.put("workspace", wsOut);
                }
                if (cm.get("initialAgent") instanceof Map<?, ?> ia) {
                    var iaCopy = new LinkedHashMap<String, Object>((Map<String, Object>) ia);
                    for (String hidden : AgentBindings.AGENT_HIDDEN_FIELDS) {
                        iaCopy.remove(hidden);
                    }
                    extra.put("initialAgent", iaCopy);
                }
            }
        } catch (RuntimeException e) {
            String err = e.getMessage() == null ? e.toString() : e.getMessage();
            if (proposal.get("preview") instanceof Map<?, ?> prev) {
                var pm = (Map<String, Object>) prev;
                var warns = pm.get("warnings") instanceof List<?> wl ? new ArrayList<Object>(wl) : new ArrayList<Object>();
                warns.add("Auto-approve failed: " + err + ". Review and click Apply to retry.");
                pm.put("warnings", warns);
            }
            extra.put("autoApproved", false);
            extra.put("autoApproveError", err);
        }
        return extra;
    }

    // ---- settings ------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Object settingsList(Map<String, Object> args) {
        boolean includeValues = !(args.get("includeValues") instanceof Boolean b) || b;
        String category = args.get("category") instanceof String s ? s : null;
        var r = call("settings.list", new LinkedHashMap<>(),
                e -> "settings.list failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !(m.get("settings") instanceof List<?> all)) {
            throw new HostError("settings.list returned invalid shape");
        }
        var out = new ArrayList<Object>();
        for (Object setting : all) {
            if (category != null && !(setting instanceof Map<?, ?> sm && category.equals(sm.get("category")))) {
                continue;
            }
            if (!includeValues && setting instanceof Map<?, ?> sm) {
                var copy = new LinkedHashMap<>((Map<String, Object>) sm);
                copy.remove("value");
                out.add(copy);
            } else {
                out.add(setting);
            }
        }
        return out;
    }

    private Map<?, ?> settingGet(String path, Function<RpcException, String> onError) {
        var p = new LinkedHashMap<String, Object>();
        p.put("path", path);
        var r = call("settings.get", p, onError);
        if (!(r instanceof Map<?, ?> m) || !m.containsKey("definition")) {
            throw new HostError("settings.get returned invalid shape");
        }
        return m;
    }

    @SuppressWarnings("unchecked")
    private Object settingsGet(Map<String, Object> args) {
        if (!(args.get("path") instanceof String path)) {
            throw new HostError("get(path) requires a setting path");
        }
        var r = settingGet(path, e -> "settings.get failed: " + domainText(e));
        Object def = r.get("definition");
        if (!(def instanceof Map<?, ?> d)) {
            return def;
        }
        var merged = new LinkedHashMap<>((Map<String, Object>) d);
        merged.put("value", r.get("value"));
        merged.put("valueRedacted", Boolean.TRUE.equals(merged.get("sensitive")));
        return merged;
    }

    /** Rust's {@code f64} Display: integral values without a fraction. */
    static String f64(double d) {
        if (d == Math.rint(d) && !Double.isInfinite(d) && Math.abs(d) < 1e15) {
            return Long.toString((long) d);
        }
        return Double.toString(d);
    }

    private static void validateValue(String path, Map<?, ?> def,
            Object value) {
        Function<String, HostError> invalid = reason -> new HostError("Invalid app setting change: " + path + ": " + reason);
        if (value == null) {
            if (def.containsKey("defaultValue")) {
                throw invalid.apply("this setting cannot be cleared; propose a value");
            }
            return;
        }
        String type = def.get("type") instanceof String t ? t : "";
        switch (type) {
            case "boolean" -> {
                if (!(value instanceof Boolean)) {
                    throw invalid.apply("expected true or false");
                }
            }
            case "string" -> {
                if (!(value instanceof String)) {
                    throw invalid.apply("expected a string");
                }
            }
            case "object" -> {
                if (!(value instanceof Map<?, ?> || value instanceof List<?>)) {
                    throw invalid.apply("expected an object or array");
                }
            }
            case "enum" -> {
                var allowed = new ArrayList<String>();
                if (def.get("enumValues") instanceof List<?> l) {
                    l.forEach(v -> {
                        if (v instanceof String s) {
                            allowed.add(s);
                        }
                    });
                }
                if (!(value instanceof String s && allowed.contains(s))) {
                    throw invalid.apply("must be one of [" + String.join(", ", allowed) + "]");
                }
            }
            case "number" -> {
                if (!(value instanceof Number n)) {
                    throw invalid.apply("expected a number");
                }
                double x = n.doubleValue();
                if (def.get("min") instanceof Number min && x < min.doubleValue()) {
                    throw invalid.apply("must be >= " + f64(min.doubleValue()));
                }
                if (def.get("max") instanceof Number max && x > max.doubleValue()) {
                    throw invalid.apply("must be <= " + f64(max.doubleValue()));
                }
            }
            default -> {
                // any value
            }
        }
    }

    private record Validated(Map<?, ?> change,
            Map<?, ?> definition, boolean hasValue, Object current) {}

    private Object settingsPropose(Object args) {
        List<?> changes;
        if (args instanceof List<?> l) {
            changes = l;
        } else if (args instanceof Map<?, ?> m && m.get("changes") instanceof List<?> l) {
            changes = l;
        } else {
            throw new HostError("propose() requires an array of changes or { changes: [...] }");
        }
        if (changes.isEmpty()) {
            throw new HostError("propose() requires at least one change");
        }
        var validated = new ArrayList<Validated>();
        for (Object c : changes) {
            Map<?, ?> change = c instanceof Map<?, ?> m ? m : Map.of();
            if (!(change.get("path") instanceof String path)) {
                throw new HostError("Each change must have a 'path' field");
            }
            if (!change.containsKey("value")) {
                throw new HostError("Change for '" + path + "' must have a 'value' field");
            }
            var r = settingGet(path, e -> isNotFound(e) ? "Unknown app setting path: " + path : "settings.get failed: " + domainText(e));
            if (!(r.get("definition") instanceof Map<?, ?> def)) {
                throw new HostError("settings.get returned invalid shape");
            }
            if (Boolean.TRUE.equals(def.get("sensitive"))) {
                throw new HostError("Invalid app setting change: " + path + " setting is sensitive and cannot be changed via MCP proposals");
            }
            if (!Boolean.TRUE.equals(def.get("proposable"))) {
                throw new HostError("Invalid app setting change: " + path + " cannot be changed from a chat card (read-only or security-relevant); point the user to Settings instead");
            }
            validateValue(path, def, change.get("value"));
            validated.add(new Validated(change, def, r.containsKey("value"), r.get("value")));
        }
        var payloadChanges = new ArrayList<Object>();
        var fields = new ArrayList<Object>();
        for (var v : validated) {
            var pc = new LinkedHashMap<String, Object>();
            pc.put("path", v.change().get("path"));
            pc.put("value", v.change().get("value"));
            pc.put("reason", v.change().get("reason"));
            pc.put("apply", v.definition().get("apply"));
            payloadChanges.add(pc);
            String label = v.definition().get("label") instanceof String s ? s : "Setting";
            Object nv = v.change().get("value");
            String after = nv instanceof String s ? s : Json.write(nv);
            String before = !v.hasValue()
                    ? "null"
                    : v.current() instanceof String s ? s : Json.write(v.current());
            String type = v.definition().get("type") instanceof String t ? t : "";
            var f = new LinkedHashMap<String, Object>();
            f.put("key", v.change().get("path"));
            f.put("label", label);
            f.put("before", before);
            f.put("after", after);
            f.put("editable", true);
            f.put("multiline", type.equals("object") || type.equals("array"));
            fields.add(f);
        }
        String title;
        String summary;
        if (validated.size() == 1) {
            var only = validated.getFirst();
            String label = only.definition().get("label") instanceof String s ? s : "Setting";
            String valueStr = Json.write(only.change().get("value"));
            title = label + ": " + valueStr;
            summary = "Switch the " + label.toLowerCase(Locale.ROOT) + " to " + valueStr + ".";
        } else {
            var labels = new ArrayList<String>();
            validated.forEach(v -> {
                if (v.definition().get("label") instanceof String s) {
                    labels.add(s);
                }
            });
            title = "Update " + validated.size() + " settings";
            summary = String.join(", ", labels);
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("changes", payloadChanges);
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", title);
        preview.put("summary", summary);
        preview.put("applyLabel", "Apply");
        preview.put("fields", fields);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "settings-change");
        proposal.put("applyToolCallId", "settings-change-" + UUID.randomUUID());
        proposal.put("payload", payload);
        proposal.put("preview", preview);
        return proposalResult(proposal);
    }
}
