package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Workspace discussions (Labs chats): {@code discussion_ops.rs}, {@code
 * discussion_delivery.rs}, {@code discussion_activity.rs} and the {@code
 * discussion_*_repo.rs} stores. Humans post into the workspace conversation
 * or a named one; agents read and post only where they were explicitly
 * addressed. Addressed agents get a queued "explicit discussion message"
 * turn whose activity (queued → working → completed / failed / stopped) is
 * tracked on the message.
 */
final class Discussions {
    static final String DEFAULT_CONVERSATION = "default";
    static final int RECIPIENT_MAX = 31;
    static final int BODY_MAX_BYTES = 16 * 1024;
    static final int PAGE_MAX = 100;
    static final int PAGE_DEFAULT = 50;
    static final List<String> REACTIONS = List.of("👍", "👎", "👀", "✅", "🙈", "🙂");
    static final int REACTOR_MAX = 20;
    static final int PAGE_BUDGET_BYTES = 480_000;
    static final String ELIGIBLE = "(p.is_primary=1 OR EXISTS(SELECT 1 FROM workspace_member m WHERE m.workspace_id=? AND m.principal_id=p.id) OR (? <> '__chief__' AND EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id=p.id)))";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;

    Discussions(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    /** {@code DiscussionActor}: exactly one of a principal or an agent. */
    record Actor(String principalId, String agentId) {}

    // ---- router ----------------------------------------------------------------------------

    void register(Router router) {
        router.register(
                "discussion.rename",
                (p, c) -> manage(requireWs(p), requireNonEmpty(p, "conversationId"), GitService.requireStr(p, "name")));
        router.register("discussion.delete",
                (p, c) -> manage(requireWs(p), requireNonEmpty(p, "conversationId"), null));
        router.register(
                "discussion.conversations",
                (p, c) -> conversations(requireWs(p), optionalId(p.raw(), "beforeId"), limit(p.raw())));
        router.register(
                "discussion.recipients",
                (p, c) -> {
                    String ws = requireWs(p);
                    int lim = limit(p.raw());
                    Object q = p.raw().get("query");
                    if (q != null && !(q instanceof String)) {
                        throw RpcException.invalidParams("query must be a string");
                    }
                    return recipients(ws, q == null ? "" : (String) q,
                            optionalId(p.raw(), "afterPrincipalId"), lim);
                });
        router.register("discussion.list", (p, c) -> listRpc(p));
        router.register(
                "discussion.react",
                (p, c) -> {
                    String ws = requireWs(p);
                    String message = GitService.requireStr(p, "messageId");
                    String reaction = GitService.requireStr(p, "reaction");
                    if (!(p.raw().get("active") instanceof Boolean active)) {
                        throw RpcException.invalidParams("active must be a boolean");
                    }
                    String conv = optionalId(p.raw(), "conversationId");
                    return react(ws, conv == null ? DEFAULT_CONVERSATION : conv, message,
                            reaction, active);
                });
        router.register("discussion.stopAgent", (p, c) -> controlRpc(p, false));
        router.register("discussion.retryAgent", (p, c) -> controlRpc(p, true));
        router.register("discussion.send", (p, c) -> sendRpc(p));
    }

    private static String requireWs(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private static String requireNonEmpty(Params p, String name) {
        if (p.raw().get(name) instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * {@code discussion_optional_id}: absent is none; else a nonblank string of
     * at most 128 bytes.
     */
    static String optionalId(Map<String, Object> p, String name) {
        Object v = p.get(name);
        if (v == null) {
            return null;
        }
        if (!(v instanceof String s) || s.isBlank() || s.getBytes(StandardCharsets.UTF_8).length > 128) {
            throw RpcException.invalidParams(name + " must be a nonblank string of at most 128 UTF-8 bytes");
        }
        return s;
    }

    /** {@code discussion_limit}. */
    static int limit(Map<String, Object> p) {
        Object v = p.get("limit");
        if (v == null) {
            return PAGE_DEFAULT;
        }
        if (!(v instanceof Long l) || l < 1 || l > 100) {
            throw RpcException.invalidParams("limit must be an integer from 1 to 100");
        }
        return l.intValue();
    }

    private Object listRpc(Params p) {
        var raw = p.raw();
        String ws = requireWs(p);
        Long before = null;
        Long after = null;
        if (raw.containsKey("beforeSequence")) {
            if (!(raw.get("beforeSequence") instanceof Long b) || b <= 0) {
                throw RpcException.invalidParams("beforeSequence must be a positive integer");
            }
            before = b;
        }
        if (raw.containsKey("afterSequence")) {
            if (!(raw.get("afterSequence") instanceof Long a) || a < 0) {
                throw RpcException.invalidParams("afterSequence must be a nonnegative integer");
            }
            after = a;
        }
        if (before != null && after != null) {
            throw RpcException.invalidParams("beforeSequence and afterSequence are mutually exclusive");
        }
        int lim = PAGE_DEFAULT;
        if (raw.containsKey("limit")) {
            if (!(raw.get("limit") instanceof Long l) || l < 1 || l > 100) {
                throw RpcException.invalidParams("limit must be an integer from 1 to 100");
            }
            lim = l.intValue();
        }
        String conv = optionalId(raw, "conversationId");
        return history(ws, conv == null ? DEFAULT_CONVERSATION : conv, before,
                after, lim);
    }

    @SuppressWarnings("unchecked")
    private Object sendRpc(Params p) {
        var raw = p.raw();
        String ws = requireWs(p);
        String messageId = GitService.requireStr(p, "messageId");
        String body = GitService.requireStr(p, "body");
        var t = new Target();
        t.conversationId = optionalId(raw, "conversationId");
        if (raw.containsKey("recipientPrincipalIds")) {
            if (!(raw.get("recipientPrincipalIds") instanceof List<?> l)) {
                throw RpcException.invalidParams("recipientPrincipalIds must be an array");
            }
            t.recipientPrincipalIds = new ArrayList<>();
            for (Object o : l) {
                if (!(o instanceof String s) || s.isEmpty()) {
                    throw RpcException.invalidParams("recipientPrincipalIds must contain nonempty strings");
                }
                t.recipientPrincipalIds.add(s);
            }
        }
        if (raw.containsKey("recipientAgentIds")) {
            t.recipientAgentIds = stringArray(raw.get("recipientAgentIds"), "recipientAgentIds must be an array of strings");
        }
        if (raw.containsKey("createConversation")) {
            if (!(raw.get("createConversation") instanceof Boolean b)) {
                throw RpcException.invalidParams("createConversation must be a boolean");
            }
            t.createConversation = b;
        }
        if (raw.containsKey("principalMentions")) {
            t.principalMentions = mentions(raw.get("principalMentions"), "principalId", "invalid principalMentions");
        }
        if (raw.containsKey("agentMentions")) {
            t.agentMentions = mentions(raw.get("agentMentions"), "agentId", "invalid agentMentions");
        }
        t.replyToMessageId = optionalId(raw, "replyToMessageId");
        return send(ws, messageId, body, t);
    }

    static List<String> stringArray(Object v, String error) {
        if (v == null) {
            return new ArrayList<>();
        }
        if (!(v instanceof List<?> l)) {
            throw RpcException.invalidParams(error);
        }
        var out = new ArrayList<String>();
        for (Object o : l) {
            if (!(o instanceof String s)) {
                throw RpcException.invalidParams(error);
            }
            out.add(s);
        }
        return out;
    }

    /**
     * serde of {@code Discussion*Mention} (deny_unknown_fields): {id, name,
     * start, end}.
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> mentions(Object v, String idKey, String error) {
        if (v == null) {
            return new ArrayList<>();
        }
        if (!(v instanceof List<?> l)) {
            throw RpcException.invalidParams(error);
        }
        var out = new ArrayList<Map<String, Object>>();
        for (Object o : l) {
            if (!(o instanceof Map<?, ?> m)
                    || !(m.get(idKey) instanceof String)
                    || !(m.get("name") instanceof String)
                    || !(m.get("start") instanceof Long s)
                    || s < 0
                    || s > 0xFFFFFFFFL
                    || !(m.get("end") instanceof Long e)
                    || e < 0
                    || e > 0xFFFFFFFFL
                    || !m.keySet()
                         .stream()
                         .allMatch(k -> List.of(idKey, "name", "start", "end").contains(k))) {
                throw RpcException.invalidParams(error);
            }
            var mention = new LinkedHashMap<String, Object>();
            mention.put(idKey, m.get(idKey));
            mention.put("name", m.get("name"));
            mention.put("start", m.get("start"));
            mention.put("end", m.get("end"));
            out.add(mention);
        }
        return out;
    }

    private Object controlRpc(Params p, boolean retry) {
        var raw = p.raw();
        if (!(raw.get("workspaceId") instanceof String ws)
                || !(raw.get("messageId") instanceof String message)
                || !(raw.get("agentId") instanceof String agent)
                || !(raw.get("attempt") instanceof Long attempt)
                || attempt < 0
                || attempt > 0xFFFFFFFFL
                || (raw.get("conversationId") != null && !(raw.get("conversationId") instanceof String))) {
            throw RpcException.invalidParams("expected workspaceId, messageId, agentId and positive attempt");
        }
        String conv = raw.get("conversationId") instanceof String c ? c : DEFAULT_CONVERSATION;
        if (attempt == 0 || message.isBlank() || agent.isEmpty()) {
            throw RpcException.invalidParams("invalid discussion invocation");
        }
        return control(ws, conv, message, agent, attempt, retry);
    }

    // ---- callers and access ----------------------------------------------------------------

    /**
     * {@code discussion_human}: a human connection that is a member of the
     * workspace.
     */
    private String human(String ws) {
        String principal = Caller.principalId();
        if (principal == null || CallerAgent.id() != null) {
            throw RpcException.forbidden("workspace discussions require a human connection");
        }
        if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
            throw RpcException.notFound("not found: workspace " + ws);
        }
        return principal;
    }

    private static RpcException missing() {
        return RpcException.notFound("not found: Discussion not found");
    }

    /** {@code read_conversation}. */
    private Map<String, Object> readConversation(Connection db, String ws, String id) throws SQLException {
        var named = store.rows(db, "SELECT * FROM workspace_discussion_conversation WHERE workspace_id=? AND id=?",
                ws, id);
        if (!named.isEmpty()) {
            var r = named.getFirst();
            if (r.get("deleted_at") != null) {
                throw missing();
            }
            return conversationMap(r.get("name"), id, ws, "workspace",
                    new ArrayList<>(), (String) r.get("created_at"));
        }
        if (id.equals(DEFAULT_CONVERSATION)) {
            var w = store.rows(db, "SELECT created_at FROM workspace WHERE id=?", ws);
            if (w.isEmpty()) {
                throw missing();
            }
            return conversationMap(null, id, ws, "workspace", new ArrayList<>(),
                    (String) w.getFirst().get("created_at"));
        }
        var rows = store.rows(db, "SELECT * FROM discussion_conversation WHERE workspace_id=? AND id=?", ws, id);
        if (rows.isEmpty()) {
            throw missing();
        }
        var r = rows.getFirst();
        return conversationMap(null, id, ws, (String) r.get("kind"),
                Json.parse((String) r.get("participants_json")), (String) r.get("created_at"));
    }

    private static Map<String, Object> conversationMap(Object name, String id, String ws,
            String kind, Object participants, String createdAt) {
        var m = new LinkedHashMap<String, Object>();
        if (name != null) {
            m.put("name", name);
        }
        m.put("id", id);
        m.put("workspaceId", ws);
        m.put("kind", kind);
        m.put("participants", participants);
        m.put("createdAt", createdAt);
        return m;
    }

    private Map<String, Object> conversation(String ws, String id) {
        return store.tx(db -> readConversation(db, ws, id));
    }

    /**
     * {@code discussion_access}: humans see workspace conversations and legacy
     * ones they joined.
     */
    private String access(String ws, String conversation) {
        String principal = human(ws);
        if (!"workspace".equals(conversation(ws, conversation).get("kind")) && store.tx(db -> store.rows(db, "SELECT 1 FROM discussion_participant WHERE workspace_id=? AND conversation_id=? AND principal_id=?",
                ws, conversation, principal))
                .isEmpty()) {
            throw missing();
        }
        return principal;
    }

    /** {@code agent_access_in}: an agent reads and posts where it was addressed. */
    private boolean agentAccess(Connection db, String ws, String conversation,
            String agent)
            throws SQLException {
        try {
            if (!"workspace".equals(readConversation(db, ws, conversation)
                    .get("kind"))) {
                return false;
            }
        } catch (RpcException e) {
            if (e.code() == RpcException.notFound("x").code()) {
                return false;
            }
            throw e;
        }
        return !store.rows(db, "SELECT 1 FROM discussion_agent_grant g JOIN agent_session a ON a.id=g.agent_id AND a.workspace_id=g.workspace_id " + "WHERE g.workspace_id=? AND g.conversation_id=? AND g.agent_id=? AND a.retired_at IS NULL AND a.status<>'deleted'",
                ws, conversation, agent)
                     .isEmpty();
    }

    private void requireAgentAccess(String ws, String conversation, String agent) {
        if (!store.tx(db -> agentAccess(db, ws, conversation, agent))) {
            throw missing();
        }
    }

    // ---- messages ----------------------------------------------------------------------------

    /**
     * {@code message}: a stored row as the wire message, with the viewer's
     * reaction marks.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> message(Map<String, Object> r) {
        var reactions = (List<Object>) Json.parse((String) r.get("reactions_json"));
        Object selRaw = r.get("viewer_reactions");
        var selected = selRaw instanceof String s
                ? (List<Object>) Json.parse(s)
                : List.of();
        for (Object o : reactions) {
            if (o instanceof Map<?, ?> m) {
                ((Map<String, Object>) m).put("reacted", selected.contains(m.get("reaction")));
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", r.get("id"));
        m.put("workspaceId", r.get("workspace_id"));
        m.put("conversationId", r.get("conversation_id"));
        m.put("sequence", r.get("sequence"));
        m.put("body", r.get("body"));
        m.put("recipientAgentIds", Json.parse((String) r.get("recipient_agent_ids_json")));
        m.put("agentActivity", Json.parse((String) r.get("agent_activity_json")));
        m.put("agentMentions", Json.parse((String) r.get("agent_mentions_json")));
        m.put("principalMentions", Json.parse((String) r.get("principal_mentions_json")));
        m.put("author", Json.parse((String) r.get("author_json")));
        m.put("createdAt", r.get("created_at"));
        m.put("replyToMessageId", r.get("reply_to_message_id"));
        m.put("replyTo", r.get("reply_to_json") instanceof String rt ? Json.parse(rt) : null);
        m.put("reactions", reactions);
        m.put("reactionVersion", r.get("reaction_version"));
        return m;
    }

    /**
     * {@code discussion_history_op}: a page of the conversation for a human or
     * an addressed agent.
     */
    Map<String, Object> history(String ws, String id, Long before,
            Long after, int limit) {
        String agent = CallerAgent.id();
        String principal = null;
        if (agent != null) {
            requireAgentAccess(ws, id, agent);
        } else {
            principal = access(ws, id);
        }
        if (limit < 1
                || limit > PAGE_MAX
                || (before != null && before <= 0)
                || (after != null && after < 0)
                || (before != null && after != null)) {
            throw RpcException.invalidParams("invalid params: invalid discussion page bounds");
        }
        boolean forward = after != null;
        long cursor = forward ? after : before != null ? before : Long.MAX_VALUE;
        String sql = "SELECT m.*, (SELECT json_group_array(reaction) FROM discussion_reaction r WHERE r.message_id=m.id AND (r.principal_id=? OR r.agent_id=?)) AS viewer_reactions "
                + "FROM workspace_discussion_message m WHERE workspace_id=? AND conversation_id=? AND sequence "
                + (forward ? ">" : "<")
                + " ? ORDER BY sequence "
                + (forward ? "ASC" : "DESC")
                + " LIMIT ?";
        String pid = principal;
        var rows = store.tx(db -> store.rows(db, sql, pid, agent, ws, id,
                cursor, (long) limit + 1));
        boolean hasMore = rows.size() > limit;
        var messages = new ArrayList<Map<String, Object>>();
        for (int i = 0;
             i < rows.size() && i < limit;
             i++) {
            messages.add(message(rows.get(i)));
        }
        if (!forward) {
            Collections.reverse(messages);
        }
        // bound_discussion_page: keep the page under the byte budget.
        int n = messages.size();
        long used = 0;
        int keep = 0;
        for (int i = 0; i < n; i++) {
            used += Json.write(messages.get(forward ? i : n - 1 - i)).getBytes(StandardCharsets.UTF_8).length + 1;
            if (keep > 0 && used > PAGE_BUDGET_BYTES) {
                break;
            }
            keep++;
        }
        if (keep < n) {
            if (forward) {
                messages.subList(keep, n).clear();
            } else {
                messages.subList(0, n - keep).clear();
            }
            hasMore = true;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("messages", messages);
        out.put("hasMore", hasMore);
        out.put("conversation", conversation(ws, id));
        return out;
    }

    /** {@code discussion_conversations_op}. */
    Map<String, Object> conversations(String ws, String before, int limit) {
        String agent = CallerAgent.id();
        if (limit < 1 || limit > 100 || "".equals(before)) {
            throw RpcException.invalidParams("invalid params: invalid conversation page bounds");
        }
        if (agent != null) {
            var ids = store.tx(
                    db -> store.rows(db, "SELECT g.conversation_id FROM discussion_agent_grant g JOIN agent_session a ON a.id=g.agent_id AND a.workspace_id=g.workspace_id " + "WHERE g.workspace_id=? AND g.agent_id=? AND a.retired_at IS NULL AND a.status<>'deleted' AND g.conversation_id<? ORDER BY g.conversation_id DESC LIMIT ?",
                            ws, agent, before == null ? "~" : before, (long) limit + 1));
            var list = new ArrayList<Object>();
            for (int i = 0;
                 i < ids.size() && i < limit;
                 i++) {
                list.add(conversation(ws, (String) ids.get(i).get("conversation_id")));
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("conversations", list);
            out.put("hasMore", ids.size() > limit);
            return out;
        }
        String principal = human(ws);
        String cursor = before == null || before.equals(DEFAULT_CONVERSATION)
                ? "~"
                : before;
        var rows = store.tx(db -> store.rows(db, "SELECT c.id,c.workspace_id,c.kind,c.participants_json,c.created_at,NULL AS name FROM discussion_conversation c WHERE c.workspace_id=? AND c.id < ? " + "AND EXISTS(SELECT 1 FROM discussion_participant p WHERE p.conversation_id=c.id AND p.principal_id=?) UNION ALL SELECT id,workspace_id,'workspace' AS kind,'[]' AS participants_json,created_at,name " + "FROM workspace_discussion_conversation WHERE workspace_id=? AND id<>'default' AND id<? AND deleted_at IS NULL ORDER BY id DESC LIMIT ?",
                ws, cursor, principal, ws, cursor, (long) limit + 1));
        var list = new ArrayList<Object>();
        if (before == null) {
            try {
                list.add(conversation(ws, DEFAULT_CONVERSATION));
            } catch (RpcException e) {
                // workspace gone mid-read
            }
        }
        for (var r : rows) {
            list.add(
                    conversationMap(
                            r.get("name"),
                            (String) r.get("id"),
                            ws,
                            (String) r.get("kind"),
                            Json.parse((String) r.get("participants_json")),
                            (String) r.get("created_at")));
        }
        boolean hasMore = list.size() > limit;
        var out = new LinkedHashMap<String, Object>();
        out.put("conversations", new ArrayList<>(list.subList(0, Math.min(limit, list.size()))));
        out.put("hasMore", hasMore);
        return out;
    }

    /** {@code discussion_recipients}: eligible people to mention. */
    Map<String, Object> recipients(String ws, String query, String after,
            int limit) {
        String principal = human(ws);
        if (limit < 1
                || limit > 100
                || query.getBytes(StandardCharsets.UTF_8).length > 256
                || "".equals(after)) {
            throw RpcException.invalidParams("invalid params: invalid recipient page bounds");
        }
        var rows = store.tx(
                db -> store.rows(
                        db,
                        "SELECT p.id,p.login,p.display_name,p.avatar_url FROM principal p WHERE p.id<>? AND p.id>? AND " + ELIGIBLE + " AND instr(lower(coalesce(p.login,'') || ' ' || coalesce(p.display_name,'') || ' ' || p.id),lower(?))>0 ORDER BY p.id LIMIT ?",
                        principal,
                        after == null ? "" : after,
                        ws,
                        ws,
                        query,
                        (long) limit + 1));
        var members = new ArrayList<Object>();
        for (int i = 0;
             i < rows.size() && i < limit;
             i++) {
            members.add(profile(rows.get(i)));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("members", members);
        out.put("hasMore", rows.size() > limit);
        return out;
    }

    private static Map<String, Object> profile(Map<String, Object> r) {
        var m = new LinkedHashMap<String, Object>();
        m.put("principalId", r.get("id"));
        m.put("login", r.get("login"));
        m.put("displayName", r.get("display_name"));
        m.put("avatarUrl", r.get("avatar_url"));
        return m;
    }

    // ---- send --------------------------------------------------------------------------------

    /** {@code DiscussionTarget}. */
    static final class Target {
        boolean createConversation;
        List<Map<String, Object>> principalMentions = new ArrayList<>();
        List<Map<String, Object>> agentMentions = new ArrayList<>();
        List<String> recipientAgentIds = new ArrayList<>();
        String conversationId;
        List<String> recipientPrincipalIds;
        String replyToMessageId;
    }

    private static boolean spanIs(String body, long start, long end,
            String name) {
        if (start >= end || end > body.length()) {
            return false;
        }
        return body.substring((int) start, (int) end).equals("@" + name);
    }

    /**
     * {@code validate_agent_mentions} / {@code validate_principal_mentions}
     * (UTF-16 offsets).
     */
    static void validateMentions(String body, Target t) {
        if (t.agentMentions.size() > 100) {
            throw RpcException.invalidParams("invalid params: too many agent mentions");
        }
        long end = 0;
        for (var m : t.agentMentions) {
            long s = (Long) m.get("start");
            long e = (Long) m.get("end");
            String name = (String) m.get("name");
            if (name.isBlank()
                    || name.getBytes(StandardCharsets.UTF_8).length > 256
                    || s < end
                    || s >= e
                    || !t.recipientAgentIds.contains(m.get("agentId"))
                    || !spanIs(body, s, e, name)) {
                throw RpcException.invalidParams("invalid params: invalid selected agent mention");
            }
            end = e;
        }
        if (t.principalMentions.size() > 100) {
            throw RpcException.invalidParams("invalid params: too many principal mentions");
        }
        end = 0;
        for (var m : t.principalMentions) {
            long s = (Long) m.get("start");
            long e = (Long) m.get("end");
            String name = (String) m.get("name");
            boolean overlaps = t.agentMentions.stream().anyMatch(a -> s < (Long) a.get("end") && (Long) a.get("start") < e);
            if (((String) m.get("principalId")).isBlank()
                    || name.isBlank()
                    || name.getBytes(StandardCharsets.UTF_8).length > 256
                    || s < end
                    || s >= e
                    || !spanIs(body, s, e, name)
                    || overlaps) {
                throw RpcException.invalidParams("invalid params: invalid selected principal mention");
            }
            end = e;
        }
    }

    /** {@code discussion_send_to_op} + {@code send_discussion_message}. */
    @SuppressWarnings("unchecked")
    Map<String, Object> send(String ws, String messageId, String body,
            Target t) {
        String agent = CallerAgent.id();
        if (t.createConversation
                && (t.conversationId != null || t.recipientPrincipalIds != null || agent != null)) {
            throw RpcException.invalidParams("invalid params: createConversation requires a human and no conversation or private recipients");
        }
        if (agent != null && !t.principalMentions.isEmpty()) {
            throw RpcException.forbidden("only humans may mention people");
        }
        String principal = null;
        String conv = t.conversationId == null ? DEFAULT_CONVERSATION : t.conversationId;
        if (agent != null) {
            if (t.recipientPrincipalIds != null) {
                throw RpcException.forbidden("agents cannot create private discussions");
            }
            requireAgentAccess(ws, conv, agent);
        } else {
            principal = human(ws);
        }
        if (messageId.isBlank() || messageId.getBytes(StandardCharsets.UTF_8).length > 128) {
            throw RpcException.invalidParams("invalid params: messageId must be nonblank and at most 128 UTF-8 bytes");
        }
        if (body.isBlank() || body.getBytes(StandardCharsets.UTF_8).length > BODY_MAX_BYTES) {
            throw RpcException.invalidParams("invalid params: body must be nonblank and at most 16384 UTF-8 bytes");
        }
        if (t.replyToMessageId != null && (t.replyToMessageId.isBlank() || t.replyToMessageId.getBytes(StandardCharsets.UTF_8).length > 128)) {
            throw RpcException.invalidParams("invalid params: replyToMessageId must be nonblank and at most 128 UTF-8 bytes");
        }
        if (t.conversationId != null && t.recipientPrincipalIds != null) {
            throw RpcException.invalidParams("invalid params: conversationId and recipientPrincipalIds are mutually exclusive");
        }
        if (t.recipientPrincipalIds != null) {
            throw RpcException.invalidParams("invalid params: private discussion creation is no longer supported");
        }
        if (agent == null && !t.createConversation) {
            access(ws, conv);
        }
        if (!t.createConversation && !"workspace".equals(conversation(ws, conv).get("kind"))) {
            throw RpcException.forbidden("legacy private discussions are read-only");
        }
        var author = new LinkedHashMap<String, Object>();
        String actorName;
        if (agent != null) {
            var rows = store.tx(db -> store.rows(db, "SELECT name FROM agent_session WHERE id=?", agent));
            actorName = rows.isEmpty() ? null : (String) rows.getFirst().get("name");
            author.put("principalId", null);
            author.put("agentId", agent);
            author.put("login", null);
            author.put("displayName", actorName);
            author.put("avatarUrl", null);
        } else {
            String pid = principal;
            var rows = store.tx(db -> store.rows(db, "SELECT login,display_name,avatar_url FROM principal WHERE id=?", pid));
            var r = rows.isEmpty() ? Map.<String, Object>of() : rows.getFirst();
            author.put("principalId", principal);
            author.put("login", r.get("login"));
            author.put("displayName", r.get("display_name"));
            author.put("avatarUrl", r.get("avatar_url"));
        }
        String pid = principal;
        Object[] result = store.tx(db -> storeSend(db, ws, messageId, body, author, pid,
                agent, t));
        var message = (Map<String, Object>) result[0];
        var conversation = (Map<String, Object>) result[1];
        boolean inserted = (Boolean) result[2];
        if (inserted) {
            if (t.createConversation) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", ws);
                data.put("conversationId", conversation.get("id"));
                data.put("conversation", conversation);
                events.publishTransient("discussion:created", ws, data);
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            data.put("conversationId", conversation.get("id"));
            data.put("conversation", conversation);
            data.put("message", message);
            events.publishTransient("discussion:message", ws, data);
        }
        if (!((List<Object>) message.get("recipientAgentIds")).isEmpty()) {
            dispatchDeliveries((String) message.get("id"));
        }
        var state = reactionState(ws, (String) message.get("conversationId"),
                (String) message.get("id"), new Actor(principal, agent));
        message.put("reactions", state.get("reactions"));
        message.put("reactionVersion", state.get("reactionVersion"));
        var out = new LinkedHashMap<String, Object>();
        out.put("message", message);
        out.put("conversation", conversation);
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object[] storeSend(
            Connection db,
            String ws,
            String key,
            String body,
            Map<String, Object> author,
            String principal,
            String agent,
            Target t)
            throws SQLException {
        String conv = t.conversationId == null ? DEFAULT_CONVERSATION : t.conversationId;
        if ((agent != null || !t.recipientAgentIds.isEmpty())
                && ((!t.createConversation && !"workspace".equals(readConversation(db, ws, conv).get("kind"))) || t.recipientPrincipalIds != null)) {
            throw RpcException.forbidden("agent messaging is available only in the workspace discussion");
        }
        validateMentions(body, t);
        var recipients = new ArrayList<>(t.recipientAgentIds);
        Collections.sort(recipients);
        boolean dup = false;
        for (int i = 1; i < recipients.size(); i++) {
            dup |= recipients.get(i).equals(recipients.get(i - 1));
        }
        if (recipients.size() > RECIPIENT_MAX || dup || recipients.stream().anyMatch(id -> id.isBlank() || id.equals(agent))) {
            throw RpcException.invalidParams("invalid params: recipientAgentIds must contain at most 31 distinct other agents");
        }
        if (agent != null) {
            if (!agentAccess(db, ws, conv, agent)) {
                throw missing();
            }
        } else if (store.rows(db, "SELECT 1 FROM principal p JOIN workspace w ON w.id=? WHERE p.id=? AND " + ELIGIBLE,
                ws, principal, ws, ws)
                        .isEmpty()) {
            throw missing();
        }
        if (t.createConversation && !store.rows(db, "SELECT 1 FROM workspace_discussion_conversation WHERE workspace_id=? AND first_principal_id=? AND first_client_message_id=? AND deleted_at IS NOT NULL",
                ws, principal, key)
                .isEmpty()) {
            throw missing();
        }
        var old = store.rows(db, "SELECT * FROM workspace_discussion_message WHERE workspace_id=? AND principal_id IS ? AND agent_id IS ? AND client_message_id=?",
                ws, principal, agent, key);
        if (!old.isEmpty()) {
            var message = message(old.getFirst());
            var conversation = readConversation(db, ws, (String) message.get("conversationId"));
            boolean sameTarget = t.createConversation ? !store.rows(db, "SELECT 1 FROM workspace_discussion_conversation WHERE workspace_id=? AND id=? AND first_message_id=?",
                    ws, conversation.get("id"), message.get("id"))
                    .isEmpty()
                    : conv.equals(message.get("conversationId"));
            if (!Json.write(message.get("principalMentions")).equals(Json.write(t.principalMentions))
                    || !Json.write(message.get("agentMentions")).equals(Json.write(t.agentMentions))
                    || !Json.write(message.get("recipientAgentIds")).equals(Json.write(recipients))
                    || !body.equals(message.get("body"))
                    || !sameTarget
                    || !Objects.equals(message.get("replyToMessageId"), t.replyToMessageId)) {
                throw RpcException.invalidParams("invalid params: messageId was already used with a different body, conversation or reply target");
            }
            validatePrincipalRecipients(db, ws, (String) message.get("conversationId"), t);
            return new Object[] {message, conversation, false};
        }
        for (String recipient : recipients) {
            if (store.rows(db, "SELECT 1 FROM agent_session WHERE workspace_id=? AND id=? AND retired_at IS NULL AND status<>'deleted'",
                    ws, recipient)
                     .isEmpty()) {
                throw missing();
            }
        }
        String id = EventBus.uuidV7();
        Map<String, Object> conversation;
        if (t.createConversation) {
            conversation = conversationMap(null, EventBus.uuidV7(), ws, "workspace",
                    new ArrayList<>(), Ids.now());
            store.exec(db, "INSERT INTO workspace_discussion_conversation(workspace_id,id,first_message_id,first_principal_id,first_client_message_id,created_at) VALUES(?,?,?,?,?,?)",
                    ws, conversation.get("id"), id, principal, key, conversation.get("createdAt"));
        } else {
            conversation = readConversation(db, ws, conv);
        }
        String convId = (String) conversation.get("id");
        validatePrincipalRecipients(db, ws, convId, t);
        String reply = null;
        if (t.replyToMessageId != null) {
            var rows = store.rows(db, "SELECT * FROM workspace_discussion_message WHERE workspace_id=? AND conversation_id=? AND id=?",
                    ws, convId, t.replyToMessageId);
            if (rows.isEmpty()) {
                throw missing();
            }
            var original = message(rows.getFirst());
            var r = new LinkedHashMap<String, Object>();
            r.put("id", original.get("id"));
            r.put("author", original.get("author"));
            r.put("body", original.get("body"));
            reply = Json.write(r);
        }
        store.exec(
                db,
                "INSERT INTO workspace_discussion_message(id,workspace_id,conversation_id,sequence,principal_id,client_message_id,body,author_json,created_at,reply_to_message_id,reply_to_json," + "agent_id,recipient_agent_ids_json,agent_mentions_json,principal_mentions_json) VALUES(?,?,?,(SELECT COALESCE(MAX(sequence),0)+1 FROM workspace_discussion_message WHERE workspace_id=? AND conversation_id=?)," + "?,?,?,?,?,?,?,?,?,?,?)",
                id,
                ws,
                convId,
                ws,
                convId,
                principal,
                key,
                body,
                Json.write(author),
                Ids.now(),
                t.replyToMessageId,
                reply,
                agent,
                Json.write(recipients),
                Json.write(t.agentMentions),
                Json.write(t.principalMentions));
        String now = Ids.now();
        for (String recipient : recipients) {
            store.exec(db, "INSERT INTO discussion_agent_activity(message_id,agent_id,attempt,version,state,updated_at,turn_id) VALUES(?,?,1,1,'queued',?,?)",
                    id, recipient, now, "discussion:" + id + ":" + recipient);
            store.exec(db, "INSERT OR IGNORE INTO discussion_agent_grant(workspace_id,conversation_id,agent_id) VALUES(?,?,?)",
                    ws, convId, recipient);
            store.exec(db, "INSERT INTO discussion_agent_delivery(message_id,agent_id,workspace_id) VALUES(?,?,?)",
                    id, recipient, ws);
        }
        refreshActivity(db, id);
        var row = store.rows(db, "SELECT * FROM workspace_discussion_message WHERE id=?", id);
        return new Object[] {message(row.getFirst()), conversation, true};
    }

    private void validatePrincipalRecipients(Connection db, String ws, String conv,
            Target t)
            throws SQLException {
        if (t.principalMentions.isEmpty()) {
            return;
        }
        var ids = new HashSet<Object>();
        t.principalMentions.forEach(m -> ids.add(m.get("principalId")));
        var rows = store.rows(
                db,
                "SELECT COUNT(*) AS n FROM principal p WHERE p.id IN (SELECT value FROM json_each(?)) AND " + ELIGIBLE + " AND (?='default' OR EXISTS(SELECT 1 FROM workspace_discussion_conversation wdc WHERE wdc.workspace_id=? AND wdc.id=? AND wdc.deleted_at IS NULL) " + "OR EXISTS(SELECT 1 FROM discussion_participant d WHERE d.workspace_id=? AND d.conversation_id=? AND d.principal_id=p.id))",
                Json.write(new ArrayList<>(ids)),
                ws,
                ws,
                conv,
                ws,
                conv,
                ws,
                conv);
        if ((Long) rows.getFirst().get("n") != ids.size()) {
            throw missing();
        }
    }

    static void refreshActivity(Store store, Connection db, String message) throws SQLException {
        store.exec(db, "UPDATE workspace_discussion_message SET agent_activity_json=(SELECT json_group_array(json_object('agentId',agent_id,'attempt',attempt,'version',version,'state',state," + "'updatedAt',updated_at,'error',error)) FROM (SELECT * FROM discussion_agent_activity WHERE message_id=? ORDER BY agent_id)) WHERE id=?",
                message, message);
    }

    private void refreshActivity(Connection db, String message) throws SQLException {
        refreshActivity(store, db, message);
    }

    // ---- delivery and activity ---------------------------------------------------------------

    /**
     * {@code admit_discussion_deliveries}: queue each pending delivery as an
     * agent turn.
     */
    @SuppressWarnings("unchecked")
    void dispatchDeliveries(String messageId) {
        var pending = store.tx(
                db -> store.rows(db, "SELECT m.*,d.agent_id AS recipient_agent_id,a.turn_id AS invocation_turn_id,a.attempt AS invocation_attempt FROM discussion_agent_delivery d "
                        + "JOIN workspace_discussion_message m ON m.id=d.message_id JOIN discussion_agent_activity a ON a.message_id=d.message_id AND a.agent_id=d.agent_id "
                        + (messageId == null ? "" : "WHERE d.message_id=? ")
                        + "ORDER BY d.message_id,d.agent_id LIMIT 100",
                        messageId == null ? new Object[0] : new Object[] {messageId}));
        for (var row : pending) {
            var m = message(row);
            String agent = (String) row.get("recipient_agent_id");
            String turn = (String) row.get("invocation_turn_id");
            var authorMap = (Map<String, Object>) m.get("author");
            String author = authorMap.get("displayName") instanceof String d
                    ? d
                    : authorMap.get("login") instanceof String l ? l : "Workspace member";
            String conv = Json.write(m.get("conversationId"));
            String content = "[EXPLICIT DISCUSSION MESSAGE]\n"
                    + author
                    + " addressed you in the workspace discussion.\nConversation ID: "
                    + conv
                    + "\nMessage ID: "
                    + m.get("id")
                    + "\n\n"
                    + m.get("body")
                    + "\n\nRead context with ws.discussion.list("
                    + conv
                    + "). Reply to this discussion with ws.discussion.send("
                    + conv
                    + ", body, { messageId: aUniqueRetryKey }). Only explicit send calls post replies; your final response is not posted. Other discussion messages are not delivered automatically.";
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put("type", "discussion_message");
            metadata.put("workspaceId", m.get("workspaceId"));
            metadata.put("conversationId", m.get("conversationId"));
            metadata.put("discussionMessageId", m.get("id"));
            metadata.put("discussionAttempt", row.get("invocation_attempt"));
            if (authorMap.get("agentId") != null) {
                metadata.put("fromAgentId", authorMap.get("agentId"));
                metadata.put("fromAgentName", author);
            }
            if (authorMap.get("principalId") != null) {
                metadata.put("fromPrincipalId", authorMap.get("principalId"));
            }
            boolean eligible = store.tx(db -> {
                boolean active = !store.rows(db, "SELECT 1 FROM discussion_agent_activity WHERE turn_id=? AND state='queued'", turn).isEmpty();
                boolean ok = active && agentAccess(db, (String) m.get("workspaceId"),
                        (String) m.get("conversationId"), agent);
                store.exec(db, "DELETE FROM discussion_agent_delivery WHERE message_id=? AND agent_id=?",
                        m.get("id"), agent);
                return ok;
            });
            if (eligible) {
                agents.enqueueDiscussion(agent, turn, content, metadata, authorMap.get("principalId") != null);
            }
        }
    }

    private void publishActivity(String turn) {
        var rows = store.tx(db -> store.rows(db, "SELECT a.*,m.workspace_id,m.conversation_id FROM discussion_agent_activity a JOIN workspace_discussion_message m ON m.id=a.message_id WHERE a.turn_id=?",
                turn));
        if (rows.isEmpty()) {
            return;
        }
        var r = rows.getFirst();
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", r.get("workspace_id"));
        data.put("conversationId", r.get("conversation_id"));
        data.put("messageId", r.get("message_id"));
        data.put("activity", activity(r));
        events.publishTransient("discussion:activity", (String) r.get("workspace_id"), data);
    }

    private static Map<String, Object> activity(Map<String, Object> r) {
        var a = new LinkedHashMap<String, Object>();
        a.put("agentId", r.get("agent_id"));
        a.put("attempt", r.get("attempt"));
        a.put("version", r.get("version"));
        a.put("state", r.get("state"));
        a.put("updatedAt", r.get("updated_at"));
        a.put("error", r.get("error"));
        return a;
    }

    /** {@code discussion_invocation_allowed}. */
    boolean invocationAllowed(String turn, String agent) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM discussion_agent_activity WHERE turn_id=? AND agent_id=? AND state IN ('queued','working')",
                turn, agent))
                     .isEmpty();
    }

    /**
     * {@code set_discussion_activity}: queued/working → state, published when
     * it moved.
     */
    void setActivity(String turn, String state, String error) {
        boolean changed = store.tx(
                db -> {
                    int n = store.exec(db, "UPDATE discussion_agent_activity SET state=?,error=?,updated_at=?,version=version+1 WHERE turn_id=? AND state IN ('queued','working') AND state<>?",
                            state, error, Ids.now(), turn, state);
                    if (n == 0) {
                        return false;
                    }
                    var msg = store.rows(db, "SELECT message_id FROM discussion_agent_activity WHERE turn_id=?", turn);
                    refreshActivity(db, (String) msg.getFirst().get("message_id"));
                    return true;
                });
        if (changed) {
            publishActivity(turn);
        }
    }

    /**
     * {@code discussion_control_op}: stop a queued / working invocation, or
     * retry a failed / stopped one.
     */
    Map<String, Object> control(String ws, String conv, String message,
            String agent, long attempt, boolean retry) {
        access(ws, conv);
        if (!"workspace".equals(conversation(ws, conv).get("kind"))) {
            throw RpcException.forbidden("private discussion agent control is unavailable");
        }
        if (store.tx(db -> store.rows(db, "SELECT 1 FROM agent_session WHERE id=? AND workspace_id=?", agent, ws)).isEmpty()) {
            throw RpcException.notFound("not found: agent " + agent);
        }
        String sel = "SELECT a.*,m.workspace_id,m.conversation_id FROM discussion_agent_activity a JOIN workspace_discussion_message m ON m.id=a.message_id";
        Object[] res = store.tx(
                db -> {
                    var rows = store.rows(db, sel + " WHERE m.workspace_id=? AND m.conversation_id=? AND a.message_id=? AND a.agent_id=?",
                            ws, conv, message, agent);
                    if (rows.isEmpty()) {
                        throw RpcException.notFound("not found: Discussion invocation not found");
                    }
                    var old = rows.getFirst();
                    long current = (Long) old.get("attempt");
                    if (attempt == 0 || attempt > current) {
                        throw RpcException.invalidParams("invalid params: attempt does not identify an existing invocation");
                    }
                    String state = (String) old.get("state");
                    boolean actionable = retry
                            ? state.equals("failed") || state.equals("stopped")
                            : state.equals("queued") || state.equals("working");
                    if (attempt != current || !actionable) {
                        return new Object[] {old, false};
                    }
                    if (retry && !agentAccess(db, ws, conv, agent)) {
                        throw RpcException.notFound("not found: Discussion recipient not found");
                    }
                    store.exec(db, "DELETE FROM discussion_agent_delivery WHERE message_id=? AND agent_id=?", message, agent);
                    long next = retry ? attempt + 1 : attempt;
                    String turn = retry ? "discussion:" + message + ":" + agent + ":" + next : (String) old.get("turn_id");
                    store.exec(db, "UPDATE discussion_agent_activity SET attempt=?,version=version+1,state=?,updated_at=?,error=NULL,turn_id=? WHERE message_id=? AND agent_id=?",
                            next, retry ? "queued" : "stopped", Ids.now(), turn, message, agent);
                    if (retry) {
                        store.exec(db, "INSERT INTO discussion_agent_delivery(message_id,agent_id,workspace_id) VALUES(?,?,?)", message, agent, ws);
                    }
                    refreshActivity(db, message);
                    return new Object[] {store.rows(db, sel + " WHERE a.turn_id=?", turn).getFirst(), true, old.get("turn_id")};
                });
        var receipt = (Map<String, Object>) res[0];
        boolean changed = (Boolean) res[1];
        if (changed) {
            publishActivity((String) receipt.get("turn_id"));
            if (!retry) {
                agents.dropDiscussionTurn(agent, (String) res[2]);
            } else {
                dispatchDeliveries(message);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("activity", activity(receipt));
        return out;
    }

    // ---- reactions -----------------------------------------------------------------------------

    private void authorizeReaction(Connection db, String ws, String conv,
            Actor actor)
            throws SQLException {
        if (actor.agentId() != null) {
            if (!agentAccess(db, ws, conv, actor.agentId())) {
                throw RpcException.notFound("not found: Discussion message not found");
            }
            return;
        }
        if (store.rows(db, "SELECT 1 FROM principal p JOIN workspace w ON w.id=? WHERE p.id=? AND " + ELIGIBLE + " AND (?='default' OR EXISTS(SELECT 1 FROM workspace_discussion_conversation wdc WHERE wdc.workspace_id=w.id AND wdc.id=? AND wdc.deleted_at IS NULL) " + "OR EXISTS(SELECT 1 FROM discussion_participant d WHERE d.workspace_id=w.id AND d.conversation_id=? AND d.principal_id=p.id))",
                ws, actor.principalId(), ws, ws, conv, conv, conv)
                 .isEmpty()) {
            throw RpcException.notFound("not found: Discussion message not found");
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> reactionStateIn(Connection db, String ws, String conv,
            String message, Actor actor)
            throws SQLException {
        var rows = store.rows(db, "SELECT m.reactions_json,m.reaction_version,(SELECT json_group_array(reaction) FROM discussion_reaction r WHERE r.message_id=m.id AND (r.principal_id=? OR r.agent_id=?)) AS selected " + "FROM workspace_discussion_message m WHERE m.workspace_id=? AND m.conversation_id=? AND m.id=?",
                actor.principalId(), actor.agentId(), ws, conv, message);
        if (rows.isEmpty()) {
            throw RpcException.notFound("not found: Discussion message not found");
        }
        var r = rows.getFirst();
        var reactions = (List<Object>) Json.parse((String) r.get("reactions_json"));
        var selected = (List<Object>) Json.parse((String) r.get("selected"));
        for (Object o : reactions) {
            ((Map<String, Object>) o).put("reacted", selected.contains(((Map<?, ?>) o).get("reaction")));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("messageId", message);
        out.put("reactions", reactions);
        out.put("reactionVersion", r.get("reaction_version"));
        return out;
    }

    Map<String, Object> reactionState(String ws, String conv, String message,
            Actor actor) {
        return store.tx(db -> {
            authorizeReaction(db, ws, conv, actor);
            return reactionStateIn(db, ws, conv, message, actor);
        });
    }

    /** {@code discussion_react_op} + {@code set_discussion_actor_reaction}. */
    @SuppressWarnings("unchecked")
    Map<String, Object> react(String ws, String conv, String message,
            String reaction, boolean active) {
        String agent = CallerAgent.id();
        Actor actor;
        if (agent != null) {
            requireAgentAccess(ws, conv, agent);
            actor = new Actor(null, agent);
        } else {
            actor = new Actor(access(ws, conv), null);
        }
        if (!"workspace".equals(conversation(ws, conv).get("kind"))) {
            throw RpcException.forbidden("legacy private discussions are read-only");
        }
        if (!REACTIONS.contains(reaction)) {
            throw RpcException.invalidParams("invalid params: unsupported discussion reaction");
        }
        Object[] res = store.tx(
                db -> {
                    authorizeReaction(db, ws, conv, actor);
                    var result = reactionStateIn(db, ws, conv, message, actor);
                    var reactions = (List<Map<String, Object>>) (List<?>) result.get("reactions");
                    if (active && reaction.equals("🙂") && reactions.stream().noneMatch(r -> reaction.equals(r.get("reaction")) && Boolean.TRUE.equals(r.get("reacted")))) {
                        throw RpcException.invalidParams("invalid params: legacy smile reactions can only be removed");
                    }
                    boolean changed;
                    if (active) {
                        Map<String, Object> snapshot = new LinkedHashMap<>();
                        if (actor.principalId() != null) {
                            var p = store.rows(db, "SELECT login,display_name,avatar_url FROM principal WHERE id=?", actor.principalId());
                            var pr = p.isEmpty() ? Map.<String, Object>of() : p.getFirst();
                            snapshot.put("principalId", actor.principalId());
                            snapshot.put("login", pr.get("login"));
                            snapshot.put("displayName", pr.get("display_name"));
                            snapshot.put("avatarUrl", pr.get("avatar_url"));
                        } else {
                            var a = store.rows(db, "SELECT name FROM agent_session WHERE id=?", actor.agentId());
                            snapshot.put("principalId", null);
                            snapshot.put("agentId", actor.agentId());
                            snapshot.put("login", null);
                            snapshot.put("displayName", a.isEmpty() ? null : a.getFirst().get("name"));
                            snapshot.put("avatarUrl", null);
                        }
                        changed = store.exec(
                                db,
                                "INSERT INTO discussion_reaction(id,workspace_id,message_id,principal_id,agent_id,reaction,author_json) VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                                EventBus.uuidV7(),
                                ws,
                                message,
                                actor.principalId(),
                                actor.agentId(),
                                reaction,
                                Json.write(snapshot))
                                  > 0;
                    } else {
                        changed = store.exec(db, "DELETE FROM discussion_reaction WHERE message_id=? AND (principal_id=? OR agent_id=?) AND reaction=?",
                                message, actor.principalId(), actor.agentId(), reaction)
                                  > 0;
                    }
                    if (changed) {
                        Map<String, Object> item = reactions.stream()
                                .filter(r -> reaction.equals(r.get("reaction")))
                                .findFirst()
                                .orElse(null);
                        if (item != null) {
                            item.put("count", (Long) item.get("count") + (active ? 1 : -1));
                            item.put("reacted", active);
                        } else if (active) {
                            item = new LinkedHashMap<>();
                            item.put("reaction", reaction);
                            item.put("count", 1L);
                            item.put("reacted", true);
                            item.put("reactors", new ArrayList<>());
                            reactions.add(item);
                        }
                        if (item != null) {
                            var snaps = store.rows(db, "SELECT author_json FROM discussion_reaction WHERE message_id=? AND reaction=? ORDER BY id LIMIT ?", message, reaction, (long) REACTOR_MAX);
                            var reactors = new ArrayList<Object>();
                            snaps.forEach(s -> reactors.add(Json.parse((String) s.get("author_json"))));
                            item.put("reactors", reactors);
                        }
                        reactions.removeIf(r -> (Long) r.get("count") <= 0);
                        reactions.sort(Comparator.comparingInt(r -> REACTIONS.indexOf(r.get("reaction"))));
                        long version = (Long) result.get("reactionVersion") + 1;
                        result.put("reactionVersion", version);
                        var counts = new ArrayList<Object>();
                        for (var r : reactions) {
                            var copy = new LinkedHashMap<>(r);
                            copy.put("reacted", false);
                            counts.add(copy);
                        }
                        store.exec(db, "UPDATE workspace_discussion_message SET reactions_json=?,reaction_version=? WHERE id=?", Json.write(counts), version, message);
                    }
                    return new Object[] {result, changed};
                });
        if ((Boolean) res[1]) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            data.put("conversationId", conv);
            data.put("messageId", message);
            events.publishTransient("discussion:reaction", ws, data);
        }
        return (Map<String, Object>) res[0];
    }

    // ---- rename / delete -------------------------------------------------------------------------

    /**
     * {@code discussion_manage_op} + {@code manage_discussion}: owners rename
     * and delete, managers rename.
     */
    Map<String, Object> manage(String ws, String id, String name) {
        String principal = access(ws, id);
        var conversation = store.tx(
                db -> {
                    var rows = store.rows(db, "SELECT p.is_primary, (SELECT role FROM workspace_member WHERE workspace_id=? AND principal_id=p.id) AS role FROM principal p JOIN workspace w ON w.id=? " + "WHERE p.id=? AND " + ELIGIBLE,
                            ws, ws, principal, ws, ws);
                    if (rows.isEmpty()) {
                        throw RpcException.notFound("not found: Workspace not found");
                    }
                    String role = (String) rows.getFirst().get("role");
                    boolean owner = Objects.equals(rows.getFirst().get("is_primary"), 1L) || "owner".equals(role);
                    if (!(owner || (name != null && "manager".equals(role)))) {
                        throw RpcException.forbidden("discussion management requires the workspace owner, or a manager for rename");
                    }
                    String trimmed = name == null ? null : name.strip();
                    if (trimmed != null && (trimmed.isEmpty() || trimmed.getBytes(StandardCharsets.UTF_8).length > 128)) {
                        throw RpcException.invalidParams("invalid params: name must be nonblank and at most 128 UTF-8 bytes");
                    }
                    var c = readConversation(db, ws, id);
                    if (!"workspace".equals(c.get("kind"))) {
                        throw RpcException.forbidden("legacy private discussions cannot be managed");
                    }
                    if (trimmed != null) {
                        c.put("name", trimmed);
                    } else {
                        c.remove("name");
                    }
                    store.exec(
                            db,
                            "INSERT INTO workspace_discussion_conversation(workspace_id,id,name,created_at,deleted_at) VALUES(?,?,?,?,?) ON CONFLICT(workspace_id,id) DO UPDATE SET name=excluded.name,deleted_at=excluded.deleted_at",
                            ws,
                            c.get("id"),
                            trimmed,
                            c.get("createdAt"),
                            trimmed == null ? Ids.now() : null);
                    if (trimmed == null) {
                        store.exec(db, "DELETE FROM workspace_discussion_message WHERE workspace_id=? AND conversation_id=?", ws, c.get("id"));
                        store.exec(db, "DELETE FROM discussion_agent_grant WHERE workspace_id=? AND conversation_id=?", ws, c.get("id"));
                    }
                    return c;
                });
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("conversationId", conversation.get("id"));
        if (name != null) {
            data.put("conversation", conversation);
        }
        events.publishTransient(name == null ? "discussion:deleted" : "discussion:updated", ws, data);
        var out = new LinkedHashMap<String, Object>();
        if (name == null) {
            out.put("deleted", true);
            out.put("conversationId", conversation.get("id"));
        } else {
            out.put("conversation", conversation);
        }
        return out;
    }
}
