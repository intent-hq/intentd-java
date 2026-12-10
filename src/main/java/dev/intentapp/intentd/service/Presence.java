package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Workspace presence and the per-note viewer channel (§5.47, {@code
 * intent-services/src/presence.rs}): one in-memory table keyed by connection,
 * fed by {@code client.hello} (online) and connection close (offline), {@code
 * presence.update} (focus and typing) and {@code note.presence.*}. Nothing is
 * persisted; {@code presence:changed} and {@code note:presence} are transient,
 * and {@code note:presence} reaches only the note's channel subscribers.
 */
public final class Presence {
    /** {@code CURSOR_MIN_INTERVAL}: at most one caret delivery per 100 ms. */
    static final long CURSOR_MIN_INTERVAL_NANOS = 100_000_000L;

    private static final int FOCUS_HISTORY_LIMIT = 64;

    private final Store store;
    private final EventBus events;

    record Focus(String workspace, String agent, String note) {
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", workspace);
            if (agent != null) {
                m.put("agentId", agent);
            }
            if (note != null) {
                m.put("noteId", note);
            }
            return m;
        }
    }

    record Typing(String agent, String workspace, String since,
                  long pulse) {}

    record DiscussionTyping(String workspace, String conversation, String since,
                            long pulse) {}

    private static final AtomicLong CONN_IDS = new AtomicLong();

    static final class Conn {
        final String id = "pc-" + CONN_IDS.incrementAndGet();
        final String principal;
        boolean hello;
        final String typingSource = "ts-" + UUID.randomUUID()
                .toString()
                .replace("-", "");
        long typingPulses;
        long discussionPulses;
        List<Focus> focus = new ArrayList<>();
        Typing typing;
        DiscussionTyping discussionTyping;
        final Map<String, String[]> leases = new HashMap<>();
        String client;
        final Map<String, Long> focusSince = new HashMap<>();
        final Map<String, Long> focusLeft = new HashMap<>();

        Conn(String principal) {
            this.principal = principal;
        }

        void setFocus(List<Focus> next, long tick) {
            var now = new HashSet<String>();
            next.forEach(f -> now.add(f.workspace()));
            focusSince.keySet().removeIf(w -> {
                if (!now.contains(w)) {
                    focusLeft.put(w, tick);
                    return true;
                }
                return false;
            });
            for (String w : now) {
                focusLeft.remove(w);
                focusSince.put(w, tick);
            }
            while (focusLeft.size() > FOCUS_HISTORY_LIMIT) {
                String oldest = focusLeft.entrySet()
                        .stream()
                        .min(Entry.comparingByValue())
                        .map(Entry::getKey)
                        .orElse(null);
                if (oldest == null) {
                    break;
                }
                focusLeft.remove(oldest);
            }
            focus = next;
        }

        /** {@code focus_rank}: focusing now outranks past focus; later ticks win. */
        long[] rank(String workspace) {
            Long since = focusSince.get(workspace);
            if (since != null) {
                return new long[] {1, since};
            }
            Long left = focusLeft.get(workspace);
            return left == null ? null : new long[] {0, left};
        }

        Set<String> workspaces() {
            var out = new HashSet<String>();
            focus.forEach(f -> out.add(f.workspace()));
            if (typing != null) {
                out.add(typing.workspace());
            }
            if (discussionTyping != null) {
                out.add(discussionTyping.workspace());
            }
            return out;
        }

        boolean empty() {
            return !hello
                    && focus.isEmpty()
                    && typing == null
                    && discussionTyping == null
                    && leases.isEmpty();
        }
    }

    /** {@code CursorThrottle}: leading edge, then one trailing flush per window. */
    static final class Viewer {
        private static final AtomicLong GENERATIONS = new AtomicLong();
        final long generation = GENERATIONS.incrementAndGet();
        Map<String, Object> cursor;
        Long lastPublish;
        Map<String, Object> pending;
        boolean armed;
        final Set<String> leases = new HashSet<>();
    }

    private final Map<Connection, Conn> conns = new HashMap<>();
    private final Map<String, Map<String, Viewer>> viewers = new HashMap<>();
    private long focusGeneration;
    private long focusClock;
    private final List<Runnable> focusListeners = new CopyOnWriteArrayList<>();

    /**
     * The daemon's presence table, for services wired before it (identity
     * writes).
     */
    private static volatile Presence current;

    public Presence(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        current = this;
    }

    static Presence current() {
        return current;
    }

    /**
     * {@code presence_profile_changed}: a principal's profile (identity, name,
     * avatar) changed. Every note it views gets an {@code updated} presence
     * event, and an online principal's workspace rosters are re-published.
     */
    @SuppressWarnings("unchecked")
    void profileChanged(String principal) {
        var viewed = new ArrayList<Object[]>();
        boolean isOnline;
        synchronized (conns) {
            for (var e : viewers.entrySet()) {
                Viewer v = e.getValue().get(principal);
                if (v != null) {
                    String[] key = e.getKey().split("\u0000", 2);
                    viewed.add(new Object[] {key[0], key[1], v.cursor});
                }
            }
            isOnline = online(principal);
        }
        viewed.sort((a, b) -> a[0].equals(b[0]) ? ((String) a[1]).compareTo((String) b[1]) : ((String) a[0]).compareTo((String) b[0]));
        for (Object[] key : viewed) {
            publishNote((String) key[0], (String) key[1],
                    principal, "updated", (Map<String, Object>) key[2]);
        }
        if (isOnline) {
            emitForMemberships(principal);
        }
    }

    public void register(Router router) {
        router.register("presence.update", this::update);
        router.register("presence.snapshot", (p, c) -> snapshot(p));
        router.register("note.presence.update", this::noteUpdate);
        router.register("note.presence.subscribe", this::noteSubscribe);
        router.register("note.presence.unsubscribe", this::noteUnsubscribe);
        router.register("presence.focus.subscribe", this::focusSubscribe);
        router.register("presence.focus.unsubscribe", this::focusUnsubscribe);
    }

    private static String noteKey(String workspace, String note) {
        return workspace + "\u0000" + note;
    }

    /** The wire principal; presence writes are client-connection concerns. */
    private static String wirePrincipal(String what, Connection c) {
        String p = Caller.principalId();
        if (p == null) {
            throw RpcException.forbidden(what + ": no caller is bound");
        }
        if (c == null) {
            throw RpcException.forbidden(what + " is only available to client connections");
        }
        return p;
    }

    private static RpcException notFound(String what) {
        return RpcException.notFound("not found: " + what);
    }

    // ---- members and profiles ----

    /**
     * {@code list_effective_workspace_members}: principal rows of the
     * workspace's members.
     */
    private List<Map<String, Object>> members(String workspace) {
        return store.tx(db -> store.rows(db, "SELECT p.* FROM workspace_member m JOIN principal p ON p.id = m.principal_id WHERE m.workspace_id = ? " + "ORDER BY p.is_primary DESC, m.added_at, p.id",
                workspace));
    }

    private List<String> memberships(String principal) {
        return store.tx(db -> store.rows(db, "SELECT workspace_id FROM workspace_member WHERE principal_id = ?", principal))
                    .stream()
                    .map(r -> (String) r.get("workspace_id"))
                    .toList();
    }

    private Map<String, Object> principalRow(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE id = ?", id));
        return rows.isEmpty() ? null : rows.getFirst();
    }

    private static String hostRole(Map<String, Object> row) {
        return Long.valueOf(1).equals(row.get("is_primary")) ? "owner" : "guest";
    }

    private static Map<String, Object> profileRow(String principal, Map<String, Object> row) {
        var m = new LinkedHashMap<String, Object>();
        m.put("principalId", principal);
        m.put("login", row == null ? null : row.get("login"));
        m.put("displayName", row == null ? null : row.get("display_name"));
        m.put("avatarUrl", row == null ? null : row.get("avatar_url"));
        m.put("hostRole", row == null ? "guest" : hostRole(row));
        return m;
    }

    private static void identity(Map<String, Object> out, Map<String, Object> row) {
        if (row != null) {
            var id = Principals.identity(row);
            if (id != null) {
                out.put("identity", id);
            }
        }
    }

    /**
     * {@code require_member} for the owner: any workspace passes; reads then
     * check existence.
     */
    private boolean exists(String workspace) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM workspace WHERE id = ?", workspace)).isEmpty();
    }

    // ---- rosters ----

    private boolean online(String principal) {
        return conns.values()
                    .stream()
                    .anyMatch(c -> c.hello && c.principal.equals(principal));
    }

    /** {@code State::roster}. */
    private List<Object> roster(String workspace, List<Map<String, Object>> members, boolean discussion) {
        var out = new ArrayList<Object>();
        synchronized (conns) {
            for (var m : members) {
                String p = (String) m.get("id");
                if (!online(p)) {
                    continue;
                }
                var focus = new ArrayList<Focus>();
                var typing = new ArrayList<Object[]>();
                var dtyping = new ArrayList<Object[]>();
                for (Conn c : conns.values()) {
                    if (!c.principal.equals(p)) {
                        continue;
                    }
                    for (Focus f : c.focus) {
                        if (f.workspace().equals(workspace) && !focus.contains(f)) {
                            focus.add(f);
                        }
                    }
                    if (c.typing != null && c.typing.workspace().equals(workspace)) {
                        typing.add(new Object[] {c.typingSource, c.typing});
                    }
                    if (discussion && c.discussionTyping != null && c.discussionTyping.workspace().equals(workspace)) {
                        dtyping.add(new Object[] {c.typingSource, c.discussionTyping});
                    }
                }
                typing.sort(Comparator.comparing(a -> (String) a[0]));
                var row = profileRow(p, m);
                row.put("focus",
                        focus.stream()
                             .map(Focus::json)
                             .toList());
                var typingRows = new ArrayList<Object>();
                for (Object[] t : typing) {
                    Typing ty = (Typing) t[1];
                    var e = new LinkedHashMap<String, Object>();
                    e.put("source", t[0]);
                    e.put("agentId", ty.agent());
                    e.put("since", ty.since());
                    e.put("pulse", ty.pulse());
                    typingRows.add(e);
                }
                row.put("typing", typingRows);
                if (discussion) {
                    dtyping.sort(Comparator.comparing(a -> (String) a[0]));
                    var rows = new ArrayList<Object>();
                    for (Object[] t : dtyping) {
                        DiscussionTyping ty = (DiscussionTyping) t[1];
                        var e = new LinkedHashMap<String, Object>();
                        e.put("source", t[0]);
                        e.put("since", ty.since());
                        e.put("pulse", ty.pulse());
                        e.put("conversationId", ty.conversation());
                        rows.add(e);
                    }
                    row.put("discussionTyping", rows);
                }
                identity(row, m);
                out.add(row);
            }
        }
        return out;
    }

    private void emitChanged(String workspace) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", workspace);
        data.put("members", roster(workspace, members(workspace), true));
        events.publishTransient("presence:changed", workspace, data);
    }

    private void emitForMemberships(String principal) {
        for (String w : memberships(principal)) {
            emitChanged(w);
        }
    }

    // ---- lifecycle ----

    /** {@code presence_connect}: a hello'd connection is online for its principal. */
    void connect(Connection c, String clientId, String principal) {
        if (principal == null || c == null) {
            return;
        }
        boolean newly;
        synchronized (conns) {
            newly = !online(principal);
            Conn conn = conns.computeIfAbsent(c, k -> new Conn(principal));
            conn.hello = true;
            conn.client = clientId;
        }
        if (newly) {
            c.onClose(() -> disconnect(c));
            emitForMemberships(principal);
        } else {
            c.onClose(() -> disconnect(c));
        }
    }

    /** {@code presence_disconnect}: drops the row and every note lease it held. */
    void disconnect(Connection c) {
        Conn conn;
        var left = new ArrayList<String[]>();
        boolean wentOffline;
        synchronized (conns) {
            focusGeneration++;
            conn = conns.remove(c);
            if (conn == null) {
                return;
            }
            for (var lease : conn.leases.entrySet()) {
                if (releaseLease(lease.getValue(), conn.principal, conn.id, lease.getKey())) {
                    left.add(lease.getValue());
                }
            }
            wentOffline = conn.hello && !online(conn.principal);
        }
        for (String[] key : left) {
            publishNote(key[0], key[1], conn.principal, "left", null);
        }
        if (wentOffline) {
            emitForMemberships(conn.principal);
        } else {
            for (String w : conn.workspaces()) {
                emitChanged(w);
            }
        }
        focusChanged();
    }

    private boolean releaseLease(String[] key, String principal, String connId,
            String lease) {
        var vs = viewers.get(noteKey(key[0], key[1]));
        if (vs == null) {
            return false;
        }
        Viewer v = vs.get(principal);
        if (v == null) {
            return false;
        }
        v.leases.remove(connId + "|" + lease);
        if (!v.leases.isEmpty()) {
            return false;
        }
        vs.remove(principal);
        if (vs.isEmpty()) {
            viewers.remove(noteKey(key[0], key[1]));
        }
        return true;
    }

    // ---- presence.update / presence.snapshot ----

    private static RpcException invalid(String message) {
        return new RpcException(RpcException.INVALID_PARAMS, message, Map.of("code", "invalid-params"));
    }

    private static String nonEmpty(Object v, String what) {
        if (v == null) {
            return null;
        }
        if (v instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw invalid("invalid params: presence.update: " + what + " must be a non-empty string");
    }

    private Object update(Params p, Connection c) {
        String principal = wirePrincipal("presence.update", c);
        Map<String, Object> params = p.raw();
        if (!(params.get("focus") instanceof List<?> focusRaw)) {
            throw invalid("invalid params: presence.update: focus must be an array");
        }
        var focus = new ArrayList<Focus>();
        for (Object item : focusRaw) {
            if (!(item instanceof Map<?, ?> m)) {
                throw invalid("invalid params: presence.update: focus items must be objects");
            }
            String w = nonEmpty(m.get("workspaceId"), "focus[].workspaceId");
            if (w == null) {
                throw invalid("invalid params: presence.update: focus[].workspaceId is required");
            }
            var f = new Focus(w, nonEmpty(m.get("agentId"), "focus[].agentId"), nonEmpty(m.get("noteId"), "focus[].noteId"));
            if (!focus.contains(f)) {
                focus.add(f);
            }
        }
        String typingAgent = null;
        Object typingRaw = params.get("typing");
        if (typingRaw != null) {
            if (!(typingRaw instanceof Map<?, ?> t)) {
                throw invalid("invalid params: presence.update: typing must be an object or null");
            }
            typingAgent = nonEmpty(t.get("agentId"), "typing.agentId");
            if (typingAgent == null) {
                throw invalid("invalid params: presence.update: typing.agentId is required");
            }
        }
        String[] dtyping = null;
        Object dt = params.get("discussionTyping");
        if (dt != null) {
            if (!(dt instanceof Map<?, ?> d) || !(d.get("workspaceId") instanceof String dw) || dw.isEmpty()) {
                throw invalid("invalid params: discussionTyping.workspaceId must be a non-empty string");
            }
            String conversation = "default";
            if (d.containsKey("conversationId")) {
                if (!(d.get("conversationId") instanceof String cv) || cv.isEmpty()) {
                    throw invalid("invalid params: discussionTyping.conversationId must be a non-empty string");
                }
                conversation = cv;
            }
            dtyping = new String[] {dw, conversation};
        }
        synchronized (conns) {
            Conn conn = conns.get(c);
            if (conn == null || !conn.hello || !conn.principal.equals(principal)) {
                throw invalid("invalid params: presence.update requires a completed client.hello on this connection");
            }
        }
        String typingWorkspace = null;
        if (typingAgent != null) {
            String agent = typingAgent;
            var rows = store.tx(db -> store.rows(db, "SELECT workspace_id FROM agent_session WHERE id = ?", agent));
            if (rows.isEmpty()) {
                throw notFound("agent session " + typingAgent);
            }
            typingWorkspace = (String) rows.getFirst().get("workspace_id");
        }
        if (dtyping != null && !dtyping[1].equals("default")) {
            String[] d = dtyping;
            var rows = store.tx(db -> store.rows(db, "SELECT 1 FROM workspace_discussion_conversation WHERE workspace_id = ? AND id = ? AND deleted_at IS NULL " + "UNION ALL SELECT 1 FROM discussion_conversation WHERE workspace_id = ? AND id = ?",
                    d[0], d[1], d[0], d[1]));
            if (rows.isEmpty()) {
                throw notFound("discussion conversation " + d[1]);
            }
        }
        Set<String> affected;
        String source;
        synchronized (conns) {
            focusGeneration++;
            focusClock++;
            Conn conn = conns.get(c);
            if (conn == null) {
                throw invalid("invalid params: presence.update: the connection is no longer registered");
            }
            Set<String> before = conn.workspaces();
            conn.setFocus(focus, focusClock);
            if (typingAgent != null) {
                conn.typingPulses++;
                String since = conn.typing != null && conn.typing.agent().equals(typingAgent)
                        ? conn.typing.since()
                        : Ids.now();
                conn.typing = new Typing(typingAgent, typingWorkspace, since, conn.typingPulses);
            } else {
                conn.typing = null;
            }
            if (dtyping != null) {
                conn.discussionPulses++;
                String since = conn.discussionTyping != null && conn.discussionTyping.workspace().equals(dtyping[0]) && conn.discussionTyping.conversation().equals(dtyping[1])
                        ? conn.discussionTyping.since()
                        : Ids.now();
                conn.discussionTyping = new DiscussionTyping(dtyping[0], dtyping[1], since, conn.discussionPulses);
            } else {
                conn.discussionTyping = null;
            }
            affected = new LinkedHashSet<>(before);
            affected.addAll(conn.workspaces());
            source = conn.typingSource;
        }
        for (String w : affected) {
            emitChanged(w);
        }
        focusChanged();
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("typingSource", source);
        return out;
    }

    private Object snapshot(Params p) {
        if (!(p.raw().get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: workspaceId");
        }
        if (!exists(w)) {
            throw RpcException.notFound("Workspace not found");
        }
        boolean human = Caller.principalId() != null && CallerAgent.id() == null;
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", w);
        data.put("members", roster(w, members(w), human));
        return data;
    }

    /** {@code presence_recent_focus_clients}: REV-2 rule 5, best first. */
    List<String> recentFocusClients(String workspace) {
        var best = new HashMap<String, long[]>();
        synchronized (conns) {
            for (Conn c : conns.values()) {
                if (!c.hello || c.client == null) {
                    continue;
                }
                long[] r = c.rank(workspace);
                if (r == null) {
                    continue;
                }
                best.merge(c.client, r,
                        (a, b) -> compare(a, b) >= 0 ? a : b);
            }
        }
        var ranked = new ArrayList<>(best.entrySet());
        ranked.sort((a, b) -> {
            int cmp = compare(b.getValue(), a.getValue());
            return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
        });
        return ranked.stream()
                     .map(Entry::getKey)
                     .toList();
    }

    private static int compare(long[] a, long[] b) {
        return a[0] != b[0] ? Long.compare(a[0], b[0]) : Long.compare(a[1], b[1]);
    }

    // ---- note presence ----

    private void publishNote(String workspace, String note, String principal,
            String kind, Map<String, Object> cursor) {
        var row = principalRow(principal);
        var data = profileRow(principal, row);
        data.put("cursor", cursor);
        identity(data, row);
        data.put("workspaceId", workspace);
        data.put("noteId", note);
        data.put("kind", kind);
        events.publishTransient("note:presence", workspace, data);
    }

    private Object noteSubscribe(Params p, Connection c) {
        String principal = wirePrincipal("note.presence.subscribe", c);
        if (!(p.raw().get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        if (!(p.raw().get("noteId") instanceof String note) || note.isEmpty()) {
            throw RpcException.invalidParams("noteId is required");
        }
        String replaceGroup = p.raw().get("replaceGroup") instanceof String g ? g : null;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var snapshot = new Object[1];
        var subscription = events.subscribeChannel(
                c,
                List.of("note:presence"),
                w,
                replaceGroup,
                () -> NoteService.subscriptionPush(id[0], "snapshot", 0, "snapshot", snapshot[0], false,
                        null),
                event -> {
                    @SuppressWarnings("unchecked")
                    var data = (Map<String, Object>) event.get("data");
                    if (!note.equals(data.get("noteId")) || !(data.get("kind") instanceof String kind)) {
                        return null;
                    }
                    var viewer = new LinkedHashMap<>(data);
                    viewer.remove("workspaceId");
                    viewer.remove("noteId");
                    viewer.remove("kind");
                    var delta = new LinkedHashMap<String, Object>();
                    delta.put("kind", kind);
                    delta.put("viewer", viewer);
                    return NoteService.subscriptionPush(id[0], "delta", seq.getAndIncrement(), "delta", delta,
                            false, null);
                });
        id[0] = subscription.id();
        boolean joined;
        var rows = new ArrayList<Object>();
        var members = new HashMap<String, Map<String, Object>>();
        for (var m : members(w)) {
            members.put((String) m.get("id"), m);
        }
        String key = noteKey(w, note);
        synchronized (conns) {
            Conn conn = conns.computeIfAbsent(c, k -> new Conn(principal));
            conn.leases.put(id[0], new String[] {w, note});
            var vs = viewers.computeIfAbsent(key, k -> new HashMap<>());
            joined = !vs.containsKey(principal);
            vs.computeIfAbsent(principal, k -> new Viewer()).leases.add(conn.id + "|" + id[0]);
            var present = new ArrayList<>(vs.entrySet());
            present.sort(Entry.comparingByKey());
            for (var e : present) {
                var m = members.get(e.getKey());
                if (m != null) {
                    var row = profileRow(e.getKey(), m);
                    row.put("cursor", e.getValue().cursor);
                    identity(row, m);
                    rows.add(row);
                }
            }
        }
        c.onClose(() -> disconnect(c));
        snapshot[0] = Map.of("viewers", rows);
        if (joined) {
            publishNote(w, note, principal, "joined", null);
        }
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", id[0]);
    }

    private Object noteUnsubscribe(Params p, Connection c) {
        if (!(p.raw().get("subscriptionId") instanceof String sid) || sid.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        boolean removed = events.unsubscribe(c, sid);
        String[] key = null;
        String principal = null;
        boolean left = false;
        synchronized (conns) {
            Conn conn = conns.get(c);
            if (conn != null) {
                key = conn.leases.remove(sid);
                principal = conn.principal;
                if (key != null) {
                    left = releaseLease(key, principal, conn.id, sid);
                }
                if (conn.empty()) {
                    conns.remove(c);
                }
            }
        }
        if (left) {
            publishNote(key[0], key[1], principal, "left", null);
        }
        return Map.of("success", removed);
    }

    private Object noteUpdate(Params p, Connection c) {
        Map<String, Object> raw = p.raw();
        if (!(raw.get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw invalid("invalid params: note.presence.update: workspaceId is required");
        }
        if (!(raw.get("noteId") instanceof String note) || note.isEmpty()) {
            throw invalid("invalid params: note.presence.update: noteId is required");
        }
        String principal = wirePrincipal("note.presence.update", c);
        var cursor = new LinkedHashMap<String, Object>();
        for (String k : List.of("rev", "anchor", "head")) {
            if (!(raw.get(k) instanceof Long n) || n < 0) {
                throw invalid("invalid params: note.presence.update: " + k + " must be a non-negative integer");
            }
            cursor.put(k, raw.get(k));
        }
        String key = noteKey(w, note);
        boolean publish = false;
        long delay = 0;
        long generation = 0;
        synchronized (conns) {
            Conn conn = conns.get(c);
            boolean subscribed = conn != null && conn.principal.equals(principal) && conn.leases.values()
                    .stream()
                    .anyMatch(k -> k[0].equals(w) && k[1].equals(note));
            var vs = viewers.get(key);
            Viewer v = vs == null ? null : vs.get(principal);
            if (!subscribed || v == null) {
                throw invalid("invalid params: note.presence.update: not subscribed to this note (note.presence.subscribe first)");
            }
            v.cursor = cursor;
            long now = System.nanoTime();
            if (v.armed) {
                v.pending = cursor;
            } else if (v.lastPublish != null && now - v.lastPublish < CURSOR_MIN_INTERVAL_NANOS) {
                v.pending = cursor;
                v.armed = true;
                delay = CURSOR_MIN_INTERVAL_NANOS - (now - v.lastPublish);
                generation = v.generation;
            } else {
                v.lastPublish = now;
                publish = true;
            }
        }
        if (publish) {
            publishNote(w, note, principal, "updated", cursor);
        } else if (delay > 0) {
            long wait = delay;
            long gen = generation;
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(wait / 1_000_000, (int) (wait % 1_000_000));
                } catch (InterruptedException e) {
                    return;
                }
                Map<String, Object> flushed = null;
                synchronized (conns) {
                    var vs = viewers.get(key);
                    Viewer v = vs == null ? null : vs.get(principal);
                    if (v != null && v.generation == gen) {
                        v.armed = false;
                        flushed = v.pending;
                        v.pending = null;
                        if (flushed != null) {
                            v.lastPublish = System.nanoTime();
                        }
                    }
                }
                if (flushed != null && exists(w)) {
                    publishNote(w, note, principal, "updated", flushed);
                }
            });
        }
        return Map.of("ok", true);
    }

    // ---- the person focus channel ----

    private void focusChanged() {
        for (Runnable r : focusListeners) {
            r.run();
        }
    }

    /**
     * {@code authorized_presence_focus}: the preferred valid target of a
     * person's focus.
     */
    private Object focusTarget(String source, String person) {
        List<Map<String, Object>> candidates;
        synchronized (conns) {
            candidates = new ArrayList<>();
            for (Conn c : conns.values()) {
                if (c.hello && c.principal.equals(person)) {
                    c.focus.forEach(f -> candidates.add(f.json()));
                }
            }
        }
        Map<String, Object> best = null;
        for (var t : candidates) {
            String w = (String) t.get("workspaceId");
            String agent = (String) t.get("agentId");
            String note = (String) t.get("noteId");
            if (agent != null && note != null || !exists(w)) {
                continue;
            }
            if (agent != null && store.tx(db -> store.rows(db, "SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?", agent, w)).isEmpty()) {
                continue;
            }
            if (note != null && store.tx(db -> store.rows(db, "SELECT 1 FROM note WHERE id = ? AND workspace_id = ?", note, w)).isEmpty()) {
                continue;
            }
            if (best == null || focusOrder(t, source).compareTo(focusOrder(best, source)) < 0) {
                best = t;
            }
        }
        return best;
    }

    private static String focusOrder(Map<String, Object> t, String source) {
        String w = (String) t.get("workspaceId");
        int kind = t.get("agentId") != null
                ? 0
                : t.get("noteId") != null ? 1 : 2;
        String id = t.get("agentId") != null
                ? (String) t.get("agentId")
                : t.get("noteId") != null ? (String) t.get("noteId") : "";
        return (w.equals(source) ? "0" : "1")
                + w
                + "\u0000"
                + kind
                + id;
    }

    private Object focusSubscribe(Params p, Connection c) {
        String viewer = wirePrincipal("presence.focus.subscribe", c);
        if (!(p.raw().get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        if (!(p.raw().get("principalId") instanceof String person) || person.isEmpty()) {
            throw RpcException.invalidParams("principalId is required");
        }
        var members = members(w)
                .stream()
                .map(m -> (String) m.get("id"))
                .toList();
        if (!exists(w) || !members.contains(viewer) || !members.contains(person)) {
            throw notFound("presence focus");
        }
        String replaceGroup = p.raw().get("replaceGroup") instanceof String g ? g : null;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var last = new Object[] {new Object()};
        Supplier<Map<String, Object>> snapshot = () -> {
            var s = new LinkedHashMap<String, Object>();
            s.put("workspaceId", w);
            s.put("principalId", person);
            s.put("target", focusTarget(w, person));
            return s;
        };
        var subscription = events.subscribeChannel(
                c,
                List.of("presence:focus-invalidated"),
                null,
                replaceGroup,
                () -> {
                    var s = snapshot.get();
                    last[0] = s.get("target");
                    return NoteService.subscriptionPush(id[0], "snapshot", 0, "snapshot", s, false,
                            null);
                },
                event -> {
                    var s = snapshot.get();
                    if (Objects.equals(s.get("target"), last[0])) {
                        return null;
                    }
                    last[0] = s.get("target");
                    return NoteService.subscriptionPush(id[0], "snapshot", seq.getAndIncrement(), "snapshot", s,
                            false, null);
                });
        id[0] = subscription.id();
        Runnable listener = () -> events.publishTransient("presence:focus-invalidated", "", new LinkedHashMap<>());
        focusListeners.add(listener);
        c.onClose(() -> focusListeners.remove(listener));
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", id[0]);
    }

    public enum Desk {
        IN_USE,
        IDLE,
        AWAY
    }

    /**
     * Desk presence for push-relay suppression: IN_USE when any hello'd client
     * holds focus.
     */
    public Desk desk() {
        synchronized (conns) {
            for (Conn c : conns.values()) {
                if (c.hello && !c.focus.isEmpty()) {
                    return Desk.IN_USE;
                }
            }
            return Desk.AWAY;
        }
    }

    private Object focusUnsubscribe(Params p, Connection c) {
        if (!(p.raw().get("subscriptionId") instanceof String sid) || sid.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        return Map.of("success", events.unsubscribe(c, sid));
    }
}
