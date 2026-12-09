package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * intentd's event-subscription registry and delivery ({@code
 * event_subscriptions.rs}, monorepo#937): {@code agent.subscribe} /
 * {@code agent.unsubscribe} and {@code ws.event.subscribe} /
 * {@code unsubscribe}. Each subscription matches published workspace events
 * (category wildcards and exact types), coalesces them over its batch window
 * (the timer starts on the first match), and wakes the subscriber agent once
 * per batch. Agent-owned subscriptions are persisted and rehydrated at
 * startup; front-door subscriptions (no agent) match but deliver nowhere.
 */
public final class EventSubscriptions {
    private static final Logger LOG = System.getLogger("intentd.event-subscriptions");

    static final List<String> VALID_EVENT_CATEGORY_WILDCARDS = List.of(
            "agent:*",
            "file:*",
            "task:*",
            "git:*",
            "note:*",
            "terminal:*",
            "test:*",
            "build:*",
            "workspace:*",
            "spec:*",
            "goal:*",
            "comment:*");
    static final List<String> AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS = List.of("file:*", "task:*", "git:*", "note:*", "terminal:*", "test:*",
            "build:*", "workspace:*", "spec:*", "goal:*", "comment:*");
    static final long DEFAULT_BATCH_WINDOW_MS = 500;
    static final String EVENT_TYPES_REQUIRED = "eventTypes is required. Specify category wildcards like \"file:*\", " + "\"task:*\" or specific types like \"file:changed\".";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final ConcurrentHashMap<String, Sub> registry = new ConcurrentHashMap<>();

    /** One live registration. */
    private final class Sub {
        final String id;
        final String workspaceId;
        final String subscriber;
        final List<String> eventTypes;
        final boolean excludeSelf;
        final long batchWindowMs;
        final String createdAt;
        final List<Map<String, Object>> batch = new ArrayList<>();
        Runnable stop;
        boolean armed;

        Sub(
                String id,
                String workspaceId,
                String subscriber,
                List<String> eventTypes,
                boolean excludeSelf,
                long batchWindowMs,
                String createdAt) {
            this.id = id;
            this.workspaceId = workspaceId;
            this.subscriber = subscriber;
            this.eventTypes = eventTypes;
            this.excludeSelf = excludeSelf;
            this.batchWindowMs = batchWindowMs;
            this.createdAt = createdAt;
        }

        /** {@code event_matches} with this subscription's filter. */
        boolean matches(Map<String, Object> event) {
            String type = (String) event.get("type");
            if (isAgentRestrictedEventType(type)) {
                return false;
            }
            if (!eventTypes.isEmpty() && eventTypes.stream().noneMatch(p -> eventTypeMatches(type, p))) {
                return false;
            }
            if (excludeSelf && event.get("actor") instanceof Map<?, ?> actor && subscriber.equals(actor.get("id"))) {
                return false;
            }
            return workspaceId.equals(event.get("workspaceId"));
        }

        void offer(Map<String, Object> event) {
            if (!matches(event)) {
                return;
            }
            synchronized (this) {
                batch.add(event);
                if (armed) {
                    return;
                }
                armed = true;
            }
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(batchWindowMs);
                } catch (InterruptedException e) {
                    return;
                }
                List<Map<String, Object>> taken;
                synchronized (this) {
                    taken = new ArrayList<>(batch);
                    batch.clear();
                    armed = false;
                }
                if (registry.get(id) == this) {
                    deliver(this, taken);
                }
            });
        }
    }

    public EventSubscriptions(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    public void register(Router router) {
        router.register("agent.subscribe", (p, c) -> agentSubscribe(p));
        router.register("agent.unsubscribe", (p, c) -> agentUnsubscribe(p));
    }

    // ---- filter rules (events/filter.rs) ------------------------------------------------------

    static boolean isAgentRestrictedEventType(String t) {
        return t.startsWith("agent:")
                || t.startsWith("discussion:")
                || t.equals("chat:stream:delta")
                || t.equals("presence:changed")
                || t.equals("note:presence")
                || t.equals("prMonitor:refreshed");
    }

    static boolean eventTypeMatches(String type, String pattern) {
        return pattern.endsWith(":*") ? type.startsWith(pattern.substring(0, pattern.length() - 1)) : type.equals(pattern);
    }

    static List<String> resolve(List<String> types, boolean agent) {
        var out = new ArrayList<String>();
        for (String t : types) {
            if (t.equals("*")) {
                out.addAll(agent ? AGENT_SUBSCRIBABLE_CATEGORY_WILDCARDS : VALID_EVENT_CATEGORY_WILDCARDS);
            } else {
                out.add(t);
            }
        }
        return out;
    }

    /** {@code validate_agent_event_types}. */
    static void validateAgentEventTypes(List<String> types) {
        for (String t : types) {
            if (t.startsWith("discussion:")) {
                throw RpcException.invalidParams("invalid params: \"" + t + "\" is not subscribable by agents: workspace discussions are human-only.");
            }
            if (t.equals("prMonitor:refreshed")) {
                throw RpcException.invalidParams("invalid params: \"" + t + "\" is not subscribable by agents: it is a " + "UI-only re-read hint for merge-queue movement, which never wakes agents. Read the queue " + "position on demand with ws.pr.snapshot(prNumber) or ws.pr.monitors().");
            }
            if (isAgentRestrictedEventType(t)) {
                throw RpcException.invalidParams("invalid params: \"" + t + "\" is not subscribable by agents: agent " + "events are internal. Use ws.agent.watch(agentId) to be woken when another agent completes, " + "fails, or raises a blocker/discussion; non-agent categories (\"file:*\", \"task:*\", " + "\"git:*\", \"note:*\", ...) remain available.");
            }
        }
    }

    static long normalizeBatchWindow(Long ms) {
        return ms != null && ms > 0
                ? ms
                : DEFAULT_BATCH_WINDOW_MS;
    }

    // ---- registration -------------------------------------------------------------------------

    /**
     * {@code validate_event_subscriber}: exists, not deleted or retired, same
     * workspace (or Chief).
     */
    void validateSubscriber(String workspaceId, String subscriber) {
        var rows = store.tx(db -> store.rows(db, "SELECT status, retired_at, workspace_id FROM agent_session WHERE id = ?", subscriber));
        if (rows.isEmpty()) {
            throw RpcException.invalidParams("invalid params: subscriber agent " + subscriber + " not found");
        }
        var row = rows.getFirst();
        if ("deleted".equals(row.get("status"))) {
            throw RpcException.invalidParams("invalid params: subscriber agent " + subscriber + " is deleted");
        }
        if (row.get("retired_at") != null) {
            throw RpcException.invalidParams("invalid params: subscriber agent " + subscriber + " is retired; restore it with agent.restore before subscribing");
        }
        String home = (String) row.get("workspace_id");
        if (!workspaceId.equals(home) && !WorkspaceService.CHIEF_ID.equals(home)) {
            throw RpcException.invalidParams("invalid params: subscriber agent "
                    + subscriber
                    + " belongs to workspace "
                    + home
                    + ", not "
                    + workspaceId
                    + "; only chief-workspace agents may subscribe to another workspace's events");
        }
    }

    /**
     * {@code agent_subscribe} / {@code event_subscribe}: validate, register
     * and persist; returns {@code {subscriptionId, eventTypes}}.
     */
    Map<String, Object> subscribe(String workspaceId, String subscriber, List<String> eventTypes,
            Boolean excludeSelf, Long batchWindow) {
        if (eventTypes.isEmpty()) {
            throw SetContentRules.internal(EVENT_TYPES_REQUIRED);
        }
        if (subscriber != null) {
            validateAgentEventTypes(eventTypes);
            validateSubscriber(workspaceId, subscriber);
        }
        var sub = new Sub(
                UUID.randomUUID().toString(),
                workspaceId,
                subscriber,
                resolve(eventTypes, subscriber != null),
                excludeSelf == null || excludeSelf,
                normalizeBatchWindow(batchWindow),
                Ids.now());
        insert(sub);
        if (subscriber != null) {
            try {
                store.tx(db -> {
                    long headSeq = currentEventLogHead(db);
                    return store.exec(
                            db,
                            "INSERT INTO event_subscription (id, workspace_id, subscriber_agent_id, event_types, exclude_self, batch_window_ms, created_at, delivered_seq) " + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) " + "ON CONFLICT(id) DO UPDATE SET event_types = excluded.event_types, exclude_self = excluded.exclude_self, " + "batch_window_ms = excluded.batch_window_ms, delivered_seq = MAX(event_subscription.delivered_seq, excluded.delivered_seq)",
                            sub.id,
                            sub.workspaceId,
                            sub.subscriber,
                            Json.write(sub.eventTypes),
                            sub.excludeSelf ? 1 : 0,
                            sub.batchWindowMs,
                            sub.createdAt,
                            headSeq);
                });
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "event_subscription upsert failed " + sub.id + ": " + e.getMessage());
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("subscriptionId", sub.id);
        out.put("eventTypes", new ArrayList<Object>(sub.eventTypes));
        return out;
    }

    private void insert(Sub sub) {
        if (sub.subscriber != null) {
            sub.stop = events.listen(sub::offer);
        }
        registry.put(sub.id, sub);
    }

    /** {@code remove_event_subscription}: false when the id is unknown. */
    boolean unsubscribe(String id) {
        Sub sub = registry.remove(id);
        if (sub == null) {
            return false;
        }
        if (sub.stop != null) {
            sub.stop.run();
        }
        if (sub.subscriber != null) {
            store.tx(db -> store.exec(db, "DELETE FROM event_subscription WHERE id = ?", id));
        }
        return true;
    }

    /**
     * {@code remove_event_subscriptions_for_agent} (subscriber deleted or
     * retired).
     */
    int removeForAgent(String agentId) {
        int n = 0;
        for (Sub sub : List.copyOf(registry.values())) {
            if (agentId.equals(sub.subscriber) && registry.remove(sub.id, sub)) {
                if (sub.stop != null) {
                    sub.stop.run();
                }
                n++;
            }
        }
        if (n > 0) {
            store.tx(db -> store.exec(db, "DELETE FROM event_subscription WHERE subscriber_agent_id = ?", agentId));
        }
        return n;
    }

    /** {@code remove_event_subscriptions_for_workspace} (workspace deleted). */
    int removeForWorkspace(String workspaceId) {
        int n = 0;
        for (Sub sub : List.copyOf(registry.values())) {
            if (workspaceId.equals(sub.workspaceId) && registry.remove(sub.id, sub)) {
                if (sub.stop != null) {
                    sub.stop.run();
                }
                n++;
            }
        }
        store.tx(db -> store.exec(db, "DELETE FROM event_subscription WHERE workspace_id = ?", workspaceId));
        return n;
    }

    /**
     * {@code event_subscription_wait_entries}: {@code {subscriptionId,
     * eventTypes}}, oldest first.
     */
    List<Map<String, Object>> waitEntries(String agentId) {
        var subs = registry.values()
                           .stream()
                           .filter(s -> agentId.equals(s.subscriber))
                           .sorted(Comparator.comparing((Sub s) -> s.createdAt))
                           .toList();
        var out = new ArrayList<Map<String, Object>>();
        for (Sub s : subs) {
            var e = new LinkedHashMap<String, Object>();
            e.put("subscriptionId", s.id);
            e.put("eventTypes", new ArrayList<Object>(s.eventTypes));
            out.add(e);
        }
        return out;
    }

    /**
     * {@code list_event_subscriptions_for_workspace} as wire rows, oldest
     * first.
     */
    List<Map<String, Object>> wireForWorkspace(String workspaceId) {
        var out = new ArrayList<Map<String, Object>>();
        registry.values()
                .stream()
                .filter(s -> workspaceId.equals(s.workspaceId))
                .sorted(Comparator.comparing((Sub s) -> s.createdAt))
                .forEach(s -> out.add(wire(s)));
        return out;
    }

    private static Map<String, Object> wire(Sub s) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", s.id);
        m.put("workspaceId", s.workspaceId);
        m.put("subscriberAgentId", s.subscriber);
        m.put("eventTypes", new ArrayList<Object>(s.eventTypes));
        m.put("excludeSelf", s.excludeSelf);
        m.put("batchWindow", s.batchWindowMs);
        m.put("createdAt", s.createdAt);
        return m;
    }

    /**
     * {@code event_subscription_wire} for each of the agent's subscriptions,
     * oldest first.
     */
    List<Map<String, Object>> wireForAgent(String agentId) {
        var out = new ArrayList<Map<String, Object>>();
        registry.values()
                .stream()
                .filter(s -> agentId.equals(s.subscriber))
                .sorted(Comparator.comparing((Sub s) -> s.createdAt))
                .forEach(
                        s -> {
                            var m = new LinkedHashMap<String, Object>();
                            m.put("id", s.id);
                            m.put("workspaceId", s.workspaceId);
                            m.put("subscriberAgentId", s.subscriber);
                            m.put("eventTypes", new ArrayList<Object>(s.eventTypes));
                            m.put("excludeSelf", s.excludeSelf);
                            m.put("batchWindow", s.batchWindowMs);
                            m.put("createdAt", s.createdAt);
                            out.add(m);
                        });
        return out;
    }

    /**
     * {@code heal_event_subscriptions_on_startup}: rehydrate rows whose
     * subscriber is live and not retired and whose workspace exists; prune the
     * rest.
     */
    public int healOnStartup() {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM event_subscription"));
        int loaded = 0;
        for (var r : rows) {
            String id = (String) r.get("id");
            String agent = (String) r.get("subscriber_agent_id");
            String ws = (String) r.get("workspace_id");
            var session = store.tx(db -> store.rows(db, "SELECT status, retired_at FROM agent_session WHERE id = ?", agent));
            boolean live = !session.isEmpty() && !"deleted".equals(session.getFirst().get("status"));
            boolean retired = live && session.getFirst().get("retired_at") != null;
            boolean wsExists = WorkspaceService.CHIEF_ID.equals(ws) || !store.tx(db -> store.rows(db, "SELECT 1 FROM workspace WHERE id = ?", ws)).isEmpty();
            if (!live || retired || !wsExists) {
                store.tx(db -> store.exec(db, "DELETE FROM event_subscription WHERE id = ?", id));
                continue;
            }
            if (registry.containsKey(id)) {
                continue;
            }
            List<String> types = new ArrayList<>();
            if (Json.parse((String) r.get("event_types")) instanceof List<?> l) {
                for (Object o : l) {
                    types.add(String.valueOf(o));
                }
            }
            long window = r.get("batch_window_ms") instanceof Number n ? n.longValue() : DEFAULT_BATCH_WINDOW_MS;
            boolean excludeSelf = !(r.get("exclude_self") instanceof Number n) || n.longValue() != 0;
            insert(new Sub(id, ws, agent, types, excludeSelf,
                    normalizeBatchWindow(window), (String) r.get("created_at")));
            loaded++;
        }
        return loaded;
    }

    private long currentEventLogHead(Connection db) throws SQLException {
        var rows = store.rows(db, "SELECT COALESCE(MAX(rowid), 0) AS seq FROM event");
        if (rows.isEmpty()) {
            return 0L;
        }
        return rows.getFirst().get("seq") instanceof Number n ? n.longValue() : 0L;
    }

    /**
     * Monotonically advances {@code delivered_seq} on {@code event_subscription}
     * (#4263).
     */
    void advanceDeliveredSeq(String subId, long deliveredSeq) {
        if (deliveredSeq <= 0) {
            return;
        }
        try {
            store.tx(db -> store.exec(db, "UPDATE event_subscription SET delivered_seq = ? WHERE id = ? AND delivered_seq < ?",
                    deliveredSeq, subId, deliveredSeq));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "advance delivered_seq failed for " + subId + ": " + e.getMessage());
        }
    }

    /**
     * Seeds one-shot {@code event.subscription.catch-up} jobs for persisted
     * subscriptions that trail the durable event log (#4263).
     */
    int seedCatchUpJobs(Jobs jobs) {
        int seeded = 0;
        long head = store.tx(this::currentEventLogHead);
        if (head <= 0) {
            return 0;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT id, delivered_seq FROM event_subscription WHERE delivered_seq < ?", head));
        for (var r : rows) {
            String id = (String) r.get("id");
            if (id != null && registry.containsKey(id)) {
                jobs.upsertKeyedJob("event.subscription.catch-up", id, null, 0L, null);
                seeded++;
            }
        }
        return seeded;
    }

    /**
     * Replays missed durable events for subscription {@code subId} since its
     * persisted {@code delivered_seq} (#4263).
     */
    void runCatchUpJob(String subId) {
        Sub sub = registry.get(subId);
        if (sub == null || sub.subscriber == null) {
            return;
        }
        var rowList = store.tx(db -> store.rows(db, "SELECT delivered_seq FROM event_subscription WHERE id = ?", subId));
        if (rowList.isEmpty()) {
            return;
        }
        long afterSeq = rowList.getFirst().get("delivered_seq") instanceof Number n ? n.longValue() : 0L;
        var missed = store.tx(db -> store.rows(db, "SELECT rowid AS seq, id, workspace_id, event_type, data, timestamp, actor FROM event WHERE workspace_id = ? AND rowid > ? ORDER BY rowid ASC LIMIT 256",
                sub.workspaceId, afterSeq));
        if (missed.isEmpty()) {
            long head = store.tx(this::currentEventLogHead);
            if (head > afterSeq) {
                advanceDeliveredSeq(subId, head);
            }
            return;
        }
        long maxSeq = afterSeq;
        var matched = new ArrayList<Map<String, Object>>();
        for (var r : missed) {
            long seq = r.get("seq") instanceof Number n ? n.longValue() : 0L;
            if (seq > maxSeq) {
                maxSeq = seq;
            }
            var ev = new LinkedHashMap<String, Object>();
            ev.put("id", r.get("id"));
            ev.put("workspaceId", r.get("workspace_id"));
            ev.put("type", r.get("event_type"));
            ev.put("data",
                    r.get("data") instanceof String s && !s.isEmpty()
                            ? Json.parse(s)
                            : null);
            ev.put("timestamp", r.get("timestamp"));
            ev.put("actor",
                    r.get("actor") instanceof String s && !s.isEmpty()
                            ? Json.parse(s)
                            : null);
            ev.put("_seq", seq);
            if (sub.matches(ev)) {
                matched.add(ev);
            }
        }
        if (!matched.isEmpty()) {
            deliver(sub, matched);
        }
        advanceDeliveredSeq(subId, maxSeq);
    }

    // ---- delivery -----------------------------------------------------------------------------

    private void deliver(Sub sub, List<Map<String, Object>> batch) {
        var refs = batch.stream()
                        .filter(e -> !((String) e.get("type")).startsWith("desktop:"))
                        .toList();
        if (refs.isEmpty()) {
            return;
        }
        try {
            agents.deliverWake(sub.workspaceId, sub.subscriber, wakeText(refs), notificationMetadata(refs),
                    null);
            long maxSeq = 0L;
            for (var e : refs) {
                if (e.get("_seq") instanceof Number n && n.longValue() > maxSeq) {
                    maxSeq = n.longValue();
                }
            }
            if (maxSeq > 0) {
                advanceDeliveredSeq(sub.id, maxSeq);
            } else if (sub.subscriber != null) {
                long head = store.tx(this::currentEventLogHead);
                if (head > 0) {
                    advanceDeliveredSeq(sub.id, head);
                }
            }
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to deliver event-subscription wake to "
                    + sub.subscriber
                    + " ("
                    + sub.id
                    + "): "
                    + e.getMessage());
        }
    }

    /** {@code format_event_subscription_wake} (harness v1 text). */
    static String wakeText(List<Map<String, Object>> events) {
        var types = new LinkedHashSet<String>();
        for (var e : events) {
            types.add((String) e.get("type"));
        }
        return "[WORKSPACE EVENTS] "
                + events.size()
                + " event(s) matched your subscription: "
                + String.join(", ", types)
                + ".";
    }

    /** {@code build_event_notification_metadata}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> notificationMetadata(List<Map<String, Object>> events) {
        var types = new LinkedHashSet<String>();
        var rows = new ArrayList<Object>();
        for (var e : events) {
            types.add((String) e.get("type"));
            Object data = e.get("data") == null ? null : Json.parse(Json.write(e.get("data")));
            AgentBindings.stripAgentHiddenFields(data);
            var row = new LinkedHashMap<String, Object>();
            row.put("id", e.get("id"));
            row.put("type", e.get("type"));
            row.put("data", data);
            row.put("timestamp", e.get("timestamp"));
            row.put("actor", e.get("actor"));
            rows.add(row);
        }
        var meta = new LinkedHashMap<String, Object>();
        meta.put("type", "event_notification");
        meta.put("eventCount", (long) events.size());
        meta.put("eventTypes", new ArrayList<Object>(types));
        meta.put("events", rows);
        for (var e : events) {
            if (e.get("data") instanceof Map<?, ?> d && Boolean.TRUE.equals(d.get("stallSuspected"))) {
                meta.put("stallSuspected", true);
                if (d.containsKey("taskStatus")) {
                    meta.put("taskStatus", d.get("taskStatus"));
                }
                break;
            }
        }
        return meta;
    }

    // ---- RPC --------------------------------------------------------------------------------

    private Object agentSubscribe(Params p) {
        String workspaceId = p.raw().get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        if (workspaceId == null) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        if (p.raw().get("eventTypes") == null) {
            throw RpcException.invalidParams("Missing required parameter: eventTypes");
        }
        if (!(p.raw().get("eventTypes") instanceof List<?> raw)) {
            throw RpcException.invalidParams("eventTypes must be an array");
        }
        var types = new ArrayList<String>();
        for (Object o : raw) {
            if (o instanceof String s) {
                types.add(s);
            }
        }
        String subscriber = p.raw().get("agentId") instanceof String a ? a : null;
        Boolean excludeSelf = p.raw().get("excludeSelf") instanceof Boolean b ? b : null;
        Long window = p.raw().get("batchWindow") instanceof Long l
                ? l
                : p.raw().get("batchWindow") instanceof Double d ? (Long) (long) (double) d : null;
        return subscribe(workspaceId, subscriber, types, excludeSelf, window);
    }

    private Object agentUnsubscribe(Params p) {
        if (!(p.raw().get("workspaceId") instanceof String w) || w.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        String id = p.requireString("subscriptionId");
        if (!unsubscribe(id)) {
            throw SetContentRules.internal("Subscription not found");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("subscriptionId", id);
        return out;
    }
}
