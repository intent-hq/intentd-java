package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Durable MCP Events extension ({@code io.modelcontextprotocol/events},
 * SEP-3415; intentd #4790): {@code mcp.events.list}, {@code mcp.events.cancel},
 * agent bindings ({@code ws.mcp.listEvents / subscribeEvent /
 * listEventSubscriptions / unsubscribeEvent}), SQLite-backed subscription and
 * cursor persistence ({@code mcp_event_subscriptions},
 * {@code mcp_event_seen_ids}), background {@code events/poll} loop with
 * deduplication, and durable agent wake-up.
 */
public final class McpEventsService {
    static final String SUBSCRIPTION_CHANGED = "mcp.events:subscription-changed";
    private static final long DEFAULT_POLL_INTERVAL_MS = 5_000L;
    private static final long MIN_POLL_INTERVAL_MS = 1_000L;
    private static final long MAX_POLL_INTERVAL_MS = 300_000L;
    private static final long DEFAULT_COALESCE_MS = 2_000L;
    private static final long MAX_COALESCE_MS = 60_000L;
    private static final long DEFAULT_TTL_MS = 24L * 60 * 60 * 1000;
    private static final long MAX_TTL_MS = 7L * 24 * 60 * 60 * 1000;
    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(15);

    private final Store store;
    private final EventBus events;
    private final McpService mcp;
    private final AgentService agents;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Map<String, Long> nextPollAt = new ConcurrentHashMap<>();

    public McpEventsService(Store store, EventBus events, McpService mcp,
                            AgentService agents) {
        this.store = store;
        this.events = events;
        this.mcp = mcp;
        this.agents = agents;
    }

    public void register(Router router) {
        router.register("mcp.events.list", (p, c) -> listRpc(p));
        router.register("mcp.events.cancel", (p, c) -> cancelRpc(p));
    }

    public void start() {
        Thread.ofVirtual()
                .name("mcp-events-poller")
                .start(this::pollLoop);
    }

    public void close() {
        closed.set(true);
    }

    public void cancelWorkspace(String workspaceId) {
        if (workspaceId == null || workspaceId.isEmpty()) {
            return;
        }
        String now = Ids.now();
        var cancelled = store.tx(db -> {
            var rows = store.rows(db, "SELECT * FROM mcp_event_subscriptions WHERE workspace_id = ? AND state = 'active'", workspaceId);
            if (!rows.isEmpty()) {
                store.exec(db, "UPDATE mcp_event_subscriptions SET state = 'cancelled', updated_at = ? WHERE workspace_id = ? AND state = 'active'",
                        now, workspaceId);
            }
            return rows;
        });
        for (var r : cancelled) {
            r.put("state", "cancelled");
            r.put("updated_at", now);
            nextPollAt.remove((String) r.get("subscription_id"));
            publishChanged(r);
        }
    }

    // ---- RPC methods (owner-only) -----------------------------------------------------------------

    private Map<String, Object> listRpc(Params p) {
        String workspaceId = p.raw().get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String agentId = p.raw().get("agentId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        boolean includeInactive = Boolean.TRUE.equals(p.raw().get("includeInactive"));
        return listSubscriptions(workspaceId, agentId, includeInactive);
    }

    private Map<String, Object> cancelRpc(Params p) {
        String subId = p.raw().get("subscriptionId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (subId == null) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        var updated = cancelSubscription(null, null, subId);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("subscription", updated);
        return out;
    }

    // ---- Agent bindings (ws.mcp.*) ----------------------------------------------------------------

    Object agentListEvents(String workspaceId, String serverId) {
        return mcp.agentListEvents(workspaceId, serverId);
    }

    Map<String, Object> agentSubscribeEvent(String workspaceId, String agentId,
            Map<?, ?> opts) {
        String serverId = opts.get("serverId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (serverId == null) {
            throw RpcException.invalidParams("serverId is required");
        }
        String eventName = opts.get("eventName") instanceof String s && !s.isEmpty()
                ? s
                : opts.get("event") instanceof String s && !s.isEmpty()
                        ? s
                        : null;
        if (eventName == null) {
            throw RpcException.invalidParams("eventName is required");
        }
        mcp.requireAgentServerEnabled(workspaceId, serverId);
        Object argsObj = opts.get("arguments") instanceof Map<?, ?> ? opts.get("arguments") : Map.of();
        long pollIntervalMs = clampLong(opts.get("pollIntervalMs"), DEFAULT_POLL_INTERVAL_MS, MIN_POLL_INTERVAL_MS, MAX_POLL_INTERVAL_MS);
        long coalesceMs = clampLong(opts.get("coalesceMs"), DEFAULT_COALESCE_MS, 0L, MAX_COALESCE_MS);
        Long maxAgeMs = opts.get("maxAgeMs") instanceof Number n && n.longValue() > 0
                ? n.longValue()
                : null;
        long ttlMs = clampLong(opts.get("ttlMs"), DEFAULT_TTL_MS, 60_000L, MAX_TTL_MS);
        String cursor = opts.get("cursor") instanceof String s ? s : null;

        String subId = "mcpev-" + UUID.randomUUID();
        String now = Ids.now();
        String expiresAt = Ids.iso(Instant.now().plusMillis(ttlMs));
        String argsJson = Json.write(argsObj);

        store.tx(
                db -> store.exec(
                        db,
                        "INSERT INTO mcp_event_subscriptions (" + "subscription_id, workspace_id, agent_id, server_id, event_name, arguments_json, " + "delivery_mode, cursor, state, poll_interval_ms, max_age_ms, coalesce_ms, expires_at, " + "event_count, wake_count, last_event_at, last_error, pending_wake, created_at, updated_at" + ") VALUES (?, ?, ?, ?, ?, ?, 'poll', ?, 'active', ?, ?, ?, ?, 0, 0, NULL, NULL, NULL, ?, ?)",
                        subId,
                        workspaceId,
                        agentId,
                        serverId,
                        eventName,
                        argsJson,
                        cursor,
                        pollIntervalMs,
                        maxAgeMs,
                        coalesceMs,
                        expiresAt,
                        now,
                        now));

        var row = store.tx(db -> store.rows(db, "SELECT * FROM mcp_event_subscriptions WHERE subscription_id = ?", subId)).getFirst();
        nextPollAt.put(subId, System.currentTimeMillis());
        publishChanged(row);
        return toView(row);
    }

    Map<String, Object> agentListEventSubscriptions(String workspaceId, String agentId, boolean includeInactive) {
        return listSubscriptions(workspaceId, agentId, includeInactive);
    }

    Map<String, Object> agentUnsubscribeEvent(String workspaceId, String agentId, String subscriptionId) {
        var updated = cancelSubscription(workspaceId, agentId, subscriptionId);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("subscription", updated);
        return out;
    }

    // ---- Store helpers ----------------------------------------------------------------------------

    private Map<String, Object> listSubscriptions(String workspaceId, String agentId, boolean includeInactive) {
        var sql = new StringBuilder("SELECT * FROM mcp_event_subscriptions WHERE 1=1");
        var args = new ArrayList<Object>();
        if (workspaceId != null) {
            sql.append(" AND workspace_id = ?");
            args.add(workspaceId);
        }
        if (agentId != null) {
            sql.append(" AND agent_id = ?");
            args.add(agentId);
        }
        if (!includeInactive) {
            sql.append(" AND state = 'active'");
        }
        sql.append(" ORDER BY created_at DESC");
        var rows = store.tx(db -> store.rows(db, sql.toString(), args.toArray()));
        var list = new ArrayList<Object>(rows.size());
        for (var r : rows) {
            list.add(toView(r));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("subscriptions", list);
        return out;
    }

    private Map<String, Object> cancelSubscription(String workspaceId, String agentId, String subId) {
        String now = Ids.now();
        var row = store.tx(
                db -> {
                    var rows = store.rows(db, "SELECT * FROM mcp_event_subscriptions WHERE subscription_id = ?", subId);
                    if (rows.isEmpty()) {
                        throw RpcException.notFound("not found: mcp event subscription " + subId);
                    }
                    var r = rows.getFirst();
                    if (workspaceId != null && !workspaceId.equals(r.get("workspace_id"))) {
                        throw RpcException.notFound("not found: mcp event subscription " + subId);
                    }
                    if (agentId != null && !agentId.equals(r.get("agent_id"))) {
                        throw RpcException.forbidden("subscription belongs to another agent");
                    }
                    store.exec(db, "UPDATE mcp_event_subscriptions SET state = 'cancelled', updated_at = ? WHERE subscription_id = ?", now, subId);
                    r.put("state", "cancelled");
                    r.put("updated_at", now);
                    return r;
                });
        nextPollAt.remove(subId);
        publishChanged(row);
        return toView(row);
    }

    private static Map<String, Object> toView(Map<String, Object> r) {
        var m = new LinkedHashMap<String, Object>();
        m.put("subscriptionId", r.get("subscription_id"));
        m.put("workspaceId", r.get("workspace_id"));
        m.put("agentId", r.get("agent_id"));
        m.put("serverId", r.get("server_id"));
        m.put("eventName", r.get("event_name"));
        try {
            m.put("arguments", Json.parse((String) r.get("arguments_json")));
        } catch (RuntimeException e) {
            m.put("arguments", new LinkedHashMap<String, Object>());
        }
        m.put("deliveryMode", r.get("delivery_mode"));
        if (r.get("cursor") != null) {
            m.put("cursor", r.get("cursor"));
        }
        m.put("state", r.get("state"));
        m.put("pollIntervalMs", r.get("poll_interval_ms"));
        if (r.get("max_age_ms") != null) {
            m.put("maxAgeMs", r.get("max_age_ms"));
        }
        m.put("coalesceMs", r.get("coalesce_ms"));
        m.put("expiresAt", r.get("expires_at"));
        m.put("eventCount", r.get("event_count"));
        m.put("wakeCount", r.get("wake_count"));
        if (r.get("last_event_at") != null) {
            m.put("lastEventAt", r.get("last_event_at"));
        }
        if (r.get("last_error") != null) {
            m.put("lastError", r.get("last_error"));
        }
        m.put("createdAt", r.get("created_at"));
        m.put("updatedAt", r.get("updated_at"));
        return m;
    }

    private void publishChanged(Map<String, Object> row) {
        if (events == null) {
            return;
        }
        String ws = (String) row.get("workspace_id");
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("subscription", toView(row));
        events.publish(SUBSCRIPTION_CHANGED, ws, data);
    }

    // ---- Background poll loop ---------------------------------------------------------------------

    private void pollLoop() {
        while (!closed.get()) {
            try {
                Thread.sleep(2_000L);
            } catch (InterruptedException e) {
                return;
            }
            if (closed.get()) {
                return;
            }
            try {
                pollTick();
            } catch (RuntimeException ignored) {
                // Retry next tick.
            }
        }
    }

    private void pollTick() {
        var active = store.tx(db -> store.rows(db, "SELECT * FROM mcp_event_subscriptions WHERE state = 'active'"));
        long nowMs = System.currentTimeMillis();
        String nowIso = Ids.now();
        for (var r : active) {
            if (closed.get()) {
                return;
            }
            String subId = (String) r.get("subscription_id");
            String expiresAt = (String) r.get("expires_at");
            if (expiresAt != null && expiresAt.compareTo(nowIso) <= 0) {
                store.tx(db -> store.exec(db, "UPDATE mcp_event_subscriptions SET state = 'expired', updated_at = ? WHERE subscription_id = ?",
                        nowIso, subId));
                r.put("state", "expired");
                r.put("updated_at", nowIso);
                nextPollAt.remove(subId);
                publishChanged(r);
                continue;
            }
            long due = nextPollAt.getOrDefault(subId, 0L);
            if (nowMs < due) {
                continue;
            }
            long interval = r.get("poll_interval_ms") instanceof Number n ? n.longValue() : DEFAULT_POLL_INTERVAL_MS;
            nextPollAt.put(subId, nowMs + Math.max(MIN_POLL_INTERVAL_MS, interval));
            pollOne(r);
        }
    }

    @SuppressWarnings("unchecked")
    private void pollOne(Map<String, Object> r) {
        String subId = (String) r.get("subscription_id");
        String ws = (String) r.get("workspace_id");
        String agentId = (String) r.get("agent_id");
        String serverId = (String) r.get("server_id");
        String eventName = (String) r.get("event_name");
        String cursor = (String) r.get("cursor");
        Object args;
        try {
            args = Json.parse((String) r.get("arguments_json"));
        } catch (RuntimeException e) {
            args = Map.of();
        }
        var params = new LinkedHashMap<String, Object>();
        params.put("event", eventName);
        params.put("arguments", args);
        if (cursor != null) {
            params.put("cursor", cursor);
        }
        Object resp;
        try {
            resp = mcp.forward(serverId, "events/poll", params, POLL_TIMEOUT);
        } catch (RuntimeException e) {
            String err = e.getMessage() == null ? "events/poll failed" : e.getMessage();
            store.tx(db -> store.exec(db, "UPDATE mcp_event_subscriptions SET last_error = ?, updated_at = ? WHERE subscription_id = ?",
                    err, Ids.now(), subId));
            return;
        }
        if (!(resp instanceof Map<?, ?> m)) {
            return;
        }
        String nextCursor = m.get("nextCursor") instanceof String nc && !nc.isEmpty()
                ? nc
                : cursor;
        List<?> rawEvents = m.get("events") instanceof List<?> l ? l : List.of();
        String nowIso = Ids.now();

        var fresh = new ArrayList<Object>();
        store.tx(db -> {
            for (Object ev : rawEvents) {
                String evId = ev instanceof Map<?, ?> em && em.get("eventId") instanceof String id && !id.isEmpty()
                        ? id
                        : null;
                if (evId != null) {
                    var seen = store.rows(db, "SELECT 1 FROM mcp_event_seen_ids WHERE subscription_id = ? AND event_id = ?",
                            subId, evId);
                    if (!seen.isEmpty()) {
                        continue;
                    }
                    store.exec(db, "INSERT OR IGNORE INTO mcp_event_seen_ids (subscription_id, event_id, seen_at) VALUES (?, ?, ?)",
                            subId, evId, nowIso);
                }
                fresh.add(ev);
            }
            if (!fresh.isEmpty()) {
                store.exec(db, "UPDATE mcp_event_subscriptions SET cursor = ?, event_count = event_count + ?, wake_count = wake_count + 1, " + "last_event_at = ?, last_error = NULL, updated_at = ? WHERE subscription_id = ?", nextCursor,
                        (long) fresh.size(), nowIso, nowIso, subId);
            } else if (nextCursor != null && !nextCursor.equals(cursor)) {
                store.exec(db, "UPDATE mcp_event_subscriptions SET cursor = ?, last_error = NULL, updated_at = ? WHERE subscription_id = ?",
                        nextCursor, nowIso, subId);
            }
            return null;
        });

        if (!fresh.isEmpty() && agents != null) {
            var content = new StringBuilder();
            content.append("[MCP Event \"")
                   .append(serverId)
                   .append("/")
                   .append(eventName)
                   .append("\" (subscription ")
                   .append(subId)
                   .append(")] Received ")
                   .append(fresh.size())
                   .append(fresh.size() == 1 ? " event:\n" : " events:\n")
                   .append(Json.write(fresh));
            var md = new LinkedHashMap<String, Object>();
            md.put("source", "mcp_event");
            md.put("subscriptionId", subId);
            md.put("serverId", serverId);
            md.put("eventName", eventName);
            try {
                agents.deliverWake(ws, agentId, content.toString(), md, null);
            } catch (RuntimeException ignored) {
                // Agent may have been retired/deleted.
            }
        }
    }

    private static long clampLong(Object raw, long def, long min,
            long max) {
        if (raw instanceof Number n) {
            long v = n.longValue();
            return Math.max(min, Math.min(max, v));
        }
        return def;
    }
}
