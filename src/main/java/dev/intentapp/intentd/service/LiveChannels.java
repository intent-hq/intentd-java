package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.Router.Handler;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The global {@code workspace} channel ({@code workspace.subscribe} /
 * {@code workspace.unsubscribe}) and the per-workspace {@code agent}
 * collection channel (a bare {@code agent.subscribe { workspaceId }}),
 * §6.9: a seq-0 snapshot (the first list page and its {@code nextToken}),
 * then {@code added} / {@code updated} / {@code removedIds} deltas from
 * re-reads ({@code subscriptions.rs} {@code workspace_delta} / {@code
 * agent_delta}).
 */
public final class LiveChannels {
    static final List<String> WORKSPACE_EVENTS = List.of(
            "note:created",
            "note:updated",
            "agent:message",
            "host:members-changed",
            "workspace:created",
            "workspace:updated",
            "workspace:deleted",
            "workspace:activity-changed",
            "workspace:attention-changed",
            "workspace:displayStatus-changed",
            "workspace:waiting-changed",
            "workspace:scriptsRunning-changed",
            "workspace:backgroundTasksRunning-changed",
            "pr:linked",
            "pr:updated",
            "pr:unlinked",
            "gitRoot:registered",
            "gitRoot:updated",
            "gitRoot:unregistered",
            "prMonitor:registered",
            "prMonitor:changed",
            "prMonitor:completed",
            "prMonitor:cancelled");

    static final List<String> AGENT_EVENTS = List.of(
            "agent:created",
            "agent:started",
            "agent:completed",
            "agent:failed",
            "agent:idle",
            "agent:status-changed",
            "agent:renamed",
            "agent:updated",
            "agent:retired",
            "agent:restored",
            "agent:deleted");

    private final EventBus events;
    private final WorkspaceService workspaces;
    private final AgentService agents;

    public LiveChannels(EventBus events, WorkspaceService workspaces, AgentService agents) {
        this.events = events;
        this.workspaces = workspaces;
        this.agents = agents;
    }

    private volatile BiPredicate<Connection, String> visibility;

    /**
     * Multiplayer: the workspaces a credentialed connection sees; the
     * {@code workspace} channel's snapshot and deltas keep only those.
     */
    public void useVisibility(BiPredicate<Connection, String> visibility) {
        this.visibility = visibility;
    }

    private boolean sees(Connection c, Object id) {
        var v = visibility;
        return v == null
                || c == null
                || c.principalId() == null
                || id instanceof String s && v.test(c, s);
    }

    public void register(Router router) {
        router.register("workspace.subscribe", this::workspaceSubscribe);
        router.register("workspace.unsubscribe", this::unsubscribe);
        Handler alias = router.handler("agent.subscribe");
        router.register("agent.subscribe",
                (p, c) ->
                        p.raw().containsKey("eventTypes") && alias != null
                                ? alias.handle(p, c)
                                : agentSubscribe(p, c));
        Handler aliasOff = router.handler("agent.unsubscribe");
        router.register("agent.unsubscribe",
                (p, c) ->
                        p.raw().containsKey("workspaceId") && aliasOff != null
                                ? aliasOff.handle(p, c)
                                : unsubscribe(p, c));
    }

    private static String push(String id, String kind, long seq,
            String key, Object value) {
        return NoteService.subscriptionPush(id, kind, seq, key, value, false,
                null);
    }

    private static Map<String, Object> delta(String key, Object value) {
        var m = new LinkedHashMap<String, Object>();
        m.put(key, List.of(value));
        return m;
    }

    private Object workspaceSubscribe(Params p, Connection c) {
        Object raw = p.raw().get("includeRetired");
        if (p.raw().containsKey("includeRetired") && !(raw instanceof Boolean)) {
            throw RpcException.invalidParams("includeRetired must be a boolean");
        }
        boolean includeRetired = Boolean.TRUE.equals(raw);
        String replaceGroup = p.raw().get("replaceGroup") instanceof String g ? g : null;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var subscription = events.subscribeChannel(
                c,
                WORKSPACE_EVENTS,
                null,
                replaceGroup,
                () -> {
                    var page = workspaces.listPage(true, includeRetired, WorkspaceService.LIST_DEFAULT_LIMIT, null, true);
                    Object rows = page.get("workspaces");
                    if (rows instanceof List<?> list && c.principalId() != null) {
                        rows = list.stream()
                                   .filter(r -> r instanceof Map<?, ?> m && sees(c, m.get("id")))
                                   .toList();
                    }
                    return NoteService.subscriptionPush(id[0], "snapshot", 0, "snapshot", rows, true,
                            (String) page.get("nextToken"));
                },
                event -> {
                    if (event.get("workspaceId") instanceof String w && !w.isEmpty() && !sees(c, w)) {
                        return null;
                    }
                    Map<String, Object> d = workspaceDelta(event, includeRetired);
                    return d == null ? null : push(id[0], "delta", seq.getAndIncrement(), "delta", d);
                });
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", id[0]);
    }

    /** {@code workspace_delta} for the administrator (every tombstone is shown). */
    @SuppressWarnings("unchecked")
    private Map<String, Object> workspaceDelta(Map<String, Object> event, boolean includeRetired) {
        var data = event.get("data") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.<String, Object>of();
        String ws = data.get("workspaceId") instanceof String w ? w : (String) event.get("workspaceId");
        if (ws == null || WorkspaceService.CHIEF_ID.equals(ws)) {
            return null;
        }
        String type = (String) event.get("type");
        switch (type) {
            case "workspace:deleted" -> {
                return delta("removedIds", ws);
            }
            case "workspace:created" -> {
                var row = workspaces.listRow(ws);
                if (row == null || "Retired".equals(row.get("status")) && !includeRetired) {
                    return null;
                }
                return delta("added", row);
            }
            case "host:members-changed" -> {
                return null;
            }
            default -> {
                if (type.equals("agent:message") && !("user".equals(data.get("role")) || "assistant".equals(data.get("role")))) {
                    return null;
                }
                var row = workspaces.listRow(ws);
                if (row == null) {
                    return null;
                }
                if ("Retired".equals(row.get("status")) && !includeRetired) {
                    return delta("removedIds", ws);
                }
                return delta("updated", row);
            }
        }
    }

    private Object agentSubscribe(Params p, Connection c) {
        if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        String replaceGroup = p.raw().get("replaceGroup") instanceof String g ? g : null;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var subscription = events.subscribeChannel(
                c,
                AGENT_EVENTS,
                ws,
                replaceGroup,
                () -> {
                    Object rows;
                    try {
                        rows = agents.list(Map.of("workspaceId", ws)).get("agents");
                    } catch (RuntimeException e) {
                        rows = List.of();
                    }
                    return NoteService.subscriptionPush(id[0], "snapshot", 0, "snapshot", rows, true,
                            null);
                },
                event -> {
                    Map<String, Object> d = agentDelta(event);
                    return d == null ? null : push(id[0], "delta", seq.getAndIncrement(), "delta", d);
                });
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", id[0]);
    }

    /** {@code agent_delta}: re-read onto the {@code agent.list} row shape. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> agentDelta(Map<String, Object> event) {
        var data = event.get("data") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.<String, Object>of();
        String agent = data.get("agentId") instanceof String a ? a : (String) event.get("sessionId");
        if (agent == null) {
            return null;
        }
        String type = (String) event.get("type");
        if (type.equals("agent:deleted") || type.equals("agent:retired")) {
            return delta("removedIds", agent);
        }
        Map<String, Object> row;
        try {
            row = (Map<String, Object>) agents.get(Map.of("agentId", agent)).get("agent");
        } catch (RuntimeException e) {
            return null;
        }
        var lite = new LinkedHashMap<>(row);
        for (String k : List.of("harnessFeatures", "effortLevels", "contextReferences", "fileBlocks", "stats")) {
            lite.remove(k);
        }
        return delta(type.equals("agent:created") || type.equals("agent:restored")
                ? "added"
                : "updated",
                lite);
    }

    private Object unsubscribe(Params p, Connection c) {
        if (!(p.raw().get("subscriptionId") instanceof String sid) || sid.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        return Map.of("success", events.unsubscribe(c, sid));
    }
}
