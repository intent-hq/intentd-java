package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentWorkers.RunningWorker;
import dev.intentapp.intentd.store.Store;

/**
 * Parent→child completion watches ({@code agent_subscriptions.rs}): the
 * registry behind {@code ws.agent.watch} / {@code unwatch}. A watch wakes its
 * parent once, when the child settles ({@code agent:idle} with nothing still
 * pending, {@code agent:failed}, {@code agent:deleted}, {@code
 * agent:retired}), with the harness {@code completion_wake} text and the
 * {@code event_notification} metadata; the ungrouped watch is then retired.
 * Watches are persisted ({@code completion_watch}) and rehydrated at startup.
 * A child that idles while only its PR monitors or event subscriptions are
 * pending gets the monitoring-idle advisory (intent-hq/intent#4254).
 */
public final class CompletionWatches {
    private static final Logger LOG = System.getLogger("intentd.completion-watches");

    record Watch(
            String id,
            String parentWorkspaceId,
            String childWorkspaceId,
            String parentAgentId,
            String parentAgentName,
            String childAgentId,
            String groupId,
            String createdAt,
            boolean reportDelivered,
            boolean wakeOnAttention,
            boolean completionOnly) {}

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final AgentRuntime runtime;
    private final List<Watch> watches = new CopyOnWriteArrayList<>();
    private final Object lock = new Object();

    /**
     * {@code delivered_report_ts} per parent|child pair (in memory only, like
     * intentd).
     */
    private final Map<String, String> deliveredReportTs = new ConcurrentHashMap<>();

    /**
     * {@code stamp_watch_delivered_report_ts}: the report wake for this pair
     * was handed off.
     */
    void stampDeliveredReport(String parent, String child, String reportTs) {
        deliveredReportTs.put(parent + "|" + child, reportTs);
    }

    /**
     * {@code merge_held_report_metadata}: held events first, then the terminal
     * ones.
     */
    @SuppressWarnings("unchecked")
    static void mergeHeldReportMetadata(Map<String, Object> metadata, Object held) {
        if (!(held instanceof Map<?, ?> hm) || !(hm.get("events") instanceof List<?> heldEvents) || heldEvents.isEmpty()) {
            return;
        }
        var events = new ArrayList<Object>(heldEvents);
        if (metadata.get("events") instanceof List<?> existing) {
            events.addAll(existing);
        }
        var types = new ArrayList<Object>();
        for (Object e : events) {
            if (e instanceof Map<?, ?> ev && ev.get("type") instanceof String t && !types.contains(t)) {
                types.add(t);
            }
        }
        metadata.put("eventCount", (long) events.size());
        metadata.put("eventTypes", types);
        metadata.put("events", events);
    }

    CompletionWatches(Store store, EventBus events, AgentService agents,
                      AgentRuntime runtime) {
        this.store = store;
        this.events = events;
        this.agents = agents;
        this.runtime = runtime;
        events.listen(this::onEvent);
    }

    // ---- registry -----------------------------------------------------------------------------

    /** {@code check_watch_scope}. */
    static void checkWatchScope(String parentWorkspaceId, String childWorkspaceId) {
        if (!parentWorkspaceId.equals(childWorkspaceId) && !WorkspaceService.CHIEF_ID.equals(parentWorkspaceId)) {
            throw RpcException.invalidParams("invalid params: cross-workspace completion watch denied: parent in "
                    + "workspace "
                    + parentWorkspaceId
                    + " may only watch agents in its own workspace (child is in "
                    + "workspace "
                    + childWorkspaceId
                    + "); only chief-workspace parents may watch agents in any "
                    + "workspace");
        }
    }

    /** {@code all_watches}: watches whose parent or child workspace is this one. */
    List<Watch> all(String workspaceId) {
        return watches.stream()
                      .filter(w -> workspaceId.equals(w.parentWorkspaceId()) || workspaceId.equals(w.childWorkspaceId()))
                      .toList();
    }

    /** {@code all_groups}: the workspace's delegation groups. */
    List<Group> allGroups(String workspaceId) {
        return groups.stream()
                     .filter(g -> workspaceId.equals(g.workspaceId))
                     .toList();
    }

    List<Watch> forParent(String parentAgentId) {
        return watches.stream()
                      .filter(w -> w.parentAgentId.equals(parentAgentId))
                      .toList();
    }

    /** {@code waiting_watches_for_parent}: report-delivered watches excluded. */
    List<Watch> waitingForParent(String parentAgentId) {
        return watches.stream()
                      .filter(w -> w.parentAgentId.equals(parentAgentId) && !w.reportDelivered)
                      .toList();
    }

    List<Watch> forChild(String childAgentId) {
        return watches.stream()
                      .filter(w -> w.childAgentId.equals(childAgentId))
                      .toList();
    }

    /**
     * {@code register_agent_watch_durable} for an explicit watch: a pair that
     * already has an ungrouped watch adopts it (an ask-only watch is upgraded
     * to a full one); otherwise a new persisted watch.
     */
    String register(String parentWorkspaceId, String childWorkspaceId, String parentAgentId,
                    String parentAgentName, String childAgentId, boolean explicit) {
        checkWatchScope(parentWorkspaceId, childWorkspaceId);
        synchronized (lock) {
            for (Watch w : watches) {
                if (w.parentAgentId.equals(parentAgentId) && w.childAgentId.equals(childAgentId) && w.groupId == null) {
                    if (w.completionOnly || (explicit && !w.wakeOnAttention)) {
                        var upgraded = new Watch(
                                w.id,
                                w.parentWorkspaceId,
                                w.childWorkspaceId,
                                w.parentAgentId,
                                w.parentAgentName,
                                w.childAgentId,
                                null,
                                w.createdAt,
                                w.reportDelivered,
                                w.wakeOnAttention || explicit,
                                false);
                        watches.set(watches.indexOf(w), upgraded);
                        persist(upgraded);
                    }
                    return w.id;
                }
            }
            var w = new Watch(
                    UUID.randomUUID().toString(),
                    parentWorkspaceId,
                    childWorkspaceId,
                    parentAgentId,
                    parentAgentName,
                    childAgentId,
                    null,
                    Ids.now(),
                    false,
                    explicit,
                    false);
            watches.add(w);
            persist(w);
            return w.id;
        }
    }

    private void persist(Watch w) {
        store.tx(
                db -> store.exec(
                        db,
                        "INSERT OR REPLACE INTO completion_watch (id, parent_workspace_id, " + "child_workspace_id, parent_agent_id, parent_agent_name, child_agent_id, group_id, report_delivered, " + "wake_on_attention, created_at, completion_only) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        w.id,
                        w.parentWorkspaceId,
                        w.childWorkspaceId,
                        w.parentAgentId,
                        w.parentAgentName,
                        w.childAgentId,
                        w.groupId,
                        w.reportDelivered ? 1 : 0,
                        w.wakeOnAttention ? 1 : 0,
                        w.createdAt,
                        w.completionOnly ? 1 : 0));
    }

    boolean remove(String id) {
        boolean removed;
        synchronized (lock) {
            removed = watches.removeIf(w -> w.id.equals(id));
        }
        if (removed) {
            store.tx(db -> store.exec(db, "DELETE FROM completion_watch WHERE id = ?", id));
        }
        return removed;
    }

    /** {@code remove_all_for_parent} (the parent was deleted or retired). */
    int removeAllForParent(String parentAgentId) {
        int n = 0;
        for (Watch w : forParent(parentAgentId)) {
            if (remove(w.id)) {
                n++;
            }
        }
        return n;
    }

    /** {@code publish_subscriptions_changed}. */
    void publishSubscriptionsChanged(String workspaceId, String parentAgentId) {
        var waiting = new ArrayList<Object>();
        for (Watch w : waitingForParent(parentAgentId)) {
            if (!waiting.contains(w.childAgentId)) {
                waiting.add(w.childAgentId);
            }
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", parentAgentId);
        data.put("isWaitingForOtherAgents", !waiting.isEmpty());
        data.put("waitingForAgentIds", waiting);
        events.publishSession("agent:subscriptions-changed", workspaceId, parentAgentId, data);
    }

    /**
     * {@code heal_completion_watches_on_startup}: rehydrate rows whose parent
     * and child are live.
     */
    public int healOnStartup() {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM completion_watch ORDER BY created_at"));
        int loaded = 0;
        for (var r : rows) {
            String id = (String) r.get("id");
            String parent = (String) r.get("parent_agent_id");
            String child = (String) r.get("child_agent_id");
            if (!live(parent)) {
                store.tx(db -> store.exec(db, "DELETE FROM completion_watch WHERE id = ?", id));
                continue;
            }
            if (watches.stream().anyMatch(w -> w.id.equals(id))) {
                continue;
            }
            watches.add(
                    new Watch(
                            id,
                            (String) r.get("parent_workspace_id"),
                            (String) r.get("child_workspace_id"),
                            parent,
                            String.valueOf(r.get("parent_agent_name")),
                            child,
                            (String) r.get("group_id"),
                            (String) r.get("created_at"),
                            flag(r.get("report_delivered")),
                            flag(r.get("wake_on_attention")),
                            flag(r.get("completion_only"))));
            loaded++;
        }
        return loaded;
    }

    /**
     * {@code rehydrate_delegation_groups}: undelivered groups come back sealed
     * (the parent turn that opened them is gone); a group whose parent is gone
     * or retired is pruned; each expected child not yet recorded is reconciled
     * against its session (deleted / missing, retired, failed, completed, or
     * idle with a completion report and not interrupted), then the group fires
     * when complete. Idempotent.
     */
    @SuppressWarnings("unchecked")
    public int rehydrateGroups() {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM delegation_group WHERE delivered = 0 ORDER BY created_at"));
        int loaded = 0;
        for (var r : rows) {
            String groupId = (String) r.get("group_id");
            if (groups.stream().anyMatch(g -> g.groupId.equals(groupId))) {
                continue;
            }
            String parent = (String) r.get("parent_agent_id");
            var pr = store.tx(db -> store.rows(db, "SELECT status, retired_at FROM agent_session WHERE id = ?", parent));
            if (pr.isEmpty() || "deleted".equals(pr.getFirst().get("status")) || pr.getFirst().get("retired_at") != null) {
                LOG.log(Level.INFO, "pruning persisted delegation group — parent agent gone or retired: " + groupId);
                store.tx(db -> store.exec(db, "DELETE FROM delegation_group WHERE group_id = ?", groupId));
                continue;
            }
            var g = new Group(groupId, (String) r.get("workspace_id"), parent,
                    String.valueOf(r.get("created_at")));
            for (var pair : List.of(
                    new Object[] {g.expected, "expected_agent_ids"},
                    new Object[] {g.completed, "completed_agent_ids"},
                    new Object[] {g.deleted, "deleted_agent_ids"},
                    new Object[] {g.summaries, "event_summaries"})) {
                if (r.get((String) pair[1]) instanceof String text && Json.parse(text) instanceof List<?> list) {
                    for (Object o : list) {
                        if (o instanceof String str) {
                            ((List<String>) pair[0]).add(str);
                        }
                    }
                }
            }
            if (r.get("raw_events") instanceof String text && Json.parse(text) instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> m) {
                        g.rawEvents.add((Map<String, Object>) m);
                    }
                }
            }
            g.sealed = true;
            groups.add(g);
            loaded++;
            reconcileGroup(g);
            tryFireGroup(groupId);
        }
        return loaded;
    }

    /** {@code reconcile_group_on_rehydration} (STAB-108). */
    private void reconcileGroup(Group g) {
        for (String child : List.copyOf(g.expected)) {
            if (g.completed.contains(child) || g.deleted.contains(child)) {
                continue;
            }
            var rows = store.tx(db -> store.rows(db, "SELECT name, status, retired_at, completion_report, stop_reason FROM agent_session WHERE id = ?", child));
            String type;
            String name = null;
            String report = null;
            String error = null;
            if (rows.isEmpty() || "deleted".equals(rows.getFirst().get("status"))) {
                type = "agent:deleted";
                if (!rows.isEmpty()) {
                    name = (String) rows.getFirst().get("name");
                }
            } else {
                var row = rows.getFirst();
                name = (String) row.get("name");
                report = row.get("completion_report") instanceof String rep && !rep.isEmpty()
                        ? rep
                        : null;
                String status = String.valueOf(row.get("status"));
                boolean interrupted = !store.tx(db -> store.rows(db, "SELECT 1 FROM interrupted_agent WHERE agent_id = ?", child)).isEmpty();
                if (row.get("retired_at") != null) {
                    type = "agent:retired";
                } else if (status.equals("error")) {
                    type = "agent:failed";
                    error = row.get("stop_reason") instanceof String sr ? sr : null;
                } else if (status.equals("completed")
                        || (status.equals("idle") && report != null && !interrupted)) {
                    type = "agent:idle";
                } else {
                    continue;
                }
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("agentId", child);
            data.put("agentName", name);
            if (report != null) {
                data.put("completionReport", report);
            }
            if (error != null) {
                data.put("error", error);
            }
            var event = new LinkedHashMap<String, Object>();
            event.put("type", type);
            event.put("data", data);
            recordGroupChildCompletion(g.groupId, child, type.equals("agent:deleted"), groupChildLine(child, name, type, report, null, error),
                    event);
        }
    }

    private static boolean flag(Object v) {
        return v instanceof Number n && n.longValue() != 0;
    }

    private boolean live(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT status FROM agent_session WHERE id = ?", agentId));
        return !rows.isEmpty() && !"deleted".equals(rows.getFirst().get("status"));
    }

    /**
     * {@code agent_watch_completion_for_sender_op} (SUB-1): arm the sender's
     * watch on the target it messaged, unless the sender is a delegated
     * background task, the target's own child, or the target is an
     * independent top-level foreground agent. Returns the watch id or null.
     */
    @SuppressWarnings("unchecked")
    String senderWatch(String workspaceId, String caller, String target) {
        var t = store.tx(db -> store.rows(db, "SELECT workspace_id, parent_agent_id, delegation_depth, is_background, " + "metadata FROM agent_session WHERE id = ?", target));
        if (t.isEmpty()) {
            return null;
        }
        var c = store.tx(db -> store.rows(db, "SELECT name, workspace_id, parent_agent_id, is_background, metadata " + "FROM agent_session WHERE id = ?", caller));
        Map<String, Object> cmeta = c.isEmpty() || !(c.getFirst().get("metadata") instanceof String cm)
                ? Map.of()
                : Json.parse(cm) instanceof Map<?, ?> mm ? (Map<String, Object>) mm : Map.of();
        if (!c.isEmpty()) {
            boolean bg = flag(c.getFirst().get("is_background")) || Boolean.TRUE.equals(cmeta.get("isBackground"));
            if (bg && cmeta.get("createdByAgentId") instanceof String && cmeta.get("taskNoteId") instanceof String) {
                return null;
            }
            if (target.equals(c.getFirst().get("parent_agent_id")) || target.equals(cmeta.get("createdByAgentId"))) {
                return null;
            }
        }
        var tr = t.getFirst();
        Map<String, Object> tmeta = tr.get("metadata") instanceof String tm && Json.parse(tm) instanceof Map<?, ?> mm
                ? (Map<String, Object>) mm
                : Map.of();
        boolean child = tr.get("parent_agent_id") != null
                || (tr.get("delegation_depth") instanceof Number d && d.longValue() >= 1)
                || tmeta.get("createdByAgentId") instanceof String;
        boolean background = flag(tr.get("is_background")) || Boolean.TRUE.equals(tmeta.get("isBackground"));
        if (!child && !background) {
            return null;
        }
        String home = c.isEmpty() ? workspaceId : (String) c.getFirst().get("workspace_id");
        String name = c.isEmpty() ? "" : String.valueOf(c.getFirst().get("name"));
        try {
            String id = register(home, (String) tr.get("workspace_id"), caller, name,
                    target, false);
            publishSubscriptionsChanged(home, caller);
            return id;
        } catch (RuntimeException e) {
            return null;
        }
    }

    // ---- delegation groups (waitMode "after_all") ---------------------------------------------

    /**
     * {@code DelegationGroup}: one aggregated wake once every expected child
     * settled.
     */
    static final class Group {
        final String groupId;
        final String workspaceId;
        final String parentAgentId;
        final List<String> expected = new ArrayList<>();
        final List<String> completed = new ArrayList<>();
        final List<String> deleted = new ArrayList<>();
        boolean sealed;
        boolean delivered;
        final List<String> summaries = new ArrayList<>();
        final List<Map<String, Object>> rawEvents = new ArrayList<>();
        final String createdAt;

        Group(String groupId, String workspaceId, String parentAgentId) {
            this(groupId, workspaceId, parentAgentId, Ids.now());
        }

        Group(String groupId, String workspaceId, String parentAgentId,
              String createdAt) {
            this.groupId = groupId;
            this.workspaceId = workspaceId;
            this.parentAgentId = parentAgentId;
            this.createdAt = createdAt;
        }

        boolean complete() {
            return !expected.isEmpty() && expected.stream().allMatch(id -> completed.contains(id) || deleted.contains(id));
        }
    }

    private final List<Group> groups = new CopyOnWriteArrayList<>();

    Group openGroupFor(String parent) {
        return groups.stream()
                     .filter(g -> g.parentAgentId.equals(parent) && !g.sealed && !g.delivered)
                     .findFirst()
                     .orElse(null);
    }

    List<Group> groupsFor(String parent) {
        return groups.stream()
                     .filter(g -> g.parentAgentId.equals(parent))
                     .toList();
    }

    /** {@code child_in_undelivered_group}. */
    boolean childInUndeliveredGroup(String parent, String child) {
        return groups.stream().anyMatch(g -> g.parentAgentId.equals(parent) && !g.delivered && g.expected.contains(child));
    }

    private void persistGroup(Group g) {
        try {
            store.tx(
                    db -> store.exec(
                            db,
                            "INSERT OR REPLACE INTO delegation_group (group_id, workspace_id, parent_agent_id, " + "await_mode, expected_agent_ids, completed_agent_ids, deleted_agent_ids, sealed, delivered, " + "event_summaries, raw_events, created_at, updated_at) VALUES (?, ?, ?, 'after_all', ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                            g.groupId,
                            g.workspaceId,
                            g.parentAgentId,
                            Json.write(g.expected),
                            Json.write(g.completed),
                            Json.write(g.deleted),
                            g.sealed ? 1 : 0,
                            g.delivered ? 1 : 0,
                            Json.write(g.summaries),
                            Json.write(g.rawEvents),
                            g.createdAt,
                            Ids.now()));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "delegation_group upsert failed " + g.groupId + ": " + e.getMessage());
        }
    }

    private void deleteGroup(Group g) {
        groups.remove(g);
        store.tx(db -> store.exec(db, "DELETE FROM delegation_group WHERE group_id = ?", g.groupId));
    }

    /** {@code get_or_create_delegation_group}. */
    String getOrCreateGroup(String parentWorkspaceId, String parent) {
        synchronized (lock) {
            Group g = openGroupFor(parent);
            if (g != null) {
                return g.groupId;
            }
            g = new Group(UUID.randomUUID().toString(), parentWorkspaceId,
                    parent);
            groups.add(g);
            return g.groupId;
        }
    }

    /** {@code enroll_child_in_group}. */
    void enrollChild(String groupId, String child) {
        synchronized (lock) {
            for (Group g : groups) {
                if (g.groupId.equals(groupId) && !g.expected.contains(child)) {
                    g.expected.add(child);
                    persistGroup(g);
                }
            }
        }
    }

    /**
     * A grouped (non-explicit) watch for {@code child}; never adopts an
     * ungrouped one.
     */
    String registerGrouped(String parentWorkspaceId, String childWorkspaceId, String parent,
                           String parentName, String child, String groupId) {
        checkWatchScope(parentWorkspaceId, childWorkspaceId);
        var w = new Watch(
                UUID.randomUUID().toString(),
                parentWorkspaceId,
                childWorkspaceId,
                parent,
                parentName,
                child,
                groupId,
                Ids.now(),
                false,
                false,
                false);
        watches.add(w);
        persist(w);
        return w.id;
    }

    String sealGroupFor(String parent) {
        synchronized (lock) {
            Group g = openGroupFor(parent);
            if (g == null) {
                return null;
            }
            g.sealed = true;
            persistGroup(g);
            return g.groupId;
        }
    }

    /** {@code record_group_child_completion}. */
    boolean recordGroupChildCompletion(String groupId, String child, boolean deletedChild,
            String line, Map<String, Object> event) {
        synchronized (lock) {
            for (Group g : groups) {
                if (!g.groupId.equals(groupId)) {
                    continue;
                }
                if (!g.expected.contains(child) || g.completed.contains(child) || g.deleted.contains(child)) {
                    return false;
                }
                (deletedChild ? g.deleted : g.completed).add(child);
                g.summaries.add(line);
                g.rawEvents.add(event);
                persistGroup(g);
                return true;
            }
            return false;
        }
    }

    /**
     * {@code try_fire_group}: one aggregated wake when the sealed group is
     * complete.
     */
    void tryFireGroup(String groupId) {
        Group g;
        synchronized (lock) {
            g = groups.stream()
                      .filter(x -> x.groupId.equals(groupId))
                      .findFirst()
                      .orElse(null);
            if (g == null
                    || !g.sealed
                    || g.delivered
                    || !g.complete()) {
                return;
            }
            g.delivered = true;
        }
        boolean partial = !g.deleted.isEmpty() || g.rawEvents.stream().anyMatch(e -> "agent:failed".equals(e.get("type")));
        var text = new StringBuilder("[WORKSPACE EVENTS] All ")
                .append(g.expected.size())
                .append(" delegated child agent(s) settled (completionStatus: ")
                .append(partial ? "partial" : "completed")
                .append(").");
        for (String line : g.summaries) {
            text.append('\n').append(line);
        }
        var metadata = EventSubscriptions.notificationMetadata(g.rawEvents);
        var flushed = new ArrayList<QueuedMessage>();
        for (String child : g.expected) {
            for (QueuedMessage m : agents.retractReportWakes(g.parentAgentId, g.workspaceId, child)) {
                if (m.holdKind != null) {
                    mergeHeldReportMetadata(metadata, m.messageMetadata);
                } else {
                    flushed.add(m);
                }
            }
        }
        flushed.sort(Comparator.comparing((QueuedMessage m) -> m.queuedAt));
        for (int i = flushed.size() - 1; i >= 0; i--) {
            mergeHeldReportMetadata(metadata, flushed.get(i).messageMetadata);
        }
        try {
            agents.deliverWake(g.workspaceId, g.parentAgentId, text.toString(), metadata,
                    "completion-group-wake:" + groupId);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to deliver aggregated after_all wake to " + g.parentAgentId + ": " + e.getMessage());
        }
        deleteGroup(g);
        publishSubscriptionsChanged(g.workspaceId, g.parentAgentId);
    }

    /** Harness v1 {@code group_child_line}. */
    static String groupChildLine(String childId, String agentName, String eventType,
            String report, String summary, String error) {
        String kind = switch (eventType) {
            case "agent:idle" -> "completed";
            case "agent:failed" -> "failed";
            case "agent:deleted" -> "was deleted";
            case "agent:retired" -> "retired";
            default -> eventType;
        };
        String label = agentName == null ? childId : agentName + " (" + childId + ")";
        var line = new StringBuilder("- ")
                .append(label)
                .append(' ')
                .append(kind)
                .append('.');
        if (report != null) {
            line.append(" Report: ").append(report);
        } else if (summary != null) {
            line.append(" Summary: ").append(summary);
        }
        if (error != null) {
            line.append(" Error: ").append(error);
        }
        return line.toString();
    }

    // ---- agent.watch / agent.unwatch (agent_ops.rs) ------------------------------------------

    /**
     * {@code agent_watch_op}: refuse self, unknown / deleted targets, the
     * scope gate, an idle target with nothing pending and a reverse watch;
     * then register and announce.
     */
    Map<String, Object> watch(String workspaceId, String caller, String target) {
        if (caller.equals(target)) {
            throw RpcException.invalidParams("invalid params: cannot watch yourself");
        }
        var t = store.tx(db -> store.rows(db, "SELECT status, workspace_id FROM agent_session WHERE id = ?", target));
        if (t.isEmpty()) {
            throw RpcException.notFound("not found: agent session " + target);
        }
        if ("deleted".equals(t.getFirst().get("status"))) {
            throw RpcException.invalidParams("invalid params: unknown agent id: " + target);
        }
        var c = store.tx(db -> store.rows(db, "SELECT name, workspace_id FROM agent_session WHERE id = ?", caller));
        String callerName = c.isEmpty() ? "" : String.valueOf(c.getFirst().get("name"));
        String home = c.isEmpty() ? workspaceId : (String) c.getFirst().get("workspace_id");
        String targetWs = (String) t.getFirst().get("workspace_id");
        checkWatchScope(home, targetWs);
        if ("idle".equals(t.getFirst().get("status")) && !idleTargetWaiting(target)) {
            throw RpcException.invalidParams("invalid params: agent "
                    + target
                    + " is idle with nothing pending (no "
                    + "active hooks, no PR monitors, no event subscriptions, no queued messages, no outgoing waits, no "
                    + "unresolved attention request or pending questions, no interrupted turn) — it has no future "
                    + "completion to watch. Wake it instead: agent.send delivers a message and auto-arms a completion "
                    + "watch on the sender, or agent.wakeOrCreate resumes its task");
        }
        if (waitingForParent(target)
                .stream()
                .anyMatch(w -> w.childAgentId.equals(caller))) {
            throw RpcException.invalidParams("invalid params: agent "
                    + target
                    + " is already waiting on you ("
                    + caller
                    + "): it holds a live completion watch on your completion, so watching it back would create a "
                    + "mutual wait where each agent waits for the other to settle. Finish your work and settle instead — "
                    + "agent.reportToParent (if it delegated you) or agent.send delivers your result and wakes it");
        }
        String id = register(home, targetWs, caller, callerName, target, true);
        publishSubscriptionsChanged(home, caller);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("subscriptionId", id);
        out.put("agentId", target);
        return out;
    }

    /** {@code agent_unwatch_op}. */
    Map<String, Object> unwatch(String caller, String subscriptionId, String target) {
        var mine = forParent(caller);
        Watch w = null;
        if (subscriptionId != null) {
            w = mine.stream()
                    .filter(x -> x.id.equals(subscriptionId))
                    .findFirst()
                    .orElse(null);
            if (w == null) {
                throw RpcException.invalidParams("invalid params: unknown subscription id: " + subscriptionId + " (not owned by caller)");
            }
        } else if (target != null) {
            w = mine.stream()
                    .filter(x -> x.childAgentId.equals(target) && x.groupId == null)
                    .findFirst()
                    .orElse(null);
        } else {
            throw RpcException.invalidParams("invalid params: subscriptionId or agentId is required");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        if (w == null) {
            out.put("removed", false);
            return out;
        }
        if (w.groupId != null) {
            throw RpcException.invalidParams("invalid params: cannot unwatch a delegation-group watch; use " + "agent.cancelSubscriptions with groupId instead");
        }
        boolean removed = remove(w.id);
        if (removed) {
            publishSubscriptionsChanged(w.parentWorkspaceId, caller);
        }
        out.put("removed", removed);
        return out;
    }

    // ---- agent.getSubscriptions / cancelSubscriptions ----------------------------------------------

    static String statusWire(Object status) {
        return switch (String.valueOf(status)) {
            case "pending", "Waiting" -> "waiting";
            case "active", "Processing" -> "responding";
            case "idle", "Idle" -> "idle";
            case "completed" -> "completed";
            case "error" -> "failed";
            default -> null;
        };
    }

    /**
     * {@code agent_get_subscriptions_op} (no delegation groups yet: always
     * empty).
     */
    Map<String, Object> getSubscriptions(String agentId) {
        var mine = forParent(agentId);
        var eventTypes = List.<Object>of("agent:idle", "agent:failed", "agent:deleted");
        var participants = new ArrayList<String>();
        for (Watch w : mine) {
            if (!participants.contains(w.childAgentId)) {
                participants.add(w.childAgentId);
            }
        }
        for (Group g : groupsFor(agentId)) {
            for (String id : g.expected) {
                if (!participants.contains(id)) {
                    participants.add(id);
                }
            }
        }
        var present = new ArrayList<>(participants);
        if (!present.contains(agentId)) {
            present.add(agentId);
        }
        var subs = new ArrayList<Object>();
        for (Watch w : mine) {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", w.id);
            m.put("agentId", w.parentAgentId);
            m.put("agentName", w.parentAgentName);
            m.put("workspaceId", w.parentWorkspaceId);
            m.put("createdAt", w.createdAt);
            m.put("actorIds", new ArrayList<Object>(List.of(w.childAgentId)));
            m.put("eventTypes", new ArrayList<Object>(eventTypes));
            Map<String, Object> dg = null;
            String desc = w.parentAgentName + ": " + eventTypes.size() + " event types, from " + w.childAgentId;
            if (w.groupId != null) {
                for (Group g : groupsFor(agentId)) {
                    if (g.groupId.equals(w.groupId)) {
                        dg = new LinkedHashMap<>();
                        dg.put("groupId", g.groupId);
                        dg.put("awaitMode", "all");
                        dg.put("expectedAgentIds", new ArrayList<Object>(g.expected));
                        desc += ", delegation group " + g.groupId + " (await all, " + g.expected.size() + " expected)";
                    }
                }
            }
            m.put("delegationGroup", dg);
            m.put("description", desc);
            subs.add(m);
        }
        var statuses = new LinkedHashMap<String, Object>();
        var agentsOut = new ArrayList<Object>();
        for (String id : present) {
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM agent_session WHERE id = ?", id));
            if (rows.isEmpty()) {
                continue;
            }
            String word = statusWire(rows.getFirst().get("status"));
            if (word != null) {
                statuses.put(id, word);
            }
            if (participants.contains(id)) {
                var lite = agents.liteOf(rows.getFirst());
                for (String k : List.of("harnessFeatures", "effortLevels", "contextReferences", "fileBlocks", "stats")) {
                    lite.remove(k);
                }
                agentsOut.add(lite);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("subscriptions", subs);
        var groupRows = new ArrayList<Object>();
        for (Group g : groupsFor(agentId)) {
            var gm = new LinkedHashMap<String, Object>();
            gm.put("groupId", g.groupId);
            gm.put("parentAgentId", g.parentAgentId);
            gm.put("awaitMode", "all");
            gm.put("expectedAgentIds", new ArrayList<Object>(g.expected));
            gm.put("completedAgentIds", new ArrayList<Object>(g.completed));
            gm.put("deletedAgentIds", new ArrayList<Object>(g.deleted));
            gm.put("delivered", g.delivered);
            groupRows.add(gm);
        }
        out.put("delegationGroups", groupRows);
        out.put("agentStatuses", statuses);
        out.put("agents", agentsOut);
        out.put("eventSubscriptions",
                runtime.subscriptions == null ? new ArrayList<>() : new ArrayList<Object>(runtime.subscriptions.wireForAgent(agentId)));
        return out;
    }

    /**
     * {@code agent_cancel_subscriptions_op}: everything, one watch, or one
     * watch group.
     */
    Map<String, Object> cancelSubscriptions(String agentId, String subscriptionId, String groupId) {
        if (subscriptionId == null && groupId == null) {
            var anchors = new ArrayList<String>();
            for (Watch w : forParent(agentId)) {
                if (!anchors.contains(w.parentWorkspaceId)) {
                    anchors.add(w.parentWorkspaceId);
                }
            }
            removeAllForParent(agentId);
            for (Group g : groupsFor(agentId)) {
                deleteGroup(g);
            }
            if (runtime.subscriptions != null) {
                runtime.subscriptions.removeForAgent(agentId);
            }
            return Map.of("success", true);
        }
        Watch target = null;
        if (subscriptionId != null) {
            target = forParent(agentId)
                    .stream()
                    .filter(w -> w.id.equals(subscriptionId))
                    .findFirst()
                    .orElseThrow(() -> RpcException.invalidParams("invalid params: unknown subscription id: " + subscriptionId));
        }
        Group targetGroup = null;
        if (groupId != null) {
            targetGroup = groupsFor(agentId)
                    .stream()
                    .filter(g -> g.groupId.equals(groupId))
                    .findFirst()
                    .orElseThrow(() -> RpcException.invalidParams("invalid params: unknown delegation group id: " + groupId));
        }
        String refire = null;
        if (target != null) {
            remove(target.id);
            if (target.groupId != null && (targetGroup == null || !targetGroup.groupId.equals(target.groupId))) {
                for (Group g : groupsFor(agentId)) {
                    if (g.groupId.equals(target.groupId) && g.expected.remove(target.childAgentId)) {
                        persistGroup(g);
                        refire = g.groupId;
                    }
                }
            }
            publishSubscriptionsChanged(target.parentWorkspaceId, agentId);
        }
        if (targetGroup != null) {
            for (Watch w : forParent(agentId)) {
                if (targetGroup.groupId.equals(w.groupId)) {
                    remove(w.id);
                }
            }
            deleteGroup(targetGroup);
            publishSubscriptionsChanged(targetGroup.workspaceId, agentId);
        }
        if (refire != null) {
            tryFireGroup(refire);
        }
        return Map.of("success", true);
    }

    /**
     * The port of {@code agent_waiting_reasons} it can answer: a busy turn,
     * queued messages, live event subscriptions, outgoing completion watches.
     */
    /**
     * The {@code IdleTargetWatch} policy: {@link #isWaiting} plus an
     * unresolved attention request, pending questions and an interrupted
     * turn.
     */
    boolean idleTargetWaiting(String agentId) {
        if (isWaiting(agentId, true)) {
            return true;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT attention_request_kind, " + "(SELECT 1 FROM interrupted_agent WHERE agent_id = s.id AND resolution = 'pending') AS interrupted FROM agent_session s WHERE id = ?",
                agentId));
        if (!rows.isEmpty() && (rows.getFirst().get("attention_request_kind") != null || rows.getFirst().get("interrupted") != null)) {
            return true;
        }
        return runtime.pending != null && runtime.pending.pendingQuestionCount(agentId) > 0;
    }

    /**
     * {@code WaitPolicy::BackgroundJobReminder}: any wait that already wakes
     * the agent (a ready-to-send entry, hooks, script or PR monitors, event
     * subscriptions, outgoing watches) or parks it on the user (an attention
     * request, pending questions, an interrupted turn). Its own busy worker is
     * still ending the turn, so busy does not count.
     */
    boolean waitingForBackgroundJobReminder(String agentId) {
        if (runtime.queue.hasReadyToSend(agentId)) {
            return true;
        }
        if (runtime.subscriptions != null && !runtime.subscriptions.waitEntries(agentId).isEmpty()) {
            return true;
        }
        if ((runtime.hooks != null && runtime.hooks.hasActive(agentId))
                || (runtime.scriptMonitors != null && runtime.scriptMonitors.hasActive(agentId))
                || !waitingForParent(agentId).isEmpty()) {
            return true;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT attention_request_kind, " + "(SELECT 1 FROM interrupted_agent WHERE agent_id = s.id AND resolution = 'pending') AS interrupted, " + "(SELECT 1 FROM pr_monitor WHERE agent_id = s.id AND state = 'active' LIMIT 1) AS pr FROM agent_session s WHERE id = ?",
                agentId));
        if (!rows.isEmpty()
                && (rows.getFirst().get("attention_request_kind") != null || rows.getFirst().get("interrupted") != null || rows.getFirst().get("pr") != null)) {
            return true;
        }
        return runtime.pending != null && runtime.pending.pendingQuestionCount(agentId) > 0;
    }

    /**
     * {@code WaitPolicy::PrMonitorTakeover}: any wait other than PR monitors (a
     * queued message, event subscriptions, hooks, script monitors, outgoing
     * watches, an attention request, an interrupted turn, pending questions).
     */
    boolean waitingBesidesPrMonitors(String agentId) {
        if (!agents.queueSnapshot(agentId).isEmpty()) {
            return true;
        }
        if (runtime.subscriptions != null && !runtime.subscriptions.waitEntries(agentId).isEmpty()) {
            return true;
        }
        if ((runtime.hooks != null && runtime.hooks.hasActive(agentId))
                || (runtime.scriptMonitors != null && runtime.scriptMonitors.hasActive(agentId))
                || !waitingForParent(agentId).isEmpty()) {
            return true;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT attention_request_kind, " + "(SELECT 1 FROM interrupted_agent WHERE agent_id = s.id AND resolution = 'pending') AS interrupted FROM agent_session s WHERE id = ?",
                agentId));
        if (!rows.isEmpty() && (rows.getFirst().get("attention_request_kind") != null || rows.getFirst().get("interrupted") != null)) {
            return true;
        }
        return runtime.pending != null && runtime.pending.pendingQuestionCount(agentId) > 0;
    }

    /**
     * {@code waiting_subscription_parent_ids}: the parents of the undelivered
     * watches anchored in {@code workspaceId}.
     */
    List<String> waitingParents(String workspaceId) {
        return watches.stream()
                      .filter(w -> workspaceId.equals(w.parentWorkspaceId) && !w.reportDelivered)
                      .map(w -> w.parentAgentId)
                      .toList();
    }

    boolean isWaiting(String agentId, boolean countBusy) {
        if (countBusy && runtime.isBusy(agentId)) {
            return true;
        }
        if (!agents.queueSnapshot(agentId).isEmpty()) {
            return true;
        }
        if (runtime.subscriptions != null && !runtime.subscriptions.waitEntries(agentId).isEmpty()) {
            return true;
        }
        if (runtime.hooks != null && runtime.hooks.hasActive(agentId)) {
            return true;
        }
        if (runtime.scriptMonitors != null && runtime.scriptMonitors.hasActive(agentId)) {
            return true;
        }
        if (!activePrMonitors(agentId).isEmpty()) {
            return true;
        }
        return !waitingForParent(agentId).isEmpty();
    }

    /** The agent's active PR monitors as {@code waitingOnPrMonitors} rows. */
    List<Map<String, Object>> activePrMonitors(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT monitor_id, repo_owner, repo_name, pr_number, last_snapshot FROM pr_monitor WHERE agent_id = ? AND state = 'active' ORDER BY created_at, monitor_id",
                agentId));
        var out = new ArrayList<Map<String, Object>>();
        for (var r : rows) {
            var e = new LinkedHashMap<String, Object>();
            e.put("monitorId", r.get("monitor_id"));
            e.put("repo", r.get("repo_owner") + "/" + r.get("repo_name"));
            e.put("prNumber", r.get("pr_number"));
            if (r.get("last_snapshot") instanceof String snap && Json.parse(snap) instanceof Map<?, ?> m && m.get("title") instanceof String title) {
                e.put("title", title);
            }
            out.add(e);
        }
        return out;
    }

    // ---- monitoring-idle advisory (intent-hq/intent#4254) ----------------------------------------

    /**
     * (parent, child) → the PR and subscription keys advised in the current
     * wait. In memory only.
     */
    private final Map<List<String>, Set<String>> advised = new ConcurrentHashMap<>();

    private void clearAdvised(String child) {
        advised.keySet().removeIf(k -> k.get(1).equals(child));
        // clear_advisory_wake_deliveries_for_child: the persisted period marker ends too.
        try {
            store.tx(db -> store.exec(db, "DELETE FROM advisory_wake_delivery WHERE child_agent_id = ?", child));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "clearing the advisory-wake marker failed: " + e.getMessage());
        }
    }

    /**
     * The keys a pair's current period already advised: the process-local map,
     * else intentd's persisted {@code advisory_wake_delivery} marker (a row
     * without {@code advised_prs} counts as an empty period).
     */
    private Set<String> advisedFor(List<String> pair) {
        var seen = advised.get(pair);
        if (seen != null) {
            return seen;
        }
        try {
            var rows = store.tx(db -> store.rows(db, "SELECT advised_prs FROM advisory_wake_delivery WHERE parent_agent_id = ? AND child_agent_id = ?",
                    pair.get(0), pair.get(1)));
            if (rows.isEmpty()) {
                return null;
            }
            var out = new TreeSet<String>();
            if (rows.getFirst().get("advised_prs") instanceof String raw && Json.parse(raw) instanceof List<?> l) {
                for (Object o : l) {
                    out.add(String.valueOf(o));
                }
            }
            return out;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code record_advised_prs}: the process-local map first, then the
     * persisted marker.
     */
    private void recordAdvised(List<String> pair, Set<String> covered) {
        advised.put(pair, covered);
        try {
            store.tx(
                    db -> store.exec(db, "INSERT INTO advisory_wake_delivery (parent_agent_id, child_agent_id, delivered_at, advised_prs) VALUES (?, ?, ?, ?) " + "ON CONFLICT(parent_agent_id, child_agent_id) DO UPDATE SET delivered_at = excluded.delivered_at, advised_prs = excluded.advised_prs",
                            pair.get(0), pair.get(1), Ids.now(), Json.write(new ArrayList<>(covered))));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "recording the advisory-wake marker failed: " + e.getMessage());
        }
    }

    private static String prKey(Map<?, ?> m) {
        if (!(m.get("repo") instanceof String repo) || !repo.contains("/") || !(m.get("prNumber") instanceof Number n)) {
            return null;
        }
        return repo.toLowerCase(Locale.ROOT) + "#" + n.longValue();
    }

    private static String subKey(Map<?, ?> m) {
        return m.get("subscriptionId") instanceof String id ? "event-subscription:" + id : null;
    }

    /**
     * {@code deliver_monitoring_idle_advisory}: a live idle deferred only
     * for PR monitors or event subscriptions (unbounded waits) tells each
     * watcher once per wait, and again per PR or subscription added within
     * it, that the agent is idle but not done; the watch stays armed.
     */
    private void advise(String child, Map<String, Object> event,
                        Map<?, ?> data, String genuineParent) {
        var prs = activePrMonitors(child);
        var subs = runtime.subscriptions == null ? List.<Map<String, Object>>of() : runtime.subscriptions.waitEntries(child);
        if (prs.isEmpty() && subs.isEmpty()) {
            // Hook- and script-monitor-only waits are bounded and wake the agent themselves: no advisory,
            // and the PR wait (if any) is over.
            clearAdvised(child);
            return;
        }
        boolean live = !"queue_retraction".equals(data.get("reason"));
        if (!live || !agents.queueSnapshot(child).isEmpty() || !waitingForParent(child).isEmpty()) {
            return;
        }
        var keys = new TreeSet<String>();
        prs.forEach(m -> {
            String k = prKey(m);
            if (k != null) {
                keys.add(k);
            }
        });
        subs.forEach(m -> {
            String k = subKey(m);
            if (k != null) {
                keys.add(k);
            }
        });
        @SuppressWarnings("unchecked")
        List<Object> hooks = data.get("waitingOnHooks") instanceof List<?> h ? (List<Object>) h : List.of();
        @SuppressWarnings("unchecked")
        List<Object> scripts = data.get("waitingOnScriptMonitors") instanceof List<?> sm ? (List<Object>) sm : List.of();
        for (Watch w : forChild(child)) {
            if (w.completionOnly()) {
                continue;
            }
            var pair = List.of(w.parentAgentId(), child);
            var seen = advisedFor(pair);
            var fresh = new TreeSet<String>(keys);
            if (seen != null) {
                fresh.removeAll(seen);
                if (fresh.isEmpty()) {
                    continue;
                }
            } else {
                fresh.clear();
            }
            String text = advisoryText(
                    child,
                    data,
                    hooks,
                    prs,
                    subs,
                    fresh,
                    w.groupId() != null,
                    w.parentAgentId().equals(genuineParent));
            if (!scripts.isEmpty()) {
                var sb = new StringBuilder(text).append("\nActive script monitors:");
                for (Object o : scripts) {
                    if (o instanceof Map<?, ?> r) {
                        sb.append("\n- ")
                          .append(r.get("scriptName"))
                          .append(" (run ")
                          .append(r.get("runId"))
                          .append(", expires ")
                          .append(r.get("expiresAt"))
                          .append(")");
                    }
                }
                text = sb.toString();
            }
            var metadata = EventSubscriptions.notificationMetadata(List.of(event));
            metadata.put("watchStillArmed", true);
            metadata.put("childExternallyWaiting", true);
            if (!scripts.isEmpty()) {
                metadata.put("waitingOnScriptMonitors", scripts);
            }
            if (!hooks.isEmpty()) {
                metadata.put("waitingOnHooks", hooks);
            }
            if (!prs.isEmpty()) {
                metadata.put("waitingOnPrMonitors", prs);
            }
            if (!subs.isEmpty()) {
                metadata.put("waitingOnEventSubscriptions", subs);
            }
            try {
                agents.deliverWake(w.parentWorkspaceId(), w.parentAgentId(), text, metadata,
                        "advisory-wake:" + w.id() + ":" + event.get("id"));
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "monitoring-idle advisory to " + w.parentAgentId() + " failed: " + e.getMessage());
                continue;
            }
            var covered = new TreeSet<String>(seen == null ? Set.of() : seen);
            covered.addAll(keys);
            recordAdvised(pair, covered);
        }
    }

    /** {@code format_monitoring_idle_advisory_wake}. */
    static String advisoryText(
            String child,
            Map<?, ?> data,
            List<Object> hooks,
            List<Map<String, Object>> prs,
            List<Map<String, Object>> subs,
            Set<String> fresh,
            boolean grouped,
            boolean childOfRecipient) {
        String label = data.get("agentName") instanceof String n && !n.isEmpty()
                ? n + " (" + child + ")"
                : child;
        var msg = new StringBuilder("[WORKSPACE EVENTS] ")
                .append(childOfRecipient ? "Child agent" : "Watched agent")
                .append(' ')
                .append(label)
                .append(" is idle but still waiting on external monitoring — this is NOT its completion.");
        if (!hooks.isEmpty()) {
            msg.append("\nActive background hooks:");
            for (Object o : hooks) {
                var h = o instanceof Map<?, ?> m ? m : Map.of();
                msg.append("\n- ").append(h.get("name") instanceof String nm ? nm : "(unnamed)");
                if (h.get("expiresAt") instanceof String exp) {
                    msg.append(" (expires ")
                       .append(exp)
                       .append(")");
                }
            }
        }
        if (!prs.isEmpty()) {
            msg.append("\nActive PR monitors:");
            for (var m : prs) {
                String repo = m.get("repo") instanceof String r ? r : "?";
                msg.append("\n- ").append(repo);
                if (m.get("prNumber") instanceof Number n) {
                    msg.append('#').append(n.longValue());
                }
                String k = prKey(m);
                if (k != null && fresh.contains(k)) {
                    msg.append(" (new)");
                }
                if (m.get("title") instanceof String t) {
                    msg.append(" — ").append(t);
                }
            }
        }
        if (!subs.isEmpty()) {
            msg.append("\nLive event subscriptions:");
            for (var sub : subs) {
                String types = sub.get("eventTypes") instanceof List<?> l ? String.join(", ",
                        l.stream()
                         .filter(String.class::isInstance)
                         .map(String.class::cast)
                         .toList())
                        : "";
                msg.append("\n- ")
                   .append(types)
                   .append(" (id ")
                   .append(sub.get("subscriptionId") instanceof String id ? id : "?")
                   .append(")");
                String k = subKey(sub);
                if (k != null && fresh.contains(k)) {
                    msg.append(" (new)");
                }
            }
            msg.append("\nEvent subscriptions never expire: the child settles when it reports with ws.agent.reportToParent or removes its last subscription.");
        }
        if (grouped) {
            msg.append("\nYour grouped watch on it stays armed — its delegation group still waits for its genuine settlement; no re-arm needed.");
        } else {
            msg.append("\nYour watch on it stays armed and fires at its genuine settlement — no re-arm needed. If you no longer want that wake, cancel with ws.agent.unwatch(\"")
               .append(child)
               .append("\").");
        }
        return msg.toString();
    }

    // ---- settlement delivery ------------------------------------------------------------------

    /** {@code interim_skipped_idles}: child → the skipped idle's turn fields. */
    private final Map<String, Map<String, Object>> skippedIdles = new ConcurrentHashMap<>();

    /**
     * Events after which a skipped idle may be redelivered: a queue change or
     * the end of a wait.
     */
    private static final Set<String> REDELIVERY_TRIGGERS = Set.of(
            "agent:queue:updated",
            "hook:cancelled",
            "hook:expired",
            "hook:evicted",
            "prMonitor:cancelled",
            "prMonitor:completed",
            "agent:subscriptions-changed");

    /**
     * {@code redeliver_completion_after_queue_mutation} (monorepo#1280,
     * #1281): when an interim-skipped idle is recorded and the agent is no
     * longer busy or waiting (no ready-to-send queue entry, hook, monitor,
     * event subscription or outgoing watch), synthesize the real completion:
     * an {@code agent:idle} with {@code reason: "queue_retraction"}, whose
     * delivery also seals the agent's open after_all group. A retired agent's
     * marker is dropped (its own retired event settles the watches).
     */
    void redeliverAfterQueueMutation(String child) {
        if (!skippedIdles.containsKey(child)) {
            return;
        }
        if (runtime.isBusy(child) || runtime.queue.hasReadyToSend(child)) {
            return;
        }
        if (runtime.subscriptions != null && !runtime.subscriptions.waitEntries(child).isEmpty()) {
            return;
        }
        if ((runtime.hooks != null && runtime.hooks.hasActive(child))
                || (runtime.scriptMonitors != null && runtime.scriptMonitors.hasActive(child))
                || !waitingForParent(child).isEmpty()) {
            return;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT workspace_id, retired_at FROM agent_session WHERE id = ?", child));
        if (rows.isEmpty() || rows.getFirst().get("retired_at") != null) {
            skippedIdles.remove(child);
            return;
        }
        var turn = skippedIdles.remove(child);
        if (turn == null) {
            return;
        }
        String ws = (String) rows.getFirst().get("workspace_id");
        events.publishAgent("agent:idle", ws, child, runtime.rebuiltIdle(child, ws, turn));
    }

    private void onEvent(Map<String, Object> event) {
        String type = (String) event.get("type");
        if (REDELIVERY_TRIGGERS.contains(type)) {
            if (event.get("data") instanceof Map<?, ?> d && d.get("agentId") instanceof String owner && skippedIdles.containsKey(owner)) {
                Thread.ofVirtual().start(() -> {
                    try {
                        redeliverAfterQueueMutation(owner);
                    } catch (RuntimeException e) {
                        LOG.log(Level.WARNING, "queue-retraction redelivery for " + owner + " failed: " + e.getMessage());
                    }
                });
            }
            return;
        }
        if (!(type.equals("agent:idle")
                || type.equals("agent:failed")
                || type.equals("agent:deleted")
                || type.equals("agent:retired"))) {
            return;
        }
        if (!(event.get("data") instanceof Map<?, ?> data) || !(data.get("agentId") instanceof String child)) {
            return;
        }
        boolean sealable = type.equals("agent:idle") && openGroupFor(child) != null;
        if (forChild(child).isEmpty() && !sealable) {
            if (type.equals("agent:deleted") || type.equals("agent:retired")) {
                removeAllForParent(child);
            }
            return;
        }
        Thread.ofVirtual().start(() -> {
            try {
                deliver(child, event);
                if (type.equals("agent:idle") && agents.queueSnapshot(child).isEmpty()) {
                    String gid = sealGroupFor(child);
                    if (gid != null) {
                        tryFireGroup(gid);
                    }
                }
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "completion delivery for " + child + " failed: " + e.getMessage());
            }
            if (type.equals("agent:deleted") || type.equals("agent:retired")) {
                removeAllForParent(child);
            }
        });
    }

    /** {@code deliver_completion_to_watches} for ungrouped watches. */
    void deliver(String child, Map<String, Object> event) {
        String type = (String) event.get("type");
        var data = (Map<?, ?>) event.get("data");
        if (type.equals("agent:idle") && isWaiting(child, false)) {
            // monorepo#1280: an interim-skipped idle. A later queue mutation or the end of the last
            // wait synthesizes the real completion (redeliverAfterQueueMutation); the marker keeps this
            // idle's turn fields (intentd bb43d11ce). An idle without a reason knows no turn: a stored
            // copy survives it.
            var turn = new LinkedHashMap<String, Object>();
            for (String k : AgentRuntime.IDLE_TURN_FIELDS) {
                if (data.get(k) != null) {
                    turn.put(k, data.get(k));
                }
            }
            if (data.get("reason") instanceof String) {
                skippedIdles.put(child, turn);
            } else {
                skippedIdles.putIfAbsent(child, turn);
            }
            var parentRow = store.tx(db -> store.rows(db, "SELECT parent_agent_id FROM agent_session WHERE id = ?", child));
            advise(child, event, data,
                    parentRow.isEmpty() ? null : (String) parentRow.getFirst().get("parent_agent_id"));
            return;
        }
        skippedIdles.remove(child);
        // A genuine settlement ends the wait: the next one may advise again.
        clearAdvised(child);
        var session = store.tx(db -> store.rows(db, "SELECT parent_agent_id, name, completion_report, completion_report_timestamp, stop_reason_timestamp FROM agent_session WHERE id = ?", child));
        String sessionReport = session.isEmpty() ? null : (String) session.getFirst().get("completion_report");
        String sessionReportTs = session.isEmpty() ? null : (String) session.getFirst().get("completion_report_timestamp");
        // The completion's identity (intentd's completion_wake_delivery): the report timestamp of a completion,
        // the stop reason timestamp of a failure.
        String identity = type.equals("agent:failed")
                ? (session.isEmpty() ? null : (String) session.getFirst().get("stop_reason_timestamp"))
                : type.equals("agent:idle") ? sessionReportTs : null;
        String genuineParent = data.get("parentAgentId") instanceof String p && !p.isEmpty()
                ? p
                : session.isEmpty() ? null : (String) session.getFirst().get("parent_agent_id");
        String name = data.get("agentName") instanceof String n
                ? n
                : event.get("actor") instanceof Map<?, ?> actor && actor.get("name") instanceof String an
                        ? an
                        : null;
        String report = data.get("completionReport") instanceof String r
                ? r
                : data.get("report") instanceof String r2 ? r2 : null;
        String summary = data.get("lastResponseSummary") instanceof String s ? s : null;
        String error = data.get("error") instanceof String e ? e : null;
        // Background jobs the child left running with nothing set to wake it, even after a reminder.
        var unwatched = new ArrayList<RunningWorker>();
        if (data.get("unwatchedBackgroundJobs") instanceof List<?> jobs) {
            for (Object j : jobs) {
                if (j instanceof Map<?, ?> jm && jm.get("asyncTaskId") instanceof String id) {
                    unwatched.add(new RunningWorker(id, jm.get("name") instanceof String n ? n : null));
                }
            }
        }
        String stallNote = Harness.unwatchedJobsNote(unwatched);
        for (Watch w : forChild(child)) {
            if (w.groupId != null) {
                if (!remove(w.id)) {
                    continue;
                }
                String line = groupChildLine(child, name, type, report, summary, error) + stallNote;
                if (recordGroupChildCompletion(w.groupId, child, type.equals("agent:deleted"), line, event)) {
                    tryFireGroup(w.groupId);
                }
                continue;
            }
            if (w.reportDelivered && type.equals("agent:idle")) {
                remove(w.id);
                publishSubscriptionsChanged(w.parentWorkspaceId, w.parentAgentId);
                continue;
            }
            if (identity != null && identity.equals(deliveredIdentity(w.parentAgentId, child))) {
                // A replay of the completion the parent already heard (restart recovery, a re-armed watch):
                // skipped; the watch stays armed for the next one.
                continue;
            }
            if (!remove(w.id)) {
                continue;
            }
            if (identity != null) {
                recordDelivered(w.parentAgentId, child, identity);
            }
            var metadata = EventSubscriptions.notificationMetadata(List.of(event));
            var retracted = agents.retractReportWakes(w.parentAgentId, w.parentWorkspaceId, child);
            for (int i = retracted.size() - 1; i >= 0; i--) {
                mergeHeldReportMetadata(metadata, retracted.get(i).messageMetadata);
            }
            String reportIdentity = report != null
                    ? (report.equals(sessionReport) ? sessionReportTs : null)
                    : sessionReportTs;
            String delivered = deliveredReportTs.remove(w.parentAgentId + "|" + child);
            boolean alreadyDelivered = retracted.isEmpty() && reportIdentity != null && reportIdentity.equals(delivered);
            String text = completionWake(child, w.parentAgentId.equals(genuineParent), name, type, report,
                    summary, error, true, alreadyDelivered)
                    + stallNote;
            publishSubscriptionsChanged(w.parentWorkspaceId, w.parentAgentId);
            try {
                agents.deliverWake(w.parentWorkspaceId, w.parentAgentId, text, metadata, null);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "completion wake to " + w.parentAgentId + " failed: " + e.getMessage());
            }
        }
    }

    private String deliveredIdentity(String parent, String child) {
        try {
            var rows = store.tx(db -> store.rows(db, "SELECT completion_identity FROM completion_wake_delivery WHERE parent_agent_id = ? AND child_agent_id = ?",
                    parent, child));
            return rows.isEmpty() ? null : (String) rows.getFirst().get("completion_identity");
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code retire_completion_watch_after_delivery}'s marker. */
    private void recordDelivered(String parent, String child, String identity) {
        try {
            store.tx(db -> store.exec(db, "INSERT INTO completion_wake_delivery (parent_agent_id, child_agent_id, completion_identity, delivered_at) VALUES (?, ?, ?, ?) " + "ON CONFLICT(parent_agent_id, child_agent_id) DO UPDATE SET completion_identity = excluded.completion_identity, delivered_at = excluded.delivered_at",
                    parent, child, identity, Ids.now()));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "recording the completion delivery failed: " + e.getMessage());
        }
    }

    /** Harness v1 {@code completion_wake} (unchanged through 3.17). */
    static String completionWake(
            String childId,
            boolean childOfRecipient,
            String agentName,
            String eventType,
            String report,
            String summary,
            String error,
            boolean watchRetired,
            boolean reportAlreadyDelivered) {
        String kind = switch (eventType) {
            case "agent:idle" -> "completed";
            case "agent:failed" -> "failed";
            case "agent:deleted" -> "was deleted";
            case "agent:retired" -> "retired";
            default -> eventType;
        };
        String label = agentName == null ? childId : agentName + " (" + childId + ")";
        var msg = new StringBuilder("[WORKSPACE EVENTS] ")
                .append(childOfRecipient ? "Child agent" : "Watched agent")
                .append(' ')
                .append(label)
                .append(' ')
                .append(kind)
                .append('.');
        if (report != null) {
            if (reportAlreadyDelivered) {
                msg.append(" Its completion report was already delivered in a previous message (unchanged since).");
            } else {
                msg.append(" Report: ").append(report);
            }
        } else if (summary != null) {
            msg.append(" Summary: ").append(summary);
        }
        if (error != null) {
            msg.append(" Error: ").append(error);
        }
        if (watchRetired) {
            if (eventType.equals("agent:deleted")) {
                msg.append(" NOTE: this wake consumed your one-shot watch on this agent — the watch is now retired. " + "The agent was deleted, so it cannot be re-watched.");
            } else if (eventType.equals("agent:retired")) {
                msg.append(" NOTE: this wake consumed your one-shot watch on this agent — the watch is now retired. " + "The agent retired and cannot be re-watched or woken again.");
            } else {
                msg.append(" NOTE: this wake consumed your one-shot watch on this agent — the watch is now retired. " + "Call ws.agent.watch(\"")
                   .append(childId)
                   .append("\") again to be woken at its next completion.");
            }
        }
        return msg.toString();
    }
}
