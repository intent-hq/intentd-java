package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CompletionWatches.Group;
import dev.intentapp.intentd.service.CompletionWatches.Watch;
import dev.intentapp.intentd.store.Store;

/**
 * {@code agent_diagnostics_op}: one workspace's agents, completion watches,
 * event subscriptions, queues and delegation groups, with the stuck-risk
 * signals derived from them, bounded to a byte budget.
 */
final class AgentDiagnostics {
    static final long DEFAULT_STALE_RESPONDING_AFTER_MS = 10 * 60 * 1000L;
    static final long STALE_QUEUE_ENTRY_AFTER_MS = 5 * 60 * 1000L;
    static final long LARGE_CONVERSATION_WARN_BYTES = 4L * 1024 * 1024;
    static final int QUEUE_PREVIEW_MAX_CHARS = 200;
    static final int DEFAULT_ROW_LIMIT = 100;
    static final int MAX_ROW_LIMIT = 200;
    static final int BUDGET_BYTES = 480_000;
    private static final List<String> EVENT_TYPES = List.of("agent:idle", "agent:failed", "agent:deleted");

    private final Store store;
    private final AgentService agents;
    private final AgentRuntime runtime;

    AgentDiagnostics(Store store, AgentService agents, AgentRuntime runtime) {
        this.store = store;
        this.agents = agents;
        this.runtime = runtime;
    }

    /** {@code clamp_diagnostics_row_limit}. */
    static int clampRowLimit(Long limit) {
        if (limit == null) {
            return DEFAULT_ROW_LIMIT;
        }
        return (int) Math.min(Math.max(limit, 1), MAX_ROW_LIMIT);
    }

    static long isoMs(String t) {
        try {
            return OffsetDateTime.parse(t)
                    .toInstant()
                    .toEpochMilli();
        } catch (DateTimeParseException | NullPointerException e) {
            return 0;
        }
    }

    static long ageMs(long nowMs, String t) {
        return Math.max(0, nowMs - isoMs(t));
    }

    private static boolean caseInsensitiveIdle(String status) {
        return status.equalsIgnoreCase("idle");
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> run(String workspaceId, String agentFilter, String taskFilter,
                            Long staleAfterParam, Long rowLimit) {
        long staleAfter = staleAfterParam != null ? staleAfterParam : DEFAULT_STALE_RESPONDING_AFTER_MS;
        String now = Ids.now();
        long nowMs = Instant.now().toEpochMilli();
        var sessions = store.tx(db -> store.rows(db, "SELECT id, name, status, created_at, updated_at, task_note_id, " + "message_count, assistant_message_count, conversation_bytes FROM agent_session WHERE workspace_id = ?",
                workspaceId));
        var byId = new LinkedHashMap<String, Map<String, Object>>();
        for (var s : sessions) {
            byId.put((String) s.get("id"), s);
        }
        var watches = runtime.watches == null ? List.<Watch>of() : runtime.watches.all(workspaceId);
        var groups = runtime.watches == null ? List.<Group>of() : runtime.watches.allGroups(workspaceId);
        boolean hasFilter = agentFilter != null || taskFilter != null;
        var taskAgents = new HashSet<String>();
        if (taskFilter != null) {
            for (var s : sessions) {
                if (taskFilter.equals(s.get("task_note_id"))) {
                    taskAgents.add((String) s.get("id"));
                }
            }
            try {
                var p = new LinkedHashMap<String, Object>();
                p.put("workspaceId", workspaceId);
                p.put("taskNoteId", taskFilter);
                var task = (Map<String, Object>) runtime.router.call("task.getMyTask", p, null);
                if (task.get("assignedAgents") instanceof List<?> l) {
                    for (Object a : l) {
                        if (a instanceof String id) {
                            taskAgents.add(id);
                        }
                    }
                }
            } catch (RpcException e) {
                // not found / not a task: session-side matches only
            }
        }
        var matching = new HashSet<String>();
        for (var s : sessions) {
            String id = (String) s.get("id");
            if (agentFilter != null && !id.equals(agentFilter)) {
                continue;
            }
            if (taskFilter != null && !taskAgents.contains(id)) {
                continue;
            }
            matching.add(id);
        }
        if (agentFilter == null) {
            matching.addAll(taskAgents);
        } else {
            matching.add(agentFilter);
        }
        Predicate<String> inScope = id -> !hasFilter || matching.contains(id);

        var ids = new LinkedHashSet<String>();
        sessions.forEach(s -> ids.add((String) s.get("id")));
        for (var w : watches) {
            ids.add(w.parentAgentId());
            ids.add(w.childAgentId());
        }
        for (var g : groups) {
            ids.add(g.parentAgentId);
            ids.addAll(g.expected);
            ids.addAll(g.completed);
            ids.addAll(g.deleted);
        }

        var subscriptions = new ArrayList<Map<String, Object>>();
        for (var w : watches) {
            if (!inScope.test(w.parentAgentId()) && !inScope.test(w.childAgentId())) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("id", w.id());
            m.put("agentId", w.parentAgentId());
            m.put("agentName", w.parentAgentName());
            m.put("createdAt", w.createdAt());
            m.put("eventTypes", EVENT_TYPES);
            m.put("actorIds", List.of(w.childAgentId()));
            m.put("priority", "normal");
            m.put("delegationGroupId", w.groupId());
            m.put("orphaned", !byId.containsKey(w.parentAgentId()));
            subscriptions.add(m);
        }

        var eventSubscriptions = new ArrayList<Map<String, Object>>();
        if (runtime.subscriptions != null) {
            for (var r : runtime.subscriptions.wireForWorkspace(workspaceId)) {
                String sub = (String) r.get("subscriberAgentId");
                if (sub != null ? !inScope.test(sub) : hasFilter) {
                    continue;
                }
                boolean orphaned = sub != null
                        && !byId.containsKey(sub)
                        && runtime.liveTurn(sub) == null
                        && !runtime.isBusy(sub);
                r.put("orphaned", orphaned);
                eventSubscriptions.add(r);
            }
        }

        var groupWatches = new HashMap<String, List<String[]>>();
        for (var w : watches) {
            if (w.groupId() != null) {
                groupWatches.computeIfAbsent(w.groupId(), k -> new ArrayList<>()).add(new String[] {w.childAgentId(), w.id()});
            }
        }
        var delegationGroups = new ArrayList<Map<String, Object>>();
        for (var g : groups) {
            var all = new ArrayList<String>();
            all.add(g.parentAgentId);
            all.addAll(g.expected);
            all.addAll(g.completed);
            all.addAll(g.deleted);
            if (hasFilter && all.stream().noneMatch(matching::contains)) {
                continue;
            }
            var done = new HashSet<String>();
            for (String id : g.completed) {
                if (g.expected.contains(id)) {
                    done.add(id);
                }
            }
            for (String id : g.deleted) {
                if (g.expected.contains(id)) {
                    done.add(id);
                }
            }
            var pending = g.expected.stream()
                           .filter(id -> !done.contains(id))
                           .toList();
            var gw = groupWatches.getOrDefault(g.groupId, List.of());
            boolean missing = pending.stream().anyMatch(id -> gw.stream().noneMatch(x -> x[0].equals(id)));
            var m = new LinkedHashMap<String, Object>();
            m.put("groupId", g.groupId);
            m.put("parentAgentId", g.parentAgentId);
            m.put("awaitMode", "after_all");
            m.put("expectedAgentIds", new ArrayList<>(g.expected));
            m.put("completedAgentIds", new ArrayList<>(g.completed));
            m.put("deletedAgentIds", new ArrayList<>(g.deleted));
            m.put("pendingAgentIds", pending);
            m.put("subscriptionIds",
                    gw.stream()
                      .map(x -> x[1])
                      .toList());
            m.put("subscriptionMissing", missing);
            m.put("delivered", g.delivered);
            m.put("complete", g.complete());
            m.put("eventCount", (long) g.summaries.size());
            delegationGroups.add(m);
        }

        var sorted = new ArrayList<>(ids);
        Collections.sort(sorted);
        var scriptWaits = new HashMap<String, List<Object>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id, json_object('monitorId',id,'scriptId',script_id," + "'runId',run_id,'scriptName',json_extract(row_json,'$.scriptName'),'expiresAt'," + "json_extract(row_json,'$.expiresAt')) AS row FROM script_monitor WHERE state='active' " + "AND workspace_id=? ORDER BY created_at,id",
                workspaceId))) {
            scriptWaits.computeIfAbsent((String) r.get("agent_id"), k -> new ArrayList<>()).add(Json.parse((String) r.get("row")));
        }

        var agentRows = new ArrayList<Map<String, Object>>();
        for (String id : sorted) {
            if (!inScope.test(id)) {
                continue;
            }
            var s = byId.get(id);
            String status = s == null ? null : CompletionWatches.statusWire(s.get("status"));
            if (status == null) {
                status = "unknown";
            }
            long count = s == null ? 0 : (Long) s.get("message_count");
            boolean hasAssistant = s != null && (Long) s.get("assistant_message_count") > 0;
            long bytes = s == null ? 0 : (Long) s.get("conversation_bytes");
            var live = runtime.isBusy(id) ? runtime.liveTurn(id) : null;
            String liveAt = live == null ? null : live.lastActivityAt;
            String persisted = s == null ? null : (String) s.get("updated_at");
            String lastActivity = persisted != null && liveAt != null
                    ? (isoMs(liveAt) >= isoMs(persisted) ? liveAt : persisted)
                    : persisted != null ? persisted : liveAt;
            boolean staleResponding = status.equals("responding") && (lastActivity == null || ageMs(nowMs, lastActivity) > staleAfter);
            boolean pendingInitial = s != null
                    && caseInsensitiveIdle(status)
                    && count == 1
                    && !hasAssistant;
            long subscriptionCount = watches.stream()
                    .filter(w -> w.parentAgentId().equals(id))
                    .count();
            long eventSubscriptionCount = eventSubscriptions.stream()
                    .filter(e -> id.equals(e.get("subscriberAgentId")))
                    .count();
            var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            if (s != null) {
                row.put("name", s.get("name"));
                row.put("sessionStatus", s.get("status"));
                row.put("createdAt", s.get("created_at"));
            }
            row.put("status", status);
            if (count > 0) {
                row.put("messageCount", count);
            }
            if (bytes > 0) {
                row.put("conversationBytes", bytes);
            }
            row.put("subscriptionCount", subscriptionCount);
            row.put("eventSubscriptionCount", eventSubscriptionCount);
            row.put("queuedEventCount", 0L);
            row.put("staleResponding", staleResponding);
            row.put("deleted", false);
            row.put("presentInBackend", s != null);
            row.put("pendingInitialResponse", pendingInitial);
            if (lastActivity != null) {
                row.put("lastActivity", lastActivity);
            }
            if (liveAt != null) {
                row.put("lastStreamActivityAt", liveAt);
            }
            if (runtime.hooks != null) {
                var hooks = runtime.hooks.waitingOnHooks(id);
                if (!hooks.isEmpty()) {
                    row.put("waitingOnHooks", hooks);
                }
            }
            var monitors = scriptWaits.remove(id);
            if (monitors != null) {
                row.put("waitingOnScriptMonitors", monitors);
            }
            agentRows.add(row);
        }

        String caller = CallerAgent.id();
        var queues = new ArrayList<Map<String, Object>>();
        for (String id : sorted) {
            if (!inScope.test(id)) {
                continue;
            }
            var entries = agents.queueSnapshot(id);
            if (entries.isEmpty()) {
                continue;
            }
            for (var e : entries) {
                if (e.get("content") instanceof String c && c.codePointCount(0, c.length()) > QUEUE_PREVIEW_MAX_CHARS) {
                    e.put("content", c.substring(0, c.offsetByCodePoints(0, QUEUE_PREVIEW_MAX_CHARS)) + "…");
                }
                e.remove("imageBlocks");
                e.remove("fileBlocks");
            }
            var q = new LinkedHashMap<String, Object>();
            q.put("agentId", id);
            if (byId.containsKey(id)) {
                q.put("agentName", byId.get(id).get("name"));
            }
            q.put("queueLength", (long) entries.size());
            q.put("entries", new ArrayList<Object>(entries));
            queues.add(q);
        }

        var risks = new ArrayList<Map<String, Object>>();
        for (var row : agentRows) {
            String aid = (String) row.get("id");
            if (Boolean.TRUE.equals(row.get("staleResponding"))) {
                risks.add(risk("stale-responding-status", "warning", "Agent " + aid + " is marked responding without recent activity", aid));
            }
            if (Boolean.TRUE.equals(row.get("pendingInitialResponse"))) {
                boolean present = Boolean.TRUE.equals(row.get("presentInBackend"));
                Long age = row.get("lastActivity") instanceof String t ? ageMs(nowMs, t) : null;
                String severity = age != null && age <= staleAfter
                        ? "info"
                        : "warning";
                String message = present ? "Agent " + aid + " has an initial user message but no assistant response" : "Agent " + aid + " has an initial user message but no active backend session or assistant response";
                var r = risk("initial-prompt-not-running", severity, message, aid);
                if (age != null) {
                    r.put("ageMs", age);
                }
                risks.add(r);
            }
            if (row.get("conversationBytes") instanceof Long b && b > LARGE_CONVERSATION_WARN_BYTES) {
                var r = risk("large-conversation", "warning", "Agent "
                        + aid
                        + " has a large persisted conversation ("
                        + b
                        + " bytes > "
                        + LARGE_CONVERSATION_WARN_BYTES
                        + "); turns may start silently truncating under session bloat — consider rotating to a fresh agent",
                        aid);
                r.put("conversationBytes", b);
                r.put("thresholdBytes", LARGE_CONVERSATION_WARN_BYTES);
                risks.add(r);
            }
        }
        Boolean archived = null;
        for (var q : queues) {
            String aid = (String) q.get("agentId");
            if (activelyResponding(byId.get(aid), aid, nowMs, staleAfter)) {
                continue;
            }
            var stale = new ArrayList<Object[]>();
            for (Object o : (List<Object>) q.get("entries")) {
                var e = (Map<String, Object>) o;
                if (Boolean.TRUE.equals(e.get("editing")) || !(e.get("queuedAt") instanceof String at)) {
                    continue;
                }
                long age = Math.max(0, nowMs - isoMs(at));
                if (age > STALE_QUEUE_ENTRY_AFTER_MS) {
                    stale.add(new Object[] {e.get("id") instanceof String sid ? sid : "", age});
                }
            }
            if (stale.isEmpty()) {
                continue;
            }
            if (archived == null) {
                archived = !workspaceId.equals("__chief__") && store.tx(db -> store.findWorkspace(db, workspaceId))
                        .map(w -> w.flag("archived"))
                        .orElse(false);
            }
            if (archived) {
                break;
            }
            Object[] oldest = stale.stream()
                                   .max(Comparator.comparingLong(x -> (Long) x[1]))
                                   .orElseThrow();
            var s = byId.get(aid);
            String status = s == null ? null : CompletionWatches.statusWire(s.get("status"));
            var r = risk("stale-queue-entry", "warning", "Agent "
                    + aid
                    + " ("
                    + (status == null ? "unknown" : status)
                    + ") has "
                    + stale.size()
                    + " undelivered queued message(s); oldest entry "
                    + oldest[0]
                    + " queued "
                    + oldest[1]
                    + "ms ago",
                    aid);
            r.put("entryId", oldest[0]);
            r.put("ageMs", oldest[1]);
            r.put("count", (long) stale.size());
            risks.add(r);
        }
        for (var q : queues) {
            if (caller != null && caller.equals(q.get("agentId"))) {
                q.put("entries", new ArrayList<>());
            }
        }
        for (var sub : subscriptions) {
            if (Boolean.TRUE.equals(sub.get("orphaned"))) {
                var r = risk("orphaned-subscription", "warning", "Subscription " + sub.get("id") + " targets missing or deleted owner " + sub.get("agentId"),
                        (String) sub.get("agentId"));
                r.put("subscriptionId", sub.get("id"));
                risks.add(r);
            }
        }
        for (var sub : eventSubscriptions) {
            if (Boolean.TRUE.equals(sub.get("orphaned"))) {
                var r = risk("orphaned-event-subscription", "warning", "Event subscription " + sub.get("id") + " targets missing or deleted subscriber " + sub.get("subscriberAgentId"),
                        (String) sub.get("subscriberAgentId"));
                r.put("subscriptionId", sub.get("id"));
                risks.add(r);
            }
        }
        for (var g : delegationGroups) {
            if (Boolean.TRUE.equals(g.get("complete")) || Boolean.TRUE.equals(g.get("delivered"))) {
                continue;
            }
            var pending = (List<String>) g.get("pendingAgentIds");
            boolean allActive = !pending.isEmpty() && pending.stream().allMatch(id -> activelyResponding(byId.get(id), id, nowMs, staleAfter));
            String severity = Boolean.TRUE.equals(g.get("subscriptionMissing")) ? "critical" : allActive ? "info" : "warning";
            var r = new LinkedHashMap<String, Object>();
            r.put("type", "incomplete-delegation-group");
            r.put("severity", severity);
            r.put("message", "Delegation group "
                    + g.get("groupId")
                    + " is waiting for "
                    + pending.size()
                    + " agent(s)");
            r.put("groupId", g.get("groupId"));
            r.put("count", (long) pending.size());
            risks.add(r);
        }

        var filters = new LinkedHashMap<String, Object>();
        if (agentFilter != null) {
            filters.put("agentId", agentFilter);
        }
        if (taskFilter != null) {
            filters.put("taskNoteId", taskFilter);
        }
        var summary = new LinkedHashMap<String, Object>();
        summary.put("agents", (long) agentRows.size());
        summary.put("subscriptions", (long) subscriptions.size());
        summary.put("eventSubscriptions", (long) eventSubscriptions.size());
        summary.put("queuedAgents", (long) queues.size());
        summary.put("queuedEvents", 0L);
        summary.put("delegationGroups", (long) delegationGroups.size());
        summary.put("deletedAgents", 0L);
        summary.put("stuckRisks", (long) risks.size());
        var delivery = new LinkedHashMap<String, Object>();
        delivery.put("totalDeliveries", 0L);
        delivery.put("successfulDeliveries", 0L);
        delivery.put("failedDeliveries", 0L);
        delivery.put("timeoutDeliveries", 0L);
        delivery.put("droppedEvents", 0L);
        delivery.put("lastDeliveryTime", null);
        delivery.put("lastFailureTime", null);
        var header = new LinkedHashMap<String, Object>();
        header.put("workspaceId", workspaceId);
        header.put("generatedAt", now);
        header.put("filters", filters);
        header.put("summary", summary);
        header.put("deliveryStats", delivery);
        header.put("deletedAgentReferences", new ArrayList<>());
        header.put("recentEvents", new ArrayList<>());
        var sections = new LinkedHashMap<String, List<Map<String, Object>>>();
        sections.put("agents", agentRows);
        sections.put("subscriptions", subscriptions);
        sections.put("eventSubscriptions", eventSubscriptions);
        sections.put("queues", queues);
        sections.put("delegationGroups", delegationGroups);
        sections.put("stuckRisks", risks);
        var diagnostics = fit(header, sections, clampRowLimit(rowLimit));

        var lines = new ArrayList<String>();
        var sum = (Map<String, Object>) diagnostics.get("summary");
        lines.add("Agent diagnostics for workspace " + workspaceId);
        lines.add("Agents: " + sum.get("agents"));
        lines.add("Subscriptions: " + sum.get("subscriptions"));
        lines.add("Event subscriptions: " + sum.get("eventSubscriptions"));
        lines.add("Queued agents: " + sum.get("queuedAgents"));
        lines.add("Queued events: " + sum.get("queuedEvents"));
        lines.add("Delegation groups: " + sum.get("delegationGroups"));
        lines.add("Stuck risks: " + sum.get("stuckRisks"));
        var qs = (List<Map<String, Object>>) diagnostics.get("queues");
        if (!qs.isEmpty()) {
            lines.add("");
            lines.add("Pending message queues:");
            for (var q : qs.subList(0, Math.min(10, qs.size()))) {
                String aid = (String) q.get("agentId");
                String name = q.get("agentName") instanceof String n ? n : aid;
                String hidden = caller != null && caller.equals(aid)
                        ? " (contents hidden; messages arrive after the current turn)"
                        : "";
                lines.add("- "
                        + name
                        + " ("
                        + aid
                        + "): "
                        + q.get("queueLength")
                        + " queued message(s)"
                        + hidden);
            }
        }
        var rs = (List<Map<String, Object>>) diagnostics.get("stuckRisks");
        if (!rs.isEmpty()) {
            lines.add("");
            lines.add("Stuck-risk signals:");
            for (var r : rs.subList(0, Math.min(10, rs.size()))) {
                Object target = r.get("agentId") instanceof String a
                        ? a
                        : r.get("groupId") instanceof String g
                                ? g
                                : r.get("subscriptionId") instanceof String sid ? sid : "workspace";
                lines.add("- ["
                        + r.get("severity")
                        + "] "
                        + r.get("type")
                        + ": "
                        + target);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("diagnostics", diagnostics);
        out.put("text", String.join("\n", lines));
        return out;
    }

    private boolean activelyResponding(Map<String, Object> s, String id, long nowMs,
            long staleAfter) {
        if (s == null || !"responding".equals(CompletionWatches.statusWire(s.get("status")))) {
            return false;
        }
        if (ageMs(nowMs, (String) s.get("updated_at")) <= staleAfter) {
            return true;
        }
        var live = runtime.liveTurn(id);
        return live != null && live.lastActivityAt != null && ageMs(nowMs, live.lastActivityAt) <= staleAfter;
    }

    private static Map<String, Object> risk(String type, String severity, String message,
            String agentId) {
        var r = new LinkedHashMap<String, Object>();
        r.put("type", type);
        r.put("severity", severity);
        r.put("message", message);
        r.put("agentId", agentId);
        return r;
    }

    /**
     * {@code fit_diagnostics}: halve the row limit until the result fits the
     * budget.
     */
    static Map<String, Object> fit(Map<String, Object> header, Map<String, List<Map<String, Object>>> sections,
            int limit) {
        limit = Math.max(1, limit);
        while (true) {
            var d = bounded(header, sections, limit);
            if (Json.write(d).getBytes(StandardCharsets.UTF_8).length <= BUDGET_BYTES || limit == 1) {
                return d;
            }
            limit = Math.max(1, limit / 2);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> bounded(Map<String, Object> header, Map<String, List<Map<String, Object>>> sections,
            int limit) {
        var out = new LinkedHashMap<String, Object>(header);
        var truncated = new LinkedHashMap<String, Object>();
        var taken = new LinkedHashMap<String, Object>();
        for (var e : sections.entrySet()) {
            var rows = e.getValue();
            if (rows.size() > limit) {
                truncated.put(e.getKey(), (long) (rows.size() - limit));
            }
            var copy = new ArrayList<Object>();
            for (var r : rows.subList(0, Math.min(limit, rows.size()))) {
                copy.add(new LinkedHashMap<>(r));
            }
            taken.put(e.getKey(), copy);
        }
        for (Object o : (List<Object>) taken.get("queues")) {
            var q = (Map<String, Object>) o;
            if (q.get("entries") instanceof List<?> entries && entries.size() > limit) {
                q.put("entries", new ArrayList<>(entries.subList(0, limit)));
                q.put("entriesTruncated", true);
            }
        }
        out.put("rowLimit", (long) limit);
        out.put("truncated", truncated);
        out.putAll(taken);
        return out;
    }
}
