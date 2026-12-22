package dev.intentapp.intentd.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The agent-derived workspace fields (intentd {@code lib.rs}
 * {@code agent_activity_begin} / {@code agent_activity_end} /
 * {@code workspace_activity}, {@code build_agent_summary}, and {@code
 * workspace_status.rs}):
 * <ul>
 * <li>{@code activity}: {@code agent_running} while any agent of the workspace
 * has a turn in flight, {@code idle} after a 3 s grace window, with {@code
 * workspace:activity-changed} on each edge;</li>
 * <li>{@code agentSummary}: the live (not deleted, not retired) sessions;</li>
 * <li>{@code displayStatus}: failed &gt; blocked &gt; needs attention &gt; a
 * running agent &gt; the PR rungs (linked, pooled, git-root and agent-monitored
 * PRs) &gt; the task rollup, with {@code workspace:displayStatus-changed} on a
 * transition;</li>
 * <li>{@code waiting}: an active hook or script monitor, an active PR monitor, or
 * an undelivered completion watch of a top-level foreground agent, with {@code
 * workspace:waiting-changed} on a transition.</li>
 * </ul>
 * Rust recomputes at each mutation's choke point; here every published event
 * of a workspace schedules one coalesced recompute.
 */
public final class WorkspaceStatus {
    /** {@code WORKSPACE_IDLE_DEBOUNCE_MS}. */
    static final long IDLE_DEBOUNCE_MS = 3000;

    /** Coalescing window of the event-driven recompute. */
    static final long RECOMPUTE_DELAY_MS = 150;

    private static volatile WorkspaceStatus current;

    private final Store store;
    private final EventBus events;
    private volatile AgentRuntime runtime;

    private final Map<String, Integer> counts = new ConcurrentHashMap<>();
    private final Map<String, Long> debouncers = new ConcurrentHashMap<>();
    private long debounceGen;
    private final Map<String, String> lastDisplay = new ConcurrentHashMap<>();
    private final Map<String, Boolean> lastWaiting = new ConcurrentHashMap<>();
    private final Set<String> scheduled = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "workspace-status");
        t.setDaemon(true);
        return t;
    });

    WorkspaceStatus(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        events.listen(this::observe);
        current = this;
    }

    static WorkspaceStatus current() {
        return current;
    }

    void useRuntime(AgentRuntime runtime) {
        this.runtime = runtime;
    }

    // ---- activity -------------------------------------------------------------------------------

    /**
     * {@code agent_activity_begin}: a turn enters flight; the {@code 0 → 1} edge
     * publishes {@code agent_running} unless the idle grace window was still
     * open.
     */
    void begin(String workspaceId) {
        if (workspaceId == null) {
            return;
        }
        boolean transitioned;
        boolean inGrace;
        synchronized (counts) {
            int n = counts.merge(workspaceId, 1, Integer::sum);
            transitioned = n == 1;
            inGrace = debouncers.remove(workspaceId) != null;
        }
        if (transitioned && !inGrace) {
            publishActivity(workspaceId, "agent_running");
        }
        if (transitioned) {
            schedule(workspaceId);
        }
    }

    /**
     * {@code agent_activity_end}: a turn leaves flight; the {@code 1 → 0} edge
     * publishes {@code idle} after the grace window unless a new turn starts.
     */
    void end(String workspaceId) {
        if (workspaceId == null) {
            return;
        }
        long gen;
        synchronized (counts) {
            Integer n = counts.get(workspaceId);
            if (n == null || n <= 0) {
                return;
            }
            if (n > 1) {
                counts.put(workspaceId, n - 1);
                return;
            }
            counts.remove(workspaceId);
            gen = ++debounceGen;
            debouncers.put(workspaceId, gen);
        }
        long delay = IDLE_DEBOUNCE_MS;
        String env = System.getenv("WORKSPACE_IDLE_DEBOUNCE_TEST_MS");
        if (env != null) {
            try {
                delay = Long.parseLong(env.trim());
            } catch (NumberFormatException e) {
                // the production window
            }
        }
        timer.schedule(() -> {
            boolean emit;
            synchronized (counts) {
                emit = debouncers.remove(workspaceId, gen) && !counts.containsKey(workspaceId);
            }
            if (emit && store.tx(db -> store.findWorkspace(db, workspaceId)).isPresent()) {
                publishActivity(workspaceId, "idle");
                recompute(workspaceId);
            }
        },
                delay,
                TimeUnit.MILLISECONDS);
    }

    /**
     * {@code workspace_activity}: running while a turn is in flight or the
     * grace window is open.
     */
    String activity(String workspaceId) {
        synchronized (counts) {
            return counts.containsKey(workspaceId) || debouncers.containsKey(workspaceId)
                    ? "agent_running"
                    : "idle";
        }
    }

    private void publishActivity(String workspaceId, String activity) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", workspaceId);
        data.put("activity", activity);
        events.publish("workspace:activity-changed", workspaceId, data);
    }

    // ---- sessions and the agent summary ---------------------------------------------------------

    List<Map<String, Object>> sessions(String workspaceId) {
        return store.tx(db -> store.rows(db, "SELECT id, name, status, specialist, updated_at, parent_agent_id, is_background, notifications_muted, " + "retired_at, attention_request_kind FROM agent_session WHERE workspace_id = ? ORDER BY created_at",
                workspaceId));
    }

    private static boolean flag(Object v) {
        return v instanceof Number n && n.longValue() != 0 || Boolean.TRUE.equals(v);
    }

    private static boolean live(Map<String, Object> s) {
        return !"deleted".equals(s.get("status")) && s.get("retired_at") == null;
    }

    static final int AGENT_SUMMARY_CAP = 50;

    private static boolean isPrioritySummaryAgent(Map<String, Object> s) {
        String st = s.get("status") instanceof String str ? str : "";
        return switch (st) {
            case "pending", "active", "processing", "waiting", "error" -> true;
            default -> s.get("attention_request_kind") != null;
        };
    }

    private static String strField(Map<String, Object> s, String key) {
        return s.get(key) instanceof String v ? v : "";
    }

    private static List<Map<String, Object>> selectCappedAgentSummary(List<Map<String, Object>> live, int cap) {
        int n = live.size();
        var byId = new LinkedHashMap<String, Integer>(n * 2);
        for (int i = 0; i < n; i++) {
            byId.put(strField(live.get(i), "id"), i);
        }
        boolean[] claimed = new boolean[n];

        var tier0 = new ArrayList<Integer>();
        for (int i = 0; i < n; i++) {
            if (isPrioritySummaryAgent(live.get(i))) {
                claimed[i] = true;
                tier0.add(i);
            }
        }
        tier0.sort(
                (a, b) -> {
                    var sa = live.get(a);
                    var sb = live.get(b);
                    boolean aTop = sa.get("parent_agent_id") == null && !flag(sa.get("is_background"));
                    boolean bTop = sb.get("parent_agent_id") == null && !flag(sb.get("is_background"));
                    int cmp = Boolean.compare(bTop, aTop);
                    if (cmp != 0) {
                        return cmp;
                    }
                    cmp = strField(sb, "updated_at").compareTo(strField(sa, "updated_at"));
                    return cmp != 0 ? cmp : strField(sa, "id").compareTo(strField(sb, "id"));
                });

        var tier1 = new ArrayList<Integer>();
        for (int idx : tier0) {
            String cursor = live.get(idx).get("parent_agent_id") instanceof String p ? p : null;
            var visited = new HashSet<String>();
            visited.add(strField(live.get(idx), "id"));
            while (cursor != null) {
                if (!visited.add(cursor)) {
                    break;
                }
                Integer pIdx = byId.get(cursor);
                if (pIdx == null) {
                    break;
                }
                if (!claimed[pIdx]) {
                    claimed[pIdx] = true;
                    tier1.add(pIdx);
                }
                cursor = live.get(pIdx).get("parent_agent_id") instanceof String p ? p : null;
            }
        }
        tier1.sort((a, b) -> {
            int cmp = strField(live.get(b), "updated_at").compareTo(strField(live.get(a), "updated_at"));
            return cmp != 0 ? cmp : strField(live.get(a), "id").compareTo(strField(live.get(b), "id"));
        });

        var tier2 = new ArrayList<Integer>();
        for (int i = 0; i < n; i++) {
            if (!claimed[i] && live.get(i).get("parent_agent_id") == null && !flag(live.get(i).get("is_background"))) {
                claimed[i] = true;
                tier2.add(i);
            }
        }
        tier2.sort(
                (a, b) -> {
                    var sa = live.get(a);
                    var sb = live.get(b);
                    boolean aCoord = "spec-writer".equals(sa.get("specialist"));
                    boolean bCoord = "spec-writer".equals(sb.get("specialist"));
                    int cmp = Boolean.compare(bCoord, aCoord);
                    if (cmp != 0) {
                        return cmp;
                    }
                    cmp = strField(sb, "updated_at").compareTo(strField(sa, "updated_at"));
                    return cmp != 0 ? cmp : strField(sa, "id").compareTo(strField(sb, "id"));
                });

        var tier3 = new ArrayList<Integer>();
        for (int i = 0; i < n; i++) {
            if (!claimed[i]) {
                tier3.add(i);
            }
        }
        tier3.sort((a, b) -> {
            int cmp = strField(live.get(b), "updated_at").compareTo(strField(live.get(a), "updated_at"));
            return cmp != 0 ? cmp : strField(live.get(a), "id").compareTo(strField(live.get(b), "id"));
        });

        var out = new ArrayList<Map<String, Object>>(Math.min(cap, n));
        for (var tier : List.of(tier0, tier1, tier2, tier3)) {
            for (int idx : tier) {
                if (out.size() >= cap) {
                    return out;
                }
                out.add(live.get(idx));
            }
        }
        return out;
    }

    /** {@code build_agent_summary}. */
    static Map<String, Object> agentSummary(List<Map<String, Object>> sessions) {
        var live = new ArrayList<Map<String, Object>>();
        for (var s : sessions) {
            if (live(s)) {
                live.add(s);
            }
        }
        int count = live.size();
        List<Map<String, Object>> selected = count <= AGENT_SUMMARY_CAP ? live : selectCappedAgentSummary(live, AGENT_SUMMARY_CAP);
        var agents = new ArrayList<Object>(selected.size());
        var ids = new ArrayList<Object>(selected.size());
        for (var s : selected) {
            var a = new LinkedHashMap<String, Object>();
            a.put("id", s.get("id"));
            a.put("name", s.get("name"));
            a.put("status", s.get("status"));
            if (s.get("specialist") != null) {
                a.put("specialist", s.get("specialist"));
            }
            a.put("lastActivity", s.get("updated_at"));
            a.put("isStreaming", false);
            a.put("isResponding", false);
            if (s.get("parent_agent_id") != null) {
                a.put("parentAgentId", s.get("parent_agent_id"));
            }
            if (flag(s.get("is_background"))) {
                a.put("isBackground", true);
            }
            if (flag(s.get("notifications_muted"))) {
                a.put("notificationsMuted", true);
            }
            agents.add(a);
            ids.add(s.get("id"));
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("count", (long) count);
        m.put("agents", agents);
        m.put("agentIds", ids);
        return m;
    }

    /**
     * The newest {@code updated_at} of the workspace's sessions (a {@code
     * lastActivity} input), or null.
     */
    static String newestSession(List<Map<String, Object>> sessions) {
        String newest = null;
        for (var s : sessions) {
            if (s.get("updated_at") instanceof String u && (newest == null || u.compareTo(newest) > 0)) {
                newest = u;
            }
        }
        return newest;
    }

    // ---- displayStatus --------------------------------------------------------------------------

    private record Signals(boolean failed, boolean blocked, boolean needsAttention) {}

    /**
     * {@code workspace_attention_signals}: over the top-level foreground
     * sessions.
     */
    private Signals signals(String attention, List<Map<String, Object>> sessions) {
        boolean failed = false;
        boolean blocked = false;
        boolean needs = "review_required".equals(attention);
        var top = sessions.stream()
                          .filter(s ->
                                  s.get("parent_agent_id") == null
                                          && !flag(s.get("is_background"))
                                          && live(s)
                                          && !flag(s.get("notifications_muted")))
                          .toList();
        for (var s : top) {
            if ("error".equals(s.get("status"))) {
                failed = true;
            }
            Object kind = s.get("attention_request_kind");
            if ("blocker".equals(kind)) {
                blocked = true;
            } else if (kind != null) {
                needs = true;
            }
        }
        var rt = runtime;
        if (!needs && rt != null && rt.pending != null) {
            for (var s : top) {
                if (rt.pending.pendingQuestionCount((String) s.get("id")) > 0) {
                    needs = true;
                    break;
                }
            }
        }
        return new Signals(failed, blocked, needs);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> prList(Object v) {
        var out = new ArrayList<Map<String, Object>>();
        if (v instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof Map<?, ?> m) {
                    out.add(new LinkedHashMap<>((Map<String, Object>) m));
                }
            }
        }
        return out;
    }

    private static Object parse(String raw) {
        if (raw == null) {
            return null;
        }
        try {
            return Json.parse(raw);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code workspace_git_root_prs}: every root's persisted PR pool, flattened. */
    private List<Map<String, Object>> gitRootPrs(String workspaceId) {
        var out = new ArrayList<Map<String, Object>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT pull_requests FROM workspace_git_root WHERE workspace_id = ? ORDER BY created_at", workspaceId))) {
            out.addAll(prList(parse((String) r.get("pull_requests"))));
        }
        return out;
    }

    private static String status(Map<String, Object> pr) {
        return pr == null ? null : (String) pr.get("status");
    }

    private static String str(Map<String, Object> pr, String k) {
        return pr.get(k) instanceof String s ? s : "";
    }

    static boolean samePrUrl(Object a, Object b) {
        if (!(a instanceof String x) || !(b instanceof String y)) {
            return false;
        }
        String l = x.strip()
                    .toLowerCase(Locale.ROOT)
                    .replaceAll("/+$", "");
        String r = y.strip()
                    .toLowerCase(Locale.ROOT)
                    .replaceAll("/+$", "");
        return l.equals(r);
    }

    /** {@code pr_status_rank}. */
    static int rank(String status) {
        return switch (status == null ? "" : status) {
            case "Merged" -> 2;
            case "Closed" -> 1;
            default -> 0;
        };
    }

    private static boolean draft(Map<String, Object> pr) {
        return "Draft".equals(status(pr)) || Boolean.TRUE.equals(pr.get("isDraft"));
    }

    private static boolean inQueue(Map<String, Object> pr) {
        return Boolean.TRUE.equals(pr.get("isInMergeQueue")) || "queued".equals(pr.get("mergeableState"));
    }

    /** {@code pr_readiness_rank}. */
    private static int readiness(Map<String, Object> pr) {
        boolean d = draft(pr);
        if (!d && inQueue(pr)) {
            return 5;
        }
        if (!d && Boolean.TRUE.equals(pr.get("mergeable")) && "clean".equals(pr.get("mergeableState"))) {
            return 4;
        }
        Object m = pr.get("mergeable");
        return Boolean.TRUE.equals(m)
                ? 3
                : m == null ? 2 : 1;
    }

    /**
     * {@code pr_lifecycle_key} as a comparator (rank, updatedAt, readiness,
     * non-draft).
     */
    private static final Comparator<Map<String, Object>> LIFECYCLE = Comparator.<Map<String, Object>>comparingInt(p -> rank(status(p)))
            .thenComparing(p -> str(p, "updatedAt"))
            .thenComparingInt(WorkspaceStatus::readiness)
            .thenComparing(p -> !draft(p));

    /** {@code canonicalize_pr_lifecycle}: the lifecycle fields move together. */
    private static void canonicalize(Map<String, Object> present, Map<String, Object> canonical) {
        if (LIFECYCLE.compare(canonical, present) >= 0) {
            for (String k : List.of("status", "updatedAt", "isDraft", "mergeable", "mergeableState", "isInMergeQueue")) {
                if (canonical.containsKey(k)) {
                    present.put(k, canonical.get(k));
                } else {
                    present.remove(k);
                }
            }
        }
    }

    private record Monitors(boolean queued, boolean ready, boolean open,
                            boolean merged) {}

    /** {@code fold_monitor_pr_signals} with {@code superseded_by_terminal_copy}. */
    @SuppressWarnings("unchecked")
    private Monitors monitors(String workspaceId, List<Map<String, Object>> terminal) {
        boolean queued = false;
        boolean ready = false;
        boolean open = false;
        String latestDone = null;
        Map<String, Object> latestSnap = null;
        for (var m : store.tx(db -> store.rows(db, "SELECT state, last_snapshot, updated_at FROM pr_monitor WHERE workspace_id = ?", workspaceId))) {
            Object snap = parse((String) m.get("last_snapshot"));
            if (!(snap instanceof Map<?, ?> s) || !(s.get("requirements") instanceof Map<?, ?> rq)) {
                continue;
            }
            var req = (Map<String, Object>) rq;
            if ("active".equals(m.get("state"))) {
                if (superseded((Map<String, Object>) s, terminal)) {
                    continue;
                }
                Object state = req.get("state");
                if ("open".equals(state) || "draft".equals(state)) {
                    open = true;
                    if ("open".equals(state) && !Boolean.TRUE.equals(req.get("isDraft")) && Boolean.TRUE.equals(req.get("isInMergeQueue"))) {
                        queued = true;
                    }
                    if (PrMonitors.ready(req)) {
                        ready = true;
                    }
                }
            } else if ("completed".equals(m.get("state"))) {
                String u = (String) m.get("updated_at");
                if (latestDone == null || (u != null && u.compareTo(latestDone) > 0)) {
                    latestDone = u;
                    latestSnap = req;
                }
            }
        }
        return new Monitors(queued, ready, open,
                latestSnap != null && "merged".equals(latestSnap.get("state")));
    }

    private static boolean superseded(Map<String, Object> snapshot, List<Map<String, Object>> terminal) {
        for (var pr : terminal) {
            if (!samePrUrl(pr.get("url"), snapshot.get("url"))) {
                continue;
            }
            if ("Merged".equals(status(pr))) {
                return true;
            }
            if ("Closed".equals(status(pr))) {
                Instant updated = PrSnapshot.parseIso(str(pr, "updatedAt"));
                Instant observed = snapshot.get("observedAt") instanceof String o ? PrSnapshot.parseIso(o) : null;
                if (updated != null && (observed == null || updated.isAfter(observed))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code compute_display_status} over the row, its task stats, its sessions
     * and its activity.
     */
    @SuppressWarnings("unchecked")
    String displayStatus(WorkspaceRow w, Map<String, Object> stats, List<Map<String, Object>> sessions,
                         String activity) {
        Signals sig = signals(w.str("attention"), sessions);
        if (sig.failed()) {
            return "failed";
        }
        if (sig.blocked()) {
            return "blocked";
        }
        if (sig.needsAttention()) {
            return "needs_attention";
        }
        if ("agent_running".equals(activity)) {
            return "in_progress";
        }
        Object a = parse(w.str("active_pull_request"));
        Map<String, Object> active = a instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : null;
        var pool = prList(parse(w.str("pull_requests")));
        var roots = gitRootPrs(w.id());
        String prUrl = w.str("pr_url");
        String prStatus = w.str("pr_status");
        var terminal = new ArrayList<Map<String, Object>>();
        if (active != null && rank(status(active)) > 0) {
            terminal.add(active);
        }
        pool.stream()
            .filter(p -> rank(status(p)) > 0)
            .forEach(terminal::add);
        roots.stream()
             .filter(p -> rank(status(p)) > 0)
             .forEach(terminal::add);
        Monitors mon = monitors(w.id(), terminal);
        // fold_git_root_prs: same-URL copies converge on the highest lifecycle; root-only URLs join the pool.
        String scalar = null;
        for (var info : roots) {
            var copies = new ArrayList<Map<String, Object>>();
            copies.add(info);
            Map<String, Object> pooled = pool.stream()
                    .filter(p -> samePrUrl(p.get("url"), info.get("url")))
                    .findFirst()
                    .orElse(null);
            boolean linked = active != null && samePrUrl(active.get("url"), info.get("url"));
            if (pooled != null) {
                copies.add(pooled);
            }
            if (linked) {
                copies.add(active);
            }
            var canonical = new LinkedHashMap<>(copies.stream()
                    .max(LIFECYCLE)
                    .orElse(info));
            if (linked) {
                canonicalize(active, canonical);
            }
            if (pooled != null) {
                canonicalize(pooled, canonical);
            }
            if (!linked && pooled == null) {
                pool.add(new LinkedHashMap<>(info));
            }
            if (prUrl != null
                    && samePrUrl(prUrl, info.get("url"))
                    && (scalar == null || rank(status(canonical)) > rank(scalar))) {
                scalar = status(canonical);
            }
        }
        if (prStatus != null && scalar != null && rank(scalar) > rank(prStatus)) {
            prStatus = scalar;
        }
        String base = rollup(active, pool, prStatus, mon, stats,
                w.flag("work_done"));
        return base.equals("in_progress") || base.equals("not_started")
                ? "idle"
                : base;
    }

    /** {@code rollup_over_pr_pool}: steps 4–7. */
    private static String rollup(Map<String, Object> active, List<Map<String, Object>> pool, String prStatus,
            Monitors mon, Map<String, Object> stats, boolean workDone) {
        Predicate<Map<String, Object>> open = p -> "Open".equals(status(p)) || "Draft".equals(status(p));
        Predicate<Map<String, Object>> queued = p ->
                "Open".equals(status(p)) && !Boolean.TRUE.equals(p.get("isDraft")) && inQueue(p);
        if (mon.queued()
                || (active != null && queued.test(active))
                || pool.stream().anyMatch(queued)) {
            return "pr_queued";
        }
        Comparator<Map<String, Object>> byUpdated = Comparator.comparing(p -> str(p, "updatedAt"));
        Map<String, Object> openPr = active != null && open.test(active)
                ? active
                : pool.stream()
                      .filter(open)
                      .max(byUpdated)
                      .orElse(null);
        if (openPr != null) {
            boolean clean = Boolean.TRUE.equals(openPr.get("mergeable")) && "clean".equals(openPr.get("mergeableState"));
            return clean && !draft(openPr) ? "pr_ready" : "pr_open";
        }
        if (mon.ready()) {
            return "pr_ready";
        }
        if (mon.open()) {
            return "pr_open";
        }
        if ("Open".equals(prStatus) || "Draft".equals(prStatus)) {
            return "pr_open";
        }
        long total = stats == null ? 0 : (long) stats.get("total");
        long completed = stats == null ? 0 : (long) stats.get("completed");
        long inProgress = stats == null ? 0 : (long) stats.get("inProgress");
        if (total == 0 && workDone) {
            total = 1;
            completed = 1;
        }
        if (total > 0 && completed < total) {
            return inProgress > 0 || completed > 0
                    ? "in_progress"
                    : "not_started";
        }
        Map<String, Object> latest = active != null ? active : pool.stream()
                .max(byUpdated)
                .orElse(null);
        if ("Merged".equals(status(latest)) || "Merged".equals(prStatus) || mon.merged()) {
            return "pr_merged";
        }
        if (total > 0 && completed == total) {
            return "complete";
        }
        return "not_started";
    }

    // ---- waiting --------------------------------------------------------------------------------

    /**
     * {@code workspace_is_waiting}: an active hook or script monitor of an agent
     * of the workspace, an active PR monitor, or an undelivered completion
     * watch held by a top-level foreground agent.
     */
    boolean waiting(String workspaceId, List<Map<String, Object>> sessions) {
        var rt = runtime;
        if (rt != null) {
            for (var s : sessions) {
                String id = (String) s.get("id");
                if ((rt.hooks != null && rt.hooks.hasActive(id))
                        || (rt.scriptMonitors != null && rt.scriptMonitors.hasActive(id))) {
                    return true;
                }
            }
        }
        if (!store.tx(db -> store.rows(db, "SELECT 1 FROM pr_monitor WHERE workspace_id = ? AND state = 'active' LIMIT 1", workspaceId)).isEmpty()) {
            return true;
        }
        if (rt != null && rt.watches != null) {
            var parents = new HashSet<String>(rt.watches.waitingParents(workspaceId));
            if (!parents.isEmpty()) {
                return sessions.stream().anyMatch(s ->
                        s.get("parent_agent_id") == null
                                && !flag(s.get("is_background"))
                                && !"deleted".equals(s.get("status"))
                                && parents.contains(s.get("id")));
            }
        }
        return false;
    }

    // ---- transitions ----------------------------------------------------------------------------

    private static boolean ignored(String type) {
        return type.equals("workspace:displayStatus-changed")
                || type.equals("workspace:waiting-changed")
                || type.equals("workspace:activity-changed")
                || type.startsWith("agent:stream:")
                || type.startsWith("file:")
                || type.startsWith("host:exec:")
                || type.startsWith("terminal:")
                || type.startsWith("presence:")
                || type.startsWith("note:presence");
    }

    private void observe(Map<String, Object> event) {
        if (!(event.get("type") instanceof String type) || ignored(type)) {
            return;
        }
        if (event.get("workspaceId") instanceof String ws && !ws.isEmpty()) {
            schedule(ws);
        }
    }

    /** One coalesced recompute of a workspace's derived flags. */
    void schedule(String workspaceId) {
        if (scheduled.add(workspaceId)) {
            timer.schedule(() -> {
                scheduled.remove(workspaceId);
                try {
                    recompute(workspaceId);
                } catch (RuntimeException e) {
                    // best-effort: the next mutation recomputes
                }
            },
                    RECOMPUTE_DELAY_MS, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * {@code maybe_emit_display_status_changed} and {@code
     * maybe_emit_waiting_changed}: the first observation seeds without emitting.
     */
    void recompute(String workspaceId) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        if (w == null || WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            lastDisplay.remove(workspaceId);
            lastWaiting.remove(workspaceId);
            return;
        }
        var sessions = sessions(workspaceId);
        var stats = WorkspaceService.taskStats(store.tx(db -> store.listNotes(db, workspaceId)));
        String status = displayStatus(w, stats, sessions, activity(workspaceId));
        String before = lastDisplay.put(workspaceId, status);
        if (before != null && !before.equals(status)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", workspaceId);
            data.put("displayStatus", status);
            events.publish("workspace:displayStatus-changed", workspaceId, data);
        }
        boolean wait = waiting(workspaceId, sessions);
        Boolean was = lastWaiting.put(workspaceId, wait);
        if (was != null && was != wait) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", workspaceId);
            data.put("waiting", wait);
            events.publish("workspace:waiting-changed", workspaceId, data);
        }
    }

    /** A read seeds the transition baselines (rung 1 of the derived-field ladder). */
    void seed(String workspaceId, String displayStatus, boolean waiting) {
        if (displayStatus != null) {
            lastDisplay.putIfAbsent(workspaceId, displayStatus);
        }
        lastWaiting.putIfAbsent(workspaceId, waiting);
    }
}
