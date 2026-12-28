package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ForgeRateLimit.Status;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.Jobs.Runner;
import dev.intentapp.intentd.service.PrOverlap.Listing;
import dev.intentapp.intentd.service.PrOverlap.Mark;
import dev.intentapp.intentd.service.PrSnapshot.Read;
import dev.intentapp.intentd.store.Store;

/**
 * The PR monitor ({@code pr_monitor.rs}): {@code ws.pr.monitor} registers one
 * monitor per agent and PR (one per PR per workspace), a poll loop re-reads
 * each active PR, diffs it against the last emitted baseline, and after the
 * debounce quiet window wakes the owner with the change lines and the
 * refreshed checklist ({@code review_wake.rs}, harness v1 wording). A merged
 * or closed PR completes the monitor with a terminal wake.
 *
 * <p>Port differences: no request-budget cadence or quota probe (each
 * monitor polls at {@code prMonitor.pollSeconds}), no PR cache shared with
 * the snapshot, no sub-agent hand-off or monitor adoption, and the list
 * entries are the monitor wire. Java-only test seams: {@code
 * INTENTD_TEST_PR_MONITOR_POLL_SECONDS} and {@code
 * INTENTD_TEST_PR_MONITOR_DEBOUNCE_SECONDS} lift the 10 s minimums.
 */
final class PrMonitors {
    static final int DEBOUNCE_MAX_WAIT_FACTOR = 5;

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;
    private final SettingsService settings;
    private final AgentService agents;
    private static final Logger LOG = Logger.getLogger(PrMonitors.class.getName());
    private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
        var t = new Thread(r, "pr-monitor");
        t.setDaemon(true);
        return t;
    });
    private final Map<String, Long> lastPoll = new HashMap<>();
    private final Object pollLock = new Object();

    PrMonitors(Store store, EventBus events, SecretStore secrets,
               SettingsService settings, AgentService agents) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
        this.settings = settings;
        this.agents = agents;
        ForgeRateLimit.GATE.useStore(store);
    }

    private volatile Jobs jobs;
    private volatile Runner jobRunner;

    void useJobs(Jobs jobs, Runner runner) {
        this.jobs = jobs;
        this.jobRunner = runner;
    }

    /** #4247: seed keyed {@code pr.monitor} jobs for all active PR monitors. */
    void seedActiveMonitors(Jobs jobs) {
        var active = rows("SELECT * FROM pr_monitor WHERE state = 'active' ORDER BY created_at, monitor_id");
        long periodMs = Math.max(10_000L, pollSeconds() * 1000L);
        for (var m : active) {
            jobs.upsertKeyedJob("pr.monitor", m.monitorId(), periodMs, 2_000L, null);
        }
    }

    /**
     * #4247/#4251: execute one keyed {@code pr.monitor} job under its job lease
     * (polling the PR and flushing any due debounced wakes). Returns the next
     * delay in ms, or null once the monitor is no longer active.
     */
    Long runPrMonitorJob(String monitorId) {
        var found = rows("SELECT * FROM pr_monitor WHERE monitor_id = ? AND state = 'active'", monitorId);
        if (found.isEmpty()) {
            return null;
        }
        var m = found.getFirst();
        pollOne(m, false);
        var after = rows("SELECT * FROM pr_monitor WHERE monitor_id = ? AND state = 'active'", monitorId);
        if (after.isEmpty()) {
            return null;
        }
        return Math.max(10_000L, pollSeconds() * 1000L);
    }

    void start() {
        ticker.scheduleWithFixedDelay(() -> {
            try {
                pollDue();
            } catch (RuntimeException e) {
                // A failed sweep retries on the next tick.
            }
        },
                1, 1, TimeUnit.SECONDS);
    }

    void register(Router router) {
        router.register("prMonitor.list", (p, c) -> list(WorkspaceService.workspaceIdParam(p), null));
        router.register(
                "prMonitor.cancel",
                (p, c) -> {
                    String ws = WorkspaceService.workspaceIdParam(p);
                    String id = GitService.requireStr(p, "monitorId");
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    out.put("monitor", wire(cancel(ws, id, null)));
                    return out;
                });
        router.register(
                "prMonitor.flush",
                (p, c) -> {
                    String ws = WorkspaceService.workspaceIdParam(p);
                    String id = GitService.requireStr(p, "monitorId");
                    boolean check = Boolean.TRUE.equals(p.raw().get("check"));
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    out.put("flushed", flush(ws, id, check));
                    return out;
                });
    }

    // ---- settings --------------------------------------------------------------------------

    private long setting(String path, long fallback, long min,
                         String testEnv) {
        String env = testEnv == null ? null : System.getenv(testEnv);
        if (env != null) {
            try {
                return Math.max(1, Long.parseLong(env.trim()));
            } catch (NumberFormatException e) {
                // fall through to the setting
            }
        }
        Object v = settings == null ? null : settings.effective(path);
        long n = v instanceof Long l ? l : fallback;
        return Math.max(min, n);
    }

    long pollSeconds() {
        return setting("prMonitor.pollSeconds", 60, 10, "INTENTD_TEST_PR_MONITOR_POLL_SECONDS");
    }

    long debounceSeconds() {
        return setting("prMonitor.debounceSeconds", 60, 10, "INTENTD_TEST_PR_MONITOR_DEBOUNCE_SECONDS");
    }

    /** {@code MIN_PR_MONITOR_HOURLY_REQUEST_BUDGET} / {@code MAX_...}. */
    static final long MIN_HOURLY_BUDGET = 60;

    static final long MAX_HOURLY_BUDGET = 5000;

    /** {@code PR_MONITOR_REQUESTS_PER_POLL}: the REST calls one poll is costed at. */
    static final long REQUESTS_PER_POLL = 3;

    /**
     * {@code prMonitor.hourlyRequestBudget}, clamped (the test seam is not
     * clamped).
     */
    long hourlyBudget() {
        String env = System.getenv("INTENTD_TEST_PR_MONITOR_HOURLY_BUDGET");
        if (env != null) {
            try {
                return Math.max(1, Long.parseLong(env.trim()));
            } catch (NumberFormatException e) {
                // fall through to the setting
            }
        }
        Object v = settings == null ? null : settings.effective("prMonitor.hourlyRequestBudget");
        return Math.clamp(v instanceof Long l ? l : 1500, MIN_HOURLY_BUDGET, MAX_HOURLY_BUDGET);
    }

    /** {@code prMonitor.quotaSharePercent}, clamped to 1–100. */
    long quotaShare() {
        Object v = settings == null ? null : settings.effective("prMonitor.quotaSharePercent");
        return Math.clamp(v instanceof Long l ? l : 50, 1, 100);
    }

    /**
     * {@code effective_pr_monitor_interval_secs}: the poll interval stretched so
     * revisiting every monitored PR is modelled to spend at most the hourly
     * budget.
     */
    static long effectiveInterval(long distinctPrs, long pollSecs, long hourlyBudget) {
        long budget = Math.max(1, hourlyBudget);
        long needed = Math.ceilDiv(distinctPrs * REQUESTS_PER_POLL * 3600, budget);
        return Math.max(pollSecs, needed);
    }

    /**
     * {@code plan_quota_cadence}: the per-PR interval that keeps the projected
     * spend until the window resets within the share of the remaining quota
     * (rounded up to whole poll ticks); -1 when the share cannot pay for one
     * fetch (defer until the reset); 0 when there is no window.
     */
    static long quotaCadence(long distinctPrs, long pollSecs, Status st,
            long sharePercent, long nowUnix) {
        if (st == null
                || st.remaining() == null
                || st.resetUnix() == null
                || distinctPrs == 0) {
            return 0;
        }
        long resetIn = st.resetUnix() - nowUnix;
        if (resetIn <= 0) {
            return 0;
        }
        resetIn = Math.min(resetIn, ForgeRateLimit.MAX_PAUSE.toSeconds());
        long allowed = st.remaining() * Math.clamp(sharePercent, 1, 100) / 100;
        if (allowed < REQUESTS_PER_POLL) {
            return -1;
        }
        long needed = Math.ceilDiv(distinctPrs * REQUESTS_PER_POLL * resetIn, allowed);
        return Math.ceilDiv(needed, pollSecs) * pollSecs;
    }

    /**
     * {@code pr_monitor_fetches_per_tick}: how many distinct PRs one tick may
     * fetch so each is revisited about once per {@code effectiveSecs}; nothing
     * while the newest poll is younger than the spacing of a stretched
     * interval (a stale backlog drains within the budget).
     */
    static long fetchesPerTick(long distinctPrs, long pollSecs, long effectiveSecs,
            Long newestAgeSecs) {
        long eff = Math.max(1, effectiveSecs);
        long spacing = Math.ceilDiv(eff, Math.max(1, distinctPrs));
        if (spacing > pollSecs && newestAgeSecs != null && newestAgeSecs < spacing) {
            return 0;
        }
        return Math.max(1, Math.ceilDiv(distinctPrs * pollSecs, eff));
    }

    long maxPerAgent() {
        Object v = settings == null ? null : settings.effective("prMonitor.maxPerAgent");
        return v instanceof Long l ? l : 5;
    }

    // ---- rows ------------------------------------------------------------------------------

    record Row(
            String monitorId,
            String workspaceId,
            String agentId,
            String owner,
            String name,
            long prNumber,
            String state,
            String lastSnapshot,
            String baseline,
            List<String> pending,
            String pendingSince,
            String lastChangeAt,
            String lastPolledAt,
            String lastError,
            String createdAt,
            String updatedAt) {
        String label() {
            return owner + "/" + name + "#" + prNumber;
        }
    }

    static Row row(Map<String, Object> r) {
        var pending = new ArrayList<String>();
        if (r.get("pending_changes") instanceof String s) {
            try {
                if (Json.parse(s) instanceof List<?> l) {
                    l.forEach(x -> pending.add(String.valueOf(x)));
                }
            } catch (RuntimeException e) {
                // unreadable pending list is empty
            }
        }
        return new Row(
                (String) r.get("monitor_id"),
                (String) r.get("workspace_id"),
                (String) r.get("agent_id"),
                (String) r.get("repo_owner"),
                (String) r.get("repo_name"),
                ((Number) r.get("pr_number")).longValue(),
                (String) r.get("state"),
                (String) r.get("last_snapshot"),
                (String) r.get("baseline_snapshot"),
                pending,
                (String) r.get("pending_since"),
                (String) r.get("last_change_at"),
                (String) r.get("last_polled_at"),
                (String) r.get("last_error"),
                (String) r.get("created_at"),
                (String) r.get("updated_at"));
    }

    private List<Row> rows(String sql, Object... args) {
        return store.tx(db -> store.rows(db, sql, args))
                    .stream()
                    .map(PrMonitors::row)
                    .toList();
    }

    /**
     * {@code cancel_workspace_pr_monitors}: the archive sweep cancels every
     * active monitor of the workspace silently (no per-monitor wake); the
     * cancelled rows, for the owners' consolidated notice.
     */
    List<Row> cancelWorkspaceMonitors(String ws) {
        var out = new ArrayList<Row>();
        String now = Ids.now();
        for (Row m : rows("SELECT * FROM pr_monitor WHERE workspace_id = ? AND state = 'active' ORDER BY created_at", ws)) {
            int n = store.tx(db -> store.exec(db, "UPDATE pr_monitor SET state = 'cancelled', updated_at = ? WHERE monitor_id = ? AND state = 'active'",
                    now, m.monitorId()));
            if (n > 0) {
                var done = get(m.monitorId());
                event("prMonitor:cancelled", done, null);
                out.add(done);
            }
        }
        return out;
    }

    private Row get(String id) {
        var r = rows("SELECT * FROM pr_monitor WHERE monitor_id = ?", id);
        return r.isEmpty() ? null : r.getFirst();
    }

    // ---- wire ------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static Map<String, Object> wire(Row m) {
        var out = new LinkedHashMap<String, Object>();
        out.put("monitorId", m.monitorId());
        out.put("workspaceId", m.workspaceId());
        out.put("agentId", m.agentId());
        out.put("repo", m.owner() + "/" + m.name());
        out.put("prNumber", m.prNumber());
        out.put("state", m.state());
        out.put("pendingChanges", m.pending());
        out.put("hasPendingChanges", !m.pending().isEmpty());
        out.put("createdAt", m.createdAt());
        out.put("updatedAt", m.updatedAt());
        if (m.pendingSince() != null) {
            out.put("pendingSince", m.pendingSince());
        }
        if (m.lastChangeAt() != null) {
            out.put("lastChangeAt", m.lastChangeAt());
        }
        if (m.lastPolledAt() != null) {
            out.put("lastPolledAt", m.lastPolledAt());
        }
        if (m.lastError() != null) {
            out.put("lastError", m.lastError());
        }
        String paused = ForgeRateLimit.GATE.pausedUntil();
        if (paused != null && m.state().equals("active")) {
            out.put("pausedUntil", paused);
        }
        Map<String, Object> s = parse(m.lastSnapshot());
        if (s != null) {
            var r = (Map<String, Object>) s.get("requirements");
            out.put("title", s.get("title"));
            out.put("url", s.get("url"));
            var last = new LinkedHashMap<String, Object>();
            last.put("state", r.get("state"));
            last.put("isDraft", r.get("isDraft"));
            last.put("hasConflicts", r.get("hasConflicts"));
            last.put("isBehind", r.get("isBehind"));
            last.put("ancestry", r.get("ancestry"));
            last.put("mergeable", r.get("mergeable"));
            last.put("mergeBlockedReason", r.get("mergeBlockedReason"));
            var checks = (Map<String, Object>) r.get("checks");
            var c = new LinkedHashMap<String, Object>();
            for (String k : List.of("total", "passed", "failed", "pending", "skipped")) {
                c.put(k, checks.get(k));
            }
            c.put("failingRequired", (long) ((List<?>) checks.get("failingRequired")).size());
            c.put("pendingRequired", (long) ((List<?>) checks.get("pendingRequired")).size());
            c.put("requiredKnown", checks.get("requiredKnown"));
            last.put("checks", c);
            var approvals = (Map<String, Object>) r.get("approvals");
            var a = new LinkedHashMap<String, Object>();
            a.put("decision", approvals.get("decision"));
            a.put("have", approvals.get("have"));
            a.put("needed", approvals.get("needed"));
            a.put("changesRequested", approvals.get("changesRequested"));
            last.put("approvals", a);
            var threads = (Map<String, Object>) r.get("threads");
            var t = new LinkedHashMap<String, Object>();
            t.put("resolutionRequired", threads.get("resolutionRequired"));
            last.put("threads", t);
            last.put("rulesKnown", r.get("rulesKnown"));
            if (r.get("branchUpdateRequired") != null) {
                last.put("branchUpdateRequired", r.get("branchUpdateRequired"));
            }
            if (threads.get("unresolved") != null) {
                t.put("unresolved", threads.get("unresolved"));
            }
            for (String k : List.of("isInMergeQueue", "mergeQueue", "mergeQueueEjection", "checksNotStarted")) {
                if (r.get(k) != null) {
                    last.put(k, r.get(k));
                }
            }
            out.put("lastSnapshot", last);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> parse(String json) {
        if (json == null) {
            return null;
        }
        try {
            return Json.parse(json) instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    // ---- snapshots -------------------------------------------------------------------------

    /**
     * {@code SharedPrSnapshot::materialize_at}: the per-monitor snapshot of
     * one read against the previous one (same-head carries and last-known
     * values).
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> materialize(Read read, Map<String, Object> previous, Instant now) {
        var pr = read.pr();
        String head = pr.headSha();
        var requirements = (Map<String, Object>) Json.parse(Json.write(read.requirements()));
        boolean checksUnobserved = !read.checkRunsKnown();
        Map<String, Object> sameHead = previous != null
                        && head != null
                        && !head.isEmpty()
                        && head.equals(previous.get("headSha"))
                ? previous
                : null;
        List<Object> statusChecks;
        if (read.statusChecks() != null) {
            statusChecks = new ArrayList<>(read.statusChecks());
        } else if (sameHead != null) {
            Object prevStatus = sameHead.get("statusChecks");
            statusChecks = prevStatus instanceof List<?> l ? new ArrayList<>(l) : new ArrayList<>((List<?>) ((Map<?, ?>) ((Map<?, ?>) sameHead.get("requirements")).get("checks"))
                    .get("items"));
        } else {
            statusChecks = new ArrayList<>();
        }
        var checks = (Map<String, Object>) requirements.get("checks");
        Set<String> requiredNames;
        if (Boolean.TRUE.equals(checks.get("requiredKnown"))) {
            requiredNames = new TreeSet<>();
            for (Object i : (List<?>) checks.get("items")) {
                requiredNames.add((String) ((Map<?, ?>) i).get("name"));
            }
        } else {
            requiredNames = sameHead == null ? new TreeSet<>() : knownRequired(sameHead);
        }
        if (checksUnobserved) {
            if (sameHead != null) {
                requirements.put("checks", ((Map<?, ?>) sameHead.get("requirements"))
                        .get("checks"));
                checksUnobserved = Boolean.TRUE.equals(sameHead.get("checksUnobserved"));
            }
        } else if (read.statusChecks() == null && sameHead != null && !Boolean.TRUE.equals(sameHead.get("checksUnobserved"))) {
            requirements.put(
                    "checks",
                    retainStatusEvidence(checks, (Map<String, Object>) ((Map<?, ?>) sameHead.get("requirements")).get("checks"),
                            statusChecks, requiredNames));
        }
        checks = (Map<String, Object>) requirements.get("checks");
        boolean seedPending = checksUnobserved
                && (previous == null || (sameHead != null && Boolean.TRUE.equals(sameHead.get("checksSeedPending"))));
        var requiredOut = new ArrayList<String>();
        for (Object i : (List<?>) checks.get("items")) {
            String name = (String) ((Map<?, ?>) i).get("name");
            if (requiredNames.contains(name) && !requiredOut.contains(name)) {
                requiredOut.add(name);
            }
        }
        requiredOut.sort(null);
        boolean ejectionTracked;
        if (read.ejectionKnown()) {
            ejectionTracked = true;
        } else {
            if (requirements.get("mergeQueueEjection") == null && previous != null) {
                var prevEj = ((Map<?, ?>) previous.get("requirements")).get("mergeQueueEjection");
                if (prevEj instanceof Map<?, ?> e) {
                    String reason = e.get("reason") instanceof String s ? s : null;
                    boolean recordsMerge = "merged".equals(requirements.get("state")) || (reason != null && reason.equalsIgnoreCase("merged"));
                    if (!recordsMerge) {
                        requirements.put("mergeQueueEjection", e);
                    }
                }
            }
            ejectionTracked = previous != null && Boolean.TRUE.equals(previous.get("ejectionTracked"));
        }
        var approvals = (Map<String, Object>) requirements.get("approvals");
        boolean carried = approvals.get("latestReviews") == null;
        if (carried && previous != null) {
            var prevReviews = ((Map<?, ?>) ((Map<?, ?>) previous.get("requirements")).get("approvals"))
                    .get("latestReviews");
            if (prevReviews instanceof List<?> list) {
                var re = new ArrayList<Object>();
                for (Object o : list) {
                    var m = new LinkedHashMap<String, Object>((Map<String, Object>) o);
                    m.remove("onCurrentHead");
                    if (m.get("commitSha") instanceof String c && head != null && !head.isEmpty()) {
                        m.put("onCurrentHead", c.equals(head));
                    }
                    reorder(m);
                    re.add(m);
                }
                approvals.put("latestReviews", re);
            }
        }
        carried = carried && approvals.get("latestReviews") != null;
        requirements.remove("checksNotStarted");
        if (sameHead != null) {
            var stall = PrSnapshot.checksNotStarted(
                    requirements,
                    read.checkRunsKnown() && !checksUnobserved,
                    read.evidenceHead(),
                    read.evidenceCommittedAt(),
                    read.checksRequired(),
                    now);
            if (stall != null) {
                requirements.put("checksNotStarted", stall);
            }
        }
        var s = new LinkedHashMap<String, Object>();
        s.put("title", pr.title());
        s.put("url", pr.url());
        if (head != null) {
            s.put("headSha", head);
        }
        if (!pr.sourceBranch().isEmpty()) {
            s.put("headRef", pr.sourceBranch());
        }
        s.put("conversationCount",
                read.conversationCount() != null
                        ? read.conversationCount()
                        : previous == null ? 0L : ((Number) previous.get("conversationCount")).longValue());
        s.put("reviewCommentCount", read.reviewCommentCount());
        s.put("requirements", requirements);
        s.put("ejectionTracked", ejectionTracked);
        s.put("skippedTracked", true);
        s.put("checksUnobserved", checksUnobserved);
        s.put("checksSeedPending", seedPending);
        s.put("statusChecks", statusChecks);
        s.put("requiredCheckNames", requiredOut);
        String updated = pr.updatedAt().isEmpty() ? null : pr.updatedAt();
        if (updated == null && previous != null) {
            updated = (String) previous.get("prUpdatedAt");
        }
        if (updated != null) {
            s.put("prUpdatedAt", updated);
        }
        if (sameHead != null && sameHead.get("checksNotStartedDelivered") != null) {
            s.put("checksNotStartedDelivered", sameHead.get("checksNotStartedDelivered"));
        }
        if (carried) {
            s.put("latestReviewsCarried", true);
        }
        carryLastKnown(s, previous);
        return s;
    }

    /** {@code LatestReview} key order. */
    private static void reorder(Map<String, Object> m) {
        var copy = new LinkedHashMap<>(m);
        m.clear();
        for (String k : List.of("reviewer", "state", "submittedAt", "commitSha", "onCurrentHead", "id")) {
            if (copy.get(k) != null) {
                m.put(k, copy.get(k));
            }
        }
    }

    /** {@code MergeRequirementsChecks::retain_status_evidence}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> retainStatusEvidence(Map<String, Object> current, Map<String, Object> previous, List<Object> statuses,
            Set<String> requiredNames) {
        var items = new ArrayList<Map<String, Object>>();
        var before = new HashMap<String, Map<String, Object>>();
        for (Object o : (List<?>) previous.get("items")) {
            before.put((String) ((Map<?, ?>) o).get("name"), (Map<String, Object>) o);
        }
        for (Object o : (List<?>) current.get("items")) {
            var c = new LinkedHashMap<>((Map<String, Object>) o);
            var prior = before.get(c.get("name"));
            if (prior != null) {
                c.put("required", prior.get("required"));
            }
            items.add(c);
        }
        var slots = new HashMap<String, Integer>();
        for (int i = 0; i < items.size(); i++) {
            slots.put((String) items.get(i).get("name"), i);
        }
        for (Object o : statuses) {
            var st = (Map<String, Object>) o;
            Integer i = slots.get(st.get("name"));
            if (i != null) {
                var check = items.get(i);
                if (sev((String) st.get("status")) > sev((String) check.get("status"))) {
                    check.put("status", st.get("status"));
                    if (st.get("url") != null) {
                        check.put("url", st.get("url"));
                    } else {
                        check.remove("url");
                    }
                }
                check.put("required", Boolean.TRUE.equals(check.get("required")) || Boolean.TRUE.equals(st.get("required")));
            } else {
                slots.put((String) st.get("name"), items.size());
                items.add(new LinkedHashMap<>(st));
            }
        }
        boolean requiredKnown = items.isEmpty() ? Boolean.TRUE.equals(previous.get("requiredKnown")) : items.stream().allMatch(c -> requiredNames.contains(c.get("name")));
        return PrSnapshot.checksFromItems(items, requiredKnown);
    }

    private static int sev(String status) {
        return switch (status) {
            case "failed" -> 2;
            case "pending" -> 1;
            default -> 0;
        };
    }

    @SuppressWarnings("unchecked")
    static Set<String> knownRequired(Map<String, Object> s) {
        if (s.get("requiredCheckNames") instanceof List<?> l) {
            var out = new TreeSet<String>();
            l.forEach(x -> out.add((String) x));
            return out;
        }
        var checks = (Map<String, Object>) ((Map<?, ?>) s.get("requirements")).get("checks");
        var out = new TreeSet<String>();
        if (Boolean.TRUE.equals(checks.get("requiredKnown"))) {
            for (Object i : (List<?>) checks.get("items")) {
                out.add((String) ((Map<?, ?>) i).get("name"));
            }
        }
        return out;
    }

    // ---- last-known values -----------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static Map<String, Object> req(Map<String, Object> s) {
        return (Map<String, Object>) s.get("requirements");
    }

    static String knownMergeState(Object status) {
        return status instanceof String s && !s.equals("UNKNOWN")
                ? s
                : null;
    }

    static boolean recomputing(Map<String, Object> s) {
        var r = req(s);
        return r.get("mergeable") == null || knownMergeState(r.get("mergeStateStatus")) == null;
    }

    static boolean hasConflictsKnown(Map<String, Object> s) {
        return Boolean.TRUE.equals(req(s).get("hasConflicts")) || (Boolean.TRUE.equals(s.get("hasConflictsLastKnown")) && recomputing(s));
    }

    static String blockedReasonKnown(Map<String, Object> s) {
        Object r = req(s).get("mergeBlockedReason");
        if (r instanceof String reason) {
            return reason;
        }
        return recomputing(s) && s.get("mergeBlockedReasonLastKnown") instanceof String l
                ? l
                : null;
    }

    static Boolean mergeableKnown(Map<String, Object> s) {
        Object v = req(s).get("mergeable");
        return v instanceof Boolean b
                ? b
                : s.get("mergeableLastKnown") instanceof Boolean l ? l : null;
    }

    static String mergeStateKnown(Map<String, Object> s) {
        String k = knownMergeState(req(s).get("mergeStateStatus"));
        return k != null
                ? k
                : s.get("mergeStateStatusLastKnown") instanceof String l ? l : null;
    }

    static Boolean updateRequiredKnown(Map<String, Object> s) {
        Object v = req(s).get("branchUpdateRequired");
        return v instanceof Boolean b
                ? b
                : s.get("branchUpdateRequiredLastKnown") instanceof Boolean l ? l : null;
    }

    static Long unresolvedKnown(Map<String, Object> s) {
        Object v = ((Map<?, ?>) req(s).get("threads"))
                .get("unresolved");
        return v instanceof Long l
                ? l
                : s.get("unresolvedThreadsLastKnown") instanceof Long k ? k : null;
    }

    /** {@code carry_last_known}. */
    static void carryLastKnown(Map<String, Object> s, Map<String, Object> previous) {
        var r = req(s);
        boolean recomputing = recomputing(s);
        for (String k : List.of("branchUpdateRequiredLastKnown", "unresolvedThreadsLastKnown", "mergeableLastKnown",
                "mergeStateStatusLastKnown", "hasConflictsLastKnown", "mergeBlockedReasonLastKnown")) {
            s.remove(k);
        }
        if (previous == null) {
            return;
        }
        if (r.get("branchUpdateRequired") == null && updateRequiredKnown(previous) != null) {
            s.put("branchUpdateRequiredLastKnown", updateRequiredKnown(previous));
        }
        if (((Map<?, ?>) r.get("threads")).get("unresolved") == null && unresolvedKnown(previous) != null) {
            s.put("unresolvedThreadsLastKnown", unresolvedKnown(previous));
        }
        if (r.get("mergeable") == null && mergeableKnown(previous) != null) {
            s.put("mergeableLastKnown", mergeableKnown(previous));
        }
        if (knownMergeState(r.get("mergeStateStatus")) == null && mergeStateKnown(previous) != null) {
            s.put("mergeStateStatusLastKnown", mergeStateKnown(previous));
        }
        if (recomputing && hasConflictsKnown(previous)) {
            s.put("hasConflictsLastKnown", true);
        }
        if (recomputing && blockedReasonKnown(previous) != null) {
            s.put("mergeBlockedReasonLastKnown", blockedReasonKnown(previous));
        }
    }

    // ---- change lines (harness v1) ---------------------------------------------------------

    static String describe(Object v) {
        return v == null ? "unknown" : String.valueOf(v);
    }

    static String signed(long d) {
        return d > 0 ? "+" + d : Long.toString(d);
    }

    static String plural(long n) {
        return n == 1 ? "" : "s";
    }

    static String shortSha(String sha) {
        return sha.codePointCount(0, sha.length()) <= 8 ? sha : sha.substring(0, sha.offsetByCodePoints(0, 8));
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> items(Map<String, Object> s) {
        return (List<Map<String, Object>>) ((Map<?, ?>) req(s).get("checks"))
                .get("items");
    }

    static String checkRunLink(Map<String, Object> s, Map<String, Object> check) {
        if (!(check.get("url") instanceof String url) || !(s.get("statusChecks") instanceof List<?> statuses)) {
            return null;
        }
        for (Object o : statuses) {
            var st = (Map<?, ?>) o;
            if (check.get("name").equals(st.get("name")) && url.equals(st.get("url"))) {
                return null;
            }
        }
        return url;
    }

    /** {@code is_new_check_run}. */
    static boolean newCheckRun(String before, String after) {
        String[] a = before == null ? null : PrSnapshot.checkRunId(before);
        String[] b = after == null ? null : PrSnapshot.checkRunId(after);
        return a != null
                && b != null
                && a[0].equals(b[0])
                && !a[1].equals(b[1]);
    }

    /** {@code diff_checks}. */
    static List<String> diffChecks(Map<String, Object> old, Map<String, Object> neu) {
        var out = new ArrayList<String>();
        if ((Boolean.TRUE.equals(old.get("checksSeedPending")) && Objects.equals(old.get("headSha"), neu.get("headSha"))) || Boolean.TRUE.equals(neu.get("checksUnobserved"))) {
            return out;
        }
        var oldReq = knownRequired(old);
        var newReq = knownRequired(neu);
        var before = new HashMap<Object, Map<String, Object>>();
        for (var c : items(old)) {
            before.put(c.get("name"), c);
        }
        for (var c : items(neu)) {
            var prev = before.get(c.get("name"));
            String status = (String) c.get("status");
            if (prev == null) {
                if (!status.equals("passed") && !status.equals("skipped")) {
                    out.add("check started: " + c.get("name") + " (" + status + ")");
                }
                continue;
            }
            String ps = (String) prev.get("status");
            if (!ps.equals(status) && !((status.equals("passed") || status.equals("skipped")) && ps.equals("pending"))) {
                out.add("check "
                        + c.get("name")
                        + ": "
                        + ps
                        + " → "
                        + status);
            }
            if (ps.equals("failed") && status.equals("failed") && newCheckRun(checkRunLink(old, prev), checkRunLink(neu, c))) {
                out.add("check " + c.get("name") + " is still failing on a new run");
            }
            if (oldReq.contains(c.get("name")) && newReq.contains(c.get("name")) && !prev.get("required").equals(c.get("required"))) {
                out.add("check "
                        + c.get("name")
                        + " is "
                        + (Boolean.TRUE.equals(c.get("required")) ? "now" : "no longer")
                        + " required to merge");
            }
        }
        var after = new HashSet<Object>();
        for (var c : items(neu)) {
            after.add(c.get("name"));
        }
        for (var c : items(old)) {
            if (!after.contains(c.get("name"))) {
                out.add("check removed: " + c.get("name"));
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> latestReviews(Map<String, Object> s) {
        return (List<Map<String, Object>>) ((Map<?, ?>) req(s).get("approvals"))
                .get("latestReviews");
    }

    /** {@code diff_latest_reviews}. */
    static List<String> diffReviews(Map<String, Object> old, Map<String, Object> neu) {
        var out = new ArrayList<String>();
        var before = latestReviews(old);
        var after = latestReviews(neu);
        if (before == null || after == null) {
            return out;
        }
        String head = neu.get("headSha") instanceof String h && !h.isEmpty()
                ? h
                : null;
        for (int i = after.size() - 1; i >= 0; i--) {
            var review = after.get(i);
            Map<String, Object> prior = null;
            for (var b : before) {
                if (b.get("reviewer").equals(review.get("reviewer"))) {
                    prior = b;
                    break;
                }
            }
            String state = ((String) review.get("state")).replace('_', ' ');
            String commit = (String) review.get("commitSha");
            Object onHead = review.get("onCurrentHead");
            if (prior == null || !prior.get("submittedAt").equals(review.get("submittedAt"))) {
                String place;
                if (commit != null && Boolean.TRUE.equals(onHead)) {
                    place = " on " + shortSha(commit) + " (current head)";
                } else if (commit != null && Boolean.FALSE.equals(onHead)) {
                    place = " on "
                            + shortSha(commit)
                            + " (older commit; head is "
                            + (head == null ? "unknown" : shortSha(head))
                            + ")";
                } else if (commit != null) {
                    place = " on " + shortSha(commit);
                } else {
                    place = "";
                }
                out.add("new review from " + review.get("reviewer") + ": " + state + place);
            } else if ((review.get("state").equals("approved") || review.get("state").equals("changes_requested"))
                    && Boolean.FALSE.equals(onHead)
                    && !Boolean.FALSE.equals(prior.get("onCurrentHead"))
                    && commit != null
                    && head != null) {
                out.add(review.get("reviewer")
                        + "'s latest review ("
                        + state
                        + ") is on an older commit "
                        + shortSha(commit)
                        + "; head is "
                        + shortSha(head));
            }
        }
        return out;
    }

    /** {@code checks_completed}. */
    static String checksCompleted(long total, long passed, long failed,
            List<String> skipped) {
        if (failed == 0 && skipped.isEmpty()) {
            return "all checks passed (" + total + ")";
        }
        var line = new StringBuilder("all checks completed: " + passed + " passed");
        if (failed > 0 || skipped.isEmpty()) {
            line.append(", ")
                .append(failed)
                .append(" failed");
        }
        if (!skipped.isEmpty()) {
            line.append(", ")
                .append(skipped.size())
                .append(" skipped (")
                .append(String.join(", ", skipped))
                .append(")");
        }
        return line.toString();
    }

    static long num(Object v) {
        return v instanceof Number n ? n.longValue() : 0;
    }

    /** Harness v1 {@code pr_diff_lines}. */
    @SuppressWarnings("unchecked")
    static List<String> diff(Map<String, Object> old, Map<String, Object> neu) {
        var changes = new ArrayList<String>();
        var o = req(old);
        var n = req(neu);
        if (!o.get("state").equals(n.get("state"))) {
            changes.add("state: " + o.get("state") + " → " + n.get("state"));
        }
        if (!o.get("isDraft").equals(n.get("isDraft"))) {
            changes.add(Boolean.TRUE.equals(n.get("isDraft")) ? "marked as draft" : "marked ready for review");
        }
        if (!Objects.equals(old.get("headSha"), neu.get("headSha"))) {
            String sha = neu.get("headSha") instanceof String h ? h : "unknown";
            changes.add("new commits pushed (head is now " + shortSha(sha) + ")");
        }
        var oa = (Map<String, Object>) o.get("approvals");
        var na = (Map<String, Object>) n.get("approvals");
        if (!oa.get("decision").equals(na.get("decision"))) {
            changes.add("review decision: " + oa.get("decision") + " → " + na.get("decision"));
        }
        if (num(oa.get("have")) != num(na.get("have"))) {
            String verb = num(na.get("have")) > num(oa.get("have")) ? "new approval" : "approval withdrawn";
            changes.add(verb
                    + " ("
                    + num(oa.get("have"))
                    + " → "
                    + num(na.get("have"))
                    + " approving)");
        }
        if (num(oa.get("changesRequested")) != num(na.get("changesRequested"))) {
            changes.add("changes-requested reviews: " + num(oa.get("changesRequested")) + " → " + num(na.get("changesRequested")));
        }
        if (!Objects.equals(oa.get("needed"), na.get("needed"))) {
            changes.add("required approvals: " + describe(oa.get("needed")) + " → " + describe(na.get("needed")));
        }
        changes.addAll(diffReviews(old, neu));
        long oc = num(old.get("conversationCount"));
        long nc = num(neu.get("conversationCount"));
        if (oc != nc) {
            long d = nc - oc;
            changes.add(signed(d)
                    + " conversation comment"
                    + plural(Math.abs(d))
                    + " ("
                    + nc
                    + " total)");
        }
        long orc = num(old.get("reviewCommentCount"));
        long nrc = num(neu.get("reviewCommentCount"));
        if (orc != nrc) {
            long d = nrc - orc;
            changes.add(signed(d)
                    + " review comment"
                    + plural(Math.abs(d))
                    + " ("
                    + nrc
                    + " total)");
        }
        Long ub = unresolvedKnown(old);
        Long ua = unresolvedKnown(neu);
        if (ub != null && ua != null && !ub.equals(ua)) {
            changes.add((ua < ub ? "thread(s) resolved" : "thread(s) unresolved/opened")
                    + ": "
                    + ub
                    + " → "
                    + ua
                    + " unresolved");
        } else if (ub == null && ua != null) {
            changes.add("review threads readable again: " + ua + " unresolved");
        }
        changes.addAll(diffChecks(old, neu));
        var oChecks = (Map<String, Object>) o.get("checks");
        var nChecks = (Map<String, Object>) n.get("checks");
        boolean sameHead = Objects.equals(old.get("headSha"), neu.get("headSha"));
        if ((!Boolean.TRUE.equals(old.get("checksSeedPending")) || !sameHead)
                && !Boolean.TRUE.equals(neu.get("checksUnobserved"))
                && (num(oChecks.get("pending")) > 0 || Boolean.TRUE.equals(old.get("checksUnobserved")))
                && num(nChecks.get("pending")) == 0
                && num(nChecks.get("total")) > 0) {
            var skipped = new ArrayList<String>();
            for (var c : items(neu)) {
                if ("skipped".equals(c.get("status"))) {
                    skipped.add((String) c.get("name"));
                }
            }
            changes.add(checksCompleted(num(nChecks.get("total")), num(nChecks.get("passed")), num(nChecks.get("failed")),
                    skipped));
        }
        if (n.get("checksNotStarted") instanceof Map<?, ?> stall) {
            String sha = (String) stall.get("headSha");
            boolean flagged = (o.get("checksNotStarted") instanceof Map<?, ?> os && sha.equals(os.get("headSha")))
                    || sha.equals(old.get("checksNotStartedDelivered"))
                    || sha.equals(neu.get("checksNotStartedDelivered"));
            if (!flagged) {
                changes.add("no checks reported for head "
                        + shortSha(sha)
                        + " after "
                        + stall.get("thresholdMinutes")
                        + "+ min — CI may never have started; push again (e.g. an empty commit) or rebase to trigger it "
                        + "(expected only if the required checks are path-filtered or run only in the merge queue)");
            }
        }
        boolean mergeStateKnown = knownMergeState(n.get("mergeStateStatus")) != null;
        boolean recomputing = recomputing(neu);
        boolean conflicts = hasConflictsKnown(neu);
        if (hasConflictsKnown(old) != conflicts && (conflicts || !recomputing)) {
            changes.add(conflicts ? "merge conflicts appeared" : "merge conflicts resolved");
        }
        Boolean bu = updateRequiredKnown(old);
        Boolean au = updateRequiredKnown(neu);
        String update = null;
        if (Boolean.FALSE.equals(bu) && Boolean.TRUE.equals(au)) {
            update = "forge now requires a branch update before merging";
        } else if (Boolean.TRUE.equals(bu) && Boolean.FALSE.equals(au)) {
            update = "forge no longer requires a branch update before merging";
        } else if (bu == null && Boolean.TRUE.equals(au)) {
            update = "forge branch-update requirement available: required before merging";
        } else if (bu == null && Boolean.FALSE.equals(au)) {
            update = "forge branch-update requirement available: not required";
        }
        if (update != null) {
            changes.add(update);
        }
        if (!Objects.equals(o.get("isInMergeQueue"), n.get("isInMergeQueue"))) {
            changes.add(Boolean.TRUE.equals(n.get("isInMergeQueue")) ? "entered the merge queue" : "left the merge queue");
        }
        Object oe = o.get("mergeQueueEjection") instanceof Map<?, ?> e ? e.get("at") : null;
        Object ne = n.get("mergeQueueEjection") instanceof Map<?, ?> e ? e.get("at") : null;
        if (!Objects.equals(oe, ne) && n.get("mergeQueueEjection") instanceof Map<?, ?> e) {
            changes.add(e.get("reason") instanceof String reason ? "removed from the merge queue (" + reason.replace('_', ' ') + ")" : "removed from the merge queue");
        }
        Map<?, ?> beforeEntry = Boolean.TRUE.equals(o.get("isInMergeQueue")) && o.get("mergeQueue") instanceof Map<?, ?> m
                ? m
                : null;
        Map<?, ?> afterEntry = Boolean.TRUE.equals(n.get("isInMergeQueue")) && n.get("mergeQueue") instanceof Map<?, ?> m
                ? m
                : null;
        String was = beforeEntry == null ? null : (String) beforeEntry.get("state");
        String now = afterEntry == null ? null : (String) afterEntry.get("state");
        Object failedAfter = afterEntry == null ? null : afterEntry.get("failedCheck");
        Object failedBefore = beforeEntry == null ? null : beforeEntry.get("failedCheck");
        if ("unmergeable".equals(now)) {
            if (failedAfter instanceof Map<?, ?> check && (!"unmergeable".equals(was) || failedBefore == null)) {
                changes.add("merge queue entry is UNMERGEABLE because its merge-group CI failed, not because of a conflict: "
                        + mergeGroupFailure(check)
                        + ". Read that job's log and diagnose it first. The queue ejects the entry once its "
                        + "required checks finish; its branch is locked while queued, so to push a fix sooner remove it from the queue "
                        + "(GraphQL dequeuePullRequest). If the failure is infrastructure (a lost runner, a timeout, a flake), enqueue "
                        + "the same commit again; otherwise fix the branch, then enqueue it again");
            } else if (failedAfter == null && !"unmergeable".equals(was)) {
                changes.add("merge queue entry is UNMERGEABLE: the PR conflicts with an entry ahead of it and will not merge. Its branch " + "is locked while queued, so a push is rejected — remove it from the queue first (GraphQL dequeuePullRequest), " + "then git fetch origin and check the conflict is real: git merge-tree --write-tree <entry ahead's merge-group " + "branch origin/gh-readonly-queue/<base>/pr-<ahead>-<sha>, or origin/<base> when none is ahead> <this head>. If " + "that is clean the flag was stale: enqueue the same commit again; otherwise fix the branch, then enqueue it again");
            }
        } else if ("unmergeable".equals(was) && now != null) {
            changes.add("merge queue entry is no longer unmergeable (now " + now.replace('_', ' ') + ")");
        }
        Object nm = n.get("mergeable");
        if (nm != null && !nm.equals(mergeableKnown(old))) {
            changes.add("mergeable: " + describe(mergeableKnown(old)) + " → " + describe(nm));
        }
        if (mergeStateKnown && !Objects.equals(mergeStateKnown(old), n.get("mergeStateStatus"))) {
            String before = mergeStateKnown(old) != null
                    ? mergeStateKnown(old)
                    : o.get("mergeStateStatus") instanceof String st ? st : "unknown";
            changes.add("merge state: " + before + " → " + describe(n.get("mergeStateStatus")));
        }
        String blocked = blockedReasonKnown(neu);
        if (!Objects.equals(blockedReasonKnown(old), blocked) && (blocked != null || !recomputing)) {
            changes.add(blocked != null ? "merge blocked: " + blocked : "merge is no longer blocked");
        }
        changes.addAll(diffOverlappingPrs(o, n));
        return changes;
    }

    /** {@code merge_group_failure}. */
    static String mergeGroupFailure(Map<?, ?> check) {
        String conclusion = String.valueOf(check.get("conclusion"));
        String outcome = switch (conclusion) {
            case "failure" -> "failed";
            case "timed_out" -> "timed out";
            case "cancelled" -> "was cancelled";
            case "startup_failure" -> "failed to start";
            case "action_required" -> "needs action";
            case "error" -> "errored";
            default -> conclusion.replace('_', ' ');
        };
        return check.get("url") instanceof String url ? "`"
                + check.get("name")
                + "` "
                + outcome
                + " ("
                + url
                + ")"
                : "`" + check.get("name") + "` " + outcome;
    }

    // ---- checklist and wakes (review_wake.rs) ----------------------------------------------

    static String text(Object v) {
        return v instanceof String s
                ? s
                : v instanceof Number n ? n.toString() : "unknown";
    }

    /** {@code requirements_ready}. */
    @SuppressWarnings("unchecked")
    static boolean ready(Map<String, Object> r) {
        var checks = (Map<String, Object>) r.get("checks");
        var a = (Map<String, Object>) r.get("approvals");
        var t = (Map<String, Object>) r.get("threads");
        String decision = (String) a.get("decision");
        Object mss = r.get("mergeStateStatus");
        return "open".equals(r.get("state"))
                && !Boolean.TRUE.equals(r.get("isDraft"))
                && Boolean.TRUE.equals(r.get("mergeable"))
                && !Boolean.TRUE.equals(r.get("hasConflicts"))
                && !Boolean.TRUE.equals(r.get("isBehind"))
                && Boolean.FALSE.equals(r.get("branchUpdateRequired"))
                && r.get("mergeBlockedReason") == null
                && ((List<?>) checks.get("failingRequired")).isEmpty()
                && ((List<?>) checks.get("pendingRequired")).isEmpty()
                && !decision.equals("changes_requested")
                && !decision.equals("review_required")
                && !(decision.equals("none") && a.get("needed") != null && num(a.get("have")) < num(a.get("needed")))
                && !(!Long.valueOf(0).equals(t.get("unresolved")) && Boolean.TRUE.equals(t.get("resolutionRequired")))
                && !(mss instanceof String st && List.of("BLOCKED", "BEHIND", "DIRTY", "UNKNOWN").contains(st))
                && !Boolean.TRUE.equals(r.get("isInMergeQueue"));
    }

    /** Harness v1 {@code pr_checklist} ({@code review_wake::checklist}). */
    @SuppressWarnings("unchecked")
    static String checklist(Map<String, Object> s) {
        var r = (Map<String, Object>) Json.parse(Json.write(req(s)));
        if (Boolean.TRUE.equals(s.get("latestReviewsCarried"))) {
            ((Map<String, Object>) r.get("approvals")).remove("latestReviews");
        }
        String head = s.get("headSha") instanceof String h ? h : null;
        boolean isReady = ready(req(s));
        var lines = new ArrayList<String>();
        lines.add("state: " + text(r.get("state")));
        lines.add(head != null && !head.isEmpty()
                ? "head: " + shortSha(head) + " (checks below are for this commit)"
                : "head: unknown (cannot tell which commit the checks below are for)");
        var a = (Map<String, Object>) r.get("approvals");
        lines.add(a.get("needed") instanceof Long needed ? "approvals: "
                + text(a.get("decision"))
                + " ("
                + text(a.get("have"))
                + "/"
                + needed
                + " required)"
                : "approvals: "
                + text(a.get("decision"))
                + " ("
                + text(a.get("have"))
                + " approving)");
        if (a.get("changesRequested") instanceof Long n && n > 0) {
            lines.add("changes requested by " + n + " reviewer" + plural(n));
        }
        if (a.get("latestReviews") instanceof List<?> reviews && !reviews.isEmpty()) {
            var rendered = new ArrayList<String>();
            for (Object o : reviews) {
                var rv = (Map<?, ?>) o;
                var entry = new StringBuilder(text(rv.get("reviewer")) + " " + text(rv.get("state")).replace('_', ' '));
                if (rv.get("commitSha") instanceof String commit) {
                    entry.append(" on ").append(shortSha(commit));
                    if (Boolean.TRUE.equals(rv.get("onCurrentHead"))) {
                        entry.append(" (current head)");
                    } else if (Boolean.FALSE.equals(rv.get("onCurrentHead"))) {
                        entry.append(" (older commit)");
                    }
                }
                rendered.add(entry.toString());
            }
            lines.add("latest reviews: " + String.join("; ", rendered));
        }
        var c = (Map<String, Object>) r.get("checks");
        var skipped = new ArrayList<String>();
        if (c.get("items") instanceof List<?> its) {
            for (Object o : its) {
                if ("skipped".equals(((Map<?, ?>) o).get("status")) && ((Map<?, ?>) o).get("name") instanceof String nm) {
                    skipped.add(nm);
                }
            }
        }
        StringBuilder checks;
        if (List.of("passed", "failed", "pending", "total")
                .stream()
                .allMatch(k -> c.get(k) instanceof Number)) {
            checks = new StringBuilder("checks: "
                    + text(c.get("passed"))
                    + " passed, "
                    + text(c.get("failed"))
                    + " failed, "
                    + text(c.get("pending"))
                    + " pending"
                    + (skipped.isEmpty() ? "" : ", " + skipped.size() + " skipped")
                    + " (of "
                    + text(c.get("total"))
                    + ")");
        } else {
            checks = new StringBuilder("checks: unknown (check results unavailable)");
        }
        if (!skipped.isEmpty()) {
            checks.append("; skipped: ").append(String.join(", ", skipped));
        }
        for (String[] kl : new String[][] {{"failingRequired", "failing required"}, {"pendingRequired", "pending required"}}) {
            if (c.get(kl[0]) instanceof List<?> values && !values.isEmpty()) {
                checks.append("; ")
                      .append(kl[1])
                      .append(": ")
                      .append(String.join(", ", values.stream()
                              .map(String::valueOf)
                              .toList()));
            }
        }
        if (!Boolean.TRUE.equals(c.get("requiredKnown"))) {
            checks.append(" (required-check flags unavailable)");
        }
        lines.add(checks.toString());
        if (r.get("checksNotStarted") instanceof Map<?, ?> stall && stall.get("headSha") instanceof String sh) {
            lines.add("checks never started on head "
                    + shortSha(sh)
                    + " (none reported "
                    + text(stall.get("thresholdMinutes"))
                    + "+ min after its commit) — push again or rebase to trigger CI");
        }
        var t = (Map<String, Object>) r.get("threads");
        String count = t.get("unresolved") instanceof Long n ? n.toString() : "unknown (thread resolution state unreadable)";
        lines.add(Boolean.TRUE.equals(t.get("resolutionRequired")) ? "unresolved threads: " + count + " (resolution required to merge)" : "unresolved threads: " + count);
        if (Boolean.TRUE.equals(r.get("hasConflicts"))) {
            lines.add("merge conflicts present");
        }
        var anc = (Map<?, ?>) r.get("ancestry");
        if (anc != null && "known".equals(anc.get("status")) && anc.get("behindBy") instanceof Long behind) {
            String line = "branch ancestry: "
                    + behind
                    + " commit"
                    + (behind == 1 ? "" : "s")
                    + " behind base";
            lines.add(behind > 0 && isReady
                    ? line + " (behind but mergeable)"
                    : line);
        } else {
            lines.add("branch ancestry: unknown");
        }
        lines.add(Boolean.TRUE.equals(r.get("branchUpdateRequired"))
                ? "forge requires a branch update before merging"
                : Boolean.FALSE.equals(r.get("branchUpdateRequired")) ? "forge branch-update requirement: not required" : "forge branch-update requirement: unknown");
        if (Boolean.TRUE.equals(r.get("isInMergeQueue"))) {
            var mq = r.get("mergeQueue") instanceof Map<?, ?> m ? m : Map.of();
            boolean unmergeable = "unmergeable".equals(mq.get("state"));
            if (unmergeable
                    && mq.get("failedCheck") instanceof Map<?, ?> check
                    && check.get("name") instanceof String
                    && check.get("conclusion") instanceof String) {
                lines.add("in merge queue, but the entry is UNMERGEABLE (merge-group CI failed: " + mergeGroupFailure(check) + ") — diagnose that job; re-enqueue the same commit if it was infrastructure, else dequeue and fix the branch first");
            } else if (unmergeable) {
                lines.add("in merge queue, but the entry is UNMERGEABLE (conflicts with an entry ahead) — dequeue it, merge-tree this " + "head against the entry ahead's merge-group branch (or origin/<base>); re-enqueue the same commit if clean, " + "else fix the branch first");
            } else {
                lines.add("in merge queue");
            }
        }
        if (r.get("overlappingPrs") instanceof List<?> overlaps && !overlaps.isEmpty()) {
            var shown = new ArrayList<String>();
            for (Object o : overlaps.subList(0, Math.min(PrOverlap.OVERLAPS_SHOWN, overlaps.size()))) {
                var m = (Map<?, ?>) o;
                long files = m.get("sharedFiles") instanceof Number x ? x.longValue() : 0;
                String queue = Boolean.TRUE.equals(m.get("isInMergeQueue"))
                        ? (m.get("mergeQueuePosition") instanceof Number p && p.longValue() > 0
                                ? ", in merge queue at position " + p.longValue()
                                : ", in merge queue")
                        : "";
                shown.add("#"
                        + m.get("number")
                        + " ("
                        + files
                        + " file"
                        + (files == 1 ? "" : "s")
                        + queue
                        + ")");
            }
            if (overlaps.size() > PrOverlap.OVERLAPS_SHOWN) {
                shown.add("+" + (overlaps.size() - PrOverlap.OVERLAPS_SHOWN) + " more");
            }
            lines.add("overlapping open PRs: " + String.join(", ", shown));
        }
        if (r.get("mergeBlockedReason") instanceof String reason) {
            lines.add("blocked: " + reason);
        }
        if (!Boolean.TRUE.equals(r.get("rulesKnown"))) {
            lines.add("(branch rules unreadable — approval/thread requirements unknown)");
        }
        return String.join("\n",
                lines.stream()
                     .map(l -> "- " + l)
                     .toList());
    }

    static String changeWake(Row m, List<String> changes, Map<String, Object> s) {
        String bullets = String.join("\n",
                changes.stream()
                       .map(c -> "- " + c)
                       .toList());
        return "[PR monitor "
                + m.label()
                + "] "
                + changes.size()
                + " change"
                + (changes.size() == 1 ? "" : "s")
                + " detected on \""
                + s.get("title")
                + "\" ("
                + s.get("url")
                + "):\n"
                + bullets
                + "\n\nWhere the PR stands now:\n"
                + checklist(s);
    }

    static String terminalWake(Row m, List<String> changes, Map<String, Object> s) {
        String outcome = "merged".equals(req(s).get("state")) ? "was MERGED" : "was CLOSED without merging";
        var body = new StringBuilder("[PR monitor "
                + m.label()
                + "] \""
                + s.get("title")
                + "\" "
                + outcome
                + " ("
                + s.get("url")
                + ").\n\nMonitoring has STOPPED — this monitor is retired and will not report again.");
        if (!changes.isEmpty()) {
            body.append("\n\nChanges since the last report:\n").append(String.join("\n",
                    changes.stream()
                           .map(c -> "- " + c)
                           .toList()));
        }
        return body.toString();
    }

    // ---- registration ----------------------------------------------------------------------

    private String[] resolveRepo(String workspaceId, String repo) {
        if (repo != null) {
            String t = SkillService.rustTrim(repo);
            int slash = t.indexOf('/');
            if (slash <= 0 || slash == t.length() - 1 || t.indexOf('/', slash + 1) >= 0) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: repo must be an \"owner/name\" slug, got `" + repo + "`", null);
            }
            return new String[] {t.substring(0, slash), t.substring(slash + 1)};
        }
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElseThrow(() -> RpcException.internal("No active PR"));
        if (w.str("repository_owner") == null || w.str("repository_name") == null) {
            throw RpcException.internal("No active PR");
        }
        return new String[] {w.str("repository_owner"), w.str("repository_name")};
    }

    /** {@code OVERLAP_LISTING_TIMEOUT}. */
    static final long OVERLAP_LISTING_TIMEOUT_SECONDS = 15;

    @SuppressWarnings("unchecked")
    private Map<String, Object> read(String owner, String name, long number,
            Map<String, Object> previous) {
        return read(owner, name, number, previous, null);
    }

    /**
     * A monitor read through the shared PR cache: a full read stored for the
     * on-demand readers, or (in a sweep) the read a sibling monitor of the same
     * PR already made since {@code sweepStart}. A rate-limited read opens the
     * global pause.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> read(String owner, String name, long number,
            Map<String, Object> previous, Instant sweepStart) {
        Read read;
        GitHub gh = GitHub.open(secrets);
        var listingRead = new CompletableFuture<Listing>();
        Thread.ofVirtual().start(() -> {
            try {
                listingRead.complete(PrOverlap.listing(gh, owner, name));
            } catch (RuntimeException e) {
                listingRead.complete(null);
            }
        });
        try {
            Read shared = sweepStart == null ? null : PrSnapshot.cachedWithin(owner, name, number,
                    Duration.between(sweepStart, Instant.now()).plusMillis(1));
            read = shared != null ? shared : PrSnapshot.refresh(gh, owner, name, number);
        } catch (ScError e) {
            if (e.kind == Kind.RATE_LIMITED) {
                ForgeRateLimit.GATE.pauseFor(gh, e.getMessage());
            }
            throw GitHub.toRpc(e);
        }
        var snap = materialize(read, previous, Instant.now());
        // Overlapping open PRs (intentd 91c77f0fa): the marks are baseline evidence, read at registration
        // and on each poll of an open PR. An unknown listing keeps the previous set; a poll keeps every
        // previous overlap the read cannot rule out (carry).
        var req = (Map<String, Object>) snap.get("requirements");
        List<Mark> prevMarks = previous == null || !(previous.get("requirements") instanceof Map<?, ?> pr)
                ? null
                : PrOverlap.marksOf(pr.get("overlappingPrs"));
        List<Mark> marks = prevMarks;
        String state = String.valueOf(req.get("state"));
        if (!state.equals("merged") && !state.equals("closed")) {
            Listing listing;
            try {
                listing = listingRead.get(OVERLAP_LISTING_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (Exception e) {
                listing = null;
            }
            var overlaps = listing == null ? null : PrOverlap.compute(listing, number,
                    read.pr().targetBranch());
            if (overlaps != null) {
                marks = previous == null ? overlaps.marks() : PrOverlap.carry(prevMarks, overlaps);
            }
        }
        if (marks != null) {
            req.put("overlappingPrs", PrOverlap.wireMarks(marks));
        }
        return snap;
    }

    /**
     * {@code diff_overlapping_prs}: one line per open PR that newly edits this
     * PR's files (most shared files first, at most three, then a count). Only
     * PRs new against a known set report: an ending overlap is quiet.
     */
    static List<String> diffOverlappingPrs(Map<String, Object> o, Map<String, Object> n) {
        var before = PrOverlap.marksOf(o.get("overlappingPrs"));
        var after = PrOverlap.marksOf(n.get("overlappingPrs"));
        var lines = new ArrayList<String>();
        if (before == null || after == null) {
            return lines;
        }
        var added = after.stream()
                         .filter(a -> before.stream().noneMatch(b -> b.number() == a.number()))
                         .toList();
        for (var a : added.subList(0, Math.min(PrOverlap.OVERLAPS_SHOWN, added.size()))) {
            String queue = Boolean.TRUE.equals(a.isInMergeQueue())
                    ? (a.mergeQueuePosition() != null && a.mergeQueuePosition() > 0
                            ? " (in merge queue at position " + a.mergeQueuePosition() + ")"
                            : " (in merge queue)")
                    : "";
            lines.add("new overlapping open PR #"
                    + a.number()
                    + queue
                    + " also edits "
                    + a.sharedFiles()
                    + " file"
                    + (a.sharedFiles() == 1 ? "" : "s")
                    + " this PR edits — rebase onto it, coordinate, or wait before enqueueing");
        }
        if (added.size() > PrOverlap.OVERLAPS_SHOWN) {
            lines.add("+" + (added.size() - PrOverlap.OVERLAPS_SHOWN) + " more new overlapping open PRs");
        }
        return lines;
    }

    /**
     * Who holds the workspace's active monitor on a PR when it is not the caller
     * ({@code PrMonitorHolder}): a live agent (refused), an agent that can no
     * longer receive wakes (orphaned: adoptable), or the caller's direct
     * sub-agent that has settled (parent takeover).
     */
    private record Holder(String kind, Row owner, Map<String, Object> refusal) {}

    private static boolean terminalStatus(Object status) {
        return List.of("Completed", "error", "deleted").contains(status);
    }

    private Map<String, Object> session(String agentId) {
        var r = store.tx(db -> store.rows(db, "SELECT id, name, status, parent_agent_id, retired_at, task_note_id, workspace_id FROM agent_session WHERE id = ?", agentId));
        return r.isEmpty() ? null : r.getFirst();
    }

    /** {@code pr_monitor_holder} / {@code classify_pr_monitor_holder}. */
    private Holder holder(String workspaceId, String agentId, String owner,
                          String name, long number) {
        var held = rows("SELECT * FROM pr_monitor WHERE workspace_id = ? AND repo_owner = ? COLLATE NOCASE AND repo_name = ? " + "COLLATE NOCASE AND pr_number = ? AND state = 'active'",
                workspaceId, owner, name, number);
        if (held.isEmpty() || held.getFirst()
                .agentId()
                .equals(agentId)) {
            return null;
        }
        Row o = held.getFirst();
        var sess = session(o.agentId());
        if (sess == null || sess.get("retired_at") != null || terminalStatus(sess.get("status"))) {
            return new Holder("orphaned", o, null);
        }
        boolean child = agentId.equals(sess.get("parent_agent_id"));
        if (child && childSettled(sess)) {
            return new Holder("settled", o, null);
        }
        String ownerName = sess.get("name") instanceof String n && !n.isBlank()
                ? n
                : null;
        return new Holder("live", o, refusal(o, ownerName, child, subAgentBranch(sess, agentId)));
    }

    /**
     * {@code pr_monitor_child_settled}: its task is complete or cancelled, or it
     * sits idle with nothing pending but PR monitors.
     */
    private boolean childSettled(Map<String, Object> child) {
        if (child.get("task_note_id") instanceof String taskId) {
            var note = store.tx(db -> store.findNote(db, (String) child.get("workspace_id"), taskId));
            TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
            if (task != null && List.of("complete", "cancelled").contains(task.status())) {
                return true;
            }
        }
        String id = (String) child.get("id");
        if (!"idle".equals(child.get("status")) || agents.runtime.isBusy(id)) {
            return false;
        }
        return agents.runtime.watches == null || !agents.runtime.watches.waitingBesidesPrMonitors(id);
    }

    /**
     * {@code sub_agent_branch}: when {@code owner} is the caller's sub-agent at
     * any depth, the agent to watch — the caller's direct child on the owner's
     * parent chain, or the highest live agent below a finished hop. Null
     * otherwise.
     */
    private String subAgentBranch(Map<String, Object> owner, String caller) {
        String watch = (String) owner.get("id");
        boolean chainLive = true;
        Object parent = owner.get("parent_agent_id");
        for (int i = 0; i < 16; i++) {
            if (!(parent instanceof String next)) {
                return null;
            }
            if (next.equals(caller)) {
                return watch;
            }
            var sess = session(next);
            if (sess == null) {
                return null;
            }
            chainLive &= sess.get("retired_at") == null && !terminalStatus(sess.get("status"));
            parent = sess.get("parent_agent_id");
            if (chainLive) {
                watch = next;
            }
        }
        return null;
    }

    /** {@code sub_agent_report_instruction}. */
    static String subAgentReportInstruction(String label, String ownerDisplay, String watchAgent) {
        return label + " is monitored by your sub-agent " + ownerDisplay + ". Do not monitor or poll this PR yourself (no ws.pr.monitor, no hook polling ws.pr.snapshot): ask the sub-agent to report when the PR is approved and green (ws.agent.send, or say so when delegating) and ws.agent.watch(\"" + watchAgent + "\"); its report wakes you.";
    }

    private static String ownerDisplay(Row owner, String name) {
        return name == null ? owner.agentId() : name + " (" + owner.agentId() + ")";
    }

    /**
     * {@code pr_monitor_start_op}: register, re-arm the caller's own monitor,
     * or adopt an orphaned one.
     */
    synchronized Map<String, Object> start(String workspaceId, String agentId, long prNumber,
            String repo) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElseThrow(() -> RpcException.internal("No active PR"));
        if (w.flag("plain_folder")) {
            throw new RpcException(RpcException.INVALID_PARAMS, "PR monitoring is not available in plain-folder workspaces",
                    Map.of("code", "plain-folder"));
        }
        String[] slug = resolveRepo(workspaceId, repo);
        var existing = rows("SELECT * FROM pr_monitor WHERE agent_id = ? AND repo_owner = ? COLLATE NOCASE AND repo_name = ? COLLATE NOCASE " + "AND pr_number = ? AND state = 'active'",
                agentId, slug[0], slug[1], prNumber);
        Holder holder = null;
        if (existing.isEmpty()) {
            holder = holder(workspaceId, agentId, slug[0], slug[1], prNumber);
            if (holder != null && holder.kind().equals("live")) {
                return holder.refusal();
            }
            long active = rows("SELECT * FROM pr_monitor WHERE agent_id = ? AND state = 'active'", agentId).size();
            long cap = maxPerAgent();
            if (active >= cap) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: pr.monitor: agent already monitors " + active + " PRs (max " + cap + "); configure prMonitor.maxPerAgent (1–100) for a larger inventory",
                        null);
            }
        }
        // The registration read; a forge rate limit defers it (the row is kept without a baseline and the first
        // post-pause poll adopts the PR's state then) instead of failing the registration.
        Map<String, Object> baseline = null;
        boolean gateOpen = true;
        if (ForgeRateLimit.GATE.paused()) {
            try {
                gateOpen = ForgeRateLimit.GATE.maybeLift(GitHub.open(secrets));
            } catch (RuntimeException e) {
                gateOpen = false;
            }
        }
        if (gateOpen) {
            try {
                baseline = read(slug[0], slug[1], prNumber, null);
            } catch (RpcException e) {
                if (!(e.data() instanceof Map<?, ?> d && "rate-limited".equals(d.get("code")))) {
                    throw e;
                }
            }
        }
        boolean deferred = baseline == null;
        String now = Ids.now();
        String json = null;
        if (!deferred) {
            baseline.put("observedAt", now);
            json = Json.write(baseline);
        }
        String snap = json;
        String polledAt = deferred ? null : now;
        String error = deferred ? ForgeRateLimit.GATE.pauseError() : null;
        String id;
        String adoptedFrom = null;
        Row transferred = null;
        if (!existing.isEmpty()) {
            id = existing.getFirst().monitorId();
            store.tx(db -> store.exec(db, "UPDATE pr_monitor SET last_snapshot = ?, baseline_snapshot = ?, pending_changes = '[]', " + "pending_since = NULL, last_change_at = NULL, last_polled_at = ?, last_error = ?, updated_at = ? WHERE monitor_id = ?",
                    snap, snap, polledAt, error, now, id));
        } else if (holder != null) {
            // Adoption (intent-hq/intent#5079) or parent takeover: the same row re-parented and re-armed.
            Row o = holder.owner();
            int n = store.tx(
                    db -> store.exec(
                            db,
                            "UPDATE pr_monitor SET agent_id = ?, last_snapshot = ?, baseline_snapshot = ?, pending_changes = '[]', " + "pending_since = NULL, last_change_at = NULL, last_polled_at = ?, last_error = ?, updated_at = ? " + "WHERE monitor_id = ? AND agent_id = ? AND state = 'active'",
                            agentId,
                            snap,
                            snap,
                            polledAt,
                            error,
                            now,
                            o.monitorId(),
                            o.agentId()));
            if (n == 0) {
                throw RpcException.internal("pr.monitor: registration raced a concurrent monitor mutation; retry");
            }
            id = o.monitorId();
            adoptedFrom = o.agentId();
            if (holder.kind().equals("settled")) {
                transferred = o;
            }
        } else {
            id = UUID.randomUUID().toString();
            store.tx(
                    db -> store.exec(
                            db,
                            "INSERT INTO pr_monitor (monitor_id, workspace_id, agent_id, repo_owner, repo_name, pr_number, " + "state, last_snapshot, baseline_snapshot, pending_changes, last_polled_at, last_error, created_at, updated_at, "
                                    // intentd's qualified target, as its legacy GitHub writer records it, so intentd can poll the row too.
                                    + "target_provider, target_instance_base_url, target_project_path, target_kind, target_provenance, target_unresolved_reason) VALUES " + "(?, ?, ?, ?, ?, ?, 'active', ?, ?, '[]', ?, ?, ?, ?, 'github', 'https://github.com', ? || '/' || ?, 'pull-request', 'legacy-github-writer', NULL)",
                            id,
                            workspaceId,
                            agentId,
                            slug[0],
                            slug[1],
                            prNumber,
                            snap,
                            snap,
                            polledAt,
                            error,
                            now,
                            now,
                            slug[0],
                            slug[1]));
        }
        if (!deferred) {
            synchronized (pollLock) {
                lastPoll.put(id, System.currentTimeMillis());
            }
        } else {
            synchronized (pollLock) {
                lastPoll.remove(id);
            }
        }
        var m = get(id);
        if (existing.isEmpty()) {
            event("prMonitor:registered", m,
                    adoptedFrom == null ? null : Map.of("adoptedFrom", adoptedFrom));
        }
        if (transferred != null) {
            wake(transferred, "[PR monitor " + transferred.label() + "] Your parent agent (" + agentId + ") took over this monitor because your work had settled — it now receives the PR's wakes and this monitor will not report to you again. Do not re-register a monitor on this PR (ws.pr.monitor would be refused while your parent holds it); no other action is needed.",
                    "transferred", agentId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("monitor", wire(m));
        out.put("requirements", deferred ? null : req(baseline));
        String paused = ForgeRateLimit.GATE.pausedUntil();
        if (paused != null) {
            out.put("pausedUntil", paused);
        }
        if (adoptedFrom != null) {
            out.put("adoptedFrom", adoptedFrom);
        }
        return out;
    }

    /** {@code PrMonitorRefusal::to_wire}. */
    private Map<String, Object> refusal(Row owner, String name, boolean childOfCaller,
            String watchAgent) {
        String display = ownerDisplay(owner, name);
        String report = watchAgent == null ? null : subAgentReportInstruction(owner.label(), display, watchAgent);
        String instruction;
        if (childOfCaller && report != null) {
            instruction = report + " The sub-agent is still working and keeps the monitor (one monitor per PR per workspace). To take the monitor over later, retry ws.pr.monitor once the sub-agent settles — its task is complete or cancelled, or it is idle with nothing pending but this monitor (the ws.agent.watch delivers that as its monitoring-idle advisory): the retry adopts the monitor and the sub-agent is notified of the transfer. For a one-shot read of the PR's current state use ws.pr.snapshot. Only if you need the monitor now, ask the sub-agent to relinquish it via ws.pr.unmonitor.";
        } else if (report != null) {
            instruction = report + " One monitor per PR per workspace; for a one-shot read of the PR's current state use ws.pr.snapshot.";
        } else {
            instruction = owner.label()
                          + " is already monitored in this workspace by agent "
                          + display
                          + "; one monitor per PR per workspace. That agent receives the PR's wakes. Instead of registering a second monitor, use "
                          + "ws.agent.send to ask the owner either to relay the events you care about to you, or to relinquish the monitor via "
                          + "ws.pr.unmonitor so you can register your own; for a one-shot read of the PR's current state use ws.pr.snapshot. "
                          + "Retry ws.pr.monitor only after the owner cancels its monitor or finishes.";
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", false);
        out.put("refused", true);
        out.put("reason", "already-monitored");
        out.put("repo", owner.owner() + "/" + owner.name());
        out.put("prNumber", owner.prNumber());
        out.put("ownerAgentId", owner.agentId());
        out.put("monitorId", owner.monitorId());
        out.put("instruction", instruction);
        if (name != null) {
            out.put("ownerAgentName", name);
        }
        if (watchAgent != null) {
            out.put("watchAgentId", watchAgent);
        }
        return out;
    }

    /**
     * {@code pr_monitor_sub_agent_hint_op}: when a live sub-agent of {@code
     * caller} (any depth) holds the workspace's active monitor on the PR, the
     * owner and an instruction to watch the sub-agent instead of polling. Null
     * otherwise and on any lookup failure.
     */
    Map<String, Object> subAgentHint(String workspaceId, String caller, long prNumber,
            String repo) {
        try {
            String[] slug = resolveRepo(workspaceId, repo);
            var held = rows("SELECT * FROM pr_monitor WHERE workspace_id = ? AND repo_owner = ? COLLATE NOCASE AND repo_name = ? " + "COLLATE NOCASE AND pr_number = ? AND state = 'active'",
                    workspaceId, slug[0], slug[1], prNumber);
            if (held.isEmpty() || held.getFirst()
                    .agentId()
                    .equals(caller)) {
                return null;
            }
            Row o = held.getFirst();
            var sess = session(o.agentId());
            if (sess == null || sess.get("retired_at") != null || terminalStatus(sess.get("status"))) {
                return null;
            }
            String watch = subAgentBranch(sess, caller);
            if (watch == null) {
                return null;
            }
            String name = sess.get("name") instanceof String n && !n.isBlank()
                    ? n
                    : null;
            var hint = new LinkedHashMap<String, Object>();
            hint.put("repo", slug[0] + "/" + slug[1]);
            hint.put("prNumber", prNumber);
            hint.put("ownerAgentId", o.agentId());
            hint.put("monitorId", o.monitorId());
            hint.put("watchAgentId", watch);
            hint.put("instruction",
                    subAgentReportInstruction(o.label(), ownerDisplay(o, name), watch));
            if (name != null) {
                hint.put("ownerAgentName", name);
            }
            return hint;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code pr_monitor_stop_op}. */
    Map<String, Object> stop(String workspaceId, String agentId, long prNumber,
            String repo) {
        String[] slug = resolveRepo(workspaceId, repo);
        var existing = rows("SELECT * FROM pr_monitor WHERE agent_id = ? AND repo_owner = ? COLLATE NOCASE AND repo_name = ? COLLATE NOCASE " + "AND pr_number = ? AND state = 'active'",
                agentId, slug[0], slug[1], prNumber);
        if (existing.isEmpty()) {
            throw RpcException.notFound("not found: pr.unmonitor: no active monitor on " + slug[0] + "/" + slug[1] + "#" + prNumber);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("monitor",
                wire(cancel(workspaceId, existing.getFirst().monitorId(),
                        agentId)));
        return out;
    }

    /** {@code pr_monitor_list_op}. */
    Map<String, Object> list(String workspaceId, String agentId) {
        var monitors = agentId == null ? rows("SELECT * FROM pr_monitor WHERE workspace_id = ? ORDER BY created_at, monitor_id", workspaceId) : rows("SELECT * FROM pr_monitor WHERE agent_id = ? AND workspace_id = ? ORDER BY created_at, monitor_id",
                agentId, workspaceId);
        return Map.of("monitors",
                monitors.stream()
                        .map(m -> (Object) wire(m))
                        .toList());
    }

    /**
     * {@code pr_monitor_cancel}: a caller cancels its own; the app any (the
     * owner is told).
     */
    Row cancel(String workspaceId, String monitorId, String caller) {
        var m = get(monitorId);
        if (m == null || !m.workspaceId().equals(workspaceId)) {
            throw RpcException.notFound("not found: pr monitor " + monitorId + " not found");
        }
        if (caller != null && !caller.equals(m.agentId())) {
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: pr.unmonitor: monitor " + monitorId + " is owned by agent " + m.agentId() + " — you can only cancel your own monitors",
                    null);
        }
        if (!m.state().equals("active")) {
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: pr.unmonitor: monitor " + monitorId + " is not active", null);
        }
        String now = Ids.now();
        int n = store.tx(db -> store.exec(db, "UPDATE pr_monitor SET state = 'cancelled', updated_at = ? WHERE monitor_id = ? AND state = 'active'",
                now, monitorId));
        if (n == 0) {
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: pr.unmonitor: monitor " + monitorId + " is not active", null);
        }
        var done = get(monitorId);
        event("prMonitor:cancelled", done, null);
        if (caller == null) {
            wake(done, "[PR monitor " + done.label() + "] This monitor was cancelled from the app — it will not report again.", "cancelled");
        }
        return done;
    }

    /**
     * {@code pr_monitor_flush}: emit pending changes now ({@code check}:
     * re-poll first).
     */
    boolean flush(String workspaceId, String monitorId, boolean check) {
        var m = get(monitorId);
        if (m == null || !m.workspaceId().equals(workspaceId)) {
            throw RpcException.notFound("not found: pr monitor " + monitorId + " not found");
        }
        if (!m.state().equals("active")) {
            return false;
        }
        if (check) {
            synchronized (this) {
                pollOne(m, true);
            }
            return !get(monitorId)
                    .state()
                    .equals("active")
                    || lastFlushEmitted;
        }
        synchronized (this) {
            return emit(get(monitorId));
        }
    }

    private boolean lastFlushEmitted;

    // ---- polling ---------------------------------------------------------------------------

    /** The cadence last logged, so a change is logged once (never per tick). */
    private volatile long loggedCadence;

    /**
     * The due sweep ({@code sweep_pr_monitors} under {@code SweepScope::Due}):
     * while the global forge rate-limit pause holds (and the shared quota probe
     * does not lift it) nothing is polled; otherwise each distinct PR is
     * revisited on the effective interval — the poll cadence stretched by the
     * hourly request budget and by the share of the remaining forge quota —
     * at most {@link #fetchesPerTick} distinct PRs per tick, oldest first, and
     * sibling monitors of one PR share its read. Unpolled monitors still emit
     * their debounced changes.
     */
    void pollDue() {
        var active = rows("SELECT * FROM pr_monitor WHERE state = 'active' ORDER BY created_at, monitor_id");
        if (active.isEmpty()) {
            return;
        }
        long poll = pollSeconds();
        long now = System.currentTimeMillis();
        var lastOf = new HashMap<String, Long>();
        for (var m : active) {
            Long last;
            synchronized (pollLock) {
                last = lastPoll.get(m.monitorId());
            }
            if (last == null) {
                Instant polled = m.lastPolledAt() == null ? null : PrSnapshot.parseIso(m.lastPolledAt());
                last = polled == null ? 0L : polled.toEpochMilli();
            }
            lastOf.put(m.monitorId(), last);
        }
        var byKey = new LinkedHashMap<String, List<Row>>();
        for (var m : active) {
            String key = m.owner().toLowerCase(Locale.ROOT)
                    + "/"
                    + m.name().toLowerCase(Locale.ROOT)
                    + "#"
                    + m.prNumber();
            byKey.computeIfAbsent(key, k -> new ArrayList<>()).add(m);
        }
        GitHub gh = null;
        boolean deferred = false;
        if (ForgeRateLimit.GATE.paused()) {
            try {
                gh = GitHub.open(secrets);
                deferred = !ForgeRateLimit.GATE.maybeLift(gh);
            } catch (RuntimeException e) {
                deferred = true;
            }
        }
        long effective = poll;
        if (!deferred) {
            effective = effectiveInterval(byKey.size(), poll, hourlyBudget());
            Status st = null;
            try {
                if (gh == null) {
                    gh = GitHub.open(secrets);
                }
                st = ForgeRateLimit.GATE.probe(gh);
            } catch (RuntimeException e) {
                st = null;
            }
            long q = quotaCadence(byKey.size(), poll, st, quotaShare(),
                    Instant.now().getEpochSecond());
            if (q < 0) {
                deferred = true;
            } else {
                effective = Math.max(effective, q);
            }
        }
        long cadence = deferred ? -1 : effective;
        if (cadence != loggedCadence) {
            loggedCadence = cadence;
            if (cadence != poll) {
                LOG.info(deferred ? "pr monitor: " + byKey.size() + " distinct PRs monitored, polling deferred until the forge quota recovers" : "pr monitor: " + byKey.size() + " distinct PRs monitored, effective poll interval " + effective + "s");
            }
        }
        var polled = new HashSet<String>();
        if (!deferred) {
            Long newestAge = null;
            var due = new ArrayList<Entry<String, Long>>();
            for (var e : byKey.entrySet()) {
                long newest = e.getValue()
                               .stream()
                               .mapToLong(m -> lastOf.get(m.monitorId()))
                               .max()
                               .orElse(0);
                if (newest > 0) {
                    long age = Math.max(0, (now - newest) / 1000);
                    newestAge = newestAge == null ? age : Math.min(newestAge, age);
                }
                if (now - newest >= effective * 1000L) {
                    due.add(Map.entry(e.getKey(), newest));
                }
            }
            due.sort(Entry.comparingByValue());
            long cap = effective == poll ? byKey.size() : fetchesPerTick(byKey.size(), poll, effective, newestAge);
            Instant sweepStart = Instant.now();
            for (int i = 0;
                 i < due.size() && i < cap;
                 i++) {
                for (var m : byKey.get(due.get(i).getKey())) {
                    polled.add(m.monitorId());
                    synchronized (pollLock) {
                        lastPoll.put(m.monitorId(), now);
                    }
                    synchronized (this) {
                        var fresh = get(m.monitorId());
                        if (fresh != null && fresh.state().equals("active")) {
                            pollOne(fresh, false, sweepStart);
                        }
                    }
                }
            }
        }
        for (var m : active) {
            if (polled.contains(m.monitorId()) || m.pending().isEmpty() || !debounceElapsed(m)) {
                continue;
            }
            synchronized (this) {
                var fresh = get(m.monitorId());
                if (fresh != null && fresh.state().equals("active")) {
                    emit(fresh);
                }
            }
        }
    }

    /**
     * {@code nudge_workspace_pr_monitors}: after an agent of the workspace went
     * idle, poll its active monitors not polled within {@code minAgeSecs}
     * (never while the forge rate-limit pause holds).
     */
    void nudge(String workspaceId, long minAgeSecs) {
        if (ForgeRateLimit.GATE.paused()) {
            return;
        }
        long now = System.currentTimeMillis();
        Instant sweepStart = Instant.now();
        for (var m : rows("SELECT * FROM pr_monitor WHERE workspace_id = ? AND state = 'active' ORDER BY created_at, monitor_id", workspaceId)) {
            Long last;
            synchronized (pollLock) {
                last = lastPoll.get(m.monitorId());
            }
            if (last == null) {
                Instant polled = m.lastPolledAt() == null ? null : PrSnapshot.parseIso(m.lastPolledAt());
                last = polled == null ? 0L : polled.toEpochMilli();
            }
            if (now - last < minAgeSecs * 1000L) {
                continue;
            }
            synchronized (pollLock) {
                lastPoll.put(m.monitorId(), now);
            }
            synchronized (this) {
                var fresh = get(m.monitorId());
                if (fresh != null && fresh.state().equals("active")) {
                    pollOne(fresh, false, sweepStart);
                }
            }
        }
    }

    boolean debounceElapsed(Row m) {
        Duration window = Duration.ofSeconds(debounceSeconds());
        Instant now = Instant.now();
        Instant since = m.pendingSince() == null ? null : PrSnapshot.parseIso(m.pendingSince());
        if (since != null && Duration.between(since, now).compareTo(window.multipliedBy(DEBOUNCE_MAX_WAIT_FACTOR)) >= 0) {
            return true;
        }
        String a = m.lastChangeAt() != null ? m.lastChangeAt() : m.pendingSince();
        Instant anchor = a == null ? null : PrSnapshot.parseIso(a);
        return anchor == null || Duration.between(anchor, now).compareTo(window) >= 0;
    }

    /** {@code poll_one_pr_monitor}. */
    void pollOne(Row m, boolean force) {
        pollOne(m, force, null);
    }

    void pollOne(Row m, boolean force, Instant sweepStart) {
        lastFlushEmitted = false;
        Map<String, Object> previous = parse(m.lastSnapshot());
        Map<String, Object> fresh;
        String now = Ids.now();
        try {
            fresh = read(m.owner(), m.name(), m.prNumber(),
                    previous, sweepStart);
        } catch (RpcException e) {
            String err = ForgeRateLimit.GATE.paused() ? ForgeRateLimit.GATE.pauseError() : AgentBindings.errorText(e);
            store.tx(db -> store.exec(db, "UPDATE pr_monitor SET last_error = ?, last_polled_at = ?, updated_at = ? WHERE monitor_id = ?",
                    err, now, now, m.monitorId()));
            return;
        }
        fresh.put("observedAt", now);
        boolean activity = previous != null && !diff(previous, fresh).isEmpty();
        Map<String, Object> baseline = parse(m.baseline());
        if (baseline == null) {
            baseline = previous;
        }
        List<String> pending = baseline == null ? List.of() : diff(baseline, fresh);
        String pendingSince = pending.isEmpty()
                ? null
                : m.pendingSince() != null ? m.pendingSince() : now;
        String lastChange = pending.isEmpty()
                ? null
                : activity ? now : m.lastChangeAt();
        String freshJson = Json.write(fresh);
        String baseJson = baseline == null ? freshJson : Json.write(baseline);
        store.tx(
                db -> store.exec(
                        db,
                        "UPDATE pr_monitor SET last_snapshot = ?, baseline_snapshot = ?, pending_changes = ?, pending_since = ?, " + "last_change_at = ?, last_polled_at = ?, last_error = NULL, updated_at = ? WHERE monitor_id = ?",
                        freshJson,
                        baseJson,
                        Json.write(pending),
                        pendingSince,
                        lastChange,
                        now,
                        now,
                        m.monitorId()));
        var updated = get(m.monitorId());
        if (!pending.equals(m.pending())) {
            event("prMonitor:changed", updated, Map.of("changes", pending));
        }
        String state = (String) req(fresh).get("state");
        if (state.equals("merged") || state.equals("closed")) {
            complete(updated, fresh, baseline);
            lastFlushEmitted = true;
            return;
        }
        if (!updated.pending().isEmpty() && (force || debounceElapsed(updated))) {
            lastFlushEmitted = emit(updated);
        }
    }

    /** {@code emit_pending_changes_owned}. */
    boolean emit(Row m) {
        if (m.pending().isEmpty()) {
            return false;
        }
        var s = parse(m.lastSnapshot());
        if (s == null) {
            return false;
        }
        var changes = m.pending();
        String message = changeWake(m, changes, s);
        String now = Ids.now();
        if (req(s).get("checksNotStarted") instanceof Map<?, ?> stall && !stall.get("headSha").equals(s.get("checksNotStartedDelivered"))) {
            s.put("checksNotStartedDelivered", stall.get("headSha"));
        }
        String delivered = Json.write(s);
        store.tx(db -> store.exec(db, "UPDATE pr_monitor SET last_snapshot = ?, baseline_snapshot = ?, pending_changes = '[]', pending_since = NULL, " + "last_change_at = NULL, updated_at = ? WHERE monitor_id = ?",
                delivered, delivered, now, m.monitorId()));
        var emitted = get(m.monitorId());
        wake(emitted, message, "changed");
        event("prMonitor:emitted", emitted, null);
        return true;
    }

    /** {@code complete_pr_monitor_owned}. */
    void complete(Row m, Map<String, Object> snapshot, Map<String, Object> baseline) {
        var changes = baseline == null ? m.pending() : diff(baseline, snapshot);
        String message = terminalWake(m, changes, snapshot);
        String now = Ids.now();
        int n = store.tx(db -> store.exec(db, "UPDATE pr_monitor SET state = 'completed', pending_changes = '[]', pending_since = NULL, " + "last_change_at = NULL, updated_at = ? WHERE monitor_id = ? AND state = 'active'",
                now, m.monitorId()));
        if (n == 0) {
            return;
        }
        var done = get(m.monitorId());
        wake(done, message, "completed");
        event("prMonitor:completed", done, null);
    }

    private void wake(Row m, String message, String reason) {
        wake(m, message, reason, null);
    }

    private void wake(Row m, String message, String reason,
                      String adoptedBy) {
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", "pr_monitor_wake");
        metadata.put("monitorId", m.monitorId());
        metadata.put("repo", m.owner() + "/" + m.name());
        metadata.put("prNumber", m.prNumber());
        metadata.put("reason", reason);
        var s = parse(m.lastSnapshot());
        if (s != null && s.get("url") instanceof String url) {
            metadata.put("url", url);
        }
        String paused = ForgeRateLimit.GATE.pausedUntil();
        if (paused != null) {
            metadata.put("pausedUntil", paused);
        }
        if (adoptedBy != null) {
            metadata.put("adoptedBy", adoptedBy);
        }
        try {
            agents.deliverWake(m.workspaceId(), m.agentId(), message, metadata,
                    null);
            if ("changed".equals(reason)) {
                recordQueuedWake(m.monitorId(), m.lastSnapshot());
            } else {
                clearQueuedWake(m.monitorId());
            }
        } catch (RuntimeException e) {
            // A deleted owner cannot be woken.
        }
    }

    /**
     * Persists the last queued {@code changed} wake baseline on {@code
     * pr_monitor} (migration 0222, #4274).
     */
    void recordQueuedWake(String monitorId, String baseline) {
        try {
            store.tx(db -> store.exec(db, "UPDATE pr_monitor SET queued_wake_baseline = ? WHERE monitor_id = ?", baseline, monitorId));
        } catch (RuntimeException ignored) {
        }
    }

    /**
     * Clears persisted queued-wake tracking on terminal/non-changed monitor
     * wakes (migration 0222, #4274).
     */
    void clearQueuedWake(String monitorId) {
        try {
            store.tx(db -> store.exec(db, "UPDATE pr_monitor SET queued_wake_message_id = NULL, queued_wake_baseline = NULL WHERE monitor_id = ?", monitorId));
        } catch (RuntimeException ignored) {
        }
    }

    private void event(String type, Row m, Map<String, Object> extra) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", m.workspaceId());
        data.put("agentId", m.agentId());
        data.put("monitorId", m.monitorId());
        data.put("repo", m.owner() + "/" + m.name());
        data.put("prNumber", m.prNumber());
        data.put("state", m.state());
        if (extra != null) {
            data.putAll(extra);
        }
        events.publish(type, m.workspaceId(), data);
    }
}
