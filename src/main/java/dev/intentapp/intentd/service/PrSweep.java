package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.GitRootRow;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The automatic PR checks (intentd {@code refresh_all_workspace_prs} /
 * {@code spawn_pr_refresh_loop}, {@code automatic_pr_refresh.rs} and {@code
 * workspace_check_cadence.rs}):
 * <ul>
 * <li>every 60 s, each active git workspace's branch PR and each registered
 * git root's PR, at most once per its activity-based interval (the configured
 * poll interval while an agent runs or after recent content, stretching to an
 * hour after a week idle; a settled workspace — every known PR merged or
 * closed — waits at least 15 minutes);</li>
 * <li>after an agent goes idle, its workspace's branch PR, its roots and its
 * stale PR monitors, once per {@code max(60 s, prMonitor.pollSeconds)}.</li>
 * </ul>
 * Every forge call shares the global rate-limit pause ({@link
 * ForgeRateLimit}); a rate-limited read opens it. A root whose path is gone is
 * unregistered. Java test seam: {@code INTENTD_TEST_PR_REFRESH_SWEEP_MS}
 * overrides the sweep period, and {@code 0} turns both checks off.
 */
final class PrSweep {
    private static final Logger LOG = System.getLogger("intentd.pr-sweep");

    static final long SWEEP_PERIOD_MS = 60_000;
    static final long IDLE_REFRESH_MIN_AGE_SECS = 60;
    static final long IDLE_BATCH_MS = 250;
    static final long SETTLED_INTERVAL_SECS = 900;
    static final long SETTLED_IDLE_SECS = 3_600;

    private final Store store;
    private final SecretStore secrets;
    private final PrRefresh refresh;
    private final PrMonitors monitors;
    private final GitService git;

    /** {@code Admission}: the last attempt per workspace or root key. */
    private final Map<String, Long> attempts = new ConcurrentHashMap<>();

    private final Set<String> running = ConcurrentHashMap.newKeySet();
    private final Set<String> idlePending = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "pr-sweep");
        t.setDaemon(true);
        return t;
    });

    PrSweep(Store store, EventBus events, SecretStore secrets,
            PrRefresh refresh, PrMonitors monitors, GitService git) {
        this.store = store;
        this.secrets = secrets;
        this.refresh = refresh;
        this.monitors = monitors;
        this.git = git;
        long period = period();
        if (period <= 0) {
            return;
        }
        timer.scheduleWithFixedDelay(() -> {
            try {
                sweep();
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "PR refresh sweep failed: " + e.getMessage());
            }
        },
                period, period, TimeUnit.MILLISECONDS);
        events.listen(this::observe);
    }

    static long period() {
        String env = System.getenv("INTENTD_TEST_PR_REFRESH_SWEEP_MS");
        if (env != null) {
            try {
                return Long.parseLong(env.trim());
            } catch (NumberFormatException e) {
                // the production period
            }
        }
        return SWEEP_PERIOD_MS;
    }

    // ---- cadence --------------------------------------------------------------------------------

    /** {@code workspace_check_interval_secs}. */
    static long intervalSecs(boolean agentRunning, boolean settled, String content,
            String created, Instant now, long activeSecs) {
        if (agentRunning) {
            return activeSecs;
        }
        String stamp = content != null ? content : created;
        Instant at;
        try {
            at = stamp == null ? null : OffsetDateTime.parse(stamp).toInstant();
        } catch (DateTimeParseException e) {
            at = null;
        }
        if (at == null) {
            return activeSecs;
        }
        long idle = now.getEpochSecond() - at.getEpochSecond();
        long tier = idle >= 604_800
                ? 3_600
                : idle >= 259_200
                        ? 1_800
                        : idle >= 86_400
                                ? 900
                                : idle >= 21_600
                                        ? 600
                                        : idle >= 3_600
                                                ? 300
                                                : idle >= 900 ? 120 : activeSecs;
        if (settled && idle >= SETTLED_IDLE_SECS) {
            tier = Math.max(tier, SETTLED_INTERVAL_SECS);
        }
        return Math.max(activeSecs, tier);
    }

    /**
     * {@code workspaces_with_settled_pull_requests}: every PR signal of the
     * workspace (its own linkage and pool, its roots', its active monitors) is
     * merged or closed, and there is at least one.
     */
    boolean settled(WorkspaceRow w) {
        var statuses = new ArrayList<Object>();
        if (w.str("pr_status") != null || w.str("pr_url") != null) {
            statuses.add(w.str("pr_status"));
        }
        collect(statuses, w.str("active_pull_request"), true);
        collect(statuses, w.str("pull_requests"), false);
        for (var r : store.tx(db -> store.rows(db, "SELECT pr_status, pr_url, pull_requests FROM workspace_git_root WHERE workspace_id = ?",
                w.id()))) {
            if (r.get("pr_status") != null || r.get("pr_url") != null) {
                statuses.add(r.get("pr_status"));
            }
            collect(statuses, (String) r.get("pull_requests"), false);
        }
        if (!store.tx(db -> store.rows(db, "SELECT 1 FROM pr_monitor WHERE workspace_id = ? AND state = 'active' LIMIT 1",
                w.id()))
                  .isEmpty()) {
            statuses.add(null);
        }
        return !statuses.isEmpty() && statuses.stream().allMatch(s -> "Merged".equals(s) || "Closed".equals(s));
    }

    private static void collect(List<Object> out, String raw, boolean single) {
        Object v;
        try {
            v = raw == null ? null : Json.parse(raw);
        } catch (RuntimeException e) {
            return;
        }
        if (single && v instanceof Map<?, ?> m) {
            out.add(m.get("status"));
        } else if (v instanceof List<?> l) {
            for (Object o : l) {
                out.add(o instanceof Map<?, ?> m ? m.get("status") : null);
            }
        }
    }

    long activeSecs() {
        return monitors.pollSeconds();
    }

    long interval(WorkspaceRow w) {
        var status = WorkspaceStatus.current();
        boolean agentRunning = status != null && "agent_running".equals(status.activity(w.id()));
        return intervalSecs(agentRunning, settled(w), w.str("last_content_activity"),
                w.createdAt(), Instant.now(), activeSecs());
    }

    /**
     * {@code Admission::reserve}: an attempt (success or failure) holds the key
     * for its interval; a running attempt is never doubled.
     */
    boolean admit(String key, long intervalSecs) {
        long now = System.currentTimeMillis();
        synchronized (attempts) {
            if (running.contains(key)) {
                return false;
            }
            Long last = attempts.get(key);
            if (last != null && now - last < intervalSecs * 1000L) {
                return false;
            }
            attempts.put(key, now);
            running.add(key);
            return true;
        }
    }

    private void done(String key) {
        running.remove(key);
    }

    // ---- the sweep ------------------------------------------------------------------------------

    private static boolean eligible(WorkspaceRow w) {
        return w != null
                && !w.archived()
                && !w.flag("is_remote")
                && !w.flag("plain_folder")
                && !"archived".equals(w.str("status"))
                && !"deleted".equals(w.str("status"))
                && !WorkspaceService.CHIEF_ID.equals(w.id());
    }

    private boolean forgeConfigured() {
        try {
            GitHub.open(secrets);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** {@code refresh_all_workspace_prs}: one pass over the active git workspaces. */
    void sweep() {
        if (!forgeConfigured()) {
            return;
        }
        if (ForgeRateLimit.GATE.paused()) {
            try {
                ForgeRateLimit.GATE.maybeLift(GitHub.open(secrets));
            } catch (RuntimeException e) {
                // still paused
            }
        }
        var ids = store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND COALESCE(plain_folder, 0) = 0 ORDER BY created_at"));
        for (var row : ids) {
            String id = (String) row.get("id");
            var w = store.tx(db -> store.findWorkspace(db, id)).orElse(null);
            if (!eligible(w)) {
                continue;
            }
            long interval = interval(w);
            refreshWorkspace(w, interval);
            refreshRoots(w, interval);
        }
        attempts.keySet().removeIf(k ->
                ids.stream().noneMatch(r -> k.startsWith(r.get("id") + "|")));
    }

    private void refreshWorkspace(WorkspaceRow w, long intervalSecs) {
        if (ForgeRateLimit.GATE.paused() || w.str("repository_owner") == null || w.str("repository_name") == null) {
            return;
        }
        String key = w.id() + "|";
        if (!admit(key, intervalSecs)) {
            return;
        }
        try {
            ScopedValue.where(PrRefresh.AUTOMATIC_MAX_AGE, Duration.ofSeconds(intervalSecs)).call(() -> refresh.refreshAutomatically(w.id()));
        } catch (RuntimeException e) {
            LOG.log(Level.DEBUG, "automatic PR refresh of " + w.id() + " did not complete: " + e.getMessage());
        } finally {
            done(key);
        }
    }

    /**
     * {@code sweep_workspace_git_roots_tallied}: prune a root whose path is gone,
     * then refresh each admitted root's PR.
     */
    private void refreshRoots(WorkspaceRow w, long intervalSecs) {
        for (GitRootRow root : store.tx(db -> store.listGitRoots(db, w.id()))) {
            String path = root.str("path");
            String key = w.id() + "|" + root.str("id");
            boolean admitted = !ForgeRateLimit.GATE.paused() && admit(key, intervalSecs);
            if (!admitted) {
                continue;
            }
            try {
                // Auto-prune only on a confirmed path-gone; an unreadable path (a flaky mount) is skipped.
                if (path != null && Files.notExists(Path.of(path))) {
                    git.unregisterRoot(w.id(), path);
                    continue;
                }
                ScopedValue.where(PrRefresh.AUTOMATIC_MAX_AGE, Duration.ofSeconds(intervalSecs)).call(() -> refresh.refreshRoot(root));
            } catch (ScError e) {
                if (e.kind == Kind.RATE_LIMITED) {
                    try {
                        ForgeRateLimit.GATE.pauseFor(GitHub.open(secrets), e.detail);
                    } catch (RuntimeException ignored) {
                        // no token: nothing to probe or pause
                    }
                } else {
                    LOG.log(Level.DEBUG, "git root refresh of " + root.str("id") + " failed: " + e.getMessage());
                }
            } catch (RuntimeException e) {
                LOG.log(Level.DEBUG, "git root refresh of " + root.str("id") + " failed: " + e.getMessage());
            } finally {
                done(key);
            }
        }
    }

    // ---- the idle refresh -----------------------------------------------------------------------

    private void observe(Map<String, Object> event) {
        if ("agent:idle".equals(event.get("type")) && event.get("workspaceId") instanceof String ws && idlePending.add(ws)) {
            timer.schedule(() -> {
                idlePending.remove(ws);
                try {
                    onIdle(ws);
                } catch (RuntimeException e) {
                    LOG.log(Level.DEBUG, "idle PR refresh of " + ws + " failed: " + e.getMessage());
                }
            },
                    IDLE_BATCH_MS, TimeUnit.MILLISECONDS);
        }
    }

    /** {@code refresh_prs_on_agent_idle}. */
    void onIdle(String workspaceId) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        if (!eligible(w) || !forgeConfigured()) {
            return;
        }
        long gate = Math.max(IDLE_REFRESH_MIN_AGE_SECS, activeSecs());
        refreshWorkspace(w, gate);
        refreshRoots(w, gate);
        monitors.nudge(workspaceId, gate);
    }

    /** For a probe: the admission map size (keys held). */
    Map<String, Long> attemptsSnapshot() {
        return new HashMap<>(attempts);
    }
}
