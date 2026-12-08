package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.logging.Logger;

import dev.intentapp.intentd.store.Store;

/**
 * The global forge rate-limit pause for the PR monitor sweep (intentd {@code
 * rate_limit.rs} {@code RateLimitGate}, monorepo#2961): the first
 * rate-limited forge read pauses every monitor poll until the quota window
 * resets (plus a margin), a shared quota probe ({@code GET /rate_limit}, at
 * most once a minute) can lift the pause early once the quota recovered, and
 * the deadline is surfaced as {@code pausedUntil}. The app's automatic {@code
 * pr.refresh} shares it. One gate per daemon.
 */
final class ForgeRateLimit {
    private static final Logger LOG = Logger.getLogger(ForgeRateLimit.class.getName());

    /** {@code RATE_LIMIT_FALLBACK_PAUSE}. */
    static final Duration FALLBACK_PAUSE = Duration.ofMinutes(5);

    /** {@code RATE_LIMIT_RESET_MARGIN}. */
    static final Duration RESET_MARGIN = Duration.ofSeconds(30);

    /** {@code RATE_LIMIT_MIN_PAUSE}. */
    static final Duration MIN_PAUSE = Duration.ofSeconds(60);

    /** {@code RATE_LIMIT_MAX_PAUSE}. */
    static final Duration MAX_PAUSE = Duration.ofHours(2);

    /** {@code RATE_LIMIT_LIFT_MIN_REMAINING}. */
    static final long LIFT_MIN_REMAINING = 500;

    /** GitHub's {@code rate_limit_probe_interval}. */
    static final Duration PROBE_INTERVAL = Duration.ofSeconds(60);

    /** {@code PR_MONITOR_PAUSE_MARKER}. */
    static final String PAUSE_MARKER = "rate limited; PR monitor polling paused";

    static final ForgeRateLimit GATE = new ForgeRateLimit();
    static final String DEFAULT_FORGE_KEY = "github:https://api.github.com";
    static final double COST_MONITOR_POLL = 3.0;
    static final double COST_RECORD_READ = 4.0;
    static final double COST_DISCOVERY_LIST = 40.0;
    static final double HOLD_MIN_COST = COST_DISCOVERY_LIST;
    static final long HOLD_TTL_MS = Duration.ofMinutes(20).toMillis();

    private volatile Store store;

    /**
     * Wire the shared SQLite {@code forge_budget} table and hydrate any active
     * pause (#4201).
     */
    synchronized void useStore(Store store) {
        this.store = store;
        if (store == null) {
            return;
        }
        try {
            var rows = store.tx(db -> store.rows(db, "SELECT paused_until, pause_early_lift, probed_at, probe_remaining, probe_limit, probe_reset_at " + "FROM forge_budget WHERE forge_key = ?", DEFAULT_FORGE_KEY));
            if (!rows.isEmpty()) {
                var r = rows.getFirst();
                if (r.get("paused_until") instanceof Number pu && pu.longValue() > System.currentTimeMillis()) {
                    this.until = Instant.ofEpochMilli(pu.longValue());
                    this.allowEarlyLift = !(r.get("pause_early_lift") instanceof Number pel) || pel.intValue() != 0;
                }
                if (r.get("probed_at") instanceof Number pa) {
                    this.probedAt = Instant.ofEpochMilli(pa.longValue());
                    this.probed = new Status(
                            r.get("probe_remaining") instanceof Number n ? n.longValue() : null,
                            r.get("probe_limit") instanceof Number n ? n.longValue() : null,
                            r.get("probe_reset_at") instanceof Number n ? n.longValue() : null);
                }
            }
        } catch (RuntimeException ignored) {
            // Best-effort hydration on startup.
        }
    }

    /**
     * Reserve {@code cost} tokens from the shared {@code forge_budget} bucket
     * (#4201, #4206). While a denied list take ({@code cost >= HOLD_MIN_COST})
     * holds a live waiting mark, smaller takes must leave the waiting cost in
     * the bucket; a granted take of at least the waiting cost clears the mark.
     */
    synchronized boolean tryReserve(double cost, double hourlyBudget) {
        if (cost <= 0.0) {
            return false;
        }
        Store s = store;
        if (s == null) {
            return !paused();
        }
        double capacity = Math.max(50.0, hourlyBudget / 10.0);
        double refillPerMs = Math.max(1.0, hourlyBudget) / 3_600_000.0;
        long now = System.currentTimeMillis();
        boolean isListTake = cost >= HOLD_MIN_COST;
        try {
            return s.tx(
                    db -> {
                        var rows = s.rows(db, "SELECT tokens, refilled_at, paused_until, waiting_cost, waiting_since, waiting_until " + "FROM forge_budget WHERE forge_key = ?", DEFAULT_FORGE_KEY);
                        double tokens = capacity;
                        Long pausedUntil = null;
                        Long waitCost = null;
                        Long waitSince = null;
                        Long waitUntil = null;
                        if (!rows.isEmpty()) {
                            var r = rows.getFirst();
                            if (r.get("paused_until") instanceof Number pu && pu.longValue() > now) {
                                pausedUntil = pu.longValue();
                            }
                            double cur = r.get("tokens") instanceof Number n ? n.doubleValue() : capacity;
                            long refilledAt = r.get("refilled_at") instanceof Number n ? n.longValue() : now;
                            tokens = Math.min(capacity, cur + Math.max(0L, now - refilledAt) * refillPerMs);
                            if (r.get("waiting_cost") instanceof Number wc
                                    && r.get("waiting_since") instanceof Number ws
                                    && r.get("waiting_until") instanceof Number wu
                                    && wu.longValue() > now
                                    && wc.longValue() > 0) {
                                waitCost = wc.longValue();
                                waitSince = ws.longValue();
                                waitUntil = wu.longValue();
                            }
                        }
                        if (pausedUntil != null || paused()) {
                            if (isListTake) {
                                long pauseEnd = pausedUntil != null
                                        ? pausedUntil
                                        : (until != null ? until.toEpochMilli() : now);
                                long newCost = Math.max(waitCost != null ? waitCost : 0L,
                                        (long) Math.ceil(cost));
                                long newSince = waitSince != null ? waitSince : now;
                                long newUntil = Math.max(waitUntil != null ? waitUntil : 0L, pauseEnd + HOLD_TTL_MS);
                                s.exec(db, "INSERT INTO forge_budget (forge_key, tokens, refilled_at, waiting_cost, waiting_since, waiting_until, updated_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?) " + "ON CONFLICT(forge_key) DO UPDATE SET tokens = excluded.tokens, refilled_at = excluded.refilled_at, " + "waiting_cost = excluded.waiting_cost, waiting_since = excluded.waiting_since, waiting_until = excluded.waiting_until, updated_at = excluded.updated_at",
                                        DEFAULT_FORGE_KEY, tokens, now, newCost, newSince, newUntil, now);
                            }
                            return false;
                        }
                        if (waitCost != null && cost < waitCost) {
                            // Smaller take while a list waits: must leave waitCost in the bucket.
                            if (cost + waitCost > capacity || tokens < cost + waitCost) {
                                return false;
                            }
                            double after = tokens - cost;
                            s.exec(db, "INSERT INTO forge_budget (forge_key, tokens, refilled_at, waiting_cost, waiting_since, waiting_until, updated_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?) " + "ON CONFLICT(forge_key) DO UPDATE SET tokens = excluded.tokens, refilled_at = excluded.refilled_at, " + "waiting_cost = excluded.waiting_cost, waiting_since = excluded.waiting_since, waiting_until = excluded.waiting_until, updated_at = excluded.updated_at",
                                    DEFAULT_FORGE_KEY, after, now, waitCost, waitSince, waitUntil, now);
                            return true;
                        }
                        double need = Math.min(cost, capacity);
                        if (tokens < need) {
                            if (isListTake) {
                                long waitMs = (long) Math.ceil((need - tokens) / refillPerMs);
                                long newCost = Math.max(waitCost != null ? waitCost : 0L,
                                        (long) Math.ceil(cost));
                                long newSince = waitSince != null ? waitSince : now;
                                long newUntil = Math.max(waitUntil != null ? waitUntil : 0L, now + waitMs + HOLD_TTL_MS);
                                s.exec(db, "INSERT INTO forge_budget (forge_key, tokens, refilled_at, waiting_cost, waiting_since, waiting_until, updated_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?) " + "ON CONFLICT(forge_key) DO UPDATE SET tokens = excluded.tokens, refilled_at = excluded.refilled_at, " + "waiting_cost = excluded.waiting_cost, waiting_since = excluded.waiting_since, waiting_until = excluded.waiting_until, updated_at = excluded.updated_at",
                                        DEFAULT_FORGE_KEY, tokens, now, newCost, newSince, newUntil, now);
                            }
                            return false;
                        }
                        double after = tokens - cost;
                        boolean clearWait = waitCost == null || cost >= waitCost;
                        s.exec(
                                db,
                                "INSERT INTO forge_budget (forge_key, tokens, refilled_at, waiting_cost, waiting_since, waiting_until, updated_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?) " + "ON CONFLICT(forge_key) DO UPDATE SET tokens = excluded.tokens, refilled_at = excluded.refilled_at, " + "waiting_cost = excluded.waiting_cost, waiting_since = excluded.waiting_since, waiting_until = excluded.waiting_until, updated_at = excluded.updated_at",
                                DEFAULT_FORGE_KEY,
                                after,
                                now,
                                clearWait ? null : waitCost,
                                clearWait ? null : waitSince,
                                clearWait ? null : waitUntil,
                                now);
                        return true;
                    });
        } catch (RuntimeException e) {
            return true;
        }
    }

    /** Settle a prior reservation against the actual HTTP attempts made (#4201). */
    synchronized void settle(double reserved, double actual, double hourlyBudget) {
        double diff = reserved - actual;
        Store s = store;
        if (s == null || Math.abs(diff) < 1e-6) {
            return;
        }
        double capacity = Math.max(50.0, hourlyBudget / 10.0);
        long now = System.currentTimeMillis();
        try {
            s.tx(db -> s.exec(db, "UPDATE forge_budget SET tokens = MIN(?, tokens + ?), updated_at = ? WHERE forge_key = ?",
                    capacity, diff, now, DEFAULT_FORGE_KEY));
        } catch (RuntimeException ignored) {
            // Best-effort settlement.
        }
    }

    /**
     * Persist or read shared forge-call budget state in the {@code forge_budget}
     * table (migration 0216, intentd #4189).
     */
    static void persistBudgetPause(Store store, String forgeKey, Long pausedUntilMs,
            boolean earlyLift) {
        if (store == null || forgeKey == null || forgeKey.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        try {
            store.tx(db -> store.exec(db, "INSERT INTO forge_budget (forge_key, tokens, refilled_at, paused_until, pause_early_lift, updated_at) " + "VALUES (?, 0.0, ?, ?, ?, ?) " + "ON CONFLICT(forge_key) DO UPDATE SET paused_until = excluded.paused_until, " + "pause_early_lift = excluded.pause_early_lift, updated_at = excluded.updated_at",
                    forgeKey, now, pausedUntilMs, earlyLift ? 1 : 0, now));
        } catch (RuntimeException ignored) {
            // Best-effort store sync.
        }
    }

    /** {@code RateLimitStatus}: the core window as the forge reports it. */
    record Status(Long remaining, Long limit, Long resetUnix) {}

    private Instant until;
    private boolean allowEarlyLift = true;
    private Instant probedAt;
    private Status probed;

    /** {@code pause_duration}. */
    static Duration pauseDuration(Long resetUnix, long nowUnix) {
        Duration base = resetUnix == null ? FALLBACK_PAUSE : Duration.ofSeconds(Math.max(0, resetUnix - nowUnix)).plus(RESET_MARGIN);
        if (base.compareTo(MIN_PAUSE) < 0) {
            return MIN_PAUSE;
        }
        return base.compareTo(MAX_PAUSE) > 0 ? MAX_PAUSE : base;
    }

    /** {@code lift_floor}. */
    static long liftFloor(Long limit) {
        return Math.max(LIFT_MIN_REMAINING, (limit == null ? 0 : limit) / 10);
    }

    /** {@code quota_recovered}. */
    static boolean quotaRecovered(Status s) {
        return s != null && s.remaining() != null && s.remaining() >= liftFloor(s.limit());
    }

    /**
     * The pause deadline (whole-second RFC 3339, UTC) while the gate is closed,
     * else null.
     */
    synchronized String pausedUntil() {
        if (until == null) {
            return null;
        }
        if (!Instant.now().isBefore(until)) {
            until = null;
            allowEarlyLift = true;
            return null;
        }
        return until.truncatedTo(ChronoUnit.SECONDS).toString();
    }

    boolean paused() {
        return pausedUntil() != null;
    }

    /** {@code pr_monitor_pause_error}: the pause annotation for {@code lastError}. */
    String pauseError() {
        String u = pausedUntil();
        return u == null ? PAUSE_MARKER : PAUSE_MARKER + " until " + u;
    }

    /**
     * {@code probe_status}: the core window, shared by every caller for {@link
     * #PROBE_INTERVAL}; null when the probe fails.
     */
    Status probe(GitHub gh) {
        synchronized (this) {
            if (probedAt != null && Duration.between(probedAt, Instant.now()).compareTo(PROBE_INTERVAL) < 0) {
                return probed;
            }
        }
        Status s = null;
        try {
            if (gh.get("/rate_limit", null) instanceof Map<?, ?> m && m.get("resources") instanceof Map<?, ?> r && r.get("core") instanceof Map<?, ?> core) {
                s = new Status(
                        core.get("remaining") instanceof Long l ? l : null,
                        core.get("limit") instanceof Long l ? l : null,
                        core.get("reset") instanceof Long l ? l : null);
            }
        } catch (RuntimeException e) {
            s = null;
        }
        synchronized (this) {
            probedAt = Instant.now();
            probed = s;
        }
        return s;
    }

    /**
     * {@code pause_sweeps_for_rate_limit}: open (or extend) the pause from a
     * rate-limited read. A rejection the probe contradicts (a healthy quota: a
     * secondary limit) waits out the fallback without an early lift.
     */
    void pauseFor(GitHub gh, String detail) {
        Status s = probe(gh);
        long now = Instant.now().getEpochSecond();
        boolean contradicted = quotaRecovered(s);
        Duration d = contradicted ? FALLBACK_PAUSE : pauseDuration(s == null ? null : s.resetUnix(), now);
        Instant next = Instant.now().plus(d);
        boolean fresh;
        synchronized (this) {
            fresh = until == null || !Instant.now().isBefore(until);
            if (until == null || next.isAfter(until)) {
                until = next;
            }
            allowEarlyLift = !contradicted;
        }
        persistBudgetPause(store, DEFAULT_FORGE_KEY, until.toEpochMilli(), allowEarlyLift);
        if (fresh) {
            LOG.warning("forge rate limited; PR monitor polling paused until " + pausedUntil() + ": " + detail);
        }
    }

    /**
     * {@code maybe_lift_rate_limit_pause}: while paused, the shared probe lifts
     * the pause once the quota recovered. True when the gate is open after.
     */
    boolean maybeLift(GitHub gh) {
        synchronized (this) {
            if (pausedUntil() == null) {
                return true;
            }
            if (!allowEarlyLift) {
                return false;
            }
        }
        Status s = probe(gh);
        if (!quotaRecovered(s)) {
            return false;
        }
        synchronized (this) {
            until = null;
            allowEarlyLift = true;
        }
        persistBudgetPause(store, DEFAULT_FORGE_KEY, null, true);
        LOG.info("forge quota recovered; PR monitor polling resumed");
        return true;
    }

    /** Test seam and lift: forget the pause and the cached probe. */
    synchronized void reset() {
        until = null;
        allowEarlyLift = true;
        probedAt = null;
        probed = null;
    }
}
