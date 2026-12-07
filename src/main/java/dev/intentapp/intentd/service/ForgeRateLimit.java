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
