package dev.intentapp.intentd.service;

import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.store.Store;

/**
 * Background jobs ({@code job_repo.rs}, {@code jobs.rs},
 * {@code jobs/runner.rs}; intentd 5a9d6dcbc, 9a56986a7): work kept as rows of
 * the {@code job} table, one per (kind, key), so its schedule survives
 * restarts. A runner takes a due job in four steps: list the due rows of its
 * kinds, take the job's lease ({@code job.<kind>}, key) unless
 * {@code tenantCap} job leases are live, start the run (re-checked under the
 * lease: the attempt counts and the due time moves to the retry time, so a
 * run that never finishes is retried), and record its result. Delivery is at
 * least once. Times are this process's wall clock in Unix milliseconds; the
 * leases live in this process (one process per database), and their tokens
 * start over after a restart, so a run is matched by token and lease id.
 * No job kind is registered yet, as upstream: this is the infrastructure.
 */
public final class Jobs {
    static final String LEASE_SCOPE_PREFIX = "job.";
    static final int ERROR_MAX_BYTES = 2048;
    static final long DELAY_MAX_MS = 10L * 365 * 24 * 3600 * 1000;
    static final long RETRY_BASE_MS = 30_000;
    static final long ONE_SHOT_RETRY_CAP_MS = 3_600_000;
    static final Duration DEFAULT_LEASE_TTL = Duration.ofSeconds(60);
    static final int DEFAULT_MAX_ATTEMPTS = 5;

    private final Store store;

    public Jobs(Store store) {
        this.store = store;
    }

    // ---- leases (LocalLeases) ------------------------------------------------------------------

    /** A held job lease. */
    record Lease(String scope, String key, String id,
                 long token, long ttlMs) {
        String kind() {
            return scope.substring(LEASE_SCOPE_PREFIX.length());
        }
    }

    private static final class Slot {
        String leaseId;
        long token;
        long deadline;
    }

    private final Map<List<String>, Slot> leases = new HashMap<>();

    private static long nowMs() {
        return System.currentTimeMillis();
    }

    /**
     * {@code acquire_job_lease}: the lease, or null when held or the cap of
     * live job leases is reached.
     */
    Lease acquireJobLease(String kind, String key, Duration ttl,
                          int tenantCap) {
        if (kind.isEmpty()) {
            throw new IllegalArgumentException("a job lease needs a kind");
        }
        long now = System.nanoTime();
        synchronized (leases) {
            long live = leases.entrySet()
                              .stream()
                              .filter(e -> e.getKey()
                                            .getFirst()
                                            .startsWith(LEASE_SCOPE_PREFIX)
                                      && e.getValue().leaseId != null && e.getValue().deadline - now > 0)
                              .count();
            if (live >= Math.max(1, tenantCap)) {
                return null;
            }
            Slot slot = leases.computeIfAbsent(List.of(LEASE_SCOPE_PREFIX + kind, key), k -> new Slot());
            if (slot.leaseId != null && slot.deadline - now > 0) {
                return null;
            }
            slot.leaseId = UUID.randomUUID().toString();
            slot.token++;
            slot.deadline = now + ttl.toNanos();
            return new Lease(LEASE_SCOPE_PREFIX + kind, key, slot.leaseId, slot.token,
                    ttl.toMillis());
        }
    }

    /** Whether {@code lease} is still the live holder. */
    boolean held(Lease lease) {
        synchronized (leases) {
            Slot slot = leases.get(List.of(lease.scope(), lease.key()));
            return slot != null && lease.id().equals(slot.leaseId) && slot.deadline - System.nanoTime() > 0;
        }
    }

    /**
     * Extends a live lease; false once lapsed (a lapsed job lease left the
     * cap's count).
     */
    boolean renew(Lease lease) {
        synchronized (leases) {
            Slot slot = leases.get(List.of(lease.scope(), lease.key()));
            long now = System.nanoTime();
            if (slot == null || !lease.id().equals(slot.leaseId) || slot.deadline - now <= 0) {
                return false;
            }
            slot.deadline = now + lease.ttlMs() * 1_000_000;
            return true;
        }
    }

    void release(Lease lease) {
        releaseJobLeaseById(lease.kind(), lease.key(), lease.id());
    }

    /** #4309: releases a job lease only if its id matches the current holder. */
    void releaseJobLeaseById(String kind, String key, String leaseId) {
        synchronized (leases) {
            Slot slot = leases.get(List.of(LEASE_SCOPE_PREFIX + kind, key));
            if (slot != null && leaseId.equals(slot.leaseId)) {
                slot.leaseId = null;
            }
        }
    }

    /** {@code guard_lease}: writes under a lapsed lease are refused. */
    private void guard(Lease lease) {
        if (!held(lease)) {
            throw new LeaseLost("lease "
                    + lease.scope()
                    + "/"
                    + lease.key()
                    + " was lost");
        }
    }

    static final class LeaseLost extends RuntimeException {
        LeaseLost(String m) {
            super(m);
        }
    }

    // ---- the store -------------------------------------------------------------------------------

    /** #4257: concurrency class for job runs. */
    enum JobClass {
        UPKEEP,
        FORGE,
        HOOK,
        AGENT
    }

    /** #4257: where a job kind may run (any runner vs runtime-host only). */
    enum JobPlacement {
        ANY,
        RUNTIME_HOST
    }

    /**
     * {@code JobSeed} / {@code JobSpec}: what to keep scheduled; {@code
     * periodMs} null for a one-shot job.
     */
    record Spec(
            String kind,
            String key,
            Long periodMs,
            long firstDelayMs,
            Duration leaseTtl,
            long retryBaseMs,
            int maxAttempts,
            String payload,
            JobClass jobClass,
            JobPlacement placement) {
        static Spec periodic(String kind, Duration period) {
            return new Spec(kind, "", period.toMillis(), 0, DEFAULT_LEASE_TTL,
                    RETRY_BASE_MS, DEFAULT_MAX_ATTEMPTS, null, JobClass.UPKEEP, JobPlacement.ANY);
        }

        static Spec oneShot(String kind, String key) {
            return new Spec(kind, key, null, 0, DEFAULT_LEASE_TTL, RETRY_BASE_MS,
                    DEFAULT_MAX_ATTEMPTS, null, JobClass.UPKEEP, JobPlacement.ANY);
        }

        /**
         * Keyed job kind: keys are created dynamically via {@link
         * Jobs#upsertKeyedJob}.
         */
        static Spec keyed(String kind) {
            return new Spec(kind, null, null, 0, DEFAULT_LEASE_TTL, RETRY_BASE_MS,
                    DEFAULT_MAX_ATTEMPTS, null, JobClass.UPKEEP, JobPlacement.ANY);
        }

        Spec withFirstDelay(Duration d) {
            return new Spec(kind, key, periodMs, d.toMillis(), leaseTtl,
                    retryBaseMs, maxAttempts, payload, jobClass, placement);
        }

        Spec withLeaseTtl(Duration d) {
            return new Spec(kind, key, periodMs, firstDelayMs, d, retryBaseMs,
                    maxAttempts, payload, jobClass, placement);
        }

        Spec withRetryBase(Duration d) {
            return new Spec(kind, key, periodMs, firstDelayMs, leaseTtl,
                    Math.max(1L, d.toMillis()), maxAttempts, payload, jobClass, placement);
        }

        Spec withMaxAttempts(int n) {
            return new Spec(kind, key, periodMs, firstDelayMs, leaseTtl, retryBaseMs,
                    n, payload, jobClass, placement);
        }

        Spec withPayload(String p) {
            return new Spec(kind, key, periodMs, firstDelayMs, leaseTtl, retryBaseMs,
                    maxAttempts, p, jobClass, placement);
        }

        Spec withJobClass(JobClass c) {
            return new Spec(kind, key, periodMs, firstDelayMs, leaseTtl, retryBaseMs,
                    maxAttempts, payload, c, placement);
        }

        Spec withPlacement(JobPlacement p) {
            return new Spec(kind, key, periodMs, firstDelayMs, leaseTtl, retryBaseMs,
                    maxAttempts, payload, jobClass, p);
        }
    }

    record Due(String kind, String key, int attempt) {}

    record Run(String kind, String key, int attempt,
               Long periodMs, String payload) {}

    /**
     * {@code JobResult}: {@code DONE} (next ms or null for the period), {@code
     * FAILED}, or {@code DEAD} (one-shot only).
     */
    record Result(String type, Long nextMs, String error,
                  long retryAfterMs) {
        static Result done(Long nextMs) {
            return new Result("done", nextMs, null, 0);
        }

        static Result failed(String error, long retryAfterMs) {
            return new Result("failed", null, error, retryAfterMs);
        }

        static Result dead(String error) {
            return new Result("dead", null, error, 0);
        }
    }

    private static long clampDelay(long ms) {
        return Math.min(Math.max(0, ms), DELAY_MAX_MS);
    }

    /**
     * Upserts a keyed job row in the {@code job} table scheduled for
     * {@code now + delayMs}, resetting its state to {@code scheduled}.
     */
    void upsertKeyedJob(String kind, String key, Long periodMs,
                        long delayMs, String payload) {
        if (payload != null) {
            Json.parse(payload);
        }
        long now = nowMs();
        long due = now + clampDelay(delayMs);
        Long clampedPeriod = periodMs == null ? null : clampDelay(periodMs);
        store.tx(db -> store.exec(db, "INSERT INTO job (kind, job_key, state, period_ms, due_at, attempt, last_error, payload, created_at) " + "VALUES (?, ?, 'scheduled', ?, ?, 0, NULL, ?, ?) " + "ON CONFLICT (kind, job_key) DO UPDATE SET state = 'scheduled', period_ms = excluded.period_ms, " + "due_at = excluded.due_at, attempt = CASE WHEN job.state = 'dead' THEN 0 ELSE job.attempt END, " + "last_error = CASE WHEN job.state = 'dead' THEN NULL ELSE job.last_error END, payload = excluded.payload",
                kind, key, clampedPeriod, due, payload, now));
    }

    /** Deletes a keyed job row from the {@code job} table. */
    void cancelKeyedJob(String kind, String key) {
        store.tx(db -> store.exec(db, "DELETE FROM job WHERE kind = ? AND job_key = ?", kind, key));
    }

    /** Returns the stored payload of job {@code (kind, key)}, or null. */
    String jobPayload(String kind, String key) {
        var rows = store.tx(db -> store.rows(db, "SELECT payload FROM job WHERE kind = ? AND job_key = ?", kind, key));
        if (rows.isEmpty()) {
            return null;
        }
        return rows.getFirst().get("payload") instanceof String s ? s : null;
    }

    /**
     * {@code ensure_job}: seed a job, or update only its period so the due
     * time and attempt survive restarts. A (kind, key) keeps its shape:
     * seeding a periodic job as one-shot (or back) is refused.
     */
    void ensureJob(Spec seed) {
        long now = nowMs();
        int written = store.tx(
                db -> store.exec(
                        db,
                        "INSERT INTO job (kind, job_key, period_ms, due_at, payload, created_at) VALUES (?, ?, ?, ?, ?, ?) " + "ON CONFLICT (kind, job_key) DO UPDATE SET period_ms = excluded.period_ms " + "WHERE (job.period_ms IS NULL) = (excluded.period_ms IS NULL)",
                        seed.kind(),
                        seed.key(),
                        seed.periodMs() == null ? null : clampDelay(seed.periodMs()),
                        now + clampDelay(seed.firstDelayMs()),
                        seed.payload(),
                        now));
        if (written == 0) {
            throw new IllegalArgumentException("job "
                    + seed.kind()
                    + "/"
                    + seed.key()
                    + " changed shape between one-shot and periodic");
        }
    }

    private static String kindsJson(List<String> kinds) {
        var sb = new StringBuilder("[");
        for (int i = 0; i < kinds.size(); i++) {
            sb.append(i == 0 ? "" : ",").append(Json.write(kinds.get(i)));
        }
        return sb.append(']').toString();
    }

    /**
     * {@code due_jobs}: the scheduled rows of {@code kinds} whose due time
     * passed, oldest first.
     */
    List<Due> dueJobs(List<String> kinds, int limit) {
        var rows = store.tx(
                db -> store.rows(db, "SELECT kind, job_key, attempt FROM job WHERE state = 'scheduled' AND due_at <= ? " + "AND kind IN (SELECT value FROM json_each(?)) ORDER BY due_at, kind, job_key LIMIT ?",
                        nowMs(), kindsJson(kinds), (long) limit));
        var out = new ArrayList<Due>();
        for (var r : rows) {
            out.add(
                    new Due((String) r.get("kind"), (String) r.get("job_key"),
                            ((Number) r.get("attempt")).intValue()));
        }
        return out;
    }

    /**
     * {@code wake_job} (#4181): pull a scheduled keyed job forward to {@code
     * dueAtMs}, recording {@code wake_due_at} when a run is in flight so
     * finishJob keeps the wake.
     */
    synchronized boolean wakeJob(String kind, String key, long dueAtMs) {
        int n = store.tx(db -> store.exec(db, "UPDATE job SET " + "due_at = CASE WHEN last_started_at IS NOT NULL AND last_finished_at IS NULL THEN due_at ELSE MIN(due_at, ?) END, " + "wake_due_at = CASE WHEN last_started_at IS NOT NULL AND last_finished_at IS NULL THEN MIN(COALESCE(wake_due_at, ?), ?) ELSE wake_due_at END " + "WHERE kind = ? AND job_key = ? AND state = 'scheduled'",
                dueAtMs, dueAtMs, dueAtMs, kind, key));
        return n > 0;
    }

    /**
     * {@code next_job_due_in}: ms until the next scheduled job of {@code kinds}
     * (0 when due), or null.
     */
    Long nextDueInMs(List<String> kinds) {
        var rows = store.tx(db -> store.rows(db, "SELECT MIN(due_at) AS due FROM job WHERE state = 'scheduled' AND kind IN (SELECT value FROM json_each(?))",
                kindsJson(kinds)));
        Object due = rows.isEmpty() ? null : rows.getFirst().get("due");
        return due instanceof Number n ? Math.max(0, n.longValue() - nowMs()) : null;
    }

    /**
     * {@code start_job}: under the lease, a still-due row counts the attempt,
     * records this run's lease and moves its due time to the retry time;
     * null when another runner already took it.
     */
    synchronized Run startJob(Lease lease, long retryAfterMs) {
        guard(lease);
        long now = nowMs();
        var rows = store.tx(
                db -> store.rows(
                        db,
                        "UPDATE job SET attempt = attempt + 1, last_started_at = ?, last_token = ?, last_lease_id = ?, " + "last_finished_at = NULL, wake_due_at = NULL, due_at = ? " + "WHERE kind = ? AND job_key = ? AND state = 'scheduled' AND due_at <= ? " + "RETURNING period_ms, attempt, payload",
                        now,
                        lease.token(),
                        lease.id(),
                        now + clampDelay(retryAfterMs),
                        lease.kind(),
                        lease.key(),
                        now));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        return new Run(
                lease.kind(),
                lease.key(),
                ((Number) r.get("attempt")).intValue(),
                r.get("period_ms") instanceof Number p ? p.longValue() : null,
                (String) r.get("payload"));
    }

    static String truncateError(String error) {
        byte[] b = error.getBytes(StandardCharsets.UTF_8);
        if (b.length <= ERROR_MAX_BYTES) {
            return error;
        }
        int end = ERROR_MAX_BYTES;
        while (end > 0 && (b[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(b, 0, end, StandardCharsets.UTF_8);
    }

    /**
     * {@code finish_job}: one result for the run this lease started (matched
     * by token and lease id, not yet finished). Done: a periodic job is due
     * after {@code next} (its period when null) with the attempt reset; a
     * one-shot row goes. Failed: due again after the retry delay. Dead: a
     * one-shot job stays, never due.
     */
    synchronized void finishJob(Lease lease, Result result) {
        guard(lease);
        long now = nowMs();
        String run = "kind = ? AND job_key = ? AND last_token = ? AND last_lease_id = ? AND last_finished_at IS NULL AND state = 'scheduled'";
        int matched = store.tx(db -> switch (result.type()) {
            case "done" -> {
                Long next = result.nextMs() == null ? null : clampDelay(result.nextMs());
                int periodic = store.exec(
                        db,
                        "UPDATE job SET due_at = CASE WHEN wake_due_at IS NOT NULL THEN MIN(? + COALESCE(?, period_ms), wake_due_at) " + "ELSE ? + COALESCE(?, period_ms) END, wake_due_at = NULL, attempt = 0, last_error = NULL, last_finished_at = ? " + "WHERE " + run + " AND period_ms IS NOT NULL",
                        now,
                        next,
                        now,
                        next,
                        now,
                        lease.kind(),
                        lease.key(),
                        lease.token(),
                        lease.id());
                yield periodic > 0 ? periodic : store.exec(db, "DELETE FROM job WHERE " + run + " AND period_ms IS NULL", lease.kind(),
                        lease.key(), lease.token(), lease.id());
            }
            case "failed" -> store.exec(
                    db,
                    "UPDATE job SET due_at = ?, last_error = ?, last_finished_at = ? WHERE " + run,
                    now + clampDelay(result.retryAfterMs()),
                    truncateError(result.error()),
                    now,
                    lease.kind(),
                    lease.key(),
                    lease.token(),
                    lease.id());
            default -> store.exec(
                    db,
                    "UPDATE job SET state = 'dead', last_error = ?, last_finished_at = ? WHERE " + run + " AND period_ms IS NULL",
                    truncateError(result.error()),
                    now,
                    lease.kind(),
                    lease.key(),
                    lease.token(),
                    lease.id());
        });
        if (matched == 0) {
            throw new IllegalArgumentException("job "
                    + lease.kind()
                    + "/"
                    + lease.key()
                    + " has no unfinished run of this lease");
        }
    }

    /** {@code job_status}: one row for diagnostics, or null. */
    Map<String, Object> status(String kind, String key) {
        var rows = store.tx(db -> store.rows(db, "SELECT state, period_ms, due_at, attempt, last_error, last_token, last_started_at, last_finished_at FROM job " + "WHERE kind = ? AND job_key = ?",
                kind, key));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("state", r.get("state"));
        out.put("periodMs", r.get("period_ms"));
        out.put("dueInMs", Math.max(0, ((Number) r.get("due_at")).longValue() - nowMs()));
        out.put("attempt", r.get("attempt"));
        out.put("lastError", r.get("last_error"));
        out.put("lastToken", r.get("last_token"));
        out.put("started", r.get("last_started_at") != null);
        out.put("finished", r.get("last_started_at") != null && r.get("last_finished_at") != null);
        return out;
    }

    /**
     * {@code job_retry_delay}: 30 s doubling with each attempt, at most {@code
     * capMs}.
     */
    static long retryDelayMs(int attempt, long capMs) {
        return retryDelayMs(attempt, RETRY_BASE_MS, capMs);
    }

    /**
     * #4257: {@code job_retry_delay_from}: custom base doubling with each
     * attempt, at most {@code capMs}.
     */
    static long retryDelayMs(int attempt, long baseMs, long capMs) {
        int doublings = Math.min(Math.max(0, attempt - 1), 20);
        long shifted = Math.max(1L, baseMs) << doublings;
        return Math.min(shifted <= 0 ? capMs : shifted, capMs);
    }

    /**
     * {@code job_retry_after}: the retry delay with ±10% jitter; one-shot jobs
     * cap at an hour.
     */
    static long retryAfterMs(int attempt, Long periodMs) {
        return retryAfterMs(attempt, RETRY_BASE_MS, periodMs);
    }

    static long retryAfterMs(int attempt, long baseMs, Long periodMs) {
        long base = retryDelayMs(attempt, baseMs, periodMs == null ? ONE_SHOT_RETRY_CAP_MS : periodMs);
        return Math.min((long) (base * (0.9 + 0.2 * ThreadLocalRandom.current().nextDouble())), DELAY_MAX_MS);
    }

    // ---- the runner ------------------------------------------------------------------------------

    /**
     * {@code JobHandler}: one job kind; {@code run} returns the next delay in
     * ms (null for the period).
     */
    interface Handler {
        Spec spec();

        Long run(Run run, AtomicBoolean stop) throws Exception;
    }

    /** {@code JobLimits}. */
    record Limits(int tenantCap, Duration pollMin, Duration pollMax,
                  Duration stopGrace) {
        static Limits defaults() {
            return new Limits(2, Duration.ofSeconds(1), Duration.ofSeconds(30),
                    Duration.ofSeconds(5));
        }
    }

    /**
     * {@code spawn_job_runner}: seeds each handler's job and runs due jobs
     * until {@link Runner#stop}.
     */
    Runner start(List<Handler> handlers, Limits limits) {
        var r = new Runner(handlers, limits);
        r.thread = Thread.ofVirtual()
                .name("job-runner")
                .start(r::loop);
        return r;
    }

    final class Runner {
        private final Map<String, Handler> handlers = new LinkedHashMap<>();
        private final Map<String, Spec> specs = new LinkedHashMap<>();
        private final Set<String> seeded = new HashSet<>();
        private final Limits limits;
        private final Semaphore slots;
        private final Object wake = new Object();
        private final AtomicBoolean stop = new AtomicBoolean();
        private final List<Thread> runs = new CopyOnWriteArrayList<>();
        Thread thread;

        Runner(List<Handler> list, Limits limits) {
            this.limits = new Limits(
                    Math.max(1, limits.tenantCap()),
                    limits.pollMin(),
                    limits.pollMax().compareTo(limits.pollMin()) < 0 ? limits.pollMin() : limits.pollMax(),
                    limits.stopGrace());
            for (Handler h : list) {
                Spec s = h.spec();
                s = s.withMaxAttempts(Math.max(1, s.maxAttempts()));
                if (handlers.containsKey(s.kind())) {
                    log(Level.WARNING, "a second handler of job kind " + s.kind() + " is ignored");
                    continue;
                }
                handlers.put(s.kind(), h);
                specs.put(s.kind(), s);
            }
            this.slots = new Semaphore(this.limits.tenantCap());
        }

        private void loop() {
            long sleep = 0;
            while (!stop.get()) {
                synchronized (wake) {
                    try {
                        if (sleep > 0) {
                            wake.wait(sleep);
                        }
                    } catch (InterruptedException e) {
                        break;
                    }
                }
                if (stop.get()) {
                    break;
                }
                try {
                    sleep = pass();
                } catch (RuntimeException e) {
                    log(Level.WARNING, "job runner pass failed: " + e);
                    sleep = limits.pollMax().toMillis();
                }
            }
        }

        /** Wakes the runner loop immediately (e.g. after scheduling a keyed job). */
        void wake() {
            synchronized (wake) {
                wake.notifyAll();
            }
        }

        private long pass() {
            for (var e : List.copyOf(specs.entrySet())) {
                if (seeded.contains(e.getKey())) {
                    continue;
                }
                if (e.getValue().key() == null) {
                    // Keyed job kind: keys are enqueued dynamically; no singleton row to seed.
                    seeded.add(e.getKey());
                    continue;
                }
                try {
                    ensureJob(e.getValue());
                    seeded.add(e.getKey());
                } catch (IllegalArgumentException ex) {
                    log(Level.WARNING, "the seed of job kind " + e.getKey() + " was refused; it does not run: " + ex.getMessage());
                    specs.remove(e.getKey());
                    handlers.remove(e.getKey());
                } catch (RuntimeException ex) {
                    log(Level.WARNING, "seeding job kind " + e.getKey() + " failed; retrying next pass: " + ex);
                }
            }
            var kinds = List.copyOf(seeded);
            for (Due job : dueJobs(kinds, limits.tenantCap() * 4)) {
                if (!slots.tryAcquire()) {
                    break;
                }
                if (!take(job)) {
                    slots.release();
                }
            }
            Long dueIn = nextDueInMs(kinds);
            long max = limits.pollMax().toMillis();
            if (dueIn == null || dueIn == 0) {
                return max;
            }
            return Math.min(Math.max(dueIn, limits.pollMin().toMillis()), max);
        }

        /** Takes one due job; true when a run now holds the slot. */
        private boolean take(Due job) {
            Spec spec = specs.get(job.kind());
            Handler handler = handlers.get(job.kind());
            if (spec == null) {
                return false;
            }
            Lease lease = acquireJobLease(job.kind(), job.key(), spec.leaseTtl(),
                    limits.tenantCap());
            if (lease == null) {
                return false;
            }
            Run run;
            try {
                run = startJob(lease,
                        retryAfterMs(job.attempt() + 1, spec.retryBaseMs(), spec.periodMs()));
            } catch (RuntimeException e) {
                release(lease);
                if (!(e instanceof LeaseLost)) {
                    log(Level.WARNING, "starting job "
                            + job.kind()
                            + "/"
                            + job.key()
                            + " failed: "
                            + e);
                }
                return false;
            }
            if (run == null) {
                release(lease);
                return false;
            }
            if (run.periodMs() == null && run.attempt() > spec.maxAttempts()) {
                record(lease, Result.dead("gave up: " + (run.attempt() - 1) + " attempts failed or never finished"));
                release(lease);
                return false;
            }
            Thread t = Thread.ofVirtual()
                    .name("job-" + run.kind())
                    .start(() -> runOne(handler, spec, lease, run));
            runs.add(t);
            return true;
        }

        private void runOne(Handler handler, Spec spec, Lease lease,
                            Run run) {
            var keeper = Thread.ofVirtual().start(() -> {
                long every = Math.max(50, lease.ttlMs() / 3);
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        Thread.sleep(every);
                    } catch (InterruptedException e) {
                        return;
                    }
                    if (!renew(lease)) {
                        return;
                    }
                }
            });
            try {
                Result result;
                try {
                    Long next = handler.run(run, stop);
                    if (stop.get()) {
                        return;
                    }
                    result = Result.done(next == null ? null : Math.min(Math.max(next, limits.pollMin().toMillis()), DELAY_MAX_MS));
                } catch (Exception e) {
                    if (stop.get()) {
                        return;
                    }
                    log(Level.WARNING, "job run "
                            + run.kind()
                            + "/"
                            + run.key()
                            + " attempt "
                            + run.attempt()
                            + " failed: "
                            + e);
                    String error = String.valueOf(e.getMessage() == null ? e.toString() : e.getMessage());
                    result = run.periodMs() == null && run.attempt() >= spec.maxAttempts()
                            ? Result.dead(error)
                            : Result.failed(error,
                                    retryAfterMs(run.attempt(), spec.retryBaseMs(), run.periodMs()));
                }
                if (!held(lease)) {
                    log(Level.INFO, "the lease of job "
                            + run.kind()
                            + "/"
                            + run.key()
                            + " was lost; the run records nothing");
                    return;
                }
                record(lease, result);
            } finally {
                keeper.interrupt();
                release(lease);
                slots.release();
                runs.remove(Thread.currentThread());
                synchronized (wake) {
                    wake.notifyAll();
                }
            }
        }

        private void record(Lease lease, Result result) {
            try {
                finishJob(lease, result);
            } catch (RuntimeException e) {
                log(e instanceof LeaseLost ? Level.INFO : Level.WARNING, "recording the result of job " + lease.kind() + " failed: " + e.getMessage());
            }
        }

        /**
         * Stops taking jobs, tells runs to stop and waits up to the grace;
         * their leases are released.
         */
        void stop() {
            stop.set(true);
            synchronized (wake) {
                wake.notifyAll();
            }
            long deadline = System.nanoTime() + limits.stopGrace().toNanos();
            for (Thread t : runs) {
                long left = deadline - System.nanoTime();
                try {
                    if (left > 0) {
                        t.join(Duration.ofNanos(left));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private static void log(Level level, String msg) {
        System.getLogger("intentd.jobs").log(level, msg);
    }
}
