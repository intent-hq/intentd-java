package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.js.JsEngine.JsError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Cron.CronError;
import dev.intentapp.intentd.service.ScriptService.ListOptions;
import dev.intentapp.intentd.store.Store;

/**
 * intent-svc-runtime's {@code hook_manager}: background hooks. An agent
 * schedules a small script ({@code ws.hook.schedule}); the daemon runs it on a
 * {@code delayMs} cadence, a UTC {@code cron} expression or once at
 * {@code runAt}, with the owner's {@code ws.*} bindings and the carried
 * {@code hookState}, until it dispatches (wakes the owner), fails (evicted),
 * is cancelled or its TTL passes. Rows persist in {@code hook}; active rows
 * resume at boot. Wire methods: {@code hook.list} / {@code hook.cancel} /
 * {@code hook.runNow}.
 */
public final class HookService {
    private static final Logger LOG = System.getLogger("intentd.hooks");

    static final long MIN_HOOK_DELAY_MS = 10_000;
    static final long MAX_HOOK_TTL_MS = 86_400_000;
    static final long MAX_CRON_HOOK_TTL_MS = 7 * 86_400_000L;
    static final long RUN_AT_GRACE_MS = 3_600_000;
    static final long MIN_FIRST_RUN_BUDGET_MS = 1000;
    static final int MAX_HOOK_NAME_LEN = 50;
    static final int HOOK_CRON_MAX_BYTES = 4 * 1024;
    static final int HOOK_LIST_PAGE_DEFAULT_LIMIT = 100;
    static final int HOOK_LIST_PAGE_MAX_LIMIT = 200;
    static final int HOOK_LIST_PAGE_MAX_BYTES = 480_000;
    static final int MAX_HOOK_EVAL_DEPTH = 2;
    static final int HOOK_LOG_MAX_LINES = 100;
    static final int HOOK_LOG_MAX_BYTES = 8 * 1024;
    static final int HOOK_WAKE_LOGS_CAP = 2048;
    static final int HOOK_STATE_MAX_BYTES = 16 * 1024;
    static final int HOOK_DISPATCH_MESSAGE_MAX_CHARS = 32 * 1024;
    static final int HOOK_EXEC_FAILURE_MAX = 5;
    static final int HOOK_EXEC_FAILURE_LINE_CAP = 300;
    static final long HOOK_SHUTDOWN_RETRY_FLOOR_MS = MIN_HOOK_DELAY_MS;
    static final int HOOK_GET_BUDGET_BYTES = 480_000;
    static final Duration HOOK_EVAL_TIMEOUT = Duration.ofSeconds(60);
    static final String HOOK_VALIDATION_BUDGET_PARAM = "validationBudgetMs";

    static final String SCHEDULED = "scheduled";
    static final String RUNNING = "running";
    static final String DISPATCHED = "dispatched";
    static final String EVICTED = "evicted";
    static final String CANCELLED = "cancelled";
    static final String EXPIRED = "expired";

    /**
     * {@code HOOK_EVAL_DEPTH}: how many hook evaluations enclose the current
     * call.
     */
    static final ScopedValue<Integer> DEPTH = ScopedValue.newInstance();

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final AgentRuntime runtime;
    private final ConcurrentHashMap<String, Task> tasks = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public HookService(Store store, EventBus events, AgentService agents,
                       AgentRuntime runtime) {
        this.store = store;
        this.events = events;
        this.agents = agents;
        this.runtime = runtime;
    }

    public void register(Router router) {
        router.register("hook.list", (p, c) -> wireList(p));
        router.register("hook.cancel",
                (p, c) -> {
                    String ws = requireWs(p);
                    return cancel(ws, p.requireString("hookId"), null);
                });
        router.register("hook.runNow",
                (p, c) -> {
                    String ws = requireWs(p);
                    return runNow(ws, p.requireString("hookId"));
                });
    }

    /** Stops every scheduler task (daemon shutdown); rows stay for the next boot. */
    public void close() {
        closed = true;
        for (Task t : tasks.values()) {
            t.abort();
        }
        tasks.clear();
    }

    private static String requireWs(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    static RpcException invalid(String msg) {
        return RpcException.invalidParams("invalid params: " + msg);
    }

    // ---- model ---------------------------------------------------------------------------------

    /** intent-core's {@code Hook}. */
    static final class Hook {
        String hookId;
        String workspaceId;
        String agentId;
        String name;
        String code;
        long delayMs;
        String cron;
        String runAt;
        String state;
        String createdAt;
        String lastRunAt;
        String nextRunAt;
        long runCount;
        String lastError;
        String lastLogs;
        String lastState;
        String expiresAt;
        boolean perpetual;
        long dispatchCount;

        static Hook fromRow(Map<String, Object> r) {
            var h = new Hook();
            h.hookId = (String) r.get("hook_id");
            h.workspaceId = (String) r.get("workspace_id");
            h.agentId = (String) r.get("agent_id");
            h.name = (String) r.get("name");
            h.code = (String) r.get("code");
            h.delayMs = r.get("delay_ms") instanceof Long l ? l : 0;
            h.cron = (String) r.get("cron");
            h.runAt = (String) r.get("run_at");
            h.state = (String) r.get("state");
            h.createdAt = (String) r.get("created_at");
            h.lastRunAt = (String) r.get("last_run_at");
            h.nextRunAt = (String) r.get("next_run_at");
            h.runCount = r.get("run_count") instanceof Long l ? l : 0;
            h.lastError = (String) r.get("last_error");
            h.lastLogs = (String) r.get("last_logs");
            h.lastState = (String) r.get("last_state");
            h.expiresAt = (String) r.get("expires_at");
            h.perpetual = r.get("perpetual") instanceof Long l && l != 0;
            h.dispatchCount = r.get("dispatch_count") instanceof Long l ? l : 0;
            return h;
        }

        boolean active() {
            return SCHEDULED.equals(state) || RUNNING.equals(state);
        }

        /** The serde shape of {@code Hook} (or the light {@code HookSummary}). */
        Map<String, Object> json(boolean light) {
            var m = new LinkedHashMap<String, Object>();
            m.put("hookId", hookId);
            m.put("workspaceId", workspaceId);
            m.put("agentId", agentId);
            m.put("name", name);
            if (!light) {
                m.put("code", code);
            }
            m.put("delayMs", delayMs);
            putOpt(m, "cron", cron);
            putOpt(m, "runAt", runAt);
            m.put("state", state);
            m.put("createdAt", createdAt);
            putOpt(m, "lastRunAt", lastRunAt);
            putOpt(m, "nextRunAt", nextRunAt);
            m.put("runCount", runCount);
            putOpt(m, "lastError", lastError);
            if (!light) {
                putOpt(m, "lastLogs", lastLogs);
                putOpt(m, "lastState", lastState);
            }
            putOpt(m, "expiresAt", expiresAt);
            m.put("perpetual", perpetual);
            m.put("dispatchCount", dispatchCount);
            return m;
        }

        Map<String, Object> json() {
            return json(false);
        }

        private static void putOpt(Map<String, Object> m, String k, String v) {
            if (v != null) {
                m.put(k, v);
            }
        }
    }

    /** {@code StateUpdate}: keep (null kind), clear, or set to {@code value}. */
    record StateUpdate(String kind, String value) {
        static final StateUpdate KEEP = new StateUpdate("keep", null);
        static final StateUpdate CLEAR = new StateUpdate("clear", null);

        void apply(Hook h) {
            switch (kind) {
                case "clear" -> h.lastState = null;
                case "set" -> h.lastState = value;
                default -> {
                    // keep
                }
            }
        }
    }

    /** {@code RunOutcome}. */
    record Outcome(
            String kind,
            String message,
            String logs,
            boolean logsLost,
            StateUpdate state,
            String execError,
            boolean timedOut) {
        static Outcome cont(String logs, StateUpdate state, String execError) {
            return new Outcome("continue", null, logs, false, state, execError,
                    false);
        }

        static Outcome dispatch(String message, String logs, StateUpdate state,
                                String execError) {
            return new Outcome("dispatch", message, logs, false, state, execError,
                    false);
        }

        static Outcome failed(String error, String logs, boolean lost,
                              boolean timedOut) {
            return new Outcome("failed", error, logs, lost, StateUpdate.KEEP, null,
                    timedOut);
        }
    }

    // ---- store ---------------------------------------------------------------------------------

    private Hook load(String hookId) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM hook WHERE hook_id = ?", hookId));
        return rows.isEmpty() ? null : Hook.fromRow(rows.getFirst());
    }

    private Hook require(String ws, String hookId) {
        Hook h = load(hookId);
        if (h == null || !h.workspaceId.equals(ws)) {
            throw RpcException.notFound("not found: hook " + hookId + " not found");
        }
        return h;
    }

    private void insert(Hook h) {
        store.tx(
                db -> store.exec(
                        db,
                        "INSERT INTO hook (hook_id, workspace_id, agent_id, name, code, delay_ms, state, created_at, last_run_at, next_run_at, run_count, last_error, last_logs, last_state, expires_at, perpetual, dispatch_count, cron, run_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        h.hookId,
                        h.workspaceId,
                        h.agentId,
                        h.name,
                        h.code,
                        h.delayMs,
                        h.state,
                        h.createdAt,
                        h.lastRunAt,
                        h.nextRunAt,
                        h.runCount,
                        h.lastError,
                        h.lastLogs,
                        h.lastState,
                        h.expiresAt,
                        h.perpetual ? 1L : 0L,
                        h.dispatchCount,
                        h.cron,
                        h.runAt));
    }

    private void update(String sql, Object... args) {
        store.tx(db -> store.exec(db, sql, args));
    }

    private List<Hook> byAgent(String agentId) {
        return store.tx(db -> store.rows(db, "SELECT * FROM hook WHERE agent_id = ? ORDER BY created_at", agentId))
                    .stream()
                    .map(Hook::fromRow)
                    .toList();
    }

    private List<Hook> byWorkspace(String ws) {
        return store.tx(db -> store.rows(db, "SELECT * FROM hook WHERE workspace_id = ? ORDER BY created_at", ws))
                    .stream()
                    .map(Hook::fromRow)
                    .toList();
    }

    /** {@code count_active_hooks_by_agent}: scheduled and running hooks. */
    public long activeCount(String agentId) {
        return store.tx(db -> store.rows(db, "SELECT COUNT(*) AS n FROM hook WHERE agent_id = ? AND state IN ('scheduled', 'running')", agentId))
                    .getFirst()
                    .get("n") instanceof Long l
                ? l : 0L;
    }

    /** Whether the agent owns an active (scheduled / running) hook. */
    public boolean hasActive(String agentId) {
        Long n = store.tx(db -> store.rows(db, "SELECT COUNT(*) AS n FROM hook WHERE agent_id = ? AND state IN ('scheduled', 'running')", agentId))
                      .getFirst()
                      .get("n") instanceof Long l
                ? l : 0L;
        return n > 0;
    }

    /** {@code active_hooks_for_agent}: the {@code waitingOnHooks} entries. */
    public List<Object> waitingOnHooks(String agentId) {
        var out = new ArrayList<Object>();
        for (Hook h : byAgent(agentId)) {
            if (!h.active()) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("hookId", h.hookId);
            m.put("name", h.name);
            if (h.nextRunAt != null) {
                m.put("nextRunAt", h.nextRunAt);
            }
            if (h.expiresAt != null) {
                m.put("expiresAt", h.expiresAt);
            }
            out.add(m);
        }
        return out;
    }

    // ---- time ----------------------------------------------------------------------------------

    static String iso(Instant t) {
        return DateTimeFormatter.ISO_INSTANT.format(t.truncatedTo(ChronoUnit.MICROS));
    }

    static String nextRunAtIso(long delayMs) {
        return iso(Instant.now().plusMillis(delayMs));
    }

    static Instant parseTime(String raw) {
        try {
            return OffsetDateTime.parse(raw).toInstant();
        } catch (DateTimeParseException | NullPointerException e) {
            return null;
        }
    }

    static long untilMs(Instant deadline) {
        return Math.max(0, Duration.between(Instant.now(), deadline).toMillis());
    }

    /**
     * {@code time_to_expiry}: null without a deadline; 0 when passed or
     * unparseable.
     */
    static Long timeToExpiry(String expiresAt) {
        if (expiresAt == null) {
            return null;
        }
        Instant d = parseTime(expiresAt);
        return d == null ? 0L : untilMs(d);
    }

    static boolean isExpired(String expiresAt) {
        Long t = timeToExpiry(expiresAt);
        return t != null && t == 0;
    }

    /** A (nextRunAt, sleep ms) pair. */
    record Fire(String at, long sleepMs) {}

    static Fire cronNextFire(String expr) {
        Cron c;
        try {
            c = Cron.parse(expr);
        } catch (CronError e) {
            throw invalid("hook.schedule: invalid `cron` expression (standard 5-field, no seconds): " + e.getMessage());
        }
        ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);
        ZonedDateTime next = c.next(now);
        if (next == null) {
            throw invalid("hook.schedule: `cron` expression has no computable next fire: no matching time within the search window");
        }
        String at = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").format(next);
        return new Fire(at, Math.max(0, Duration.between(now, next).toMillis()));
    }

    /** {@code hook_next_fire}: the post-run next fire for a rescheduling hook. */
    static Fire nextFire(Hook h) {
        if (h.cron != null) {
            return cronNextFire(h.cron);
        }
        return new Fire(nextRunAtIso(h.delayMs), Math.max(0, h.delayMs));
    }

    /** {@code resumed_next_run}. */
    static Fire resumedNextRun(Hook h) {
        if (h.runAt != null) {
            Instant d = parseTime(h.runAt);
            return new Fire(h.runAt, d == null ? 0 : untilMs(d));
        }
        if (h.cron != null) {
            Supplier<Fire> recomputed = () -> {
                try {
                    return cronNextFire(h.cron);
                } catch (RpcException e) {
                    return new Fire(nextRunAtIso(0), 0);
                }
            };
            if (RUNNING.equals(h.state)) {
                return recomputed.get();
            }
            Instant persisted = parseTime(h.nextRunAt);
            return persisted != null ? new Fire(h.nextRunAt, untilMs(persisted)) : recomputed.get();
        }
        Fire fresh = new Fire(nextRunAtIso(h.delayMs), Math.max(0, h.delayMs));
        if (RUNNING.equals(h.state)) {
            return fresh;
        }
        Instant persisted = parseTime(h.nextRunAt);
        if (persisted != null && persisted.isBefore(Instant.now().plusMillis(Math.max(0, h.delayMs)))) {
            return new Fire(h.nextRunAt, untilMs(persisted));
        }
        return fresh;
    }

    // ---- schedule ------------------------------------------------------------------------------

    private Object setting(String path) {
        return runtime.setting.apply(path);
    }

    private Features hookFeatures() {
        return Features.of(k -> setting("agentFeatures." + k)).forHook();
    }

    /** {@code hook_schedule_op}. */
    public Map<String, Object> schedule(String ws, String agentId,
            Map<?, ?> params) {
        int depth = DEPTH.isBound() ? DEPTH.get() : 0;
        if (depth >= MAX_HOOK_EVAL_DEPTH) {
            throw invalid("hook.schedule: nested hook validation limit reached; a hook may validate one replacement, but that validation must not schedule another hook");
        }
        if (!hookFeatures().backgroundHooks()) {
            throw invalid("hook.schedule: disabled in settings (agentFeatures.backgroundHooks = false)");
        }
        String name = params.get("name") instanceof String s ? s.strip() : "";
        if (name.isEmpty()) {
            throw invalid("hook.schedule: `name` is required");
        }
        if (name.codePointCount(0, name.length()) > MAX_HOOK_NAME_LEN) {
            throw invalid("hook.schedule: `name` must be at most " + MAX_HOOK_NAME_LEN + " characters");
        }
        if (!(params.get("code") instanceof String code) || code.isBlank()) {
            throw invalid("hook.schedule: `code` is required");
        }
        var present = new ArrayList<String>();
        for (String k : List.of("delayMs", "cron", "runAt")) {
            if (params.containsKey(k)) {
                present.add(k);
            }
        }
        if (present.isEmpty()) {
            throw invalid("hook.schedule: exactly one of `delayMs`, `cron`, or `runAt` is required");
        }
        if (present.size() > 1) {
            var keys = new ArrayList<String>();
            for (String k : present) {
                keys.add("`" + k + "`");
            }
            throw invalid("hook.schedule: " + String.join(" and ", keys) + " are mutually exclusive — pass exactly one schedule kind");
        }
        long delayMs = 0;
        String cron = null;
        String runAt = null;
        if (params.containsKey("delayMs")) {
            if (!(params.get("delayMs") instanceof Long d)) {
                throw invalid("hook.schedule: `delayMs` must be an integer");
            }
            if (d < MIN_HOOK_DELAY_MS) {
                throw invalid("hook.schedule: `delayMs` must be at least " + MIN_HOOK_DELAY_MS);
            }
            delayMs = d;
        } else if (params.containsKey("cron")) {
            int bytes = params.get("cron") instanceof String s ? s.getBytes(StandardCharsets.UTF_8).length : 0;
            if (bytes > HOOK_CRON_MAX_BYTES) {
                throw invalid("hook.schedule: `cron` is " + bytes + " bytes; the limit is " + HOOK_CRON_MAX_BYTES + " bytes (UTF-8)");
            }
            String expr = params.get("cron") instanceof String s ? s.strip() : "";
            if (expr.isEmpty()) {
                throw invalid("hook.schedule: `cron` must be a non-empty string");
            }
            cronNextFire(expr);
            cron = expr;
        } else {
            if (!(params.get("runAt") instanceof String raw)) {
                throw invalid("hook.schedule: `runAt` must be an RFC3339 timestamp string");
            }
            OffsetDateTime at;
            try {
                at = OffsetDateTime.parse(raw);
            } catch (DateTimeParseException e) {
                throw invalid("hook.schedule: `runAt` is not a valid RFC3339 timestamp: " + e.getMessage());
            }
            if (!at.toInstant().isAfter(Instant.now())) {
                throw invalid("hook.schedule: `runAt` must be in the future");
            }
            if (at.getYear() >= 9999) {
                throw invalid("hook.schedule: `runAt` is too far in the future");
            }
            runAt = iso(at.toInstant());
        }
        boolean perpetual = Boolean.TRUE.equals(params.get("perpetual"));
        if (perpetual && runAt != null) {
            throw invalid("hook.schedule: `perpetual` cannot be combined with `runAt` — a runAt hook fires exactly once");
        }
        Long ttlParam = params.get("ttlMs") instanceof Long l ? l : null;
        Long ttl;
        if (runAt != null) {
            if (params.containsKey("ttlMs")) {
                throw invalid("hook.schedule: `ttlMs` cannot be combined with `runAt` — the hook expires 1 hour after its fire time");
            }
            ttl = null;
        } else if (cron != null) {
            ttl = Math.clamp(ttlParam == null ? MAX_CRON_HOOK_TTL_MS : ttlParam, MIN_HOOK_DELAY_MS, MAX_CRON_HOOK_TTL_MS);
        } else {
            ttl = Math.clamp(ttlParam == null ? MAX_HOOK_TTL_MS : ttlParam, MIN_HOOK_DELAY_MS, MAX_HOOK_TTL_MS);
        }
        long cap = setting("hooks.maxPerAgent") instanceof Long l ? l : 5;
        long active = byAgent(agentId)
                .stream()
                .filter(Hook::active)
                .count();
        if (active >= cap) {
            throw invalid("hook.schedule: agent already has " + active + " active hooks (max " + cap + ")");
        }
        Instant created = Instant.now();
        var h = new Hook();
        h.hookId = UUID.randomUUID().toString();
        h.workspaceId = ws;
        h.agentId = agentId;
        h.name = name;
        h.code = code;
        h.delayMs = delayMs;
        h.cron = cron;
        h.runAt = runAt;
        h.state = RUNNING;
        h.createdAt = iso(created);
        h.expiresAt = runAt != null ? iso(parseTime(runAt).plusMillis(RUN_AT_GRACE_MS)) : iso(created.plusMillis(ttl));
        h.perpetual = perpetual;

        Duration hookTimeout = HOOK_EVAL_TIMEOUT;
        Long budget = params.get(HOOK_VALIDATION_BUDGET_PARAM) instanceof Long b && b >= 0 && b < hookTimeout.toMillis()
                ? b
                : null;
        if (budget != null && budget < MIN_FIRST_RUN_BUDGET_MS) {
            throw invalid("hook.schedule: only " + budget + " ms of this call's budget is left for the first run (at least " + MIN_FIRST_RUN_BUDGET_MS + " ms is needed); schedule the hook in a new workspace_api call");
        }
        Outcome outcome = runScript(h, budget != null ? Duration.ofMillis(budget) : hookTimeout,
                depth);
        boolean firstRunTimedOut = false;
        if (outcome.kind().equals("failed") && outcome.timedOut() && budget != null) {
            firstRunTimedOut = true;
            outcome = Outcome.cont(null, StateUpdate.KEEP, "first run stopped after " + budget + " ms so ws.hook.schedule could return within its workspace_api call budget; the hook is scheduled and later runs get the full " + hookTimeout.toSeconds() + " s budget");
        }
        Map<String, Object> out = commitValidation(h, outcome);
        if (firstRunTimedOut) {
            out.put("firstRunTimedOut", true);
        }
        return out;
    }

    /** {@code commit_hook_validation}. */
    private Map<String, Object> commitValidation(Hook h, Outcome outcome) {
        if (!store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE id = ?", h.workspaceId)).isEmpty() || WorkspaceService.CHIEF_ID.equals(h.workspaceId)) {
            // workspace present
        } else {
            throw RpcException.notFound("not found: workspace " + h.workspaceId);
        }
        switch (outcome.kind()) {
            case "failed" -> throw invalid("hook.schedule: first run failed: " + outcome.message());
            case "interrupted" -> throw RpcException.internal("daemon is shutting down");
            default -> {
                // below
            }
        }
        h.lastRunAt = iso(Instant.now());
        h.runCount = 1;
        h.lastLogs = outcome.logs();
        h.lastError = outcome.execError();
        outcome.state().apply(h);
        var out = new LinkedHashMap<String, Object>();
        if (outcome.kind().equals("dispatch")) {
            h.dispatchCount = 1;
            if (h.perpetual) {
                boolean expired = isExpired(h.expiresAt);
                h.state = expired ? EXPIRED : SCHEDULED;
                Long initial = null;
                if (!expired) {
                    Fire f = h.runAt != null ? new Fire(h.runAt, untilMs(parseTime(h.runAt))) : nextFire(h);
                    h.nextRunAt = f.at();
                    initial = f.sleepMs();
                }
                insert(h);
                emit("hook:run-completed", h, null);
                wakeOwner(h, withWakeLogs(outcome.message(), h.lastLogs), "dispatched");
                emit("hook:dispatched", h, null);
                out.put("hook", h.json());
                out.put("dispatched", true);
                if (expired) {
                    finishExpiry(h);
                    return out;
                }
                emit("hook:scheduled", h, h.nextRunAt);
                spawn(h, initial);
                return out;
            }
            h.state = DISPATCHED;
            insert(h);
            emit("hook:run-completed", h, null);
            wakeOwner(h, withWakeLogs(outcome.message(), h.lastLogs), "dispatched");
            emit("hook:dispatched", h, null);
            out.put("hook", h.json());
            out.put("dispatched", true);
            return out;
        }
        if (isExpired(h.expiresAt)) {
            h.state = EXPIRED;
            insert(h);
            emit("hook:run-completed", h, null);
            finishExpiry(h);
            out.put("hook", h.json());
            out.put("dispatched", false);
            return out;
        }
        h.state = SCHEDULED;
        Fire f = h.runAt != null ? new Fire(h.runAt, untilMs(parseTime(h.runAt))) : nextFire(h);
        h.nextRunAt = f.at();
        insert(h);
        emit("hook:run-completed", h, h.nextRunAt);
        emit("hook:scheduled", h, h.nextRunAt);
        spawn(h, f.sleepMs());
        out.put("hook", h.json());
        out.put("dispatched", false);
        return out;
    }

    // ---- script run ----------------------------------------------------------------------------

    /** {@code run_hook_script}: one evaluation with the owner's {@code ws.*} host. */
    private Outcome runScript(Hook h, Duration timeout, int depth) {
        var session = agents.load(h.agentId);
        if (session == null) {
            return Outcome.failed("not found: agent session " + h.agentId, null, true, false);
        }
        boolean sub = session.parentAgentId != null || session.isBackground;
        boolean chief = SystemPrompt.CHIEF_WORKSPACE_ID.equals(session.workspaceId);
        var bindings = new AgentBindings(runtime, session);
        var server = new WorkspaceMcpServer(
                Version.DAEMON,
                chief,
                hookFeatures(),
                sub,
                List.of(),
                bindings.plainFolder(),
                false,
                false,
                timeout,
                () -> bindings);
        String stateLiteral = "null";
        if (h.lastState != null) {
            try {
                Json.parse(h.lastState);
                stateLiteral = "JSON.parse(" + Json.write(h.lastState) + ")";
            } catch (RuntimeException e) {
                // corrupt row: null
            }
        }
        String body = scriptEnvelope(h.code, stateLiteral);
        Object value;
        try {
            value = server.evalScript(body, timeout,
                    call -> ScopedValue.where(DEPTH, depth + 1).call(call::get));
        } catch (JsError e) {
            if (closed) {
                return new Outcome("interrupted", null, null, true, StateUpdate.KEEP, null,
                        false);
            }
            return Outcome.failed(e.getMessage(), null, true, "timeout".equals(e.kind));
        }
        return runOutcome(value);
    }

    static String scriptEnvelope(String code, String stateLiteral) {
        return "const __hook_logs = [];\n"
                + "let __hook_logs_bytes = 0;\n"
                + "let __hook_logs_dropped = false;\n"
                + "const __hook_byte_len = (s) => {\n"
                + "  let n = 0;\n"
                + "  for (let i = 0; i < s.length; i++) {\n"
                + "    const c = s.codePointAt(i);\n"
                + "    if (c > 0xffff) i++;\n"
                + "    n += c <= 0x7f ? 1 : c <= 0x7ff ? 2 : c <= 0xffff ? 3 : 4;\n"
                + "  }\n"
                + "  return n;\n"
                + "};\n"
                + "const __hook_log = (...args) => {\n"
                + "  const line = args.map((a) => {\n"
                + "    if (typeof a === 'string') return a;\n"
                + "    try { const s = JSON.stringify(a); return s === undefined ? String(a) : s; }\n"
                + "    catch (_e) { return String(a); }\n"
                + "  }).join(' ');\n"
                + "  __hook_logs.push(line);\n"
                + "  __hook_logs_bytes += __hook_byte_len(line) + 1;\n"
                + "  while (__hook_logs.length > "
                + HOOK_LOG_MAX_LINES
                + " || __hook_logs_bytes > "
                + HOOK_LOG_MAX_BYTES
                + ") {\n"
                + "    const dropped = __hook_logs.shift();\n"
                + "    if (dropped === undefined) break;\n"
                + "    __hook_logs_bytes -= __hook_byte_len(dropped) + 1;\n"
                + "    __hook_logs_dropped = true;\n"
                + "  }\n"
                + "};\n"
                + "const console = { log: __hook_log, info: __hook_log, warn: __hook_log, error: __hook_log };\n"
                + "const __hook_exec_failures = [];\n"
                + "let __hook_exec_failed_total = 0;\n"
                + "if (globalThis.ws && ws.host && typeof ws.host.exec === 'function') {\n"
                + "  const __hook_exec_inner = ws.host.exec;\n"
                + "  ws.host.exec = async (opts) => {\n"
                + "    const r = await __hook_exec_inner(opts);\n"
                + "    try {\n"
                + "      if (r && (r.timedOut === true || (typeof r.exitCode === 'number' && r.exitCode !== 0))) {\n"
                + "        __hook_exec_failed_total += 1;\n"
                + "        const argc = ((opts && opts.args) || []).length;\n"
                + "        const cmd = ((opts && opts.command) || '?') + (argc ? ' (' + argc + ' args)' : '');\n"
                + "        const why = r.timedOut === true ? 'timed out' : 'exit code ' + r.exitCode;\n"
                + "        const stderr = (typeof r.stderr === 'string' ? r.stderr : '').trim();\n"
                + "        let line = cmd + ' -> ' + why + (stderr ? ': ' + stderr : '');\n"
                + "        if (line.length > "
                + HOOK_EXEC_FAILURE_LINE_CAP
                + ") line = line.slice(0, "
                + HOOK_EXEC_FAILURE_LINE_CAP
                + ") + '…';\n"
                + "        if (__hook_exec_failures.length < "
                + HOOK_EXEC_FAILURE_MAX
                + ") __hook_exec_failures.push(line);\n"
                + "      }\n"
                + "    } catch (_e) {}\n"
                + "    return r;\n"
                + "  };\n"
                + "}\n"
                + "const hookState = "
                + stateLiteral
                + ";\n"
                + "let __hook_user;\n"
                + "let __hook_threw = false;\n"
                + "let __hook_err = '';\n"
                + "try {\n"
                + "  __hook_user = await (async () => { "
                + code
                + "\n})();\n"
                + "} catch (e) {\n"
                + "  __hook_threw = true;\n"
                + "  __hook_err = String(e);\n"
                + "}\n"
                + "const __logs = __hook_logs.length === 0 ? '' :\n"
                + "  (__hook_logs_dropped ? '[earlier log lines truncated]\\n' : '') + __hook_logs.join('\\n');\n"
                + "if (__hook_threw) return { __k: 'e', __v: __hook_err, __logs, __execFailures: __hook_exec_failures, __execFailedTotal: __hook_exec_failed_total };\n"
                + "return { __k: __hook_user === undefined ? 'u' : 'v', __v: __hook_user, __logs, __execFailures: __hook_exec_failures, __execFailedTotal: __hook_exec_failed_total };";
    }

    /** {@code run_outcome}. */
    static Outcome runOutcome(Object value) {
        if (!(value instanceof Map<?, ?> v)) {
            return Outcome.failed("engine: unexpected hook eval envelope", null, true, false);
        }
        String logs = v.get("__logs") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String execError = execFailures(v.get("__execFailures"), v.get("__execFailedTotal"));
        Object k = v.get("__k");
        if ("u".equals(k)) {
            return Outcome.cont(logs, StateUpdate.KEEP, execError);
        }
        if ("v".equals(k)) {
            return parseOutcome(v.get("__v"), logs, execError);
        }
        if ("e".equals(k)) {
            String err = v.get("__v") instanceof String s ? s : "(unknown script error)";
            return Outcome.failed(err, logs, false, false);
        }
        return Outcome.failed("engine: unexpected hook eval envelope", null, true, false);
    }

    static Outcome parseOutcome(Object v, String logs, String execError) {
        String[] logsBox = {logs};
        StateUpdate state = parseState(v, logsBox);
        if (v instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("dispatch"))) {
            String message = boundWakeText(m.get("message") instanceof String s ? s : "(hook dispatched with no message)");
            return Outcome.dispatch(message, logsBox[0], state, execError);
        }
        return Outcome.cont(logsBox[0], state, execError);
    }

    static String execFailures(Object v, Object total) {
        if (!(v instanceof List<?> l)) {
            return null;
        }
        var lines = new ArrayList<String>();
        for (Object o : l) {
            if (o instanceof String s && !s.isEmpty()) {
                lines.add(GitCli.redactCredentials(s));
            }
        }
        if (lines.isEmpty()) {
            return null;
        }
        long t = Math.max(total instanceof Long n ? n : lines.size(),
                lines.size());
        long omitted = t - lines.size();
        String more = omitted > 0 ? "; …and " + omitted + " more not shown" : "";
        return "last run: "
                + t
                + " host exec call"
                + (t == 1 ? "" : "s")
                + " failed (the run itself completed): "
                + String.join("; ", lines)
                + more;
    }

    static StateUpdate parseState(Object v, String[] logs) {
        if (!(v instanceof Map<?, ?> m) || !m.containsKey("state")) {
            return StateUpdate.KEEP;
        }
        Object state = m.get("state");
        if (state == null) {
            return StateUpdate.CLEAR;
        }
        String serialized = Json.write(state);
        int bytes = serialized.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > HOOK_STATE_MAX_BYTES) {
            String warning = "[hook state dropped: " + bytes + " bytes exceeds the " + HOOK_STATE_MAX_BYTES + "-byte cap; previous state kept]";
            String combined = logs[0] == null ? warning : logs[0] + "\n" + warning;
            logs[0] = tailTruncate(combined, HOOK_LOG_MAX_BYTES);
            return StateUpdate.KEEP;
        }
        return new StateUpdate("set", serialized);
    }

    static String tailTruncate(String s, int maxBytes) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        if (b.length <= maxBytes) {
            return s;
        }
        int start = b.length - maxBytes;
        while (start < b.length && (b[start] & 0xC0) == 0x80) {
            start++;
        }
        return new String(b, start, b.length - start, StandardCharsets.UTF_8);
    }

    /** v1 {@code hook_wake_logs_section}. */
    static String withWakeLogs(String message, String logs) {
        if (logs == null || logs.isEmpty()) {
            return message;
        }
        int chars = logs.codePointCount(0, logs.length());
        if (chars <= HOOK_WAKE_LOGS_CAP) {
            return message + "\n\n[hook logs]\n" + logs;
        }
        int start = logs.offsetByCodePoints(0, chars - HOOK_WAKE_LOGS_CAP);
        return message + "\n\n[hook logs]\n[earlier log lines truncated]\n" + logs.substring(start);
    }

    /** {@code bound_wake_text}. */
    static String boundWakeText(String text) {
        int total = text.codePointCount(0, text.length());
        if (total <= HOOK_DISPATCH_MESSAGE_MAX_CHARS) {
            return text;
        }
        int end = text.offsetByCodePoints(0, HOOK_DISPATCH_MESSAGE_MAX_CHARS);
        return text.substring(0, end)
                + "\n[hook message truncated: "
                + (total - HOOK_DISPATCH_MESSAGE_MAX_CHARS)
                + " of "
                + total
                + " chars omitted past the "
                + HOOK_DISPATCH_MESSAGE_MAX_CHARS
                + "-char cap — have the hook dispatch a summary and read the full data directly]";
    }

    /**
     * {@code clean_terminal_text}: escapes stripped, carriage-return redraws
     * collapsed.
     */
    static String cleanTerminalText(String input) {
        String text = TerminalText.stripAnsi(input);
        if (!text.contains("\r")) {
            return text;
        }
        var out = new StringBuilder();
        String[] lines = text.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            if (i > 0) {
                out.append('\n');
            }
            String line = lines[i];
            while (line.endsWith("\r")) {
                line = line.substring(0, line.length() - 1);
            }
            int cr = line.lastIndexOf('\r');
            out.append(cr >= 0 ? line.substring(cr + 1) : line);
        }
        return out.toString();
    }

    // ---- scheduler -----------------------------------------------------------------------------

    /** One hook's scheduler task. */
    private final class Task {
        final String hookId;
        final String agentId;
        final String workspaceId;
        final LinkedBlockingQueue<Boolean> control = new LinkedBlockingQueue<>();
        volatile boolean aborted;
        Thread thread;

        Task(String hookId, String agentId, String workspaceId) {
            this.hookId = hookId;
            this.agentId = agentId;
            this.workspaceId = workspaceId;
        }

        void abort() {
            aborted = true;
            if (thread != null) {
                thread.interrupt();
            }
        }
    }

    /** {@code spawn_hook_task_with_initial_delay}. */
    private void spawn(Hook hook, Long initialDelay) {
        if (closed) {
            return;
        }
        var task = new Task(hook.hookId, hook.agentId, hook.workspaceId);
        Task prev = tasks.put(hook.hookId, task);
        if (prev != null) {
            prev.abort();
        }
        task.thread = Thread.ofVirtual()
                .name("hook-" + hook.hookId)
                .unstarted(() -> loop(task, hook, initialDelay));
        task.thread.start();
    }

    private void loop(Task task, Hook hook, Long initialDelay) {
        long delay = initialDelay != null ? initialDelay : Math.max(0, hook.delayMs);
        try {
            while (!task.aborted && !closed) {
                Long toExpiry = timeToExpiry(hook.expiresAt);
                boolean expiryFirst = toExpiry != null && toExpiry < delay;
                long wait = expiryFirst ? toExpiry : delay;
                Boolean ctl;
                try {
                    ctl = task.control.poll(wait, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    break;
                }
                if (task.aborted || closed) {
                    break;
                }
                if (ctl == null && expiryFirst) {
                    expire(hook);
                    break;
                }
                if (isExpired(hook.expiresAt)) {
                    expire(hook);
                    break;
                }
                Long next;
                try {
                    next = executeRun(task, hook);
                } catch (RuntimeException e) {
                    if (task.aborted || closed) {
                        break;
                    }
                    evictAfterStoreError(hook, e);
                    break;
                }
                if (next == null) {
                    break;
                }
                delay = next;
            }
        } finally {
            tasks.remove(task.hookId, task);
        }
    }

    /**
     * {@code execute_hook_run}: one scheduled run; the next sleep, or null when
     * the hook ended.
     */
    private Long executeRun(Task task, Hook h) {
        Hook current = load(h.hookId);
        if (current == null || !current.active()) {
            return null;
        }
        update("UPDATE hook SET state = ? WHERE hook_id = ?", RUNNING, h.hookId);
        h.state = RUNNING;
        if (isExpired(h.expiresAt)) {
            expire(h);
            return null;
        }
        emit("hook:run-started", h, null);
        Outcome outcome = runScript(h, HOOK_EVAL_TIMEOUT, 0);
        if (task.aborted || closed) {
            return null;
        }
        String lastRunAt = iso(Instant.now());
        switch (outcome.kind()) {
            case "continue" -> {
                boolean expired = isExpired(h.expiresAt);
                Fire next = null;
                if (!expired && h.runAt == null) {
                    try {
                        next = nextFire(h);
                    } catch (RpcException e) {
                        LOG.log(Level.WARNING, "cron schedule exhausted; expiring hook " + h.hookId);
                    }
                }
                String nextState = next == null ? EXPIRED : SCHEDULED;
                String nextAt = next == null ? null : next.at();
                if (!recordOutcome(h, lastRunAt, nextAt, nextState, outcome, 0,
                        null, true)) {
                    return null;
                }
                if (next == null) {
                    emit("hook:run-completed", h, null);
                    if (h.runAt != null && !expired) {
                        finishRunAtFire(h);
                    } else {
                        finishExpiry(h);
                    }
                    return null;
                }
                emit("hook:run-completed", h, next.at());
                return next.sleepMs();
            }
            case "dispatch" -> {
                Fire next = null;
                String nextState = DISPATCHED;
                if (h.perpetual) {
                    if (!isExpired(h.expiresAt)) {
                        try {
                            next = nextFire(h);
                        } catch (RpcException e) {
                            LOG.log(Level.WARNING, "cron schedule exhausted; expiring hook " + h.hookId);
                        }
                    }
                    nextState = next != null ? SCHEDULED : EXPIRED;
                }
                String nextAt = next == null ? null : next.at();
                if (!recordOutcome(h, lastRunAt, nextAt, nextState, outcome,
                        h.dispatchCount + 1, null, true)) {
                    return null;
                }
                emit("hook:run-completed", h, null);
                wakeOwner(h, withWakeLogs(outcome.message(), h.lastLogs), "dispatched");
                emit("hook:dispatched", h, null);
                if (h.perpetual) {
                    if (next == null) {
                        finishExpiry(h);
                        return null;
                    }
                    emit("hook:scheduled", h, h.nextRunAt);
                    return next.sleepMs();
                }
                return null;
            }
            case "interrupted" -> {
                Fire f = resumedNextRun(h);
                if (f.sleepMs() < HOOK_SHUTDOWN_RETRY_FLOOR_MS) {
                    f = new Fire(nextRunAtIso(MIN_HOOK_DELAY_MS), HOOK_SHUTDOWN_RETRY_FLOOR_MS);
                }
                update("UPDATE hook SET next_run_at = ?, state = ? WHERE hook_id = ?",
                        f.at(), SCHEDULED, h.hookId);
                h.state = SCHEDULED;
                h.nextRunAt = f.at();
                emit("hook:scheduled", h, f.at());
                return f.sleepMs();
            }
            default -> {
                if (!recordOutcome(h, lastRunAt, null, EVICTED, outcome, 0,
                        outcome.message(), !outcome.logsLost())) {
                    return null;
                }
                emit("hook:evicted", h, null);
                String notice = "Your background hook \"" + h.name + "\" was evicted after a failed run: " + boundWakeText(outcome.message());
                if (!outcome.logsLost()) {
                    notice = withWakeLogs(notice, outcome.logs());
                }
                wakeOwner(h, notice, "evicted");
                return null;
            }
        }
    }

    /**
     * #4306: records a finished hook run's full outcome (run count, timestamps,
     * logs, carried state, error, dispatch floor, and next state) in a single
     * guarded transaction. Returns false if the hook was already cancelled or
     * reached a terminal state before this write landed.
     */
    private boolean recordOutcome(
            Hook h,
            String lastRunAt,
            String nextRunAt,
            String nextState,
            Outcome outcome,
            long dispatchFloor,
            String errorOverride,
            boolean updateLogs) {
        String stateKind = outcome.state().kind();
        String stateVal = outcome.state().value();
        String nextError = errorOverride != null ? errorOverride : outcome.execError();
        long[] updatedCounts = store.tx(
                db -> {
                    var rows = store.rows(db, "SELECT state, last_run_at, run_count, dispatch_count FROM hook WHERE hook_id = ?", h.hookId);
                    if (rows.isEmpty()) {
                        return null;
                    }
                    var row = rows.getFirst();
                    String currentState = (String) row.get("state");
                    if (CANCELLED.equals(currentState)
                            || EVICTED.equals(currentState)
                            || DISPATCHED.equals(currentState)
                            || EXPIRED.equals(currentState)) {
                        return null;
                    }
                    long curRuns = row.get("run_count") instanceof Long l ? l : 0L;
                    long curDispatches = row.get("dispatch_count") instanceof Long l ? l : 0L;
                    long nextRuns = Objects.equals(row.get("last_run_at"), lastRunAt) ? curRuns : curRuns + 1;
                    long nextDispatches = Math.max(curDispatches, dispatchFloor);
                    store.exec(db, "UPDATE hook SET run_count = ?, last_run_at = ?, next_run_at = ?, state = ?, dispatch_count = ?, last_error = ? WHERE hook_id = ?",
                            nextRuns, lastRunAt, nextRunAt, nextState, nextDispatches, nextError, h.hookId);
                    if (updateLogs) {
                        store.exec(db, "UPDATE hook SET last_logs = ? WHERE hook_id = ?", outcome.logs(), h.hookId);
                    }
                    if ("clear".equals(stateKind)) {
                        store.exec(db, "UPDATE hook SET last_state = NULL WHERE hook_id = ?", h.hookId);
                    } else if ("set".equals(stateKind)) {
                        store.exec(db, "UPDATE hook SET last_state = ? WHERE hook_id = ?", stateVal, h.hookId);
                    }
                    return new long[] {nextRuns, nextDispatches};
                });
        if (updatedCounts == null) {
            return false;
        }
        h.runCount = updatedCounts[0];
        h.dispatchCount = updatedCounts[1];
        h.lastRunAt = lastRunAt;
        h.nextRunAt = nextRunAt;
        h.state = nextState;
        h.lastError = nextError;
        if (updateLogs) {
            h.lastLogs = outcome.logs();
        }
        outcome.state().apply(h);
        return true;
    }

    private void evictAfterStoreError(Hook h, RuntimeException cause) {
        String error = "scheduler stopped after a store error: " + cause.getMessage();
        LOG.log(Level.WARNING, "evicting hook " + h.hookId + " after store error: " + error);
        try {
            update("UPDATE hook SET last_error = ?, state = ? WHERE hook_id = ?",
                    error, EVICTED, h.hookId);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to persist hook eviction: " + e.getMessage());
        }
        h.state = EVICTED;
        h.nextRunAt = null;
        h.lastError = error;
        emit("hook:evicted", h, null);
        wakeOwner(h, "Your background hook \"" + h.name + "\" was evicted after an internal error: " + boundWakeText(error), "evicted");
    }

    /** {@code expire_hook}. */
    private void expire(Hook h) {
        Hook current = load(h.hookId);
        if (current == null || !current.active()) {
            return;
        }
        update("UPDATE hook SET state = ?, next_run_at = NULL WHERE hook_id = ?", EXPIRED, h.hookId);
        h.state = EXPIRED;
        h.nextRunAt = null;
        finishExpiry(h);
    }

    private void finishExpiry(Hook h) {
        emit("hook:expired", h, null);
        String tally = h.perpetual ? h.runCount
                + " run"
                + (h.runCount == 1 ? "" : "s")
                + ", "
                + h.dispatchCount
                + " dispatch"
                + (h.dispatchCount == 1 ? "" : "es")
                : h.runCount
                + " run"
                + (h.runCount == 1 ? "" : "s")
                + " completed without a dispatch";
        String notice = "Your background hook \""
                + h.name
                + "\" expired after reaching its TTL ("
                + tally
                + "). Schedule a new hook via ws.hook.schedule if the condition is still worth watching — the original script is retrievable via ws.hook.get(\""
                + h.hookId
                + "\").";
        wakeOwner(h, withWakeLogs(notice, h.lastLogs), "expired");
    }

    private void finishRunAtFire(Hook h) {
        emit("hook:expired", h, null);
        String notice = "Your one-shot timer hook \""
                + h.name
                + "\" (scheduled for "
                + (h.runAt == null ? "" : h.runAt)
                + ") fired and is now retired. Schedule a new hook via ws.hook.schedule if you need another timer — the original script is retrievable via ws.hook.get(\""
                + h.hookId
                + "\").";
        wakeOwner(h, withWakeLogs(notice, h.lastLogs), "expired");
    }

    /** {@code wake_hook_owner}. */
    private void wakeOwner(Hook h, String message, String reason) {
        boolean stillActive = h.perpetual && !EXPIRED.equals(h.state);
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", "hook_wake");
        metadata.put("hookId", h.hookId);
        metadata.put("hookName", h.name);
        metadata.put("reason", reason);
        if (reason.equals("dispatched")) {
            metadata.put("hookStillActive", stillActive);
        }
        String note = switch (reason) {
            case "dispatched" -> stillActive ? "[This hook remains active until " + (h.expiresAt == null ? "its TTL elapses" : h.expiresAt) + " — cancel via ws.hook.cancel when no longer needed.]" : "[This hook is now retired and will not run again — recover its script via ws.hook.get(\"" + h.hookId + "\") and reschedule via ws.hook.schedule if still needed.]";
            case "evicted" -> "[This hook will not run again. Recover its script via ws.hook.get(\"" + h.hookId + "\") and schedule a new hook via ws.hook.schedule if the condition is still worth watching.]";
            default -> null;
        };
        String content = "[Background hook \"" + h.name + "\"] " + cleanTerminalText(message);
        if (note != null) {
            content += "\n\n" + note;
        }
        String wakeId = "hw-" + UUID.randomUUID();
        String now = iso(Instant.now());
        try {
            update("INSERT OR IGNORE INTO hook_pending_wake (id, hook_id, workspace_id, agent_id, content, metadata_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    wakeId, h.hookId, h.workspaceId, h.agentId, content, Json.write(metadata), now);
        } catch (RuntimeException ignored) {
            // Best-effort outbox write.
        }
        try {
            agents.deliverWake(h.workspaceId, h.agentId, content, metadata, null);
            try {
                update("DELETE FROM hook_pending_wake WHERE id = ?", wakeId);
            } catch (RuntimeException ignored) {
            }
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "hook owner wake delivery failed for " + h.hookId + ": " + e.getMessage());
        }
    }

    /**
     * #4194: drain any undelivered {@code hook_pending_wake} outbox rows after
     * restart.
     */
    @SuppressWarnings("unchecked")
    void drainPendingWakes() {
        List<Map<String, Object>> pending;
        try {
            pending = store.tx(db -> store.rows(db, "SELECT id, hook_id, workspace_id, agent_id, content, metadata_json FROM hook_pending_wake ORDER BY created_at ASC LIMIT 50"));
        } catch (RuntimeException e) {
            return;
        }
        for (var r : pending) {
            String id = (String) r.get("id");
            String ws = (String) r.get("workspace_id");
            String agentId = (String) r.get("agent_id");
            String content = (String) r.get("content");
            Map<String, Object> md = r.get("metadata_json") instanceof String j && Json.parse(j) instanceof Map<?, ?> m
                    ? (Map<String, Object>) m
                    : Map.of();
            try {
                agents.deliverWake(ws, agentId, content, md, null);
                update("DELETE FROM hook_pending_wake WHERE id = ?", id);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "pending hook wake redelivery failed for " + r.get("hook_id") + ": " + e.getMessage());
            }
        }
    }

    /** #4194: run one keyed {@code hook.run} job (draining pending wakes first). */
    Long runHookJob(String hookId) {
        drainPendingWakes();
        Hook h = load(hookId);
        if (h == null || !h.active()) {
            return null;
        }
        return executeRun(new Task(h.hookId, h.workspaceId, h.agentId), h);
    }

    /** {@code emit_hook_event}. */
    private void emit(String type, Hook h, String nextRunAt) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", h.workspaceId);
        data.put("agentId", h.agentId);
        data.put("hookId", h.hookId);
        data.put("name", h.name);
        data.put("state", h.state);
        data.put("perpetual", h.perpetual);
        data.put("dispatchCount", h.dispatchCount);
        if (nextRunAt != null) {
            data.put("nextRunAt", nextRunAt);
        }
        if (h.lastError != null && type.equals("hook:evicted")) {
            data.put("lastError", h.lastError);
        }
        events.publishSession(type, h.workspaceId, h.agentId, data);
    }

    // ---- list / get / cancel / runNow ----------------------------------------------------------

    /**
     * {@code hook_list_op} (the MCP read): active rows, plus light retired rows
     * when asked.
     */
    public List<Object> list(String ws, boolean includeRetired) {
        var out = new ArrayList<Object>();
        for (Hook h : byWorkspace(ws)) {
            if (h.active()) {
                out.add(h.json());
            } else if (includeRetired) {
                out.add(h.json(true));
            }
        }
        return out;
    }

    /** {@code hook_list_page_op}: the paged wire read. */
    private Map<String, Object> wireList(Params p) {
        String ws = requireWs(p);
        Map<String, Object> raw = p.raw();
        boolean includeRetired = Boolean.TRUE.equals(raw.get("includeRetired"));
        int limit = HOOK_LIST_PAGE_DEFAULT_LIMIT;
        if (raw.containsKey("limit")) {
            if (!(raw.get("limit") instanceof Long l) || l < 1 || l > HOOK_LIST_PAGE_MAX_LIMIT) {
                throw invalid("hook.list: limit must be an integer from 1 to 200");
            }
            limit = l.intValue();
        }
        String cursor = null;
        if (raw.containsKey("cursor")) {
            if (!(raw.get("cursor") instanceof String c) || c.isEmpty()) {
                throw invalid("hook.list: cursor must be a nonempty string");
            }
            cursor = c;
        }
        String scope = Json.write(List.of("hook.list", ws, includeRetired));
        String[] after;
        try {
            after = ScriptService.boundary(new ListOptions(false, limit, cursor), scope);
        } catch (RpcException e) {
            throw invalid("hook.list: invalid or mismatched cursor");
        }
        var rows = byWorkspace(ws)
                .stream()
                .filter(h -> includeRetired || h.active())
                .sorted((a, b) -> {
                    int c = a.createdAt.compareTo(b.createdAt);
                    return c != 0 ? c : a.hookId.compareTo(b.hookId);
                })
                .filter(h -> after == null || compareKey(h, after) > 0)
                .toList();
        var page = new ArrayList<Object>();
        long bytes = 0;
        for (Hook h : rows) {
            var row = h.json(!h.active());
            ScriptService.boundRow(row, HOOK_LIST_PAGE_MAX_BYTES - 1024, List.of("hookId", "workspaceId", "agentId", "createdAt", "status"));
            long len = Json.write(row).getBytes(StandardCharsets.UTF_8).length + 1L;
            if (page.size() == limit || (!page.isEmpty() && bytes + len > HOOK_LIST_PAGE_MAX_BYTES)) {
                break;
            }
            bytes += len;
            page.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("hooks", page);
        if (page.size() < rows.size()) {
            Hook last = rows.get(page.size() - 1);
            out.put("nextCursor", ScriptService.cursor(scope, last.createdAt, last.hookId));
        }
        return out;
    }

    private static int compareKey(Hook h, String[] b) {
        int c = h.createdAt.compareTo(b[0]);
        return c != 0 ? c : h.hookId.compareTo(b[1]);
    }

    /** {@code hook_get_op} plus the binding's code paging. */
    public Map<String, Object> get(String ws, String hookId, int codeOffset) {
        var row = require(ws, hookId).json();
        ScriptService.pageTextField(row, "code", codeOffset, HOOK_GET_BUDGET_BYTES);
        return row;
    }

    /** {@code hook_cancel_op}: {@code caller} null is the wire (app) path. */
    public Map<String, Object> cancel(String ws, String hookId, String caller) {
        Hook h = require(ws, hookId);
        if (caller != null && !caller.equals(h.agentId)) {
            throw invalid("hook.cancel: hook " + hookId + " is owned by agent " + h.agentId + " — you can only cancel your own hooks");
        }
        if (!h.active()) {
            throw invalid("hook.cancel: hook " + hookId + " is not active");
        }
        cancelActive(h, caller == null ? "This hook was cancelled from the app." : null);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("hook", h.json());
        return out;
    }

    private void cancelActive(Hook h, String notice) {
        abortTask(h.hookId);
        update("UPDATE hook SET state = ?, next_run_at = NULL WHERE hook_id = ?", CANCELLED, h.hookId);
        h.state = CANCELLED;
        h.nextRunAt = null;
        emit("hook:cancelled", h, null);
        if (notice != null) {
            wakeOwner(h, notice, "cancelled");
        }
    }

    private void abortTask(String hookId) {
        Task t = tasks.remove(hookId);
        if (t != null) {
            t.abort();
        }
    }

    /** {@code hook_run_now_op}. */
    public Map<String, Object> runNow(String ws, String hookId) {
        Hook h = require(ws, hookId);
        if (!h.active()) {
            throw invalid("hook.runNow: hook " + hookId + " is not active");
        }
        Task t = tasks.get(hookId);
        if (t == null) {
            throw RpcException.internal("hook.runNow: hook " + hookId + " has no live scheduler task");
        }
        t.control.add(Boolean.TRUE);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("hookId", hookId);
        return out;
    }

    /** {@code cancel_agent_hooks}: the owner was retired or deleted. */
    public void cancelAgentHooks(String agentId) {
        for (Hook h : byAgent(agentId)) {
            if (h.active()) {
                try {
                    cancelActive(h, null);
                } catch (RuntimeException e) {
                    LOG.log(Level.WARNING, "retire hook sweep: cancel failed for " + h.hookId + ": " + e.getMessage());
                }
            }
        }
    }

    /** {@code cancel_workspace_hooks}: archive teardown (no per-hook wake). */
    public List<Map<String, Object>> cancelWorkspaceHooks(String ws) {
        var out = new ArrayList<Map<String, Object>>();
        for (Hook h : byWorkspace(ws)) {
            if (h.active()) {
                try {
                    cancelActive(h, null);
                    out.add(h.json(true));
                } catch (RuntimeException e) {
                    LOG.log(Level.WARNING, "archive hook sweep: cancel failed for " + h.hookId + ": " + e.getMessage());
                }
            }
        }
        return out;
    }

    /**
     * {@code abort_workspace_hook_tasks}: workspace delete; the rows cascade,
     * so the live tasks are found by workspace.
     */
    public void abortWorkspaceTasks(String ws) {
        for (Task t : tasks.values()) {
            if (t.workspaceId.equals(ws)) {
                abortTask(t.hookId);
            }
        }
    }

    /**
     * Agent delete: the rows cascade with the session (no events); stop the
     * live tasks.
     */
    public void abortAgentTasks(String agentId) {
        for (Task t : tasks.values()) {
            if (t.agentId.equals(agentId)) {
                abortTask(t.hookId);
            }
        }
    }

    /** {@code rehydrate_hooks}: resume active rows at boot. */
    public int rehydrate() {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM hook WHERE state IN ('scheduled', 'running') ORDER BY created_at"));
        int resumed = 0;
        for (var r : rows) {
            Hook h = Hook.fromRow(r);
            if (tasks.containsKey(h.hookId)) {
                continue;
            }
            var owner = store.tx(db -> store.rows(db, "SELECT status, retired_at FROM agent_session WHERE id = ?", h.agentId));
            boolean gone = owner.isEmpty() || "deleted".equals(owner.getFirst().get("status")) || owner.getFirst().get("retired_at") != null;
            if (gone) {
                update("UPDATE hook SET state = ?, next_run_at = NULL WHERE hook_id = ?", CANCELLED, h.hookId);
                h.state = CANCELLED;
                h.nextRunAt = null;
                emit("hook:cancelled", h, null);
                continue;
            }
            if (isExpired(h.expiresAt)) {
                expire(h);
                continue;
            }
            Fire f = resumedNextRun(h);
            if (RUNNING.equals(h.state)) {
                h.state = SCHEDULED;
            }
            update("UPDATE hook SET state = ?, next_run_at = ? WHERE hook_id = ?",
                    h.state, f.at(), h.hookId);
            h.nextRunAt = f.at();
            emit("hook:scheduled", h, f.at());
            spawn(h, f.sleepMs());
            resumed++;
        }
        return resumed;
    }
}
