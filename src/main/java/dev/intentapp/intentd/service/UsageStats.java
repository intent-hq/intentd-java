package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Token usage and the global usage statistics: {@code token_usage.rs},
 * {@code usage_semantics.rs}, {@code usage_stats.rs},
 * {@code usage_stats_read.rs}, {@code usage_rate.rs}, the turn-end
 * bookkeeping of {@code agent_session.rs} ({@code record_turn_usage_stats},
 * {@code persist_turn_token_usage}), the usage-cell write of {@code
 * set_agent_session_token_usage} and {@code recompute_workspace_token_usage}.
 */
final class UsageStats {
    private static final Logger LOG = System.getLogger("intentd.usage");
    static final String ACTIVITY_TRACKED_SINCE_KEY = "usageStats.activityTrackedSince";
    static final String UNKNOWN = "unknown";
    static final int DEFAULT_RATE_HISTORY_LIMIT = 60;
    static final int MAX_RATE_HISTORY_LIMIT = 1440;
    private static final double USD_TICKS_PER_USD = 1e10;
    private static final long IDEMPOTENCY_RETENTION_HOURS = 24;

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private volatile boolean stamped;

    /** {@code turn_bookkeeping}: per-agent chained turn-end tasks. */
    private final Map<String, CompletableFuture<Void>> chain = new ConcurrentHashMap<>();

    private final ExecutorService exec = Executors.newVirtualThreadPerTaskExecutor();

    UsageStats(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    void register(Router router) {
        router.register("stats.getUsage", (p, c) -> getUsage(p));
        router.register("stats.getRateHistory", (p, c) -> getRateHistory(p));
    }

    // ---- token totals (TokenUsageTotals) ---------------------------------------------------------

    /** {@code TokenUsageTotals}: five disjoint counters plus an optional cost. */
    static final class Totals {
        long input;
        long output;
        long cacheRead;
        long cacheCreation;
        long thought;
        Cost cost;

        boolean countersZero() {
            return input == 0
                    && output == 0
                    && cacheRead == 0
                    && cacheCreation == 0
                    && thought == 0;
        }

        boolean isDefault() {
            return countersZero() && cost == null;
        }

        Totals copy() {
            var t = new Totals();
            t.input = input;
            t.output = output;
            t.cacheRead = cacheRead;
            t.cacheCreation = cacheCreation;
            t.thought = thought;
            t.cost = cost;
            return t;
        }

        void add(Totals o) {
            input = sat(input, o.input);
            output = sat(output, o.output);
            cacheRead = sat(cacheRead, o.cacheRead);
            cacheCreation = sat(cacheCreation, o.cacheCreation);
            thought = sat(thought, o.thought);
        }

        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("inputTokens", input);
            m.put("outputTokens", output);
            m.put("cacheReadTokens", cacheRead);
            m.put("cacheCreationTokens", cacheCreation);
            if (thought != 0) {
                m.put("thoughtTokens", thought);
            }
            if (cost != null) {
                m.put("cost", cost.json());
            }
            return m;
        }

        /** Best-effort decode; {@code null} for anything malformed. */
        static Totals parse(String raw) {
            if (raw == null) {
                return null;
            }
            try {
                return fromJson(Json.parse(raw));
            } catch (RuntimeException e) {
                return null;
            }
        }

        static Totals fromJson(Object v) {
            if (!(v instanceof Map<?, ?> m)) {
                return null;
            }
            var t = new Totals();
            Long in = u64(m.get("inputTokens"));
            Long out = u64(m.get("outputTokens"));
            Long cr = u64(m.get("cacheReadTokens"));
            Long cc = u64(m.get("cacheCreationTokens"));
            if (in == null
                    || out == null
                    || cr == null
                    || cc == null) {
                return null;
            }
            t.input = in;
            t.output = out;
            t.cacheRead = cr;
            t.cacheCreation = cc;
            if (m.get("thoughtTokens") != null) {
                Long th = u64(m.get("thoughtTokens"));
                if (th == null) {
                    return null;
                }
                t.thought = th;
            }
            if (m.get("cost") != null) {
                t.cost = Cost.fromJson(m.get("cost"));
                if (t.cost == null) {
                    return null;
                }
            }
            return t;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Totals t
                    && input == t.input
                    && output == t.output
                    && cacheRead == t.cacheRead
                    && cacheCreation == t.cacheCreation
                    && thought == t.thought
                    && Objects.equals(cost, t.cost);
        }

        @Override
        public int hashCode() {
            return Objects.hash(input, output, cacheRead, cacheCreation, thought, cost);
        }
    }

    /** {@code UsageCost}. */
    record Cost(double amount, String currency) {
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("amount", amount);
            m.put("currency", currency);
            return m;
        }

        static Cost fromJson(Object v) {
            if (v instanceof Map<?, ?> m && m.get("amount") instanceof Number n && m.get("currency") instanceof String c) {
                return new Cost(n.doubleValue(), c);
            }
            return null;
        }

        /** {@code UsageCost::merge}. */
        static Cost merge(Cost a, Cost b) {
            if (a == null) {
                return b;
            }
            if (b == null) {
                return a;
            }
            if (a.currency.equals(b.currency)) {
                return new Cost(a.amount + b.amount, a.currency);
            }
            return b.amount > a.amount ? b : a;
        }
    }

    static long sat(long a, long b) {
        long r = a + b;
        return Long.compareUnsigned(r, a) < 0 ? -1L : r;
    }

    static long satSub(long a, long b) {
        return Long.compareUnsigned(a, b) <= 0 ? 0 : a - b;
    }

    /** A JSON unsigned integer, else {@code null}. */
    static Long u64(Object v) {
        if (v instanceof Long l && l >= 0) {
            return l;
        }
        if (v instanceof BigInteger b && b.signum() >= 0 && b.bitLength() <= 64) {
            return b.longValue();
        }
        return null;
    }

    /** {@code token_usage_reported}. */
    static boolean reported(Totals baseline, Totals snapshot) {
        return (baseline != null && !baseline.countersZero())
                || (snapshot != null && !snapshot.countersZero());
    }

    // ---- turn usage reports (session::Usage) ---------------------------------------------------

    /** The ACP {@code Usage} of a prompt response. */
    record TurnUsage(long total, long input, long output,
                     long thought, long cachedRead, long cachedWrite) {
        /**
         * Serde of {@code Usage}: the three required counters, optional ones
         * default on error.
         */
        static TurnUsage parse(Object raw) {
            if (!(raw instanceof Map<?, ?> m)) {
                return null;
            }
            Long total = u64(m.get("totalTokens"));
            Long input = u64(m.get("inputTokens"));
            Long output = u64(m.get("outputTokens"));
            if (total == null || input == null || output == null) {
                return null;
            }
            return new TurnUsage(total, input, output, opt(m.get("thoughtTokens")),
                    opt(m.get("cachedReadTokens")), opt(m.get("cachedWriteTokens")));
        }

        private static long opt(Object v) {
            Long l = u64(v);
            return l == null ? 0 : l;
        }

        /** {@code snapshot_from_turn_usage}. */
        Totals snapshot() {
            var t = new Totals();
            t.input = input;
            t.output = output;
            t.cacheRead = cachedRead;
            t.cacheCreation = cachedWrite;
            t.thought = thought;
            if (t.countersZero() && total > 0) {
                t.input = total;
            }
            return t;
        }
    }

    enum Semantics {
        CUMULATIVE,
        PER_TURN,
        LAST_REQUEST,
        NO_REPORT;

        boolean sumsReports() {
            return this == PER_TURN || this == LAST_REQUEST;
        }
    }

    /** {@code usage_report_semantics}. */
    static Semantics semantics(String providerId) {
        String p = providerId == null ? null : ModelNames.asciiLower(SkillService.rustTrim(providerId));
        if (p == null) {
            return Semantics.CUMULATIVE;
        }
        return switch (p) {
            case "claude-code", "grok" -> Semantics.PER_TURN;
            case "codex", "opencode", "unsloth" -> Semantics.LAST_REQUEST;
            case "pi", "auggie", "droid", "cortex" -> Semantics.NO_REPORT;
            default -> Semantics.CUMULATIVE;
        };
    }

    static boolean readsPromptMetaUsage(String providerId) {
        return providerId != null && ModelNames.asciiEqIgnoreCase(SkillService.rustTrim(providerId), "grok");
    }

    static boolean thoughtSubsetOfOutput(String providerId) {
        return providerId != null && ModelNames.asciiEqIgnoreCase(SkillService.rustTrim(providerId), "codex");
    }

    /**
     * {@code prompt_meta_usage_bill}: grok's whole-prompt bill in the response
     * {@code _meta}.
     */
    record Bill(TurnUsage usage, Cost cost) {}

    static Bill promptMetaUsageBill(Object meta) {
        if (!(meta instanceof Map<?, ?> m) || !(m.get("usage") instanceof Map<?, ?> u)) {
            return null;
        }
        long in = billField(u, "inputTokens");
        long out = billField(u, "outputTokens");
        long cr = billField(u, "cachedReadTokens");
        long cc = billField(u, "cacheCreationTokens");
        long reasoning = billField(u, "reasoningTokens");
        if (in < 0
                || out < 0
                || cr < 0
                || cc < 0
                || reasoning < 0) {
            return null;
        }
        Long ticks = null;
        Object rawTicks = u.get("costUsdTicks");
        if (rawTicks instanceof Long l) {
            ticks = l;
        } else if (rawTicks != null) {
            return null;
        }
        boolean partial = Boolean.TRUE.equals(u.get("costIsPartial"));
        boolean incomplete = Boolean.TRUE.equals(u.get("usageIsIncomplete"));
        if ((u.get("costIsPartial") != null && !(u.get("costIsPartial") instanceof Boolean))
                || (u.get("usageIsIncomplete") != null && !(u.get("usageIsIncomplete") instanceof Boolean))) {
            return null;
        }
        Long cost = ticks != null
                        && ticks > 0
                        && !partial
                        && !incomplete
                ? ticks
                : null;
        boolean empty = in == 0
                && out == 0
                && cr == 0
                && cc == 0
                && reasoning == 0;
        if (empty && cost == null) {
            return null;
        }
        var usage = new TurnUsage(sat(in, out), satSub(satSub(in, cr), cc), satSub(out, reasoning),
                reasoning, cr, cc);
        return new Bill(usage, cost == null ? null : new Cost(cost / USD_TICKS_PER_USD, "USD"));
    }

    /**
     * A serde-default field: absent or null is 0; a non-u64 fails the whole
     * parse (-1).
     */
    private static long billField(Map<?, ?> u, String key) {
        Object v = u.get(key);
        if (v == null) {
            return 0;
        }
        Long l = u64(v);
        return l == null ? -1 : l;
    }

    // ---- model / provider keys (usage_stats.rs) -----------------------------------------------

    /** {@code normalize_model_name}. */
    static String normalizeModelName(String raw) {
        String trimmed = SkillService.rustTrim(raw);
        if (trimmed.isEmpty()) {
            return UNKNOWN;
        }
        String known = ModelNames.knownFamilyModelName(trimmed);
        return known != null ? known : trimmed.substring(trimmed.lastIndexOf('/') + 1);
    }

    /** {@code is_placeholder_model}. */
    static boolean isPlaceholderModel(String model) {
        String m = model == null ? "" : SkillService.rustTrim(model);
        if (m.isEmpty()) {
            return true;
        }
        int colon = m.indexOf(':');
        String bare = SkillService.rustTrim(colon < 0 ? m : m.substring(colon + 1));
        return bare.isEmpty() || ModelNames.asciiEqIgnoreCase(bare, "default");
    }

    /** {@code stats_model_key}. */
    static String statsModelKey(String rawModel, String resolvedModel, String providerId) {
        String resolved = resolvedModel == null ? "" : SkillService.rustTrim(resolvedModel);
        if (!resolved.isEmpty()) {
            return normalizeModelName(resolved);
        }
        if (!isPlaceholderModel(rawModel)) {
            return normalizeModelName(rawModel);
        }
        String p = providerId == null ? "" : SkillService.rustTrim(providerId);
        return p.isEmpty() ? UNKNOWN : ModelNames.asciiLower(p);
    }

    /** {@code stats_provider_key}. */
    static String statsProviderKey(String providerId) {
        String p = providerId == null ? "" : SkillService.rustTrim(providerId);
        return p.isEmpty() ? UNKNOWN : ModelNames.asciiLower(p);
    }

    /** {@code resolve_provider_id}. */
    static String resolveProviderId(String provider, String configuredDefault) {
        if (provider != null && !provider.isEmpty()) {
            return provider;
        }
        return configuredDefault != null && !configuredDefault.isEmpty()
                ? configuredDefault
                : null;
    }

    /** {@code resolve_base_provider_id}: the profile reference's base provider. */
    static String resolveBaseProviderId(String provider, String configuredDefault) {
        String id = resolveProviderId(provider, configuredDefault);
        if (id == null) {
            return null;
        }
        int at = id.indexOf('@');
        return at > 0 && at < id.length() - 1
                ? id.substring(0, at)
                : id;
    }

    // ---- buckets ---------------------------------------------------------------------------------

    static String hourBucketUtc(Instant t) {
        var u = t.atOffset(ZoneOffset.UTC);
        return String.format("%04d-%02d-%02dT%02d:00:00Z", u.getYear(), u.getMonthValue(),
                u.getDayOfMonth(), u.getHour());
    }

    static String minuteBucketUtc(Instant t) {
        var u = t.atOffset(ZoneOffset.UTC);
        return String.format("%04d-%02d-%02dT%02d:%02d:00Z", u.getYear(), u.getMonthValue(),
                u.getDayOfMonth(), u.getHour(), u.getMinute());
    }

    record LocalStamp(String date, int hour) {}

    /** {@code local_stamp} under the daemon's current UTC offset. */
    static LocalStamp localStamp(Instant t) {
        var l = t.atZone(ZoneId.systemDefault());
        return new LocalStamp(
                String.format("%04d-%02d-%02d", l.getYear(), l.getMonthValue(),
                        l.getDayOfMonth()),
                l.getHour());
    }

    /** {@code UsageStatsDelta}. */
    static final class Delta {
        long input;
        long output;
        long cacheRead;
        long cacheCreation;
        long thought;
        long runs;
        long sessionsStarted;
        long longestRunMs;
        long linesAdded;
        long linesDeleted;
        long toolCalls;
        long toolCallsFailed;
        long totalRunMs;
        long subAgentSessionsStarted;
    }

    /** {@code add_usage_stats}. */
    void addUsageStats(String bucket, String model, String provider,
                       LocalStamp local, Delta d) {
        store.tx(
                db -> store.exec(
                        db,
                        """
                INSERT INTO usage_stats_hourly (
                   bucket_utc, model, provider, local_date, local_hour, input_tokens, output_tokens,
                   cache_read_tokens, cache_creation_tokens, thought_tokens, runs, sessions_started,
                   longest_run_ms, lines_added, lines_deleted, tool_calls, tool_calls_failed,
                   total_run_ms, sub_agent_sessions_started
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(bucket_utc, model, provider) DO UPDATE SET
                   input_tokens = input_tokens + excluded.input_tokens,
                   output_tokens = output_tokens + excluded.output_tokens,
                   cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
                   cache_creation_tokens = cache_creation_tokens + excluded.cache_creation_tokens,
                   thought_tokens = thought_tokens + excluded.thought_tokens,
                   runs = runs + excluded.runs,
                   sessions_started = sessions_started + excluded.sessions_started,
                   longest_run_ms = MAX(longest_run_ms, excluded.longest_run_ms),
                   lines_added = lines_added + excluded.lines_added,
                   lines_deleted = lines_deleted + excluded.lines_deleted,
                   tool_calls = tool_calls + excluded.tool_calls,
                   tool_calls_failed = tool_calls_failed + excluded.tool_calls_failed,
                   total_run_ms = total_run_ms + excluded.total_run_ms,
                   sub_agent_sessions_started =
                       sub_agent_sessions_started + excluded.sub_agent_sessions_started""",
                        bucket,
                        model,
                        provider,
                        local == null ? null : local.date(),
                        local == null ? null : (long) local.hour(),
                        d.input,
                        d.output,
                        d.cacheRead,
                        d.cacheCreation,
                        d.thought,
                        d.runs,
                        d.sessionsStarted,
                        d.longestRunMs,
                        d.linesAdded,
                        d.linesDeleted,
                        d.toolCalls,
                        d.toolCallsFailed,
                        d.totalRunMs,
                        d.subAgentSessionsStarted));
    }

    /**
     * {@code ensure_usage_activity_tracked_since}: stamp the first-tracked
     * instant once.
     */
    void ensureActivityTrackedSince() {
        if (stamped) {
            return;
        }
        try {
            String value = Json.write(Instant.now().toString());
            store.tx(db -> store.exec(db, "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO NOTHING",
                    ACTIVITY_TRACKED_SINCE_KEY, value));
            stamped = true;
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "record usage-stats tracked-since failed: " + e.getMessage());
        }
    }

    Instant activityTrackedSince() {
        try {
            var raw = store.tx(db -> store.getSetting(db, ACTIVITY_TRACKED_SINCE_KEY));
            if (raw.isEmpty() || !(Json.parse(raw.get()) instanceof String text)) {
                return null;
            }
            return OffsetDateTime.parse(text).toInstant();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code record_session_started}: count a new session (a sub-agent when it
     * has a parent).
     */
    void recordSessionStarted(String rawModel, String provider, String configuredDefault,
            boolean subAgent) {
        try {
            ensureActivityTrackedSince();
            Instant now = Instant.now();
            // Base provider id, as the turn recording keys it (the original keys a
            // profile reference here, splitting one agent across provider rows).
            String providerId = resolveBaseProviderId(provider, configuredDefault);
            var d = new Delta();
            d.sessionsStarted = 1;
            d.subAgentSessionsStarted = subAgent ? 1 : 0;
            addUsageStats(hourBucketUtc(now), statsModelKey(rawModel, null, providerId), statsProviderKey(providerId),
                    localStamp(now), d);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "record session-start usage stats failed: " + e.getMessage());
        }
    }

    /**
     * {@code record_lines_changed}: fold an attributed lines delta into the
     * hour bucket.
     */
    void recordLinesChanged(String workspaceId, String agentId, long added,
                            long deleted) {
        if ((added == 0 && deleted == 0) || agentId == null) {
            return;
        }
        try {
            var row = sessionUsageRow(workspaceId, agentId);
            // The turn recording's provider resolution (base id, configured default);
            // the original used the raw reference without the default.
            String providerId = row == null ? null : resolveBaseProviderId(row.provider, agents.derivedDefaultProvider());
            Instant now = Instant.now();
            var d = new Delta();
            d.linesAdded = added;
            d.linesDeleted = deleted;
            addUsageStats(
                    hourBucketUtc(now),
                    statsModelKey(row == null ? null : row.model,
                            row == null ? null : row.resolvedModel, providerId),
                    statsProviderKey(providerId),
                    localStamp(now),
                    d);
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "record lines-changed usage stats failed: " + e.getMessage());
        }
    }

    private record SessionUsage(String model, String resolvedModel, String provider,
            Totals tokenUsage) {}

    /** {@code get_agent_session_token_usage}. */
    private SessionUsage sessionUsageRow(String workspaceId, String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT model, resolved_model, provider, token_usage FROM agent_session WHERE id = ? AND workspace_id = ?",
                agentId, workspaceId));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        return new SessionUsage((String) r.get("model"), (String) r.get("resolved_model"),
                (String) r.get("provider"), Totals.parse((String) r.get("token_usage")));
    }

    // ---- turn-end bookkeeping ------------------------------------------------------------------

    /**
     * The detached turn-end bookkeeping (monorepo#738): the usage-stats
     * recording, then the token snapshot persist, chained per agent so a
     * delayed task never skews the next turn's delta.
     */
    void turnEnd(
            String workspaceId,
            String agentId,
            Object rawUsage,
            Cost turnCost,
            Object turnMeta,
            long durationMs,
            Instant turnEnd,
            boolean runCompleted,
            long[] tally) {
        TurnUsage parsed = TurnUsage.parse(rawUsage);
        long[] tools = tally == null ? new long[4] : tally.clone();
        boolean toolsZero = tools[0] == 0 && tools[2] == 0 && tools[3] == 0;
        if (parsed == null
                && turnCost == null
                && turnMeta == null
                && !runCompleted
                && toolsZero) {
            return;
        }
        Runnable task = () -> {
            TurnUsage usage = parsed;
            Cost cost = turnCost;
            if (usage == null) {
                var bill = promptMetaTurnUsage(workspaceId, agentId, turnMeta);
                if (bill != null) {
                    usage = bill.usage();
                    cost = cost != null ? cost : bill.cost();
                }
            }
            try {
                recordTurnUsageStats(workspaceId, agentId, usage, durationMs, turnEnd, runCompleted,
                        tools);
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "record turn usage stats failed: " + e.getMessage());
            }
            if (usage != null || cost != null) {
                try {
                    persistTurnTokenUsage(workspaceId, agentId, usage, cost);
                } catch (RuntimeException e) {
                    LOG.log(Level.WARNING, "persist turn token usage failed: " + e.getMessage());
                }
            }
        };
        chain.compute(agentId,
                (k, prev) -> {
                    var base = prev == null ? CompletableFuture.<Void>completedFuture(null) : prev;
                    return base.handle((r, e) -> null).thenRunAsync(task, exec);
                });
    }

    /** Wait for an agent's queued bookkeeping (probes and tests). */
    void awaitBookkeeping(String agentId) {
        var f = chain.get(agentId);
        if (f != null) {
            try {
                f.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                // best-effort
            }
        }
    }

    /**
     * {@code prompt_meta_turn_usage}: grok's {@code _meta} bill when the
     * provider reads one.
     */
    private Bill promptMetaTurnUsage(String workspaceId, String agentId, Object meta) {
        if (meta == null) {
            return null;
        }
        var row = sessionUsageRow(workspaceId, agentId);
        if (row == null) {
            return null;
        }
        String providerId = resolveBaseProviderId(row.provider, agents.derivedDefaultProvider());
        return readsPromptMetaUsage(providerId) ? promptMetaUsageBill(meta) : null;
    }

    /** {@code record_turn_usage_stats_with_tools}. */
    void recordTurnUsageStats(
            String workspaceId,
            String agentId,
            TurnUsage usage,
            long durationMs,
            Instant turnEnd,
            boolean runCompleted,
            long[] tools) {
        boolean toolsZero = tools[0] == 0 && tools[2] == 0 && tools[3] == 0;
        if (usage == null && !runCompleted && toolsZero) {
            return;
        }
        SessionUsage row;
        boolean prevReadable = true;
        try {
            row = sessionUsageRow(workspaceId, agentId);
            if (row == null) {
                // NotFound: the Rust read fails, so the snapshot is unreadable.
                prevReadable = false;
            }
        } catch (RuntimeException e) {
            row = null;
            prevReadable = false;
        }
        String providerId = prevReadable ? resolveBaseProviderId(row.provider, agents.derivedDefaultProvider()) : null;
        var sem = semantics(providerId);
        Totals tokens = new Totals();
        if (usage != null) {
            Totals report = usage.snapshot();
            if (thoughtSubsetOfOutput(providerId)) {
                report.output = satSub(report.output, report.thought);
            }
            if (sem.sumsReports()) {
                tokens = report;
            } else if (prevReadable) {
                Totals prev = row.tokenUsage == null ? new Totals() : row.tokenUsage;
                tokens.input = satSub(report.input, prev.input);
                tokens.output = satSub(report.output, prev.output);
                tokens.cacheRead = satSub(report.cacheRead, prev.cacheRead);
                tokens.cacheCreation = satSub(report.cacheCreation, prev.cacheCreation);
                tokens.thought = satSub(report.thought, prev.thought);
            }
        }
        long runMs = runCompleted ? durationMs : 0;
        var d = new Delta();
        d.input = tokens.input;
        d.output = tokens.output;
        d.cacheRead = tokens.cacheRead;
        d.cacheCreation = tokens.cacheCreation;
        d.thought = tokens.thought;
        d.runs = runCompleted ? 1 : 0;
        d.longestRunMs = runMs;
        d.totalRunMs = runMs;
        d.toolCalls = tools[0];
        d.toolCallsFailed = tools[1];
        d.linesAdded = tools[2];
        d.linesDeleted = tools[3];
        ensureActivityTrackedSince();
        String model = statsModelKey(row == null ? null : row.model,
                row == null ? null : row.resolvedModel, providerId);
        addUsageStats(hourBucketUtc(turnEnd), model, statsProviderKey(providerId),
                localStamp(turnEnd), d);
        if (!tokens.countersZero()) {
            for (var part : splitDeltaAcrossMinutes(turnEnd, durationMs, tokens)) {
                if (part.totals().countersZero()) {
                    continue;
                }
                Totals t = part.totals();
                store.tx(db ->
                        store.exec(db,
                                """
                        INSERT INTO usage_rate_minutely (
                           bucket_utc, input_tokens, output_tokens, cache_read_tokens,
                           cache_creation_tokens, thought_tokens
                        ) VALUES (?,?,?,?,?,?)
                        ON CONFLICT(bucket_utc) DO UPDATE SET
                           input_tokens = input_tokens + excluded.input_tokens,
                           output_tokens = output_tokens + excluded.output_tokens,
                           cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
                           cache_creation_tokens = cache_creation_tokens + excluded.cache_creation_tokens,
                           thought_tokens = thought_tokens + excluded.thought_tokens""",
                                part.bucket(), t.input, t.output, t.cacheRead, t.cacheCreation, t.thought));
            }
        }
    }

    record MinutePart(String bucket, Totals totals) {}

    /**
     * {@code split_delta_across_minutes}: spread a turn's delta evenly over its
     * minutes.
     */
    static List<MinutePart> splitDeltaAcrossMinutes(Instant turnEnd, long durationMs, Totals delta) {
        long maxSpanMs = (long) MAX_RATE_HISTORY_LIMIT * 60_000L;
        long spanMs = Math.max(0, Math.min(durationMs, maxSpanMs));
        Instant start = turnEnd.minusMillis(spanMs);
        long endMin = Math.floorDiv(turnEnd.getEpochSecond(), 60);
        long startMin = Math.floorDiv(start.getEpochSecond(), 60);
        int m = (int) Math.max(1, Math.min(MAX_RATE_HISTORY_LIMIT, endMin - startMin + 1));
        var out = new ArrayList<MinutePart>();
        for (int i = 0; i < m; i++) {
            var t = new Totals();
            t.input = share(delta.input, m, i);
            t.output = share(delta.output, m, i);
            t.cacheRead = share(delta.cacheRead, m, i);
            t.cacheCreation = share(delta.cacheCreation, m, i);
            t.thought = share(delta.thought, m, i);
            out.add(new MinutePart(minuteBucketUtc(turnEnd.minusSeconds(60L * (m - 1 - i))), t));
        }
        return out;
    }

    private static long share(long total, int m, int i) {
        long base = Long.divideUnsigned(total, m);
        long rem = Long.remainderUnsigned(total, m);
        return base + (i < rem ? 1 : 0);
    }

    /** {@code persist_turn_token_usage}. */
    void persistTurnTokenUsage(String workspaceId, String agentId, TurnUsage usage,
            Cost cost) {
        SessionUsage row;
        String providerId = null;
        Semantics sem = Semantics.CUMULATIVE;
        boolean perTurnCost = false;
        boolean thoughtSubset = false;
        try {
            row = sessionUsageRow(workspaceId, agentId);
        } catch (RuntimeException e) {
            row = null;
        }
        Totals stored = row == null ? null : row.tokenUsage;
        if (row != null) {
            providerId = resolveBaseProviderId(row.provider, agents.derivedDefaultProvider());
            sem = semantics(providerId);
            perTurnCost = readsPromptMetaUsage(providerId);
            thoughtSubset = thoughtSubsetOfOutput(providerId);
        }
        Totals snapshot;
        if (usage != null) {
            Totals report = usage.snapshot();
            if (thoughtSubset) {
                report.output = satSub(report.output, report.thought);
            }
            if (sem.sumsReports()) {
                snapshot = stored == null ? new Totals() : stored.copy();
                snapshot.add(report);
            } else {
                snapshot = report;
            }
        } else {
            snapshot = stored == null ? new Totals() : stored.copy();
        }
        Cost storedCost = stored == null ? null : stored.cost;
        snapshot.cost = perTurnCost
                ? Cost.merge(storedCost, cost)
                : (cost != null ? cost : storedCost);
        if (row == null) {
            LOG.log(Level.WARNING, "persist turn token usage failed: agent session " + agentId + " not found");
            return;
        }
        setAgentSessionTokenUsage(workspaceId, agentId, snapshot);
        recomputeWorkspaceTokenUsage(workspaceId);
    }

    /**
     * {@code set_agent_session_token_usage}: the snapshot plus its per-model
     * usage-cell delta.
     */
    void setAgentSessionTokenUsage(String workspaceId, String agentId, Totals snapshot) {
        String json = Json.write(snapshot.json());
        store.tx(
                db -> {
                    var rows = store.rows(db, "SELECT COALESCE(NULLIF(resolved_model,''), NULLIF(model,''), 'unknown') AS model, " + "token_usage, token_usage_baseline FROM agent_session WHERE id=? AND workspace_id=?", agentId, workspaceId);
                    if (rows.isEmpty()) {
                        throw RpcException.notFound("agent session " + agentId);
                    }
                    var r = rows.getFirst();
                    String model = (String) r.get("model");
                    Totals previous = Totals.parse((String) r.get("token_usage"));
                    if (previous == null) {
                        previous = new Totals();
                    }
                    Totals baseline = Totals.parse((String) r.get("token_usage_baseline"));
                    boolean materialized = !store.rows(db, "SELECT 1 FROM agent_usage_cell WHERE agent_id=? AND " + "(input_tokens<>0 OR output_tokens<>0 OR cache_read_tokens<>0 OR cache_creation_tokens<>0 " + "OR thought_tokens<>0 OR costs_json<>'{}') LIMIT 1", agentId).isEmpty();
                    if (!materialized && (baseline != null || !previous.isDefault())) {
                        var seed = new TreeMap<String, Double>();
                        for (Cost c : new Cost[] {baseline == null ? null : baseline.cost, previous.cost}) {
                            if (c != null) {
                                seed.merge(c.currency(), c.amount(), Double::sum);
                            }
                        }
                        Totals b = baseline == null ? new Totals() : baseline;
                        store.exec(
                                db,
                                "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, "
                                        + "cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) "
                                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO UPDATE SET "
                                        + "input_tokens=input_tokens+excluded.input_tokens, "
                                        + "output_tokens=output_tokens+excluded.output_tokens, "
                                        + "cache_read_tokens=cache_read_tokens+excluded.cache_read_tokens, "
                                        + "cache_creation_tokens=cache_creation_tokens+excluded.cache_creation_tokens, "
                                        + "thought_tokens=thought_tokens+excluded.thought_tokens, costs_json=excluded.costs_json",
                                agentId,
                                model,
                                toI64(sat(b.input, previous.input)),
                                toI64(sat(b.output, previous.output)),
                                toI64(sat(b.cacheRead, previous.cacheRead)),
                                toI64(sat(b.cacheCreation, previous.cacheCreation)),
                                toI64(sat(b.thought, previous.thought)),
                                costsJson(seed));
                    }
                    long[] deltas = {
                        delta(snapshot.input, previous.input), delta(snapshot.output, previous.output), delta(snapshot.cacheRead, previous.cacheRead),
                                delta(snapshot.cacheCreation, previous.cacheCreation), delta(snapshot.thought, previous.thought),};
                    Cost oldCost = previous.cost;
                    Cost newCost = snapshot.cost;
                    double costDelta = newCost == null
                            ? 0.0
                            : oldCost != null && oldCost.currency().equals(newCost.currency())
                                    ? newCost.amount() - oldCost.amount()
                                    : newCost.amount();
                    var corrections = new TreeMap<String, Double>();
                    if (oldCost != null && newCost != null) {
                        if (!oldCost.currency().equals(newCost.currency())) {
                            corrections.put(oldCost.currency(), Math.max(oldCost.amount(), 0.0));
                        } else if (costDelta < 0.0) {
                            corrections.put(oldCost.currency(), -costDelta);
                        }
                    }
                    subtractCorrections(db, agentId, model, deltas, corrections);
                    var costRows = store.rows(db, "SELECT costs_json FROM agent_usage_cell WHERE agent_id=? AND model=?", agentId, model);
                    TreeMap<String, Double> costs = costRows.isEmpty() ? new TreeMap<>() : parseCosts((String) costRows.getFirst().get("costs_json"));
                    if (newCost != null && costDelta > 0.0) {
                        costs.merge(newCost.currency(), costDelta,
                                (a, b) -> Math.max(a + b, 0.0));
                    }
                    costs.values().removeIf(a -> !(a > 0.0));
                    long[] inc = new long[5];
                    for (int i = 0; i < 5; i++) {
                        inc[i] = Math.max(deltas[i], 0);
                    }
                    store.exec(
                            db,
                            "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, "
                                    + "cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) "
                                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO UPDATE SET "
                                    + "input_tokens=MAX(0,input_tokens+?), output_tokens=MAX(0,output_tokens+?), "
                                    + "cache_read_tokens=MAX(0,cache_read_tokens+?), "
                                    + "cache_creation_tokens=MAX(0,cache_creation_tokens+?), "
                                    + "thought_tokens=MAX(0,thought_tokens+?), costs_json=excluded.costs_json",
                            agentId,
                            model,
                            inc[0],
                            inc[1],
                            inc[2],
                            inc[3],
                            inc[4],
                            costsJson(costs),
                            inc[0],
                            inc[1],
                            inc[2],
                            inc[3],
                            inc[4]);
                    store.exec(db, "UPDATE agent_session SET token_usage=? WHERE id=? AND workspace_id=?", json, agentId, workspaceId);
                    return null;
                });
    }

    private static long toI64(long u) {
        return u < 0 ? Long.MAX_VALUE : u;
    }

    private static long delta(long next, long old) {
        if (Long.compareUnsigned(next, old) >= 0) {
            return toI64(next - old);
        }
        return -toI64(old - next);
    }

    /**
     * {@code subtract_usage_cell_corrections}: take shrinking counters off this
     * model's cell first.
     */
    private void subtractCorrections(Connection db, String agentId, String model,
            long[] deltas, TreeMap<String, Double> costCorrections)
            throws SQLException {
        long[] remaining = new long[5];
        boolean any = false;
        for (int i = 0; i < 5; i++) {
            remaining[i] = deltas[i] < 0
                    ? (deltas[i] == Long.MIN_VALUE ? Long.MAX_VALUE : -deltas[i])
                    : 0;
            any |= remaining[i] != 0;
        }
        if (!any && costCorrections.isEmpty()) {
            return;
        }
        var rows = store.rows(db, "SELECT model, input_tokens, output_tokens, cache_read_tokens, " + "cache_creation_tokens, thought_tokens, costs_json FROM agent_usage_cell " + "WHERE agent_id=? ORDER BY (model=?) DESC, model",
                agentId, model);
        String[] cols = {"input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_tokens", "thought_tokens"};
        for (var row : rows) {
            long[] counters = new long[5];
            boolean changed = false;
            for (int i = 0; i < 5; i++) {
                counters[i] = (Long) row.get(cols[i]);
                long correction = Math.min(Math.max(counters[i], 0), remaining[i]);
                counters[i] -= correction;
                remaining[i] -= correction;
                changed |= correction != 0;
            }
            var costs = parseCosts((String) row.get("costs_json"));
            for (var e : costCorrections.entrySet()) {
                Double amount = costs.get(e.getKey());
                if (amount != null) {
                    double correction = Math.min(Math.max(amount, 0.0), e.getValue());
                    costs.put(e.getKey(), amount - correction);
                    e.setValue(e.getValue() - correction);
                    changed |= correction != 0.0;
                }
            }
            if (changed) {
                costs.values().removeIf(a -> !(a > 0.0));
                store.exec(
                        db,
                        "UPDATE agent_usage_cell SET input_tokens=?, output_tokens=?, cache_read_tokens=?, " + "cache_creation_tokens=?, thought_tokens=?, costs_json=? WHERE agent_id=? AND model=?",
                        counters[0],
                        counters[1],
                        counters[2],
                        counters[3],
                        counters[4],
                        costsJson(costs),
                        agentId,
                        row.get("model"));
            }
        }
    }

    private static TreeMap<String, Double> parseCosts(String raw) {
        var out = new TreeMap<String, Double>();
        try {
            if (raw != null && Json.parse(raw) instanceof Map<?, ?> m) {
                for (var e : m.entrySet()) {
                    if (e.getKey() instanceof String k && e.getValue() instanceof Number n) {
                        out.put(k, n.doubleValue());
                    } else {
                        return new TreeMap<>();
                    }
                }
            }
        } catch (RuntimeException e) {
            return new TreeMap<>();
        }
        return out;
    }

    private static String costsJson(TreeMap<String, Double> costs) {
        return Json.write(new LinkedHashMap<String, Object>(costs));
    }

    // ---- workspace token usage (recompute_workspace_token_usage) ------------------------------

    private record Cell(String model, Totals totals, long human,
                        long agent) {}

    /**
     * {@code recompute_workspace_token_usage}: re-aggregate the workspace
     * tally from the sessions' usage cells and publish {@code
     * workspace:tokenUsage-changed} when it moved.
     */
    synchronized boolean recomputeWorkspaceTokenUsage(String workspaceId) {
        var usage = store.tx(
                db -> {
                    var sessions = store.rows(db, "SELECT id, name, COALESCE(NULLIF(resolved_model,''), model) AS model, " + "token_usage, token_usage_baseline FROM agent_session WHERE workspace_id = ?", workspaceId);
                    var cellRows = store.rows(db, "SELECT c.agent_id, c.model, c.input_tokens, c.output_tokens, " + "c.cache_read_tokens, c.cache_creation_tokens, c.thought_tokens, c.costs_json, c.human_messages, " + "c.agent_messages FROM agent_usage_cell c JOIN agent_session s ON s.id=c.agent_id " + "WHERE s.workspace_id=? ORDER BY c.agent_id, c.model", workspaceId);
                    var cells = new HashMap<String, List<Cell>>();
                    for (var c : cellRows) {
                        var t = new Totals();
                        t.input = (Long) c.get("input_tokens");
                        t.output = (Long) c.get("output_tokens");
                        t.cacheRead = (Long) c.get("cache_read_tokens");
                        t.cacheCreation = (Long) c.get("cache_creation_tokens");
                        t.thought = (Long) c.get("thought_tokens");
                        t.cost = parseCosts((String) c.get("costs_json"))
                                .entrySet()
                                .stream()
                                .max(Comparator.<Entry<String, Double>>comparingDouble(Entry::getValue).thenComparing(Entry::getKey, Comparator.reverseOrder()))
                                .map(e -> new Cost(e.getValue(), e.getKey()))
                                .orElse(null);
                        cells.computeIfAbsent((String) c.get("agent_id"), k -> new ArrayList<>()).add(new Cell((String) c.get("model"), t,
                                (Long) c.get("human_messages"), (Long) c.get("agent_messages")));
                    }
                    var tallies = new ArrayList<Tally>();
                    var cross = new ArrayList<Map<String, Object>>();
                    var names = new TreeMap<String, String>();
                    var nameRows = new ArrayList<String[]>();
                    for (var s : sessions) {
                        String agentId = (String) s.get("id");
                        String model = (String) s.get("model");
                        Totals snapshot = Totals.parse((String) s.get("token_usage"));
                        Totals baseline = Totals.parse((String) s.get("token_usage_baseline"));
                        nameRows.add(new String[] {agentId, s.get("name") instanceof String n ? n : ""});
                        boolean isReported = reported(baseline, snapshot);
                        boolean contributed = false;
                        var agentCells = cells.getOrDefault(agentId, List.of());
                        boolean hasMaterialized = agentCells.stream().anyMatch(c -> !c.totals().isDefault());
                        for (var cell : agentCells) {
                            Totals totals;
                            if (isReported) {
                                totals = cell.totals().copy();
                            } else {
                                // No per-message usage is stored by this port: the content fallback is zero.
                                totals = new Totals();
                                totals.cost = cell.totals().cost;
                            }
                            if (!totals.isDefault() || cell.human() != 0 || cell.agent() != 0) {
                                contributed = true;
                                String m = cell.model().isEmpty() ? UNKNOWN : cell.model();
                                tallies.add(new Tally(agentId, m, totals.copy()));
                                cross.add(crossRow(agentId, m, totals, cell.human(),
                                        cell.agent()));
                            }
                        }
                        Tally fallback = agentTally(agentId, model, baseline, snapshot);
                        if (isReported && !hasMaterialized && !fallback.totals().isDefault()) {
                            Map<String, Object> hit = null;
                            for (int i = cross.size() - 1; i >= 0; i--) {
                                var r = cross.get(i);
                                if (r.get("agentId").equals(agentId) && r.get("model").equals(fallback.model())) {
                                    hit = r;
                                    break;
                                }
                            }
                            if (hit != null) {
                                hit.put("totals", fallback.totals().json());
                            } else {
                                cross.add(crossRow(agentId, fallback.model(), fallback.totals(), 0,
                                        0));
                            }
                            tallies.add(fallback);
                            contributed = true;
                        }
                        if (!contributed) {
                            tallies.add(fallback);
                        }
                    }
                    cross.sort(Comparator.<Map<String, Object>, String>comparing(r -> (String) r.get("agentId")).thenComparing(r -> (String) r.get("model")));
                    var agg = aggregate(tallies);
                    for (var nr : nameRows) {
                        String name = SkillService.rustTrim(nr[1]);
                        Totals t = agg.byAgent.get(nr[0]);
                        if (!name.isEmpty() && t != null && !t.isDefault()) {
                            names.put(nr[0], name);
                        }
                    }
                    var out = new LinkedHashMap<String, Object>();
                    out.put("byAgentId", jsonMap(agg.byAgent));
                    out.put("totals", agg.totals.json());
                    out.put("byModel", jsonMap(agg.byModel));
                    out.put("byAgentModel", cross);
                    if (!names.isEmpty()) {
                        out.put("agentNames", new LinkedHashMap<String, Object>(names));
                    }
                    out.put("lastScanAt", Ids.now());
                    boundTokenUsage(out);
                    var w = store.rows(db, "SELECT token_usage FROM workspace WHERE id = ?", workspaceId);
                    if (w.isEmpty()) {
                        return null;
                    }
                    Object current = w.getFirst().get("token_usage") instanceof String raw ? safeParse(raw) : null;
                    if (current instanceof Map<?, ?> prev && sameUsage(prev, out)) {
                        return null;
                    }
                    store.exec(db, "UPDATE workspace SET token_usage=? WHERE id=?", Json.write(out), workspaceId);
                    return out;
                });
        if (usage == null) {
            return false;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", workspaceId);
        data.put("tokenUsage", usage);
        events.publishTransient("workspace:tokenUsage-changed", workspaceId, data);
        return true;
    }

    static final int TOKEN_USAGE_MAX_AGENTS = 50;
    static final String TOKEN_USAGE_OTHER_AGENT_ID = "other";

    private static final class CostBucket {
        private final TreeMap<String, Double> byCurrency = new TreeMap<>();

        void add(Cost cost) {
            if (cost != null && Double.isFinite(cost.amount()) && cost.currency() != null) {
                byCurrency.merge(cost.currency(), cost.amount(), Double::sum);
            }
        }

        Cost resolve() {
            return byCurrency.entrySet()
                             .stream()
                             .max(Comparator.<Entry<String, Double>>comparingDouble(Entry::getValue).thenComparing(Entry::getKey, Comparator.reverseOrder()))
                             .map(e -> new Cost(e.getValue(), e.getKey()))
                             .orElse(null);
        }
    }

    private static String otherAgentsLabel(int count) {
        return count == 1 ? "Other (1 agent)" : "Other (" + count + " agents)";
    }

    private record ActiveAgentRank(String id, long processed, long cache,
            long msgs) {}

    /**
     * {@code bound_token_usage} (#4777): caps per-agent projections
     * ({@code byAgentId}, {@code byAgentModel}, {@code agentNames}) to the top
     * 50 active agents plus an {@code "other"} rollup bucket. Idempotent on
     * already-bounded snapshots; preserves {@code totals} and {@code byModel}.
     */
    @SuppressWarnings("unchecked")
    static void boundTokenUsage(Map<String, Object> usage) {
        if (usage == null) {
            return;
        }
        Map<String, Object> byAgent = usage.get("byAgentId") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        List<Object> byAgentModel = usage.get("byAgentModel") instanceof List<?> l ? (List<Object>) l : null;
        Map<String, Object> agentNames = usage.get("agentNames") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        if (byAgent == null && byAgentModel == null) {
            return;
        }
        var nonOtherIds = new HashSet<String>();
        if (byAgent != null) {
            for (String id : byAgent.keySet()) {
                if (!TOKEN_USAGE_OTHER_AGENT_ID.equals(id)) {
                    nonOtherIds.add(id);
                }
            }
        }
        if (byAgentModel != null) {
            for (Object o : byAgentModel) {
                if (o instanceof Map<?, ?> row && row.get("agentId") instanceof String id && !TOKEN_USAGE_OTHER_AGENT_ID.equals(id)) {
                    nonOtherIds.add(id);
                }
            }
        }
        if (nonOtherIds.size() <= TOKEN_USAGE_MAX_AGENTS) {
            return;
        }
        var messageCounts = new HashMap<String, Long>();
        var hasCellActivity = new HashSet<String>();
        if (byAgentModel != null) {
            for (Object o : byAgentModel) {
                if (!(o instanceof Map<?, ?> row) || !(row.get("agentId") instanceof String id)) {
                    continue;
                }
                if (TOKEN_USAGE_OTHER_AGENT_ID.equals(id)) {
                    continue;
                }
                long human = row.get("humanMessages") instanceof Number n ? n.longValue() : 0L;
                long agent = row.get("agentMessages") instanceof Number n ? n.longValue() : 0L;
                long msgs = sat(human, agent);
                Totals rt = Totals.fromJson(row.get("totals"));
                if (msgs > 0 || (rt != null && !rt.isDefault())) {
                    hasCellActivity.add(id);
                    messageCounts.put(id, sat(messageCounts.getOrDefault(id, 0L), msgs));
                }
            }
        }
        var active = new ArrayList<ActiveAgentRank>();
        var inactive = new HashSet<String>();
        for (String id : nonOtherIds) {
            Totals t = byAgent == null ? null : Totals.fromJson(byAgent.get(id));
            boolean hasTotals = t != null && !t.isDefault();
            long msgs = messageCounts.getOrDefault(id, 0L);
            if (hasTotals || hasCellActivity.contains(id)) {
                long processed = t == null ? 0L : sat(sat(t.input, t.output), t.thought);
                long cache = t == null ? 0L : sat(t.cacheRead, t.cacheCreation);
                active.add(new ActiveAgentRank(id, processed, cache, msgs));
            } else {
                inactive.add(id);
            }
        }
        if (!inactive.isEmpty()) {
            if (byAgent != null) {
                byAgent.keySet().removeAll(inactive);
            }
            if (agentNames != null) {
                agentNames.keySet().removeAll(inactive);
            }
            if (byAgentModel != null) {
                byAgentModel.removeIf(o ->
                        o instanceof Map<?, ?> row && row.get("agentId") instanceof String id && inactive.contains(id));
            }
        }
        if (active.size() <= TOKEN_USAGE_MAX_AGENTS) {
            return;
        }
        active.sort(Comparator.comparingLong(ActiveAgentRank::processed)
                .reversed()
                .thenComparing(Comparator.comparingLong(ActiveAgentRank::cache).reversed())
                .thenComparing(Comparator.comparingLong(ActiveAgentRank::msgs).reversed())
                .thenComparing(ActiveAgentRank::id));
        int overflowCount = active.size() - TOKEN_USAGE_MAX_AGENTS;
        var keptIds = new HashSet<String>();
        for (int i = 0; i < TOKEN_USAGE_MAX_AGENTS; i++) {
            keptIds.add(active.get(i).id());
        }
        if (byAgent != null) {
            var otherTotals = new Totals();
            var otherCosts = new CostBucket();
            var nextByAgent = new TreeMap<String, Object>();
            for (var e : byAgent.entrySet()) {
                if (keptIds.contains(e.getKey())) {
                    nextByAgent.put(e.getKey(), e.getValue());
                } else {
                    Totals t = Totals.fromJson(e.getValue());
                    if (t != null) {
                        otherTotals.add(t);
                        otherCosts.add(t.cost);
                    }
                }
            }
            otherTotals.cost = otherCosts.resolve();
            nextByAgent.put(TOKEN_USAGE_OTHER_AGENT_ID, otherTotals.json());
            usage.put("byAgentId", new LinkedHashMap<>(nextByAgent));
        }
        if (byAgentModel != null) {
            var keptRows = new ArrayList<Map<String, Object>>();
            var otherByModel = new TreeMap<String, Object[]>();
            for (Object o : byAgentModel) {
                if (!(o instanceof Map<?, ?> rawRow) || !(rawRow.get("agentId") instanceof String id)) {
                    continue;
                }
                if (keptIds.contains(id)) {
                    keptRows.add((Map<String, Object>) rawRow);
                } else {
                    String model = rawRow.get("model") instanceof String s ? s : UNKNOWN;
                    Object[] bucket = otherByModel.computeIfAbsent(model,
                            k -> new Object[] {new Totals(), new CostBucket(), 0L, 0L});
                    Totals bt = (Totals) bucket[0];
                    CostBucket bc = (CostBucket) bucket[1];
                    Totals rt = Totals.fromJson(rawRow.get("totals"));
                    if (rt != null) {
                        bt.add(rt);
                        bc.add(rt.cost);
                    }
                    long human = rawRow.get("humanMessages") instanceof Number n ? n.longValue() : 0L;
                    long agent = rawRow.get("agentMessages") instanceof Number n ? n.longValue() : 0L;
                    bucket[2] = sat((Long) bucket[2], human);
                    bucket[3] = sat((Long) bucket[3], agent);
                }
            }
            for (var e : otherByModel.entrySet()) {
                Object[] b = e.getValue();
                Totals bt = (Totals) b[0];
                bt.cost = ((CostBucket) b[1]).resolve();
                keptRows.add(crossRow(TOKEN_USAGE_OTHER_AGENT_ID, e.getKey(), bt,
                        (Long) b[2], (Long) b[3]));
            }
            keptRows.sort(Comparator.<Map<String, Object>, String>comparing(r -> (String) r.get("agentId"))
                    .thenComparing(r -> (String) r.get("model")));
            usage.put("byAgentModel", keptRows);
        }
        var nextNames = new TreeMap<String, Object>();
        if (agentNames != null) {
            for (var e : agentNames.entrySet()) {
                if (keptIds.contains(e.getKey())) {
                    nextNames.put(e.getKey(), e.getValue());
                }
            }
        }
        nextNames.put(TOKEN_USAGE_OTHER_AGENT_ID, otherAgentsLabel(overflowCount));
        usage.put("agentNames", new LinkedHashMap<>(nextNames));
    }

    private static Object safeParse(String raw) {
        try {
            return Json.parse(raw);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** The recompute's change test: every field but {@code lastScanAt}. */
    private static boolean sameUsage(Map<?, ?> prev, Map<String, Object> next) {
        for (String k : List.of("byAgentId", "byModel", "byAgentModel", "totals", "agentNames")) {
            Object a = prev.get(k);
            Object b = next.get(k);
            if (k.equals("agentNames")) {
                a = a == null ? Map.of() : a;
                b = b == null ? Map.of() : b;
            }
            if (!Json.write(normalize(a)).equals(Json.write(normalize(b)))) {
                return false;
            }
        }
        return true;
    }

    /** Re-parse so stored and fresh values compare in one shape. */
    private static Object normalize(Object v) {
        return v == null ? null : Json.parse(Json.write(v));
    }

    private static Map<String, Object> crossRow(String agentId, String model, Totals totals,
            long human, long agent) {
        var r = new LinkedHashMap<String, Object>();
        r.put("agentId", agentId);
        r.put("model", model);
        r.put("totals", totals.json());
        r.put("humanMessages", human);
        r.put("agentMessages", agent);
        return r;
    }

    private static Map<String, Object> jsonMap(TreeMap<String, Totals> m) {
        var out = new LinkedHashMap<String, Object>();
        m.forEach((k, v) -> out.put(k, v.json()));
        return out;
    }

    record Tally(String agentId, String model, Totals totals) {}

    /** {@code agent_token_tally} without per-message usage. */
    static Tally agentTally(String agentId, String model, Totals baseline,
                            Totals snapshot) {
        Cost cost = Cost.merge(baseline == null ? null : baseline.cost,
                snapshot == null ? null : snapshot.cost);
        Totals totals;
        if (!reported(baseline, snapshot)) {
            totals = new Totals();
        } else {
            totals = baseline == null ? new Totals() : baseline.copy();
            if (snapshot != null) {
                totals.add(snapshot);
            }
        }
        totals.cost = cost;
        return new Tally(agentId, model == null ? "" : model, totals);
    }

    private static final class Aggregate {
        final Totals totals = new Totals();
        final TreeMap<String, Totals> byAgent = new TreeMap<>();
        final TreeMap<String, Totals> byModel = new TreeMap<>();
    }

    /** {@code aggregate_token_usage}. */
    static Aggregate aggregate(List<Tally> tallies) {
        var agg = new Aggregate();
        var totalCost = new TreeMap<String, Double>();
        var agentCosts = new TreeMap<String, TreeMap<String, Double>>();
        var modelCosts = new TreeMap<String, TreeMap<String, Double>>();
        for (var t : tallies) {
            agg.totals.add(t.totals());
            agg.byAgent.computeIfAbsent(t.agentId(), k -> new Totals()).add(t.totals());
            String model = t.model().isEmpty() ? UNKNOWN : t.model();
            agg.byModel.computeIfAbsent(model, k -> new Totals()).add(t.totals());
            addCost(totalCost, t.totals().cost);
            addCost(agentCosts.computeIfAbsent(t.agentId(), k -> new TreeMap<>()),
                    t.totals().cost);
            addCost(modelCosts.computeIfAbsent(model, k -> new TreeMap<>()), t.totals().cost);
        }
        agg.totals.cost = resolveCost(totalCost);
        agentCosts.forEach((k, v) -> agg.byAgent.get(k).cost = resolveCost(v));
        modelCosts.forEach((k, v) -> agg.byModel.get(k).cost = resolveCost(v));
        return agg;
    }

    private static void addCost(TreeMap<String, Double> bucket, Cost cost) {
        if (cost != null && Double.isFinite(cost.amount())) {
            bucket.merge(cost.currency(), cost.amount(), Double::sum);
        }
    }

    /**
     * {@code CostBucket::resolve}: the largest finite currency total (last on
     * ties).
     */
    private static Cost resolveCost(TreeMap<String, Double> bucket) {
        Entry<String, Double> best = null;
        for (var e : bucket.entrySet()) {
            if (Double.isFinite(e.getValue()) && (best == null || Double.compare(e.getValue(), best.getValue()) >= 0)) {
                best = e;
            }
        }
        return best == null ? null : new Cost(best.getValue(), best.getKey());
    }

    // ---- stats.getUsage (usage_stats_read.rs) --------------------------------------------------

    private record Period(String kind, int year, int month) {}

    /** {@code parse_period}. */
    static Period parsePeriod(String period, String key) {
        switch (period) {
            case "24h" -> {
                return new Period("24h", 0, 0);
            }
            case "month" -> {
                if (key == null) {
                    throw RpcException.invalidParams("invalid params: key (\"YYYY-MM\") is required for period \"month\"");
                }
                int dash = key.indexOf('-');
                if (dash >= 0) {
                    Integer y = digits(key.substring(0, dash), 4);
                    Integer m = digits(key.substring(dash + 1), 2);
                    if (y != null
                            && m != null
                            && m >= 1
                            && m <= 12) {
                        return new Period("month", y, m);
                    }
                }
                throw RpcException.invalidParams("invalid params: invalid month key " + Json.write(key) + ": expected \"YYYY-MM\"");
            }
            case "year" -> {
                if (key == null) {
                    throw RpcException.invalidParams("invalid params: key (\"YYYY\") is required for period \"year\"");
                }
                Integer y = digits(key, 4);
                if (y == null) {
                    throw RpcException.invalidParams("invalid params: invalid year key " + Json.write(key) + ": expected \"YYYY\"");
                }
                return new Period("year", y, 0);
            }
            default -> throw RpcException.invalidParams("invalid params: period must be \"24h\", \"month\" or \"year\" (got " + Json.write(period) + ")");
        }
    }

    private static Integer digits(String s, int len) {
        if (s.length() != len || !s.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return null;
        }
        return Integer.parseInt(s);
    }

    private static int[] parseLocalDate(String s) {
        String[] parts = s.split("-", -1);
        if (parts.length != 3) {
            return null;
        }
        Integer y = digits(parts[0], 4);
        Integer m = digits(parts[1], 2);
        Integer d = digits(parts[2], 2);
        if (y == null
                || m == null
                || d == null
                || m < 1
                || m > 12
                || d < 1
                || d > 31) {
            return null;
        }
        return new int[] {y, m};
    }

    private static final String[] TOKEN_COLS = {"input_tokens", "output_tokens", "cache_read_tokens", "cache_creation_tokens", "thought_tokens"};

    private static final class Cell5 {
        final long[] v = new long[5];
        long runs;

        void add(Map<String, Object> r) {
            for (int i = 0; i < 5; i++) {
                v[i] += (Long) r.get(TOKEN_COLS[i]);
            }
        }

        long total() {
            return v[0] + v[1] + v[2] + v[3] + v[4];
        }

        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("inputTokens", v[0]);
            m.put("outputTokens", v[1]);
            m.put("cacheReadTokens", v[2]);
            m.put("cacheCreationTokens", v[3]);
            if (v[4] > 0) {
                m.put("thoughtTokens", v[4]);
            }
            return m;
        }
    }

    private static long n(Map<String, Object> r, String col) {
        return (Long) r.get(col);
    }

    private Map<String, Object> getUsage(Params p) {
        String period = GitService.requireStr(p, "period");
        String key = p.raw().get("key") instanceof String s ? s : null;
        long tz = 0;
        Object rawTz = p.raw().get("tzOffsetMinutes");
        if (rawTz != null) {
            if (!(rawTz instanceof Long l)) {
                throw RpcException.invalidParams("tzOffsetMinutes must be an integer");
            }
            tz = l;
        }
        Period parsed = parsePeriod(period, key);
        var rows = store.tx(db -> store.rows(db, "SELECT bucket_utc, model, provider, local_date, local_hour, " + "input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, thought_tokens, runs, " + "sessions_started, longest_run_ms, lines_added, lines_deleted, tool_calls, tool_calls_failed, " + "total_run_ms, sub_agent_sessions_started FROM usage_stats_hourly " + "ORDER BY bucket_utc ASC, model ASC, provider ASC"));
        var usage = aggregateUsage(rows, parsed, tz, Instant.now());
        Instant since = activityTrackedSince();
        if (since == null) {
            usage.put("activityTrackedSince", null);
        } else {
            var l = since.atOffset(ZoneOffset.ofTotalSeconds((int) tz * 60));
            usage.put(
                    "activityTrackedSince",
                    String.format("%04d-%02d-%02d", l.getYear(), l.getMonthValue(),
                            l.getDayOfMonth()));
        }
        return usage;
    }

    /** {@code aggregate_usage}. */
    static Map<String, Object> aggregateUsage(List<Map<String, Object>> rows, Period period, long tzMinutes,
            Instant now) {
        if (tzMinutes < -840 || tzMinutes > 840) {
            throw RpcException.invalidParams("invalid params: tzOffsetMinutes must be within ±840 (got " + tzMinutes + ")");
        }
        var tz = ZoneOffset.ofTotalSeconds((int) tzMinutes * 60);
        Instant windowEnd = now.truncatedTo(ChronoUnit.HOURS);
        Instant windowStart = windowEnd.minus(Duration.ofHours(23));
        var totals = new Cell5();
        long runs = 0;
        long sessions = 0;
        long longest = 0;
        long added = 0;
        long deleted = 0;
        long toolCalls = 0;
        long toolFailed = 0;
        long totalRun = 0;
        long subAgents = 0;
        var byDay = new TreeMap<String, Cell5>();
        var byModel = new TreeMap<String, Cell5>();
        var byProvider = new TreeMap<String, Cell5>();
        var byHour = new Cell5[24];
        var byMonth = new Cell5[12];
        for (int i = 0; i < 24; i++) {
            byHour[i] = new Cell5();
        }
        for (int i = 0; i < 12; i++) {
            byMonth[i] = new Cell5();
        }
        var months = new TreeSet<String>();
        var years = new TreeSet<String>();
        boolean h24 = period.kind().equals("24h");
        for (var row : rows) {
            Instant utc;
            try {
                utc = OffsetDateTime.parse((String) row.get("bucket_utc")).toInstant();
            } catch (DateTimeParseException e) {
                continue;
            }
            int ly;
            int lm;
            int lh;
            String day;
            String ld = (String) row.get("local_date");
            Long lhRaw = (Long) row.get("local_hour");
            int[] parsedDate = ld == null
                            || lhRaw == null
                            || lhRaw < 0
                            || lhRaw >= 24
                    ? null
                    : parseLocalDate(ld);
            if (parsedDate != null) {
                ly = parsedDate[0];
                lm = parsedDate[1];
                lh = lhRaw.intValue();
                day = ld;
            } else {
                LocalDateTime l = LocalDateTime.ofInstant(utc, tz);
                ly = l.getYear();
                lm = l.getMonthValue();
                lh = l.getHour();
                day = String.format("%04d-%02d-%02d", l.getYear(), l.getMonthValue(),
                        l.getDayOfMonth());
            }
            months.add(String.format("%04d-%02d", ly, lm));
            years.add(String.format("%04d", ly));
            if (!h24 && ly == period.year()) {
                byMonth[lm - 1].add(row);
            }
            boolean in;
            int slot;
            switch (period.kind()) {
                case "month" -> {
                    in = ly == period.year() && lm == period.month();
                    slot = lh;
                }
                case "year" -> {
                    in = ly == period.year();
                    slot = lh;
                }
                default -> {
                    if (utc.isBefore(windowStart) || utc.isAfter(windowEnd)) {
                        in = false;
                        slot = 0;
                    } else {
                        in = true;
                        slot = (int) Math.max(0, Math.min(23, Duration.between(windowStart, utc).toHours()));
                    }
                }
            }
            if (!in) {
                continue;
            }
            totals.add(row);
            runs += n(row, "runs");
            sessions += n(row, "sessions_started");
            longest = Math.max(longest, n(row, "longest_run_ms"));
            added += n(row, "lines_added");
            deleted += n(row, "lines_deleted");
            toolCalls += n(row, "tool_calls");
            toolFailed += n(row, "tool_calls_failed");
            totalRun += n(row, "total_run_ms");
            subAgents += n(row, "sub_agent_sessions_started");
            boolean activity = n(row, "input_tokens")
                    + n(row, "output_tokens")
                    + n(row, "cache_read_tokens")
                    + n(row, "cache_creation_tokens")
                    + n(row, "thought_tokens")
                    + n(row, "runs")
                    + n(row, "sessions_started")
                    + n(row, "lines_added")
                    + n(row, "lines_deleted")
                    + n(row, "tool_calls")
                    > 0;
            if (!h24 && activity) {
                var c = byDay.computeIfAbsent(day, k -> new Cell5());
                c.add(row);
                c.runs += n(row, "runs");
            }
            byHour[slot].add(row);
            var mc = byModel.computeIfAbsent((String) row.get("model"), k -> new Cell5());
            mc.add(row);
            mc.runs += n(row, "runs");
            var pc = byProvider.computeIfAbsent((String) row.get("provider"), k -> new Cell5());
            pc.add(row);
            pc.runs += n(row, "runs");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("totals", totals.json());
        out.put("runs", runs);
        out.put("sessions", sessions);
        out.put("longestRunMs", longest);
        out.put("linesAdded", added);
        out.put("linesDeleted", deleted);
        out.put("toolCalls", toolCalls);
        out.put("toolCallsFailed", toolFailed);
        out.put("totalRunMs", totalRun);
        out.put("subAgentSessions", subAgents);
        out.put("byModel", ranked(byModel, "model"));
        out.put("byProvider", ranked(byProvider, "provider"));
        var hours = new ArrayList<Object>();
        for (int i = 0; i < 24; i++) {
            var m = byHour[i].json();
            m.put("hour", (long) (h24 ? LocalDateTime.ofInstant(windowStart.plus(Duration.ofHours(i)), tz).getHour() : i));
            hours.add(m);
        }
        out.put("byHourOfDay", hours);
        var monthList = new ArrayList<Object>();
        for (int i = 0; i < 12; i++) {
            var m = byMonth[i].json();
            m.put("month", (long) i + 1);
            monthList.add(m);
        }
        out.put("byMonth", monthList);
        var days = new ArrayList<Object>();
        byDay.forEach(
                (date, c) -> {
                    var m = c.json();
                    m.put("date", date);
                    m.put("runs", c.runs);
                    days.add(m);
                });
        out.put("byDay", days);
        var periods = new LinkedHashMap<String, Object>();
        periods.put("months", new ArrayList<>(months));
        periods.put("years", new ArrayList<>(years));
        out.put("availablePeriods", periods);
        return out;
    }

    /** Sorted descending by total tokens; ties keep the key order. */
    private static List<Object> ranked(TreeMap<String, Cell5> cells, String keyName) {
        var entries = new ArrayList<>(cells.entrySet());
        entries.sort(Comparator.comparingLong((Entry<String, Cell5> e) -> e.getValue().total())
                .reversed());
        var out = new ArrayList<Object>();
        for (var e : entries) {
            var m = e.getValue().json();
            m.put(keyName, e.getKey());
            m.put("runs", e.getValue().runs);
            out.add(m);
        }
        return out;
    }

    // ---- stats.getRateHistory (usage_rate.rs) --------------------------------------------------

    private Map<String, Object> getRateHistory(Params p) {
        int limit = DEFAULT_RATE_HISTORY_LIMIT;
        Object raw = p.raw().get("limit");
        if (raw != null) {
            if (!(raw instanceof Long l)) {
                throw RpcException.invalidParams("limit must be an integer");
            }
            if (l < 1 || l > MAX_RATE_HISTORY_LIMIT) {
                throw RpcException.invalidParams("invalid params: limit must be between 1 and " + MAX_RATE_HISTORY_LIMIT + ", got " + l);
            }
            limit = l.intValue();
        }
        Instant now = Instant.now();
        String since = minuteBucketUtc(now.minusSeconds(60L * (limit - 1)));
        var rows = store.tx(db -> store.rows(db, "SELECT bucket_utc, input_tokens, output_tokens, cache_read_tokens, " + "cache_creation_tokens, thought_tokens FROM usage_rate_minutely WHERE bucket_utc >= ? " + "ORDER BY bucket_utc ASC",
                since));
        var byBucket = new HashMap<String, Map<String, Object>>();
        for (var r : rows) {
            byBucket.put((String) r.get("bucket_utc"), r);
        }
        var samples = new ArrayList<Object>();
        for (int i = 0; i < limit; i++) {
            String bucket = minuteBucketUtc(now.minusSeconds(60L * (limit - 1 - i)));
            var r = byBucket.get(bucket);
            var m = new LinkedHashMap<String, Object>();
            m.put("bucketUtc", bucket);
            m.put("inputTokens", r == null ? 0L : r.get("input_tokens"));
            m.put("outputTokens", r == null ? 0L : r.get("output_tokens"));
            m.put("cacheReadTokens", r == null ? 0L : r.get("cache_read_tokens"));
            m.put("cacheCreationTokens", r == null ? 0L : r.get("cache_creation_tokens"));
            m.put("thoughtTokens", r == null ? 0L : r.get("thought_tokens"));
            samples.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("samples", samples);
        return out;
    }

    // ---- retention (retention.rs run_reap_tick) ------------------------------------------------

    /** The hourly reap tick: expired idempotency keys and per-minute rate rows. */
    void startReaper() {
        Thread.ofVirtual()
                .name("usage-reaper")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(Duration.ofMinutes(60));
                        } catch (InterruptedException e) {
                            return;
                        }
                        reapOnce(Instant.now());
                    }
                });
    }

    void reapOnce(Instant now) {
        String cutoff = Ids.iso(now.minus(Duration.ofHours(IDEMPOTENCY_RETENTION_HOURS)));
        try {
            store.tx(db -> store.exec(db, "DELETE FROM idempotency_key WHERE created_at < ?", cutoff));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "idempotency reaper sweep failed: " + e.getMessage());
        }
        try {
            store.tx(db -> store.exec(db, "DELETE FROM usage_rate_minutely WHERE bucket_utc < ?", cutoff));
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "usage-rate reaper sweep failed: " + e.getMessage());
        }
    }
}
