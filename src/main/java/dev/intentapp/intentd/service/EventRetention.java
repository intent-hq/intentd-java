package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.logging.Logger;

import dev.intentapp.intentd.service.MessagePayloads.Decoded;
import dev.intentapp.intentd.store.Store;

/**
 * intentd's event retention loop ({@code spawn_stream_retention_loop}, {@code
 * retention::run_retention_tick}, {@code
 * Store::delete_ephemeral_events_before}): with {@code
 * events.streamRetentionHours > 0} each tick deletes the high-volume ephemeral
 * events ({@code agent:stream:*}, {@code file:*}, {@code host:exec:*} and the
 * state-notification churn types) older than that TTL, and {@code
 * agent:tool:call} events older than 6 hours, in chunks of 1000 rows, then runs
 * {@code PRAGMA optimize}. The interval is about four ticks per TTL, 5 to 60
 * minutes; the first tick waits 30 s.
 *
 * <p>Each tick also compacts old tool bodies ({@code agents.toolPayloadRetentionDays}).
 * After the sweeps each tick runs the time-paced freelist drain ({@code
 * run_incremental_vacuum_drain}): {@code PRAGMA incremental_vacuum} chunks sized
 * to hold the write lock for about 250 ms, with a pause between them, for at
 * most a sixth of the tick interval. Port difference: the TTL is read live at
 * each tick.
 */
public final class EventRetention {
    private static final Logger LOG = Logger.getLogger(EventRetention.class.getName());

    static final int TOOL_CALL_RETENTION_HOURS = 6;
    static final int CHUNK = 1000;
    static final long DEFAULT_HOURS = 72;
    static final List<String> PREFIXES = List.of("agent:stream:", "file:", "host:exec:");
    static final List<String> TYPES = List.of(
            "terminal:data",
            "script:output",
            "workspace:updated",
            "draft:changed",
            "agent:status-changed",
            "agent:idle",
            "agent:subscriptions-changed",
            "settings:changed",
            "workspace:tokenUsage-changed",
            "agent:queue:updated");

    private final Store store;
    private final SettingsService settings;

    // The drain pacing (intentd retention.rs, intent-hq/intent#7448).
    static final Duration VACUUM_CHUNK_HOLD_BUDGET = Duration.ofMillis(250);
    static final int VACUUM_PROBE_CHUNK_PAGES = 32;
    static final int VACUUM_MIN_CHUNK_PAGES = 8;
    static final int VACUUM_MAX_CHUNK_PAGES = 2000;
    static final Duration VACUUM_MIN_PAUSE = Duration.ofMillis(50);
    static final int VACUUM_DRAIN_TICK_DIVISOR = 6;
    static final int VACUUM_CHUNK_GROWTH_CAP = 2;

    /**
     * {@code vacuum_chunk_pages}: the largest page count whose projected hold
     * fits the budget, clamped to [min, max] and to at most twice the previous
     * chunk; never 0.
     */
    static int vacuumChunkPages(double msPerPage, Duration holdBudget, int previous,
            int minPages, int maxPages) {
        int min = Math.max(1, minPages);
        int max = Math.max(min, maxPages);
        long grown = (long) Math.max(1, previous) * VACUUM_CHUNK_GROWTH_CAP;
        int ceiling = (int) Math.min(max, Math.max(min, Math.min(Integer.MAX_VALUE, grown)));
        if (!(Double.isFinite(msPerPage) && msPerPage > 0)) {
            return ceiling;
        }
        double fit = Math.floor(holdBudget.toNanos() / 1e6 / msPerPage);
        int pages = fit >= Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) fit;
        return Math.min(ceiling, Math.max(min, pages));
    }

    /**
     * {@code run_incremental_vacuum_drain}: release freelist pages in paced
     * chunks until the freelist is empty, a chunk frees nothing (a database in
     * auto_vacuum NONE mode), or the next pause plus the next chunk's projected
     * hold would pass {@code budget}. Returns {@code [pagesFreed, chunks,
     * freelistRemaining]}.
     */
    long[] drainFreelist(Duration budget) {
        long started = System.nanoTime();
        int next = Math.min(Math.max(VACUUM_PROBE_CHUNK_PAGES, VACUUM_MIN_CHUNK_PAGES), VACUUM_MAX_CHUNK_PAGES);
        Double msPerPage = null;
        long freed = 0;
        long chunks = 0;
        long remaining = -1;
        while (true) {
            chunks++;
            long[] chunk = store.incrementalVacuumChunk(next);
            freed += chunk[0];
            remaining = chunk[1];
            if (chunk[1] == 0 || chunk[0] == 0) {
                break;
            }
            double sample = chunk[2] / 1e6 / chunk[0];
            msPerPage = msPerPage != null && sample < msPerPage
                    ? (msPerPage + sample) / 2
                    : sample;
            next = vacuumChunkPages(msPerPage, VACUUM_CHUNK_HOLD_BUDGET, next, VACUUM_MIN_CHUNK_PAGES, VACUUM_MAX_CHUNK_PAGES);
            long pauseNanos = Math.max(chunk[2], VACUUM_MIN_PAUSE.toNanos());
            long projected = (long) (next * msPerPage * 1e6);
            if (System.nanoTime() - started + pauseNanos + projected >= budget.toNanos()) {
                break;
            }
            try {
                Thread.sleep(Duration.ofNanos(pauseNanos));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return new long[] {freed, chunks, remaining};
    }

    public EventRetention(Store store, SettingsService settings) {
        this.store = store;
        this.settings = settings;
    }

    long hours() {
        Object v = settings == null ? null : settings.effective("events.streamRetentionHours");
        return v instanceof Number n ? Math.max(0, n.longValue()) : DEFAULT_HOURS;
    }

    /**
     * {@code retention_tick_interval}: a quarter of the TTL, 5-60 minutes; 60
     * when the sweep is off.
     */
    static Duration interval(long hours) {
        if (hours == 0) {
            return Duration.ofHours(1);
        }
        long secs = Math.min(3600, Math.max(300, hours * 3600 / 4));
        return Duration.ofSeconds(secs);
    }

    public void start() {
        Thread.ofVirtual()
                .name("event-retention")
                .start(() -> {
                    try {
                        long first = 30_000;
                        try {
                            String v = System.getenv("INTENTD_RETENTION_FIRST_TICK_MS");
                            if (v != null && !v.isBlank()) {
                                first = Long.parseLong(v.strip());
                            }
                        } catch (NumberFormatException ignored) {
                            // The default delay.
                        }
                        Thread.sleep(first);
                        while (true) {
                            long hours = hours();
                            tick(hours, Instant.now());
                            Thread.sleep(interval(hours));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
    }

    /**
     * One tick at {@code now}; each sweep's failure is logged and the next one
     * runs.
     */
    long[] tick(long hours, Instant now) {
        long ephemeral = 0;
        long toolCalls = 0;
        if (hours > 0) {
            String cutoff = Ids.iso(now.minus(Duration.ofHours(hours)));
            try {
                for (String prefix : PREFIXES) {
                    ephemeral += deleteRange(prefix, upper(prefix), cutoff);
                }
                for (String type : TYPES) {
                    ephemeral += deleteRange(type, null, cutoff);
                }
                if (ephemeral > 0) {
                    LOG.info("event retention sweep trimmed " + ephemeral + " ephemeral events");
                }
            } catch (RuntimeException e) {
                LOG.warning("event retention sweep failed: " + e.getMessage());
            }
            try {
                toolCalls = deleteRange("agent:tool:call", null, Ids.iso(now.minus(Duration.ofHours(TOOL_CALL_RETENTION_HOURS))));
            } catch (RuntimeException e) {
                LOG.warning("tool-call retention sweep failed: " + e.getMessage());
            }
        }
        try {
            compactToolPayloads(now);
        } catch (RuntimeException e) {
            LOG.warning("tool-payload retention sweep failed: " + e.getMessage());
        }
        try {
            long removed = sweepFinishedPrMonitors(now);
            if (removed > 0) {
                LOG.info("pr-monitor retention sweep removed " + removed + " stale finished monitors");
            }
        } catch (RuntimeException e) {
            LOG.warning("pr-monitor retention sweep failed: " + e.getMessage());
        }
        try {
            var drain = drainFreelist(interval(hours).dividedBy(VACUUM_DRAIN_TICK_DIVISOR));
            if (drain[0] > 0) {
                LOG.info("incremental vacuum released "
                        + drain[0]
                        + " pages in "
                        + drain[1]
                        + " chunks ("
                        + drain[2]
                        + " remaining)");
            }
        } catch (RuntimeException e) {
            LOG.warning("incremental vacuum failed: " + e.getMessage());
        }
        try {
            store.tx(db -> store.rows(db, "PRAGMA optimize"));
        } catch (RuntimeException e) {
            LOG.warning("PRAGMA optimize failed: " + e.getMessage());
        }
        return new long[] {ephemeral, toolCalls};
    }

    /**
     * {@code run_tool_payload_compaction_tick} / {@code
     * compact_tool_payloads_before}: with {@code
     * agents.toolPayloadRetentionDays > 0} every full tool body whose message
     * is older than that is replaced by its {@code *_replay} preview at {@code
     * agents.historyReplayToolContentChars}; the full body is deleted. Returns
     * the rows compacted.
     */
    long compactToolPayloads(Instant now) {
        Object d = settings == null ? null : settings.effective("agents.toolPayloadRetentionDays");
        long days = d instanceof Number n ? n.longValue() : 0;
        if (days <= 0) {
            return 0;
        }
        Object c = settings.effective("agents.historyReplayToolContentChars");
        int replayChars = c instanceof Number n && n.intValue() > 0
                ? n.intValue()
                : HistoryXml.DEFAULT_TOOL_CONTENT_CHARS;
        String cutoff = Ids.iso(now.minus(Duration.ofDays(days)));
        long total = 0;
        long after = 0;
        while (true) {
            long from = after;
            var rows = store.tx(db -> store.rows(db, "SELECT p.rowid AS rid, p.message_id, p.agent_id, p.block_ordinal, p.kind, p.encoding, p.body FROM agent_message_payload p JOIN agent_message m ON m.id = p.message_id " + "WHERE p.rowid > ? AND p.kind IN ('tool_use_input', 'tool_result_output') AND m.created_at < ? ORDER BY p.rowid LIMIT 500",
                    from, cutoff));
            if (rows.isEmpty()) {
                break;
            }
            for (var r : rows) {
                after = (Long) r.get("rid");
                if (!(MessagePayloads.decode((String) r.get("encoding"), (byte[]) r.get("body")) instanceof Decoded dec)) {
                    LOG.warning("decode tool payload failed; leaving full row in place");
                    continue;
                }
                String kind = (String) r.get("kind");
                Object[] enc = MessagePayloads.encode(MessagePayloads.replayPreview(dec.value(), replayChars));
                int done = store.tx(db -> {
                    int deleted = store.exec(db, "DELETE FROM agent_message_payload WHERE message_id = ? AND block_ordinal = ? AND kind = ?",
                            r.get("message_id"), r.get("block_ordinal"), kind);
                    if (deleted == 0) {
                        return 0;
                    }
                    store.exec(
                            db,
                            "INSERT INTO agent_message_payload (message_id, agent_id, block_ordinal, kind, encoding, body) VALUES (?,?,?,?,?,?) " + "ON CONFLICT(message_id, block_ordinal, kind) DO UPDATE SET encoding = excluded.encoding, body = excluded.body",
                            r.get("message_id"),
                            r.get("agent_id"),
                            r.get("block_ordinal"),
                            kind + "_replay",
                            enc[0],
                            enc[1]);
                    return 1;
                });
                total += done;
            }
            if (rows.size() < 500) {
                break;
            }
        }
        if (total > 0) {
            LOG.info("tool-payload retention sweep compacted " + total + " full tool bodies into replay previews");
        }
        return total;
    }

    static final int PR_MONITOR_RETENTION_DAYS = 30;
    private static final int PR_MONITOR_SWEEP_BATCH = 500;

    /**
     * {@code Store::sweep_finished_pr_monitors} (#4195): delete every finished
     * PR monitor row on a Retired workspace, every cancelled row older than 30
     * days, and every completed row older than 30 days except the newest
     * completed row per non-retired workspace.
     */
    long sweepFinishedPrMonitors(Instant now) {
        String cutoff = Ids.iso(now.minus(Duration.ofDays(PR_MONITOR_RETENTION_DAYS)));
        long removed = 0;
        while (true) {
            int affected = store.tx(db -> store.exec(db, "WITH ranked AS ( "
                    + "SELECT m.rowid AS rid, m.state, m.updated_at, w.status AS ws_status, "
                    + "ROW_NUMBER() OVER (PARTITION BY m.workspace_id, m.state ORDER BY m.updated_at DESC, m.rowid ASC) AS state_rank "
                    + "FROM pr_monitor m "
                    + "JOIN workspace w ON w.id = m.workspace_id "
                    + "WHERE m.state IN ('completed', 'cancelled') "
                    + ") "
                    + "DELETE FROM pr_monitor WHERE rowid IN ( "
                    + "SELECT rid FROM ranked "
                    + "WHERE ws_status = 'Retired' "
                    + "OR (state = 'cancelled' AND updated_at < ?) "
                    + "OR (state = 'completed' AND state_rank > 1 AND updated_at < ?) "
                    + "LIMIT ?)",
                    cutoff, cutoff, PR_MONITOR_SWEEP_BATCH));
            removed += affected;
            if (affected < PR_MONITOR_SWEEP_BATCH) {
                return removed;
            }
        }
    }

    /**
     * The first string after every one with {@code prefix} (its last character
     * plus one).
     */
    static String upper(String prefix) {
        return prefix.substring(0, prefix.length() - 1) + (char) (prefix.charAt(prefix.length() - 1) + 1);
    }

    private long deleteRange(String lower, String upper, String cutoff) {
        long removed = 0;
        while (true) {
            int n = upper == null ? store.tx(db -> store.exec(db, "DELETE FROM event WHERE rowid IN (SELECT rowid FROM event WHERE event_type = ? AND timestamp < ? LIMIT ?)",
                    lower, cutoff, CHUNK))
                    : store.tx(db -> store.exec(db, "DELETE FROM event WHERE rowid IN (SELECT rowid FROM event WHERE event_type >= ? AND event_type < ? AND timestamp < ? LIMIT ?)",
                    lower, upper, cutoff, CHUNK));
            removed += n;
            if (n < CHUNK) {
                return removed;
            }
        }
    }
}
