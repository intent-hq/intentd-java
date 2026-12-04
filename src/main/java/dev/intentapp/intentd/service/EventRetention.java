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
 * Port differences: the paced incremental-vacuum drain is not ported; the TTL is
 * read live at each tick.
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
            store.tx(db -> store.exec(db, "PRAGMA optimize"));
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
