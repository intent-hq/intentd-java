package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.store.Store;

/**
 * intentd's interrupted-agent recovery: at startup every session a daemon
 * stop left mid-turn ({@code active} / {@code Processing} / {@code Waiting})
 * is set idle with a stop reason and recorded in {@code interrupted_agent};
 * {@code agent.listInterrupted} / {@code agent.resolveInterrupted} resume
 * (a transcript marker plus a continuation turn that replays the cut tail)
 * or abandon (a system notice) them, and {@code
 * agents.resumeInterruptedOnStart} resumes them at boot.
 */
public final class InterruptedAgents {
    private static final Logger LOG = System.getLogger("intentd.interrupted");

    static final String RESUME_CONTINUATION_METADATA_TYPE = "resume_continuation";
    static final String LEGACY_RESUME_CONTINUATION_TEXT = "You were interrupted because the harness shut down. You now have a chance to continue the work — review your last steps and pick up where you left off.";
    static final String RESUME_CONTINUATION_FALLBACK_TEXT = "You were interrupted due to a harness shutdown and restart. You can now continue your work and pick up where you left off.";
    static final String RESUME_MARKER_TEXT = "The previous turn was interrupted because the harness shut down. Continuing below.";
    static final String ABANDON_NOTICE_TEXT = "This conversation was interrupted because intentd restarted. The agent's in-flight work was terminated.";
    static final String RESUME_WORKERS_MID_TURN_MARKER_TEXT = "The previous turn was interrupted because the harness shut down, which also stopped running background tasks. Continuing below.";
    static final String RESUME_WORKERS_MARKER_TEXT = "The harness shut down while background tasks were running, which stopped them. Continuing below.";
    static final String RESUME_WORKERS_LOST_NOTE = "Background tasks you started before the shutdown (such as commands run in the background) were stopped by it and will not report back. Check what they completed, and restart any you still need.";
    static final String ABANDON_WORKERS_MID_TURN_NOTICE_TEXT = "This conversation was interrupted because intentd restarted. The agent's in-flight work and running background tasks were terminated.";
    static final String ABANDON_WORKERS_NOTICE_TEXT = "intentd restarted, which terminated the agent's running background tasks.";

    /** {@code InterruptedCapture}: how a claimed row was captured. */
    enum Capture {
        MID_TURN,
        MID_TURN_WITH_WORKERS,
        IDLE_WITH_WORKERS;

        static Capture of(Object reason, Object prevStatus) {
            if (!AgentWorkers.INTERRUPTED_WITH_WORKERS_REASON.equals(reason)) {
                return MID_TURN;
            }
            return List.of("active", "Processing", "Waiting").contains(prevStatus) ? MID_TURN_WITH_WORKERS : IDLE_WITH_WORKERS;
        }

        String abandonNotice() {
            return switch (this) {
                case MID_TURN -> ABANDON_NOTICE_TEXT;
                case MID_TURN_WITH_WORKERS -> ABANDON_WORKERS_MID_TURN_NOTICE_TEXT;
                case IDLE_WITH_WORKERS -> ABANDON_WORKERS_NOTICE_TEXT;
            };
        }

        String marker() {
            return switch (this) {
                case MID_TURN -> RESUME_MARKER_TEXT;
                case MID_TURN_WITH_WORKERS -> RESUME_WORKERS_MID_TURN_MARKER_TEXT;
                case IDLE_WITH_WORKERS -> RESUME_WORKERS_MARKER_TEXT;
            };
        }

        String continuation(String base) {
            return this == MID_TURN ? base : base + " " + RESUME_WORKERS_LOST_NOTE;
        }

        boolean replaysTail() {
            return this != IDLE_WITH_WORKERS;
        }
    }

    static final int RESUME_RECAP_SEGMENT_MAX_CHARS = 8_000;
    static final int RESUME_RECAP_MAX_SEGMENTS = 8;
    static final int TRUNCATION_MARKER_RESERVE_CHARS = 60;
    static final String RESUME_RECAP_TRUNCATION_HINT = "Note on this recap: parts of the replayed exchange below were cut by this recap for size — segments longer than 8000 characters are middle-truncated (marked by an inline \"... [N characters truncated] ...\" line and a truncated=\"true\" original_chars=\"N\" attribute on the element), and older interrupted segments may be elided entirely. Nothing was lost by a failing tool; the cut text is only the user's message and your own earlier partial response. Continue without re-fetching anything. If you genuinely need the full text of a truncated user message, ask the user for it once.\n\n";
    static final String REPLAY_ESCAPING_NOTE = "Note on escaping: text quoted inside the XML tags of this message is XML-escaped only so it can be quoted (&lt; &gt; &amp; &quot; stand for < > & \"). The original messages used the literal characters. Write your own replies with literal characters too: for example <!-- and -->, never &lt;!-- and --&gt;.\n\n";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final AgentRuntime runtime;

    InterruptedAgents(Store store, EventBus events, AgentService agents,
                      AgentRuntime runtime) {
        this.store = store;
        this.events = events;
        this.agents = agents;
        this.runtime = runtime;
    }

    void register(Router router) {
        router.register("agent.listInterrupted", (p, c) -> list());
        router.register("agent.resolveInterrupted", (p, c) -> {
            for (String id : ids(p.raw(), "resume")) {
                agents.refuseLocalAgent(id, "resuming an interrupted agent");
            }
            return resolve(ids(p.raw(), "resume"), ids(p.raw(), "abandon"));
        });
    }

    private static List<String> ids(Map<String, Object> p, String key) {
        if (!p.containsKey(key)) {
            return List.of();
        }
        if (!(p.get(key) instanceof List<?> l)) {
            throw RpcException.invalidParams(key + " must be an array");
        }
        var out = new ArrayList<String>();
        for (int i = 0; i < l.size(); i++) {
            if (!(l.get(i) instanceof String s)) {
                throw RpcException.invalidParams(key + "[" + i + "] must be a string");
            }
            out.add(s);
        }
        return out;
    }

    // ---- startup -------------------------------------------------------------------------------

    /** {@code heal_stale_agent_sessions}. */
    int healOnStartup() {
        var rows = store.tx(db -> store.rows(db, "SELECT id, workspace_id, status FROM agent_session WHERE status IN ('active', 'Processing', 'Waiting')"));
        String now = Ids.now();
        for (var r : rows) {
            String id = (String) r.get("id");
            String prev = (String) r.get("status");
            store.tx(db -> {
                // A row graceful shutdown tagged with lost background workers
                // is the better record of this interruption: keep its tag.
                boolean tagged = !store.rows(db, "SELECT 1 FROM interrupted_agent WHERE agent_id = ? AND reason = ?", id, AgentWorkers.INTERRUPTED_WITH_WORKERS_REASON).isEmpty();
                if (!tagged) {
                    store.exec(db, "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) VALUES (?, ?, ?, ?, NULL) " + "ON CONFLICT(agent_id) DO UPDATE SET prev_status = excluded.prev_status, interrupted_at = excluded.interrupted_at, reason = excluded.reason, resolution = 'pending', resolved_at = NULL",
                            id, r.get("workspace_id"), prev, now);
                }
                store.exec(db, "UPDATE agent_session SET status = 'idle', is_active = 0, updated_at = ?, stop_reason = ?, stop_reason_timestamp = ? WHERE id = ?",
                        now, "daemon restarted while the agent was responding (previous status: " + prev + ")", now, id);
                return null;
            });
            LOG.log(Level.INFO, "healed stale in-flight agent session " + id + " (was " + prev + ")");
        }
        return rows.size();
    }

    /** {@code should_resume_on_start} with {@code resolve_resume_setting}. */
    static boolean shouldResumeOnStart(Object setting) {
        if ("1".equals(System.getenv("INTENTD_UPDATE_RESTART"))) {
            return true;
        }
        String value = setting instanceof String s ? s : "auto";
        String testDefault = System.getenv("INTENTD_TEST_RESUME_ON_START_DEFAULT");
        if (value.equals("auto") && testDefault != null && List.of("auto", "on", "off").contains(testDefault)) {
            value = testDefault;
        }
        return switch (value) {
            case "on" -> true;
            case "off" -> false;
            default -> !HostService.hasDisplay();
        };
    }

    /**
     * {@code startup_resume_candidates}: rows the boot sweep is resuming;
     * agent.listInterrupted hides them so they never show as manual work
     * meanwhile.
     */
    private final Set<String> reserved = ConcurrentHashMap.newKeySet();

    /** The boot sweep: resume every pending row in the background. */
    void startupResume(Object setting) {
        if (!shouldResumeOnStart(setting)) {
            return;
        }
        var pending = store.tx(db -> store.rows(db, "SELECT agent_id FROM interrupted_agent WHERE resolution = 'pending'"));
        if (pending.isEmpty()) {
            return;
        }
        for (var r : pending) {
            reserved.add((String) r.get("agent_id"));
        }
        Thread.ofVirtual()
                .name("resume-interrupted")
                .start(() -> {
                    for (var r : pending) {
                        String agentId = (String) r.get("agent_id");
                        try {
                            awaitRemoteResumeReady(agentId);
                            resume(agentId);
                        } catch (RuntimeException e) {
                            LOG.log(Level.WARNING, "resume-on-start failed for " + agentId + ": " + e.getMessage());
                        } finally {
                            reserved.remove(agentId);
                        }
                    }
                });
    }

    /**
     * #4477: wait briefly for a remote runner link to reconnect and replay
     * before resuming.
     */
    private void awaitRemoteResumeReady(String agentId) {
        var remote = agents.remoteAgents;
        if (remote == null) {
            return;
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!remote.isRemoteResumeReady(agentId) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    // ---- list / resolve ------------------------------------------------------------------------

    /** {@code agent_list_interrupted}. */
    Map<String, Object> list() {
        // Snapshot the reservations before reading: a resume may release one meanwhile.
        var hidden = Set.copyOf(reserved);
        var rows = store.tx(db -> store.rows(db, "SELECT ia.agent_id, ia.workspace_id, ia.prev_status, ia.interrupted_at, ag.name AS agent_name, w.title AS workspace_name " + "FROM interrupted_agent ia INNER JOIN agent_session ag ON ia.agent_id = ag.id LEFT JOIN workspace w ON ia.workspace_id = w.id WHERE ia.resolution = 'pending'"));
        var agentsOut = new ArrayList<Object>();
        for (var r : rows) {
            if (hidden.contains(r.get("agent_id"))) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("agentId", r.get("agent_id"));
            m.put("workspaceId", r.get("workspace_id"));
            m.put("workspaceName", r.get("workspace_name") == null ? "" : r.get("workspace_name"));
            m.put("agentName", r.get("agent_name") == null ? "" : r.get("agent_name"));
            m.put("prevStatus", r.get("prev_status"));
            m.put("interruptedAt", r.get("interrupted_at"));
            agentsOut.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("agents", agentsOut);
        return out;
    }

    /** {@code agent_resolve_interrupted}. */
    Map<String, Object> resolve(List<String> resume, List<String> abandon) {
        for (String id : resume) {
            if (abandon.contains(id)) {
                throw RpcException.invalidParams("invalid params: Agent id " + id + " appears in both resume and abandon");
            }
        }
        var resumed = new ArrayList<Object>();
        var abandoned = new ArrayList<Object>();
        var failed = new ArrayList<Object>();
        for (String id : resume) {
            try {
                resume(id);
                resumed.add(id);
            } catch (RpcException e) {
                failed.add(failure(id, AgentBindings.errorText(e)));
            }
        }
        for (String id : abandon) {
            try {
                abandon(id);
                abandoned.add(id);
            } catch (RpcException e) {
                failed.add(failure(id, AgentBindings.errorText(e)));
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("resumed", resumed);
        out.put("abandoned", abandoned);
        out.put("failed", failed);
        return out;
    }

    private static Map<String, Object> failure(String id, String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("agentId", id);
        m.put("error", error);
        return m;
    }

    private Map<String, Object> pendingRow(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM interrupted_agent WHERE agent_id = ? AND resolution = 'pending'", id));
        if (rows.isEmpty()) {
            throw RpcException.invalidParams("invalid params: Agent " + id + " is not in pending interrupted state");
        }
        return rows.getFirst();
    }

    private boolean claim(String id, String resolution) {
        return store.tx(db -> store.exec(db, "UPDATE interrupted_agent SET resolution = ?, resolved_at = ? WHERE agent_id = ? AND resolution = 'pending'",
                resolution, Ids.now(), id))
                > 0;
    }

    private void resetToPending(String id) {
        store.tx(db -> store.exec(db, "UPDATE interrupted_agent SET resolution = 'pending', resolved_at = NULL WHERE agent_id = ?", id));
    }

    private static List<Object> textContent(String text) {
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", text);
        var meta = new LinkedHashMap<String, Object>();
        meta.put("kind", "interruption");
        block.put("meta", meta);
        return new ArrayList<>(List.of(block));
    }

    @SuppressWarnings("unchecked")
    private void appendSystem(Session s, String text) {
        var blocks = (List<Map<String, Object>>) (List<?>) textContent(text);
        var message = runtime.appendMessage(s.id, EventBus.uuidV7(), "system", blocks, null,
                Ids.now());
        runtime.publishMessageEvents(s.workspaceId, s.id, message, null);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        events.publishSession("agent:updated", s.workspaceId, s.id, data);
    }

    /** {@code abandon_interrupted_agent}: the system notice, no new turn. */
    void abandon(String id) {
        var row = pendingRow(id);
        if (!claim(id, "abandoned")) {
            throw RpcException.invalidParams("invalid params: Agent " + id + " is not in pending interrupted state (already resolved)");
        }
        Session s = agents.load(id);
        if (s == null) {
            resetToPending(id);
            throw RpcException.notFound("not found: agent session " + id);
        }
        appendSystem(s, Capture.of(row.get("reason"), row.get("prev_status"))
                .abandonNotice());
    }

    /**
     * {@code resume_interrupted_agent}: marker, then the continuation turn with
     * the tail recap.
     */
    void resume(String id) {
        var row = pendingRow(id);
        if (!claim(id, "resumed")) {
            throw RpcException.invalidParams("invalid params: Agent " + id + " is not in pending interrupted state (already resolved)");
        }
        Session s = agents.load(id);
        if (s == null) {
            resetToPending(id);
            throw RpcException.notFound("not found: agent session " + id);
        }
        if (s.retiredAt != null) {
            resetToPending(id);
            throw RpcException.invalidParams("invalid params: agent " + id + " is retired; restore it with agent.restore before resuming");
        }
        var messages = store.tx(db -> store.rows(db, "SELECT role, content, metadata FROM agent_message WHERE agent_id = ? ORDER BY seq", id));
        Capture capture = Capture.of(row.get("reason"), row.get("prev_status"));
        String marker = capture.marker();
        boolean alreadyMarked = !messages.isEmpty() && "system".equals(messages.getLast().get("role")) && Json.write(Json.parse((String) messages.getLast().get("content"))).equals(Json.write(textContent(marker)));
        if (!alreadyMarked) {
            appendSystem(s, marker);
        }
        String continuation = capture.continuation(continuationText((String) row.get("interrupted_at"), Instant.now()));
        String recap = capture.replaysTail() ? tailRecap(messages) : null;
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", RESUME_CONTINUATION_METADATA_TYPE);
        metadata.put("source", "system");
        try {
            send(s, continuation, recap, metadata);
        } catch (RuntimeException e) {
            resetToPending(id);
            throw e;
        }
    }

    /**
     * The continuation turn: the stored message is the continuation; the prompt
     * carries the recap first.
     */
    private void send(Session s, String continuation, String recap,
                      Map<String, Object> metadata) {
        String prompt = recap == null || recap.isEmpty()
                ? continuation
                : recap + "\n\n" + continuation;
        if (!runtime.tryBegin(s.id)) {
            agents.deliverWake(s.workspaceId, s.id, prompt, metadata, null);
            return;
        }
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", continuation);
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        String messageId = "user-msg-" + UUID.randomUUID();
        String turnId = "user-msg-" + UUID.randomUUID();
        String now = Ids.now();
        var message = runtime.appendMessage(s.id, messageId, "user", blocks, metadata, now);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET updated_at = ? WHERE id = ?", now, s.id));
        runtime.publishMessageEvents(s.workspaceId, s.id, message, turnId);
        runtime.startTurn(s, prompt, turnId);
    }

    /** {@code resume_continuation_text} with {@code humanize_outage_duration}. */
    static String continuationText(String interruptedAt, Instant now) {
        Instant at;
        try {
            at = OffsetDateTime.parse(interruptedAt).toInstant();
        } catch (RuntimeException e) {
            return RESUME_CONTINUATION_FALLBACK_TEXT;
        }
        long seconds = Duration.between(at, now).toSeconds();
        if (seconds < 0) {
            return RESUME_CONTINUATION_FALLBACK_TEXT;
        }
        return "You were interrupted for about " + humanize(seconds) + " due to a harness shutdown and restart. You can now continue your work and pick up where you left off.";
    }

    static String humanize(long seconds) {
        long minute = 60;
        long hour = 60 * minute;
        long day = 24 * hour;
        long value;
        String unit;
        if (seconds < 2 * minute) {
            value = seconds;
            unit = "second";
        } else if (seconds < 2 * hour) {
            value = seconds / minute;
            unit = "minute";
        } else if (seconds < 2 * day) {
            value = seconds / hour;
            unit = "hour";
        } else {
            value = seconds / day;
            unit = "day";
        }
        return value
                + " "
                + unit
                + (value == 1 ? "" : "s");
    }

    static String escapeXml(String text) {
        return text.replace("&", "&amp;")
                   .replace("<", "&lt;")
                   .replace(">", "&gt;")
                   .replace("\"", "&quot;");
    }

    /**
     * {@code truncate_marked}: middle-truncated text and the truncation
     * attributes.
     */
    static String[] truncateMarked(String text, int maxChars) {
        int[] cps = text.codePoints().toArray();
        if (cps.length <= maxChars) {
            return new String[] {text, ""};
        }
        int half = Math.max(0, maxChars - TRUNCATION_MARKER_RESERVE_CHARS) / 2;
        String cut;
        if (half == 0) {
            cut = new String(cps, 0, Math.min(maxChars, cps.length));
        } else {
            cut = new String(cps, 0, half)
                  + "\n... ["
                  + (cps.length - half * 2)
                  + " characters truncated] ...\n"
                  + new String(cps, cps.length - half, half);
        }
        return new String[] {cut, " truncated=\"true\" original_chars=\"" + cps.length + "\""};
    }

    private static String textOf(Object content, String sep) {
        var parts = new ArrayList<String>();
        if (content instanceof List<?> blocks) {
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m && "text".equals(m.get("type")) && m.get("text") instanceof String t) {
                    parts.add(t);
                }
            }
        }
        return String.join(sep, parts);
    }

    /**
     * {@code build_resume_tail_recap}: the cut tail (user messages, interrupted
     * partials) as a supervisor block.
     */
    static String tailRecap(List<Map<String, Object>> messages) {
        var segments = new ArrayList<String[]>();
        for (int i = messages.size() - 1; i >= 0; i--) {
            var m = messages.get(i);
            String role = (String) m.get("role");
            Object content = Json.parse((String) m.get("content"));
            Object meta = m.get("metadata") instanceof String md ? Json.parse(md) : null;
            if (meta instanceof Map<?, ?> mm && mm.get("monitorId") != null) {
                continue;
            }
            switch (role) {
                case "system" -> {
                    // skipped
                }
                case "assistant" -> {
                    boolean interrupted = meta instanceof Map<?, ?> mm && Boolean.TRUE.equals(mm.get("interrupted"));
                    if (!interrupted) {
                        i = -1;
                        continue;
                    }
                    String text = textOf(content, "");
                    if (!text.isEmpty()) {
                        segments.add(new String[] {"partial", text});
                    }
                }
                case "user" -> {
                    boolean continuation = meta instanceof Map<?, ?> mm && RESUME_CONTINUATION_METADATA_TYPE.equals(mm.get("type"));
                    String text = textOf(content, "\n");
                    if (continuation || text.equals(LEGACY_RESUME_CONTINUATION_TEXT)) {
                        continue;
                    }
                    if (!text.isEmpty()) {
                        segments.add(new String[] {"user", text});
                    }
                }
                default -> {
                    return null;
                }
            }
        }
        if (segments.isEmpty()) {
            return null;
        }
        Collections.reverse(segments);
        int elided = Math.max(0, segments.size() - RESUME_RECAP_MAX_SEGMENTS);
        if (elided > 0) {
            segments.subList(1, 1 + elided).clear();
        }
        boolean hasPartial = segments.stream().anyMatch(sg -> sg[0].equals("partial"));
        var body = new StringBuilder();
        boolean truncatedAny = false;
        for (String[] sg : segments) {
            String label = sg[0].equals("user") ? "The user's message, delivered before the interruption:" : "Your partial response before the cut-off (it did NOT complete; anything after this point was lost):";
            String tag = sg[0].equals("user") ? "interrupted_user_message" : "interrupted_partial_response";
            String[] cut = truncateMarked(sg[1], RESUME_RECAP_SEGMENT_MAX_CHARS);
            truncatedAny |= !cut[1].isEmpty();
            body.append(label)
                .append("\n<")
                .append(tag)
                .append(cut[1])
                .append(">\n")
                .append(escapeXml(cut[0]))
                .append("\n</")
                .append(tag)
                .append(">\n\n");
        }
        var recap = new StringBuilder("<supervisor>\nRestart recovery: the harness restarted while you were responding, and your restored session may predate the exchange below — it is repeated here (parts of it may or may not already be in your context).\n\n");
        recap.append(REPLAY_ESCAPING_NOTE);
        if (truncatedAny || elided > 0) {
            recap.append(RESUME_RECAP_TRUNCATION_HINT);
        }
        if (elided > 0) {
            recap.append("(")
                 .append(elided)
                 .append(" older interrupted segment(s) elided.)\n\n");
        }
        recap.append(body);
        if (!hasPartial) {
            recap.append("Your response was cut off before any output was produced — treat that request as not yet acted on.\n");
        }
        recap.append("</supervisor>");
        return recap.toString();
    }
}
