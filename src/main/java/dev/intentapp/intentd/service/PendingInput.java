package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import java.util.function.Function;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.TurnAttachments.Attachment;
import dev.intentapp.intentd.service.TurnAttachments.Policy;
import dev.intentapp.intentd.store.Store;

/**
 * Pending user input (PROTOCOL §5.5): {@code ws.app.question.ask} cards,
 * the stored-on-write pending-questions marker, {@code agent.dismissQuestions},
 * the pending-proposals list and {@code agent.resolveProposal}. All metadata
 * edits for one agent are serialized on {@link #lock}.
 */
final class PendingInput {
    static final String QUESTION_MIME = "application/vnd.intent.question+json";
    static final String QUESTION_ANSWERS_TYPE = "question_answers";
    static final String QUESTIONS_DISMISSED_TYPE = "questions_dismissed";
    static final String PROPOSAL_RESOLVED_TYPE = "proposal_resolved";
    static final int MAX_MESSAGE_ID_LEN = 256;
    static final int MAX_DETAIL_LEN = 2_000;
    static final int MAX_PROPOSAL_RESOLUTIONS = 100;
    static final String ASK_RESULT_MESSAGE = "Question queued — it will be shown to the user when this turn ends. Ask any remaining questions now (one ask() call each), then finish the turn. The user's answers arrive as the next user message as plain-text Q:/A: pairs, with (skipped) for questions the user skipped.";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    final TurnAttachments attachments = new TurnAttachments();

    /** The Assistant's ws.rpc (its rpc-call cards resolve through it). */
    volatile AgentRpc rpc;

    private final Object lock = new Object();

    PendingInput(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    // ---- ws.app.question.ask -------------------------------------------------------------------

    /** {@code question::ask}. */
    Map<String, Object> ask(String caller, Map<String, Object> args) {
        var payload = validateQuestion(args.get("question"));
        if (caller == null) {
            throw new HostError("ws.app.question.ask is only available from a live agent turn (no turn-attachment registry or caller agent is wired), so the question could not be queued");
        }
        String id = TurnAttachments.newId();
        payload.put(TurnAttachments.ATTACHMENT_ID_KEY, id);
        attachments.register(
                caller,
                new Attachment(id, Policy.AT_TURN_END, QUESTION_MIME, "intent-question://" + id,
                        (String) payload.get("header"), Json.write(payload)));
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("attachmentId", id);
        out.put("message", ASK_RESULT_MESSAGE);
        return out;
    }

    /**
     * {@code ws.app.question.list} (#4106): caller's pending questions (queued
     * + shown).
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> listQuestions(String caller) {
        if (caller == null) {
            throw new HostError("ws.app.question.list is only available from a live agent turn");
        }
        var out = new ArrayList<Map<String, Object>>();
        var md = metadata(caller);
        if (md != null
                && md.get("pendingQuestionsMessageId") instanceof String pending
                && !pending.isEmpty()
                && !pending.equals(md.get("dismissedQuestionsMessageId"))) {
            Object content = contentOf(caller, pending);
            if (content instanceof List<?> blocks) {
                for (Object b : blocks) {
                    if (b instanceof Map<?, ?> bm
                            && "resource".equals(bm.get("type"))
                            && bm.get("resource") instanceof Map<?, ?> res
                            && QUESTION_MIME.equals(res.get("mimeType"))
                            && res.get("text") instanceof String text) {
                        var entry = new LinkedHashMap<String, Object>();
                        try {
                            if (Json.parse(text) instanceof Map<?, ?> parsed) {
                                entry.putAll((Map<String, Object>) parsed);
                            }
                        } catch (RuntimeException ignored) {
                            // keep empty base
                        }
                        entry.put("state", "shown");
                        out.add(entry);
                    }
                }
            }
        }
        for (var att : attachments.listByMime(caller, QUESTION_MIME)) {
            var entry = new LinkedHashMap<String, Object>();
            try {
                if (Json.parse(att.text()) instanceof Map<?, ?> parsed) {
                    entry.putAll((Map<String, Object>) parsed);
                }
            } catch (RuntimeException ignored) {
                // keep empty base
            }
            entry.put("state", "queued");
            out.add(entry);
        }
        return Map.of("questions", out);
    }

    /**
     * {@code ws.app.question.dismiss} (#4106): withdraw caller's queued and
     * shown questions.
     */
    Map<String, Object> dismissOwnQuestions(String ws, String caller) {
        if (caller == null) {
            throw new HostError("ws.app.question.dismiss is only available from a live agent turn");
        }
        int droppedQueued = attachments.removeByMime(caller, QUESTION_MIME);
        int dismissedShown = 0;
        var md = metadata(caller);
        if (md != null
                && md.get("pendingQuestionsMessageId") instanceof String pending
                && !pending.isEmpty()
                && !pending.equals(md.get("dismissedQuestionsMessageId"))) {
            int count = questionBlockCount(contentOf(caller, pending));
            boolean wrote = editAnnounced(
                    ws,
                    caller,
                    cur -> {
                        if (!pending.equals(cur.get("pendingQuestionsMessageId")) || pending.equals(cur.get("dismissedQuestionsMessageId"))) {
                            return null;
                        }
                        var data = new LinkedHashMap<String, Object>();
                        data.put("dismissedQuestionsMessageId", pending);
                        data.put("pendingQuestionsMessageId", pending);
                        return Map.entry(Map.of("dismissedQuestionsMessageId", pending), data);
                    });
            if (wrote) {
                dismissedShown = count;
            }
        }
        var res = new LinkedHashMap<String, Object>();
        res.put("ok", true);
        res.put("dismissedCount", (long) (droppedQueued + dismissedShown));
        return res;
    }

    static Map<String, Object> validateQuestion(Object question) {
        if (!(question instanceof Map<?, ?> q)) {
            throw new HostError("`question` is required and must be an object: { header, question, options, explanation?, multiSelect? }");
        }
        String text = reqTrimmed(q, "question");
        String header = reqTrimmed(q, "header");
        if (!(q.get("options") instanceof List<?> options)) {
            throw new HostError("`options` is required and must be an array of { label, description? }");
        }
        if (options.size() < 2) {
            throw new HostError("`options` must contain at least 2 options (got " + options.size() + ") — a free-form \"Other\" answer is always offered to the user automatically and must not be listed as an option");
        }
        var outOptions = new ArrayList<Object>();
        for (int i = 0; i < options.size(); i++) {
            Map<?, ?> o = options.get(i) instanceof Map<?, ?> m ? m : Map.of();
            String label = trimmed(o.get("label"));
            if (label == null) {
                throw new HostError("`options[" + i + "].label` is required and must be a non-empty string");
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("label", label);
            String description = trimmed(o.get("description"));
            if (description != null) {
                out.put("description", description);
            }
            outOptions.add(out);
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("header", header);
        payload.put("question", text);
        String explanation = trimmed(q.get("explanation"));
        if (explanation != null) {
            payload.put("explanation", explanation);
        }
        payload.put("options", outOptions);
        payload.put("multiSelect", Boolean.TRUE.equals(q.get("multiSelect")));
        return payload;
    }

    private static String trimmed(Object v) {
        return v instanceof String s && !s.strip().isEmpty()
                ? s.strip()
                : null;
    }

    private static String reqTrimmed(Map<?, ?> q, String key) {
        String v = trimmed(q.get(key));
        if (v == null) {
            throw new HostError("`" + key + "` is required and must be a non-empty string");
        }
        return v;
    }

    // ---- block scans ---------------------------------------------------------------------------

    /** {@code question_block_count_in}. */
    static int questionBlockCount(Object content) {
        if (!(content instanceof List<?> blocks)) {
            return 0;
        }
        int n = 0;
        for (Object b : blocks) {
            if (b instanceof Map<?, ?> m
                    && "resource".equals(m.get("type"))
                    && m.get("resource") instanceof Map<?, ?> r
                    && QUESTION_MIME.equals(r.get("mimeType"))) {
                n++;
            }
        }
        return n;
    }

    /** {@code proposal_block_id}. */
    static String proposalBlockId(Object block) {
        Map<?, ?> proposal = proposalOf(block);
        if (proposal == null) {
            return null;
        }
        Object id = proposal.get("applyToolCallId");
        if (!(id instanceof String) && proposal.get("preview") instanceof Map<?, ?> p) {
            id = p.get("title");
        }
        return id instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    private static Map<?, ?> proposalOf(Object block) {
        if (!(block instanceof Map<?, ?> m)
                || !"resource".equals(m.get("type"))
                || !(m.get("resource") instanceof Map<?, ?> r)
                || !ToolBlocks.PROPOSAL_MIME.equals(r.get("mimeType"))
                || !(r.get("text") instanceof String text)) {
            return null;
        }
        try {
            return Json.parse(text) instanceof Map<?, ?> p ? p : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code proposal_ids_in}: in block order, a later duplicate wins its
     * position.
     */
    static List<String> proposalIds(List<?> blocks) {
        var ids = new ArrayList<String>();
        for (Object b : blocks) {
            Map<?, ?> parsed = proposalOf(b);
            if (parsed != null && Boolean.TRUE.equals(parsed.get("autoApproved"))) {
                continue;
            }
            String id = proposalBlockId(b);
            if (id != null) {
                ids.remove(id);
                ids.add(id);
            }
        }
        return ids;
    }

    /**
     * {@code answered_question_ids}: the row's own claim, then its merged
     * contributions.
     */
    static List<String> answeredIds(Object metadata) {
        var out = new ArrayList<String>();
        addAnswered(out, metadata);
        if (metadata instanceof Map<?, ?> m && m.get("mergedMessageMetadata") instanceof List<?> list) {
            for (Object c : list) {
                addAnswered(out, c);
            }
        }
        return out;
    }

    private static void addAnswered(List<String> out, Object md) {
        if (md instanceof Map<?, ?> m
                && QUESTION_ANSWERS_TYPE.equals(m.get("type"))
                && m.get("answeredQuestionsMessageId") instanceof String s
                && !s.strip().isEmpty()) {
            out.add(s.strip());
        }
    }

    // ---- session metadata ----------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Map<String, Object> metadata(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT metadata FROM agent_session WHERE id = ?", agentId));
        if (rows.isEmpty()) {
            return null;
        }
        Object raw = rows.getFirst().get("metadata");
        if (raw instanceof String s) {
            try {
                Object parsed = Json.parse(s);
                if (parsed instanceof Map<?, ?> m) {
                    return new LinkedHashMap<>((Map<String, Object>) m);
                }
                var wrap = new LinkedHashMap<String, Object>();
                if (parsed != null) {
                    wrap.put("priorNonObjectMetadata", parsed);
                }
                return wrap;
            } catch (RuntimeException e) {
                return new LinkedHashMap<>();
            }
        }
        return new LinkedHashMap<>();
    }

    /**
     * {@code edit_agent_metadata_announced}: {@code edit} returns the keys to
     * set and the {@code agent:updated} data, or null for no change.
     */
    private boolean editAnnounced(String ws, String agentId,
            Function<Map<String, Object>, Entry<Map<String, Object>, Map<String, Object>>> edit) {
        Map<String, Object> data;
        synchronized (lock) {
            var md = metadata(agentId);
            if (md == null) {
                throw RpcException.notFound("not found: agent session " + agentId);
            }
            var change = edit.apply(md);
            if (change == null) {
                return false;
            }
            md.putAll(change.getKey());
            String json = Json.write(md);
            store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = ? WHERE id = ?", json, agentId));
            data = new LinkedHashMap<>();
            data.put("agentId", agentId);
            data.putAll(change.getValue());
        }
        events.publishSession("agent:updated", ws, agentId, data);
        return true;
    }

    private Long seqOf(String agentId, String messageId) {
        var rows = store.tx(db -> store.rows(db, "SELECT seq FROM agent_message WHERE agent_id = ? AND id = ?", agentId, messageId));
        return rows.isEmpty() ? null : (Long) rows.getFirst().get("seq");
    }

    private Object contentOf(String agentId, String messageId) {
        var rows = store.tx(db -> store.rows(db, "SELECT content FROM agent_message WHERE agent_id = ? AND id = ?", agentId, messageId));
        if (rows.isEmpty() || !(rows.getFirst().get("content") instanceof String s)) {
            return null;
        }
        try {
            return Json.parse(s);
        } catch (RuntimeException e) {
            return null;
        }
    }

    // ---- pending-questions marker --------------------------------------------------------------

    /**
     * {@code record_pending_questions_marker}: arm the marker on {@code
     * messageId} unless a later question set holds it or a user row already
     * answered it.
     */
    boolean recordQuestionsMarker(String ws, String agentId, String messageId) {
        Long seq = seqOf(agentId, messageId);
        if (seq == null) {
            return false;
        }
        var answered = store.tx(db -> store.rows(db, "SELECT 1 FROM agent_message WHERE agent_id = ? AND seq > ? AND role = 'user' AND json_extract(metadata, '$.type') = 'question_answers' AND json_extract(metadata, '$.answeredQuestionsMessageId') = ? LIMIT 1",
                agentId, seq, messageId));
        if (!answered.isEmpty()) {
            return false;
        }
        try {
            return editAnnounced(ws, agentId,
                    md -> {
                        Object cur = md.get("pendingQuestionsMessageId");
                        if (cur != null && !(cur instanceof String)) {
                            return null;
                        }
                        if (messageId.equals(cur)) {
                            return null;
                        }
                        if (cur instanceof String c && !c.isEmpty()) {
                            Long curSeq = seqOf(agentId, c);
                            if (curSeq != null && curSeq >= seq) {
                                return null;
                            }
                        }
                        return Map.entry(Map.of("pendingQuestionsMessageId", messageId), Map.of("pendingQuestionsMessageId", messageId));
                    });
        } catch (RuntimeException e) {
            System.err.println("failed to persist pending-questions marker: " + e);
            return false;
        }
    }

    /**
     * {@code clear_pending_questions_marker}: written as "" ({@code expected}:
     * only that marker).
     */
    boolean clearQuestionsMarker(String ws, String agentId, String expected) {
        try {
            return editAnnounced(ws, agentId,
                    md -> {
                        Object cur = md.get("pendingQuestionsMessageId");
                        boolean clears = expected != null
                                ? expected.equals(cur)
                                : cur instanceof String s ? !s.isEmpty() : cur == null;
                        return clears ? Map.entry(Map.of("pendingQuestionsMessageId", ""), Map.of("pendingQuestionsMessageId", "")) : null;
                    });
        } catch (RuntimeException e) {
            System.err.println("failed to clear pending-questions marker: " + e);
            return false;
        }
    }

    /**
     * {@code resolve_pending_questions_for_answer}: a user row tagged {@code
     * question_answers} for the marked message clears it.
     */
    boolean resolveForAnswer(String ws, String agentId, Object messageMetadata) {
        var answers = answeredIds(messageMetadata);
        if (answers.isEmpty()) {
            return false;
        }
        var md = metadata(agentId);
        if (md == null || !(md.get("pendingQuestionsMessageId") instanceof String marked) || !answers.contains(marked)) {
            return false;
        }
        return clearQuestionsMarker(ws, agentId, marked);
    }

    /** In-turn questions plus the presented, unanswered and undismissed set. */
    int pendingQuestionCount(String agentId) {
        int inTurn = attachments.pendingCountByMime(agentId, QUESTION_MIME);
        var md = metadata(agentId);
        if (md == null
                || !(md.get("pendingQuestionsMessageId") instanceof String pending)
                || pending.isEmpty()
                || pending.equals(md.get("dismissedQuestionsMessageId"))) {
            return inTurn;
        }
        return inTurn + questionBlockCount(contentOf(agentId, pending));
    }

    // ---- turn end ------------------------------------------------------------------------------

    /**
     * After the turn's assistant row persisted: the marker and the pending
     * proposals.
     */
    /**
     * {@code record_secret_resolution}: the request's outcome, newest last, at
     * most 100.
     */
    void recordSecretResolution(String ws, String agentId, String requestId,
            String outcome) {
        try {
            editAnnounced(
                    ws,
                    agentId,
                    md -> {
                        var res = objectMap(md.get("secretRequestResolutions"));
                        res.remove(requestId);
                        res.put(requestId, outcome);
                        while (res.size() > SecretRequests.MAX_RESOLUTIONS) {
                            res.remove(res.keySet()
                                          .iterator()
                                          .next());
                        }
                        return Map.entry(Map.of("secretRequestResolutions", res), Map.of("secretRequestResolutions", res));
                    });
        } catch (RuntimeException e) {
            System.err.println("secret resolution: write failed: " + e.getMessage());
        }
    }

    void afterTurnPersisted(String ws, String agentId, String messageId,
                            List<?> blocks) {
        if (questionBlockCount(blocks) > 0) {
            recordQuestionsMarker(ws, agentId, messageId);
        }
        var ids = proposalIds(blocks);
        if (!ids.isEmpty()) {
            recordPendingProposals(ws, agentId, messageId, ids);
        }
        // Persisted secret-request cards now await the user (§5.56).
        var secretIds = SecretRequests.requestIds(blocks);
        if (!secretIds.isEmpty() && agents.secrets != null) {
            agents.secrets.markSurfaced(ws, agentId, secretIds);
        }
    }

    // ---- agent.dismissQuestions ----------------------------------------------------------------

    private static String requireMessageId(Map<String, Object> p, String key) {
        String v = p.get(key) instanceof String s ? s.strip() : "";
        if (v.isEmpty()) {
            throw RpcException.invalidParams("invalid params: " + key + " is required");
        }
        if (v.length() > MAX_MESSAGE_ID_LEN) {
            throw RpcException.invalidParams("invalid params: " + key + " exceeds maximum length of " + MAX_MESSAGE_ID_LEN);
        }
        return v;
    }

    private Session session(String ws, String agentId) {
        var s = agents.load(agentId);
        if (s == null || !s.workspaceId.equals(ws)) {
            throw RpcException.notFound("not found: agent session " + agentId);
        }
        return s;
    }

    /** {@code agent_dismiss_questions_op}. */
    Map<String, Object> dismissQuestions(Map<String, Object> p) {
        String agentId = AgentService.requireAgentId(p);
        String ws = AgentService.requireWorkspace(p);
        String messageId = requireMessageId(p, "messageId");
        session(ws, agentId);
        var md = metadata(agentId);
        boolean persisted = md != null && messageId.equals(md.get("dismissedQuestionsMessageId"));
        boolean claimed = !persisted && store.tx(db -> store.exec(db, "INSERT OR IGNORE INTO agent_dismissal_notice (agent_id, message_id, created_at) VALUES (?, ?, ?)",
                agentId, messageId, Ids.now()))
                > 0;
        try {
            editAnnounced(ws, agentId,
                    m -> {
                        var data = new LinkedHashMap<String, Object>();
                        data.put("dismissedQuestionsMessageId", messageId);
                        if (m.containsKey("pendingQuestionsMessageId")) {
                            data.put("pendingQuestionsMessageId", m.get("pendingQuestionsMessageId") instanceof String s ? s : "");
                        }
                        return Map.entry(Map.of("dismissedQuestionsMessageId", messageId), data);
                    });
        } catch (RuntimeException e) {
            if (claimed) {
                releaseClaim(agentId, messageId);
            }
            throw e;
        }
        if (agents.secrets != null) {
            agents.secrets.declineOnMessage(ws, agentId, contentOf(agentId, messageId));
        }
        if (claimed) {
            int count = questionBlockCount(contentOf(agentId, messageId));
            var metadata = new LinkedHashMap<String, Object>();
            metadata.put("type", QUESTIONS_DISMISSED_TYPE);
            metadata.put("source", "system");
            metadata.put("dismissedQuestionsMessageId", messageId);
            if (!wakeFront(ws, agentId, questionsDismissedNotice(count), metadata)) {
                releaseClaim(agentId, messageId);
            }
        }
        var idle = agents.load(agentId);
        if (idle != null) {
            agents.runtime.drain(idle);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("dismissedQuestionsMessageId", messageId);
        return out;
    }

    private void releaseClaim(String agentId, String messageId) {
        store.tx(db -> store.exec(db, "DELETE FROM agent_dismissal_notice WHERE agent_id = ? AND message_id = ?",
                agentId, messageId));
    }

    static String questionsDismissedNotice(int count) {
        String noun = switch (count) {
            case 0 -> "questions";
            case 1 -> "1 question";
            default -> count + " questions";
        };
        return "User dismissed your " + noun + " without answering. This is an informative notice only — do not re-ask and do not proceed with any work; end your turn and wait for the user's next message.";
    }

    /** Delivers a system notice; a queued one moves to the front of the queue. */
    private boolean wakeFront(String ws, String agentId, String content,
            Map<String, Object> metadata) {
        try {
            String id = "user-msg-" + UUID.randomUUID();
            var r = agents.deliverWake(ws, agentId, content, metadata, id);
            if (Boolean.TRUE.equals(r.get("queued"))) {
                agents.moveQueuedToFront(agentId, ws, id);
            }
            return true;
        } catch (RuntimeException e) {
            System.err.println("notice delivery failed for " + agentId + ": " + e);
            return false;
        }
    }

    // ---- proposals -----------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> pendingRaw(Map<String, Object> md) {
        var out = new ArrayList<Map<String, Object>>();
        if (md.get("pendingProposals") instanceof List<?> list) {
            for (Object e : list) {
                if (e instanceof Map<?, ?> m
                        && m.get("proposalId") instanceof String pid
                        && !pid.isEmpty()
                        && m.get("messageId") instanceof String mid
                        && !mid.isEmpty()) {
                    var entry = new LinkedHashMap<String, Object>();
                    entry.put("proposalId", pid);
                    entry.put("messageId", mid);
                    out.add(entry);
                }
            }
        }
        return out;
    }

    private static LinkedHashMap<String, Object> objectMap(Object v) {
        var out = new LinkedHashMap<String, Object>();
        if (v instanceof Map<?, ?> m) {
            m.forEach((k, val) -> out.put(String.valueOf(k), val));
        }
        return out;
    }

    private static LinkedHashMap<String, Object> resolutions(Map<String, Object> md) {
        var out = new LinkedHashMap<String, Object>();
        objectMap(md.get("proposalResolutions")).forEach((k, v) -> {
            if ("applied".equals(v) || "dismissed".equals(v)) {
                out.put(k, v);
            }
        });
        return out;
    }

    private static List<Map<String, Object>> pending(Map<String, Object> md) {
        var res = resolutions(md);
        return pendingRaw(md)
                .stream()
                .filter(e -> !res.containsKey((String) e.get("proposalId")))
                .toList();
    }

    /** {@code record_pending_proposals}. */
    boolean recordPendingProposals(String ws, String agentId, String messageId,
            List<String> ids) {
        try {
            return editAnnounced(
                    ws,
                    agentId,
                    md -> {
                        var existing = pendingRaw(md);
                        var previous = resolutions(md);
                        var merged = new ArrayList<Map<String, Object>>();
                        for (var e : existing) {
                            String pid = (String) e.get("proposalId");
                            if (!ids.contains(pid) && !previous.containsKey(pid)) {
                                merged.add(e);
                            }
                        }
                        for (String id : ids) {
                            var entry = new LinkedHashMap<String, Object>();
                            entry.put("proposalId", id);
                            entry.put("messageId", messageId);
                            merged.add(entry);
                        }
                        var res = new LinkedHashMap<>(previous);
                        res.keySet().removeIf(ids::contains);
                        boolean reopened = res.size() != previous.size();
                        if (merged.equals(existing) && !reopened) {
                            return null;
                        }
                        var writes = new LinkedHashMap<String, Object>();
                        writes.put("pendingProposals", merged);
                        var data = new LinkedHashMap<String, Object>();
                        data.put("pendingProposals", merged);
                        if (reopened) {
                            var created = objectMap(md.get("proposalCreatedWorkspaces"));
                            created.keySet().retainAll(res.keySet());
                            writes.put("proposalResolutions", res);
                            writes.put("proposalCreatedWorkspaces", created);
                            data.put("proposalResolutions", res);
                            data.put("proposalCreatedWorkspaces", created);
                        }
                        return Map.entry(writes, data);
                    });
        } catch (RuntimeException e) {
            System.err.println("failed to persist pending proposals: " + e);
            return false;
        }
    }

    /**
     * {@code agent_record_auto_approved_proposal_op} (#4705): record an
     * auto-approved {@code workspace-create} proposal directly as applied with
     * its created workspace link, emitting {@code agent:updated} without a
     * system wake notice.
     */
    void recordAutoApprovedProposal(String ws, String agentId, String proposalId,
            String createdWorkspaceId) {
        if (proposalId == null || proposalId.isBlank()) {
            throw RpcException.invalidParams("proposalId is required");
        }
        editAnnounced(
                ws,
                agentId,
                md -> {
                    var res = new LinkedHashMap<>(resolutions(md));
                    res.put(proposalId, "applied");
                    var created = objectMap(md.get("proposalCreatedWorkspaces"));
                    created.put(proposalId, createdWorkspaceId);
                    var remaining = new ArrayList<Object>();
                    for (var e : pendingRaw(md)) {
                        if (!proposalId.equals(e.get("proposalId"))) {
                            remaining.add(e);
                        }
                    }
                    var writes = new LinkedHashMap<String, Object>();
                    writes.put("proposalResolutions", res);
                    writes.put("proposalCreatedWorkspaces", created);
                    writes.put("pendingProposals", remaining);
                    var data = new LinkedHashMap<String, Object>();
                    data.put("proposalResolutions", res);
                    data.put("proposalCreatedWorkspaces", created);
                    data.put("pendingProposals", remaining);
                    return Map.entry(writes, data);
                });
    }

    /** {@code agent_resolve_proposal_op}. */
    Map<String, Object> resolveProposal(Map<String, Object> p) {
        String agentId = AgentService.requireAgentId(p);
        if (!(p.get("proposalId") instanceof String proposalId)) {
            throw RpcException.invalidParams("Missing required parameter: proposalId");
        }
        if (!(p.get("outcome") instanceof String outcome)) {
            throw RpcException.invalidParams("Missing required parameter: outcome");
        }
        String detail = p.get("detail") instanceof String d ? d : null;
        String ws = AgentService.requireWorkspace(p);
        var guard = rpc;
        boolean claimed = guard != null && guard.guardPlainResolution(proposalId, outcome);
        try {
            var out = resolveProposal(ws, agentId, proposalId, outcome, detail, null,
                    MAX_DETAIL_LEN);
            if (claimed) {
                guard.settleDismissed(agentId, proposalId, true);
            }
            return out;
        } catch (RuntimeException e) {
            if (claimed) {
                guard.settleDismissed(agentId, proposalId, false);
            }
            throw e;
        }
    }

    Map<String, Object> resolveProposal(
            String ws,
            String agentId,
            String proposalId,
            String outcome,
            String detail,
            String createdWorkspaceId,
            int maxDetail) {
        if (proposalId.strip().isEmpty()) {
            throw RpcException.invalidParams("invalid params: proposalId is required");
        }
        if (proposalId.length() > MAX_MESSAGE_ID_LEN) {
            throw RpcException.invalidParams("invalid params: proposalId exceeds maximum length of " + MAX_MESSAGE_ID_LEN);
        }
        if (!outcome.equals("applied") && !outcome.equals("dismissed")) {
            throw RpcException.invalidParams("invalid params: outcome must be \"applied\" or \"dismissed\"");
        }
        String d = detail == null || detail.strip().isEmpty()
                ? null
                : detail.strip();
        if (d != null && d.length() > maxDetail) {
            throw RpcException.invalidParams("invalid params: detail exceeds maximum length of " + maxDetail);
        }
        session(ws, agentId);
        var md = metadata(agentId);
        var entry = md == null ? null : pending(md)
                .stream()
                .filter(e -> proposalId.equals(e.get("proposalId")))
                .findFirst()
                .orElse(null);
        if (entry == null) {
            return resolvedOutcome(ws, agentId, proposalId);
        }
        String title = proposalTitle(agentId, (String) entry.get("messageId"), proposalId);
        boolean wrote = editAnnounced(
                ws,
                agentId,
                m -> {
                    var pend = pending(m);
                    if (pend.stream().noneMatch(e -> proposalId.equals(e.get("proposalId")))) {
                        return null;
                    }
                    var remaining = pend.stream()
                                        .filter(e -> !proposalId.equals(e.get("proposalId")))
                                        .toList();
                    var res = resolutions(m);
                    res.put(proposalId, outcome);
                    while (res.size() > MAX_PROPOSAL_RESOLUTIONS) {
                        res.remove(res.keySet()
                                      .iterator()
                                      .next());
                    }
                    var created = objectMap(m.get("proposalCreatedWorkspaces"));
                    if (outcome.equals("applied")) {
                        if (createdWorkspaceId != null) {
                            created.put(proposalId, createdWorkspaceId);
                        }
                    } else {
                        created.remove(proposalId);
                    }
                    created.keySet().retainAll(res.keySet());
                    var writes = new LinkedHashMap<String, Object>();
                    writes.put("proposalCreatedWorkspaces", created);
                    writes.put("proposalResolutions", res);
                    writes.put("pendingProposals", remaining);
                    var data = new LinkedHashMap<String, Object>();
                    data.put("pendingProposals", remaining);
                    data.put("proposalResolutions", res);
                    data.put("proposalCreatedWorkspaces", created);
                    return Map.entry(writes, data);
                });
        if (!wrote) {
            return resolvedOutcome(ws, agentId, proposalId);
        }
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", PROPOSAL_RESOLVED_TYPE);
        metadata.put("source", "system");
        metadata.put("proposalId", proposalId);
        metadata.put("outcome", outcome);
        String notice = outcome.equals("applied") ? "User applied the proposal '"
                + title
                + "'."
                + (d != null ? " " + d : "")
                : "User dismissed the proposal '" + title + "' without applying it. This is an informative notice only — do not re-propose it; continue with your other work or end your turn.";
        wakeFront(ws, agentId, notice, metadata);
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("proposalId", proposalId);
        out.put("outcome", outcome);
        return out;
    }

    private String proposalTitle(String agentId, String messageId, String proposalId) {
        if (contentOf(agentId, messageId) instanceof List<?> blocks) {
            Map<?, ?> found = null;
            for (Object b : blocks) {
                if (proposalId.equals(proposalBlockId(b))) {
                    found = proposalOf(b);
                }
            }
            if (found != null
                    && found.get("preview") instanceof Map<?, ?> pv
                    && pv.get("title") instanceof String t
                    && !t.isEmpty()) {
                return t;
            }
        }
        return proposalId;
    }

    /** The recorded outcome of {@code proposalId}, or null. */
    String proposalOutcome(String agentId, String proposalId) {
        var md = metadata(agentId);
        if (md == null) {
            return "unknown";
        }
        return resolutions(md).get(proposalId) instanceof String o ? o : null;
    }

    boolean isPendingProposal(String agentId, String proposalId) {
        var md = metadata(agentId);
        return md != null && pending(md)
                .stream()
                .anyMatch(e -> proposalId.equals(e.get("proposalId")));
    }

    /**
     * {@code resolved_proposal_outcome}: idempotent re-resolve; heals a stale
     * pending entry.
     */
    private Map<String, Object> resolvedOutcome(String ws, String agentId, String proposalId) {
        var md = metadata(agentId);
        Object existing = md == null ? null : resolutions(md).get(proposalId);
        if (!(existing instanceof String outcome)) {
            throw RpcException.notFound("not found: proposal " + proposalId);
        }
        try {
            editAnnounced(ws, agentId,
                    m -> {
                        var pend = pending(m);
                        if (pendingRaw(m).size() == pend.size()) {
                            return null;
                        }
                        return Map.entry(Map.of("pendingProposals", pend), Map.of("pendingProposals", pend));
                    });
        } catch (RuntimeException e) {
            System.err.println("failed to persist pending proposals: " + e);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("proposalId", proposalId);
        out.put("outcome", outcome);
        return out;
    }
}
