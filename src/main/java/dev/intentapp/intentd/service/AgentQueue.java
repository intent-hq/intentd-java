package dev.intentapp.intentd.service;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Per-agent send queues (intentd {@code Services.agent_queues} with the
 * {@code agent_queue} write-through): enqueue with pending merges, the
 * draining overlay that keeps popped entries listed until their rows are
 * stored, snapshots and the {@code agent:queue:*} events. One lock guards
 * every agent's queue, as intentd's registry mutex does.
 */
final class AgentQueue {
    private final Store store;
    private final EventBus events;
    private final Map<String, List<QueuedMessage>> live = new HashMap<>();
    private final Map<String, List<QueuedMessage>> draining = new HashMap<>();
    private final AtomicLong submissionOrder = new AtomicLong();
    private final Object lock = new Object();

    AgentQueue(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    /** {@code next_submission_order}. */
    long nextSubmissionOrder() {
        return submissionOrder.incrementAndGet();
    }

    /** {@code rehydrate_agent_queues}: stored entries back into memory at startup. */
    @SuppressWarnings("unchecked")
    void rehydrate() {
        var rows = store.tx(db -> store.rows(db, "SELECT agent_id, payload, turn_id FROM agent_queue ORDER BY agent_id, position"));
        synchronized (lock) {
            for (var r : rows) {
                if (!(Json.parse((String) r.get("payload")) instanceof Map<?, ?> p)) {
                    continue;
                }
                var q = QueuedMessage.fromPayload((Map<String, Object>) p);
                if (r.get("turn_id") instanceof String t && !t.isEmpty()) {
                    q.turnId = t;
                }
                submissionOrder.accumulateAndGet(q.submissionOrder, Math::max);
                live.computeIfAbsent((String) r.get("agent_id"), k -> new ArrayList<>()).add(q);
            }
        }
    }

    /**
     * {@code rehydrate_agent_queues} for imported agents: those with no live
     * queue yet.
     */
    @SuppressWarnings("unchecked")
    int rehydrateFor(Collection<String> agentIds) {
        int loaded = 0;
        for (String agentId : agentIds) {
            var rows = store.tx(db -> store.rows(db, "SELECT payload, turn_id FROM agent_queue WHERE agent_id = ? ORDER BY position", agentId));
            if (rows.isEmpty()) {
                continue;
            }
            synchronized (lock) {
                if (live.containsKey(agentId) && !live.get(agentId).isEmpty()) {
                    continue;
                }
                for (var r : rows) {
                    if (!(Json.parse((String) r.get("payload")) instanceof Map<?, ?> p)) {
                        continue;
                    }
                    var q = QueuedMessage.fromPayload((Map<String, Object>) p);
                    if (r.get("turn_id") instanceof String t && !t.isEmpty()) {
                        q.turnId = t;
                    }
                    submissionOrder.accumulateAndGet(q.submissionOrder, Math::max);
                    live.computeIfAbsent(agentId, k -> new ArrayList<>()).add(q);
                    loaded++;
                }
            }
        }
        return loaded;
    }

    record Enqueued(QueuedMessage entry, int position) {}

    /**
     * {@code enqueue_message_with_id_locked}: a known submission id returns
     * its entry; a human send merges into the newest pending human entry of
     * the same author; an interrupt-priority entry goes behind the existing
     * interrupt entries, others at the end.
     */
    Enqueued enqueue(
            String agentId,
            String id,
            String content,
            Object imageBlocks,
            Object fileBlocks,
            Object metadata,
            boolean interrupt,
            boolean userOrigin) {
        synchronized (lock) {
            var queue = live.computeIfAbsent(agentId, k -> new ArrayList<>());
            for (int i = 0; i < queue.size(); i++) {
                if (queue.get(i).matchesSubmission(id)) {
                    return new Enqueued(queue.get(i).copy(), i);
                }
            }
            var drains = draining.getOrDefault(agentId, List.of());
            for (int i = 0; i < drains.size(); i++) {
                if (drains.get(i).matchesSubmission(id)) {
                    return new Enqueued(drains.get(i).copy(), i);
                }
            }
            var q = new QueuedMessage();
            q.id = id;
            q.turnId = id;
            q.content = content;
            q.imageBlocks = imageBlocks;
            q.fileBlocks = fileBlocks;
            q.queuedAt = Ids.now();
            q.messageMetadata = metadata;
            q.interruptPriority = interrupt;
            q.userOrigin = userOrigin;
            q.correlationOrderKnown = true;
            q.submissionOrder = nextSubmissionOrder();
            int previous = -1;
            for (int i = 0; i < queue.size(); i++) {
                var e = queue.get(i);
                if (e.isHumanQueueEntry() && (previous < 0 || e.submissionOrder >= queue.get(previous).submissionOrder)) {
                    previous = i;
                }
            }
            if (previous >= 0) {
                var prev = queue.get(previous);
                boolean barrier = false;
                if (!barrier && prev.canMergePending(q)) {
                    prev.appendPending(q);
                    return new Enqueued(prev.copy(), previous);
                }
            }
            int position;
            if (interrupt) {
                int idx = 0;
                while (idx < queue.size() && queue.get(idx).interruptPriority) {
                    idx++;
                }
                queue.add(idx, q);
                position = idx;
            } else {
                queue.add(q);
                position = queue.size() - 1;
            }
            return new Enqueued(q.copy(), position);
        }
    }

    /** The live queue's length (the snapshot's {@code queuedMessages}). */
    int size(String agentId) {
        synchronized (lock) {
            return live.getOrDefault(agentId, List.of()).size();
        }
    }

    /** {@code peek_ready_turn_id}: the first ready entry's turn id, or null. */
    String peekReadyTurnId(String agentId) {
        synchronized (lock) {
            return live.getOrDefault(agentId, List.of())
                       .stream()
                       .filter(QueuedMessage::readyToSend)
                       .map(m -> m.turnId)
                       .findFirst()
                       .orElse(null);
        }
    }

    /** {@code has_ready_to_send}. */
    boolean hasReadyToSend(String agentId) {
        synchronized (lock) {
            return live.getOrDefault(agentId, List.of())
                       .stream()
                       .anyMatch(QueuedMessage::readyToSend);
        }
    }

    /**
     * {@code dequeue_ready_batch}: every ready entry when at least {@code
     * minReady} are ready and none needs its own turn; null otherwise.
     */
    List<QueuedMessage> dequeueReadyBatch(String agentId, int minReady) {
        synchronized (lock) {
            var queue = live.get(agentId);
            if (queue == null) {
                return null;
            }
            for (var m : queue) {
                if (m.readyToSend()
                        && m.messageMetadata instanceof Map<?, ?> md
                        && ("discussion_message".equals(md.get("type")) || md.get("monitorId") != null)) {
                    return null;
                }
            }
            if (queue.stream()
                     .filter(QueuedMessage::readyToSend)
                     .count()
                    < minReady) {
                return null;
            }
            var out = new ArrayList<QueuedMessage>();
            queue.removeIf(m -> {
                if (m.readyToSend()) {
                    out.add(m);
                    return true;
                }
                return false;
            });
            draining.computeIfAbsent(agentId, k -> new ArrayList<>()).addAll(out);
            return out;
        }
    }

    /** {@code dequeue_message}: the first ready entry, kept listed as draining. */
    QueuedMessage dequeue(String agentId) {
        synchronized (lock) {
            var queue = live.get(agentId);
            if (queue == null) {
                return null;
            }
            for (int i = 0; i < queue.size(); i++) {
                if (queue.get(i).readyToSend()) {
                    var m = queue.remove(i);
                    draining.computeIfAbsent(agentId, k -> new ArrayList<>()).add(m);
                    return m;
                }
            }
            return null;
        }
    }

    /** Drop the draining overlay once the popped rows are stored. */
    void finishDraining(String agentId) {
        synchronized (lock) {
            draining.remove(agentId);
        }
    }

    /**
     * The outcome of {@link #edit}: the edited entry's wire value and the
     * editing flag before and after.
     */
    record Edited(Map<String, Object> value, boolean wasEditing, boolean nowEditing) {}

    /**
     * {@code agent_edit_queued_message_op}'s locked part: replace a queued
     * entry's text and optionally hold or release it as a draft ({@code
     * editing}). A draft held while more text merged in keeps that text
     * around the edited part ({@code editPrepended} / {@code editAppended}).
     */
    Edited edit(String agentId, String messageId, String content,
                Boolean editing) {
        synchronized (lock) {
            var queue = live.get(agentId);
            int position = -1;
            if (queue != null) {
                for (int i = 0; i < queue.size(); i++) {
                    if (queue.get(i).matchesSubmission(messageId)) {
                        position = i;
                        break;
                    }
                }
            }
            if (position < 0) {
                throw RpcException.internal("Queued message not found");
            }
            var e = queue.get(position);
            if (e.messageMetadata instanceof Map<?, ?> md && "discussion_message".equals(md.get("type"))) {
                throw RpcException.invalidParams("invalid params: discussion requests are immutable; use discussion.stopAgent to cancel");
            }
            boolean was = e.editing;
            String editId = was ? (e.editingMessageId != null ? e.editingMessageId : e.id) : e.id;
            if (!messageId.equals(editId)) {
                throw RpcException.invalidParams("invalid params: queued edit conflict: this draft was combined into another queued message; refresh before editing");
            }
            Object restamped = restamp(e);
            if (was
                    && Boolean.TRUE.equals(editing)
                    && (!e.editPrepended.isEmpty() || !e.editAppended.isEmpty())) {
                String draft = e.content.startsWith(e.editPrepended) ? e.content.substring(e.editPrepended.length()) : null;
                if (draft != null && draft.endsWith(e.editAppended)) {
                    draft = draft.substring(0, draft.length() - e.editAppended.length());
                } else {
                    draft = null;
                }
                if (!content.equals(draft)) {
                    throw RpcException.invalidParams("invalid params: queued edit conflict: this message received more text while another draft was held; finish that edit before starting another");
                }
            }
            if (was && !Boolean.FALSE.equals(editing)) {
                if (!content.equals(e.content)) {
                    content = e.editPrepended + content + e.editAppended;
                }
            } else if (!was && Boolean.TRUE.equals(editing)) {
                if (e.content.startsWith(content) && e.content.substring(content.length()).startsWith("\n\n")) {
                    e.editAppended = e.content.substring(content.length());
                    content = e.content;
                }
            } else {
                String appended = e.editAppended;
                String prepended = e.editPrepended;
                e.editAppended = "";
                e.editPrepended = "";
                if (!content.equals(e.content)) {
                    content = prepended + content + appended;
                }
            }
            e.content = content;
            if (restamped != KEEP) {
                e.messageMetadata = restamped;
            }
            if (editing != null) {
                e.editing = editing;
                if (!editing) {
                    e.editingMessageId = null;
                } else if (!was) {
                    e.editingMessageId = e.id;
                }
            }
            return new Edited(e.copy().toValue(position), was,
                    e.editing);
        }
    }

    private static final Object KEEP = new Object();

    /**
     * {@code QueuedEditSender::attribute} for the bound person: a
     * human-authored entry's metadata is re-stamped (correlation keys
     * dropped) with its merged contributions kept; others stay as they are.
     */
    @SuppressWarnings("unchecked")
    private static Object restamp(QueuedMessage e) {
        boolean person = Caller.principalId() != null;
        Map<?, ?> md = e.messageMetadata instanceof Map<?, ?> m ? m : null;
        boolean human = e.userOrigin || Principals.stampedPrincipal(md) != null;
        if (!person || !human) {
            return KEEP;
        }
        Map<String, Object> stamped = AgentService.stampPrincipalAttribution(e.messageMetadata);
        if (md != null && md.containsKey("mergedMessageMetadata") && stamped != null) {
            stamped.put("mergedMessageMetadata", md.get("mergedMessageMetadata"));
        }
        return stamped;
    }

    /**
     * {@code take_queued_message_for_send}: the entry matching {@code
     * submissionId}, moved to the draining overlay; null when absent.
     */
    QueuedMessage take(String agentId, String submissionId) {
        synchronized (lock) {
            var queue = live.get(agentId);
            if (queue == null) {
                return null;
            }
            for (int i = 0; i < queue.size(); i++) {
                if (queue.get(i).matchesSubmission(submissionId)) {
                    var m = queue.remove(i);
                    draining.computeIfAbsent(agentId, k -> new ArrayList<>()).add(m);
                    return m;
                }
            }
            return null;
        }
    }

    /** {@code requeue_front}: back at the head of the queue; its position (0). */
    int requeueFront(String agentId, QueuedMessage m) {
        synchronized (lock) {
            var drains = draining.get(agentId);
            if (drains != null) {
                drains.remove(m);
            }
            live.computeIfAbsent(agentId, k -> new ArrayList<>()).addFirst(m);
            return 0;
        }
    }

    /** Removes the entry matching {@code submissionId}; false when none does. */
    boolean remove(String agentId, String submissionId) {
        synchronized (lock) {
            var queue = live.get(agentId);
            return queue != null && queue.removeIf(m -> m.matchesSubmission(submissionId));
        }
    }

    /** {@code drop_queue}. */
    void drop(String agentId) {
        synchronized (lock) {
            live.remove(agentId);
            draining.remove(agentId);
        }
        persist(agentId);
    }

    /**
     * The queue half of {@code migrate_queue_and_gc_poisoned_session}
     * (monorepo#847): every live entry of {@code from} moves in order onto the
     * tail of {@code to} with {@code editing}, {@code persisted} and {@code
     * requeuedAfterFailure} reset, and one transaction replaces both agents'
     * stored rows ({@code move_agent_queue}). A failed write rolls the move
     * back and rethrows. Returns the number of moved entries.
     */
    int moveAll(String from, String to) {
        List<QueuedMessage> moved;
        List<QueuedMessage> rows;
        synchronized (lock) {
            moved = live.remove(from);
            if (moved == null || moved.isEmpty()) {
                return 0;
            }
            for (var m : moved) {
                m.editing = false;
                m.persisted = false;
                m.requeuedAfterFailure = false;
            }
            var target = live.computeIfAbsent(to, k -> new ArrayList<>());
            target.addAll(moved);
            rows = new ArrayList<>(target);
        }
        try {
            store.tx(db -> {
                store.exec(db, "DELETE FROM agent_queue WHERE agent_id = ?", from);
                store.exec(db, "DELETE FROM agent_queue WHERE agent_id = ?", to);
                for (int i = 0; i < rows.size(); i++) {
                    var m = rows.get(i);
                    store.exec(db, "INSERT INTO agent_queue (id, agent_id, position, payload, created_at, turn_id) VALUES (?,?,?,?,?,?)",
                            m.id, to, (long) i, Json.write(m.payload()), m.queuedAt, m.turnId);
                }
                return null;
            });
        } catch (RuntimeException e) {
            synchronized (lock) {
                var t = live.get(to);
                if (t != null) {
                    t.removeAll(moved);
                }
                live.put(from, moved);
            }
            throw e;
        }
        return moved.size();
    }

    /** {@code persist_queue_snapshot}: the live queue replaces the stored rows. */
    void persist(String agentId) {
        List<QueuedMessage> rows;
        synchronized (lock) {
            rows = new ArrayList<>(live.getOrDefault(agentId, List.of()));
        }
        store.tx(db -> {
            store.exec(db, "DELETE FROM agent_queue WHERE agent_id = ?", agentId);
            for (int i = 0; i < rows.size(); i++) {
                var m = rows.get(i);
                store.exec(db, "INSERT INTO agent_queue (id, agent_id, position, payload, created_at, turn_id) VALUES (?,?,?,?,?,?)",
                        m.id, agentId, (long) i, Json.write(m.payload()), m.queuedAt, m.turnId);
            }
            return null;
        });
    }

    /**
     * {@code queue_snapshot}: draining entries not yet re-listed, then the live
     * queue; the newest pending human entry is {@code mergeEligible}.
     */
    List<Map<String, Object>> snapshot(String agentId) {
        synchronized (lock) {
            var queue = live.getOrDefault(agentId, List.of());
            var drains = draining.getOrDefault(agentId, List.of());
            QueuedMessage candidate = null;
            for (var e : queue) {
                if (e.isHumanQueueEntry() && (candidate == null || e.submissionOrder >= candidate.submissionOrder)) {
                    candidate = e;
                }
            }
            String eligible = candidate != null && candidate.correlationOrderKnown && candidate.canMergePending(candidate)
                    ? candidate.id
                    : null;
            var out = new ArrayList<Map<String, Object>>();
            int i = 0;
            for (var d : drains) {
                boolean relisted = queue.stream().anyMatch(m -> m.matchesSubmission(d.id) || m.turnId.equals(d.turnId));
                if (!relisted) {
                    var v = d.toValue(i++);
                    v.put("mergeEligible", false);
                    out.add(v);
                }
            }
            for (var m : queue) {
                var v = m.toValue(i++);
                v.put("mergeEligible", m.id.equals(eligible));
                out.add(v);
            }
            return out;
        }
    }

    /** {@code MessageAuthorResolver::attach_queue}. */
    void attachAuthors(String workspaceId, List<Map<String, Object>> entries) {
        for (var e : entries) {
            e.put("author", null);
            Object md = e.get("messageMetadata");
            Map<?, ?> m = md instanceof Map<?, ?> map ? map : null;
            if (Principals.stampedPrincipal(m) != null
                    || (m != null && m.containsKey("humanAuthor"))
                    || Principals.isHumanAuthored(md)) {
                e.put("author", Principals.author(store, workspaceId, m));
            }
        }
    }

    /**
     * {@code publish_queue_event}: {@code agent:queue:updated} with the full
     * snapshot.
     */
    void publishUpdated(String agentId, String workspaceId) {
        var queue = snapshot(agentId);
        attachAuthors(workspaceId, queue);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", agentId);
        data.put("queue", queue);
        events.publishAgent("agent:queue:updated", workspaceId, agentId, data);
    }

    /** {@code publish_queue_updated}: write through, then publish. */
    // ---- held messages (report debounce) -------------------------------------------------------

    /**
     * {@code enqueue_held_message}: a non-user entry held until {@code
     * holdUntil}; an existing hold of the same kind for the same child is
     * replaced in place (content, metadata, hold time).
     */
    Enqueued enqueueHeld(String agentId, String content, Object metadata,
                         String holdKind, String holdUntil, String childAgentId) {
        synchronized (lock) {
            var queue = live.computeIfAbsent(agentId, k -> new ArrayList<>());
            for (int i = 0; i < queue.size(); i++) {
                var m = queue.get(i);
                if (holdKind.equals(m.holdKind) && childAgentId.equals(m.childAgentId)) {
                    m.content = content;
                    m.messageMetadata = metadata;
                    m.holdUntil = holdUntil;
                    m.queuedAt = Ids.now();
                    return new Enqueued(m.copy(), i);
                }
            }
            var q = new QueuedMessage();
            q.id = "user-msg-" + UUID.randomUUID();
            q.turnId = q.id;
            q.content = content;
            q.queuedAt = Ids.now();
            q.messageMetadata = metadata;
            q.userOrigin = false;
            q.holdKind = holdKind;
            q.holdUntil = holdUntil;
            q.childAgentId = childAgentId;
            q.correlationOrderKnown = true;
            queue.add(q);
            return new Enqueued(q.copy(), queue.size() - 1);
        }
    }

    /**
     * {@code retract_held_message}: remove and return the hold of this kind for
     * this child.
     */
    QueuedMessage retractHeld(String agentId, String childAgentId, String holdKind) {
        synchronized (lock) {
            var queue = live.get(agentId);
            if (queue == null) {
                return null;
            }
            for (int i = 0; i < queue.size(); i++) {
                var m = queue.get(i);
                if (holdKind.equals(m.holdKind) && childAgentId.equals(m.childAgentId)) {
                    return queue.remove(i);
                }
            }
            return null;
        }
    }

    /**
     * {@code is_undelivered_report_wake}: every metadata event is this child's
     * {@code agent:reportToParent}.
     */
    static boolean isUndeliveredReportWake(QueuedMessage m, String childAgentId) {
        if (!(m.messageMetadata instanceof Map<?, ?> md) || !(md.get("events") instanceof List<?> events) || events.isEmpty()) {
            return false;
        }
        for (Object e : events) {
            if (!(e instanceof Map<?, ?> ev)
                    || !"agent:reportToParent".equals(ev.get("type"))
                    || !(ev.get("data") instanceof Map<?, ?> d)
                    || !childAgentId.equals(d.get("agentId"))) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code retract_flushed_report_messages}: un-held, undelivered report
     * wakes from this child, oldest first.
     */
    List<QueuedMessage> retractFlushedReports(String agentId, String childAgentId) {
        synchronized (lock) {
            var queue = live.get(agentId);
            var removed = new ArrayList<QueuedMessage>();
            if (queue == null) {
                return removed;
            }
            var it = queue.iterator();
            while (it.hasNext()) {
                var m = it.next();
                if (m.holdKind == null && !m.editing && isUndeliveredReportWake(m, childAgentId)) {
                    removed.add(m);
                    it.remove();
                }
            }
            return removed;
        }
    }

    /**
     * {@code flush_expired_hold}: clear an expired hold (within 250 ms of its
     * time); returns the time to re-arm for, "" when cleared, null when gone.
     */
    String flushExpiredHold(String agentId, String messageId) {
        synchronized (lock) {
            var queue = live.get(agentId);
            if (queue == null) {
                return null;
            }
            for (var m : queue) {
                if (m.id.equals(messageId) && m.holdKind != null) {
                    try {
                        long remaining = Duration.between(Instant.now(), Instant.parse(m.holdUntil)).toMillis();
                        if (remaining > 250) {
                            return m.holdUntil;
                        }
                    } catch (RuntimeException e) {
                        // unparsable: clear
                    }
                    m.holdKind = null;
                    m.holdUntil = null;
                    return "";
                }
            }
            return null;
        }
    }

    void persistAndPublish(String agentId, String workspaceId) {
        persist(agentId);
        publishUpdated(agentId, workspaceId);
    }

    /**
     * {@code publish_queue_processing}: the drain-start signal for the head of
     * {@code messages}; event metadata carries the head's attribution.
     */
    void publishProcessing(String agentId, String workspaceId, List<QueuedMessage> messages) {
        var head = messages.getFirst();
        var queued = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < messages.size(); i++) {
            var v = messages.get(i).toValue(i);
            v.put("mergeEligible", false);
            queued.add(v);
        }
        attachAuthors(workspaceId, queued);
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", agentId);
        data.put("messageId", head.id);
        data.put("content", head.content);
        data.put("queuedMessages", queued);
        if (!head.turnId.isEmpty()) {
            data.put("turnId", head.turnId);
        }
        Map<?, ?> md = head.messageMetadata instanceof Map<?, ?> m ? m : null;
        Map<String, Object> metadata = null;
        String principal = Principals.stampedPrincipal(md);
        if (principal == null && md != null && md.containsKey("humanAuthor")) {
            metadata = Map.of("queueAuthorUnknownHuman", true);
        } else if (principal != null) {
            metadata = Map.of(Principals.FROM_PRINCIPAL_ID, principal);
        } else if (Principals.isHumanAuthored(head.messageMetadata)) {
            String fallback = Principals.workspaceFallback(store, workspaceId);
            metadata = fallback != null ? Map.of(Principals.FROM_PRINCIPAL_ID, fallback) : Map.of("queueAuthorUnknownHuman", true);
        }
        events.publishAgentWithMetadata("agent:queue:processing", workspaceId, agentId, metadata, data);
    }
}
