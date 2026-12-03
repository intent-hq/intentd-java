package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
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
