package dev.intentapp.intentd.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * One queued send (intentd {@code agent_ops::QueuedMessage}). {@link
 * #payload()} is the serde shape stored in {@code agent_queue.payload};
 * {@link #toValue(int)} is the wire shape of {@code agent.getQueue} and the
 * queue events. Delivery groups, recovery sources, edits and holds are
 * carried through the payload but not produced yet.
 */
final class QueuedMessage {
    String id;
    String turnId = "";
    List<String> mergedSubmissionIds = new ArrayList<>();
    List<Object> recoverySources = new ArrayList<>();
    String editAppended = "";
    String editPrepended = "";
    String editingMessageId;
    long submissionOrder;
    boolean correlationOrderKnown;
    String content = "";
    Object imageBlocks;
    Object fileBlocks;
    String queuedAt;
    String latestHumanSubmissionAt;
    boolean editing;
    boolean persisted;
    boolean requeuedAfterFailure;
    Object messageMetadata;
    String prependContent;
    Object prependImageBlocks;
    Object prependFileBlocks;
    boolean interruptPriority;
    boolean userOrigin;
    String holdKind;
    String holdUntil;
    String childAgentId;
    Object deliveryGroups;
    Object prependDeliveryGroups;

    /** The serde payload, in field order with intentd's skip rules. */
    Map<String, Object> payload() {
        var m = new LinkedHashMap<String, Object>();
        if (deliveryGroups != null) {
            m.put("deliveryGroups", deliveryGroups);
        }
        if (prependDeliveryGroups != null) {
            m.put("prependDeliveryGroups", prependDeliveryGroups);
        }
        m.put("id", id);
        m.put("turnId", turnId);
        if (!mergedSubmissionIds.isEmpty()) {
            m.put("mergedSubmissionIds", new ArrayList<Object>(mergedSubmissionIds));
        }
        if (!recoverySources.isEmpty()) {
            m.put("recoverySources", new ArrayList<>(recoverySources));
        }
        if (!editAppended.isEmpty()) {
            m.put("editAppended", editAppended);
        }
        if (!editPrepended.isEmpty()) {
            m.put("editPrepended", editPrepended);
        }
        if (editingMessageId != null) {
            m.put("editingMessageId", editingMessageId);
        }
        m.put("submissionOrder", submissionOrder);
        m.put("correlationOrderKnown", correlationOrderKnown);
        m.put("content", content);
        m.put("imageBlocks", imageBlocks);
        m.put("fileBlocks", fileBlocks);
        m.put("queuedAt", queuedAt);
        if (latestHumanSubmissionAt != null) {
            m.put("latestHumanSubmissionAt", latestHumanSubmissionAt);
        }
        m.put("editing", editing);
        m.put("persisted", persisted);
        m.put("requeuedAfterFailure", requeuedAfterFailure);
        m.put("messageMetadata", messageMetadata);
        m.put("prependContent", prependContent);
        m.put("prependImageBlocks", prependImageBlocks);
        m.put("prependFileBlocks", prependFileBlocks);
        m.put("interruptPriority", interruptPriority);
        m.put("userOrigin", userOrigin);
        m.put("holdKind", holdKind);
        m.put("holdUntil", holdUntil);
        m.put("childAgentId", childAgentId);
        return m;
    }

    @SuppressWarnings("unchecked")
    static QueuedMessage fromPayload(Map<String, Object> p) {
        var q = new QueuedMessage();
        q.deliveryGroups = p.get("deliveryGroups");
        q.prependDeliveryGroups = p.get("prependDeliveryGroups");
        q.id = (String) p.get("id");
        q.turnId = p.get("turnId") instanceof String t ? t : "";
        if (p.get("mergedSubmissionIds") instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String s) {
                    q.mergedSubmissionIds.add(s);
                }
            }
        }
        if (p.get("recoverySources") instanceof List<?> l) {
            q.recoverySources.addAll(l);
        }
        q.editAppended = p.get("editAppended") instanceof String s ? s : "";
        q.editPrepended = p.get("editPrepended") instanceof String s ? s : "";
        q.editingMessageId = (String) p.get("editingMessageId");
        q.submissionOrder = p.get("submissionOrder") instanceof Long n ? n : 0;
        q.correlationOrderKnown = Boolean.TRUE.equals(p.get("correlationOrderKnown"));
        q.content = p.get("content") instanceof String s ? s : "";
        q.imageBlocks = p.get("imageBlocks");
        q.fileBlocks = p.get("fileBlocks");
        q.queuedAt = (String) p.get("queuedAt");
        q.latestHumanSubmissionAt = (String) p.get("latestHumanSubmissionAt");
        q.editing = Boolean.TRUE.equals(p.get("editing"));
        q.persisted = Boolean.TRUE.equals(p.get("persisted"));
        q.requeuedAfterFailure = Boolean.TRUE.equals(p.get("requeuedAfterFailure"));
        q.messageMetadata = p.get("messageMetadata");
        q.prependContent = (String) p.get("prependContent");
        q.prependImageBlocks = p.get("prependImageBlocks");
        q.prependFileBlocks = p.get("prependFileBlocks");
        q.interruptPriority = Boolean.TRUE.equals(p.get("interruptPriority"));
        q.userOrigin = Boolean.TRUE.equals(p.get("userOrigin"));
        q.holdKind = (String) p.get("holdKind");
        q.holdUntil = (String) p.get("holdUntil");
        q.childAgentId = (String) p.get("childAgentId");
        if (q.turnId.isEmpty()) {
            q.turnId = q.id;
        }
        return q;
    }

    /** A deep copy (nested metadata included), as a serialized reply would be. */
    @SuppressWarnings("unchecked")
    QueuedMessage copy() {
        var q = fromPayload((Map<String, Object>) Json.parse(Json.write(payload())));
        q.turnId = turnId;
        return q;
    }

    /** {@code to_value}: the wire entry; {@code author} is attached later. */
    Map<String, Object> toValue(int position) {
        var v = new LinkedHashMap<String, Object>();
        v.put("id", id);
        v.put("content", content);
        v.put("queuedAt", queuedAt);
        v.put("position", (long) position);
        v.put("author", null);
        attachCorrelation(v);
        if (!turnId.isEmpty()) {
            v.put("turnId", turnId);
        }
        if (deliveryGroups != null) {
            v.put("deliveryGroups", deliveryGroups);
        }
        if (imageBlocks != null) {
            v.put("imageBlocks", imageBlocks);
        }
        if (fileBlocks != null) {
            v.put("fileBlocks", fileBlocks);
        }
        if (editing) {
            v.put("editing", true);
            v.put("editingMessageId", editingMessageId != null ? editingMessageId : id);
        }
        if (requeuedAfterFailure) {
            v.put("requeuedAfterFailure", true);
        }
        if (messageMetadata != null) {
            v.put("messageMetadata", messageMetadata);
        }
        if (interruptPriority) {
            v.put("interruptPriority", true);
        }
        if (holdKind != null) {
            v.put("holdKind", holdKind);
        }
        if (holdUntil != null) {
            v.put("holdUntil", holdUntil);
        }
        if (childAgentId != null) {
            v.put("childAgentId", childAgentId);
        }
        return v;
    }

    /** {@code attach_correlation}. */
    void attachCorrelation(Map<String, Object> value) {
        if (recoverySources.isEmpty()) {
            value.put("submissionIds", new ArrayList<Object>(submissionIds()));
            value.remove("recoverySources");
        } else {
            value.put("recoverySources", new ArrayList<>(recoverySources));
            value.remove("submissionIds");
        }
    }

    /** {@code stamp_correlation}: the correlation ids on the entry's metadata. */
    @SuppressWarnings("unchecked")
    void stampCorrelation() {
        Map<String, Object> md = messageMetadata instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
        attachCorrelation(md);
        messageMetadata = md;
    }

    /** {@code submission_ids}: merged ids (deduplicated), then the entry's own id. */
    List<String> submissionIds() {
        var seen = new LinkedHashSet<String>();
        for (String s : mergedSubmissionIds) {
            if (!s.isEmpty()) {
                seen.add(s);
            }
        }
        var ids = new ArrayList<>(seen);
        if (!ids.contains(id)) {
            ids.add(id);
        }
        return ids;
    }

    boolean matchesSubmission(String other) {
        return id.equals(other) || mergedSubmissionIds.contains(other);
    }

    /** {@code is_held}: a hold whose deadline is still in the future. */
    boolean isHeld() {
        if (holdKind == null || holdUntil == null) {
            return false;
        }
        try {
            return Instant.parse(holdUntil).isAfter(Instant.now());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** {@code ready_to_send}. */
    boolean readyToSend() {
        return !editing && !isHeld() && !unboundHistoricalHuman();
    }

    /**
     * {@code is_unbound_historical_human}: an imported author snapshot without
     * a local stamp.
     */
    private boolean unboundHistoricalHuman() {
        return messageMetadata instanceof Map<?, ?> m && Principals.stampedPrincipal(m) == null && m.containsKey("humanAuthor");
    }

    /** {@code is_human_queue_entry}. */
    boolean isHumanQueueEntry() {
        return Principals.isHumanAuthored(messageMetadata) || unboundHistoricalHuman();
    }

    boolean hasAttachments() {
        for (Object b : new Object[] {imageBlocks, fileBlocks, prependImageBlocks, prependFileBlocks}) {
            if (b instanceof List<?> l && !l.isEmpty()) {
                return true;
            }
        }
        return deliveryGroups != null || prependDeliveryGroups != null;
    }

    private static String metaType(Object md) {
        return md instanceof Map<?, ?> m && m.get("type") instanceof String t
                ? t
                : null;
    }

    private static boolean secretNotice(Object md) {
        String t = metaType(md);
        return "secret_provided".equals(t) || "secret_declined".equals(t);
    }

    private static boolean discussion(Object md) {
        return "discussion_message".equals(metaType(md));
    }

    /**
     * {@code can_merge_pending}: consecutive human sends of one author with no
     * attachments.
     */
    boolean canMergePending(QueuedMessage incoming) {
        String author = Principals.stampedPrincipal(messageMetadata instanceof Map<?, ?> m ? m : null);
        String other = Principals.stampedPrincipal(incoming.messageMetadata instanceof Map<?, ?> m ? m : null);
        return !secretNotice(messageMetadata)
                && !secretNotice(incoming.messageMetadata)
                && !discussion(messageMetadata)
                && !discussion(incoming.messageMetadata)
                && !persisted
                && !incoming.persisted
                && !hasAttachments()
                && !incoming.hasAttachments()
                && isHumanQueueEntry()
                && incoming.isHumanQueueEntry()
                && !unboundHistoricalHuman()
                && !incoming.unboundHistoricalHuman()
                && author != null
                && author.equals(other);
    }

    /** {@code append_pending} (no recovery sources or edits are produced yet). */
    @SuppressWarnings("unchecked")
    void appendPending(QueuedMessage incoming) {
        if (incoming.userOrigin) {
            String incomingTime = incoming.latestHumanSubmissionAt != null ? incoming.latestHumanSubmissionAt : incoming.queuedAt;
            String currentTime = latestHumanSubmissionAt != null ? latestHumanSubmissionAt : queuedAt;
            Instant in = parse(incomingTime);
            Instant cur = parse(currentTime);
            if (in != null
                    && (!userOrigin || cur == null || in.isAfter(cur))) {
                latestHumanSubmissionAt = incomingTime;
            }
        }
        correlationOrderKnown |= incoming.correlationOrderKnown;
        submissionOrder = Math.max(submissionOrder, incoming.submissionOrder);
        content = content + "\n\n" + incoming.content;
        mergedSubmissionIds.addAll(incoming.submissionIds());
        imageBlocks = mergeBlocks(imageBlocks, incoming.imageBlocks);
        fileBlocks = mergeBlocks(fileBlocks, incoming.fileBlocks);
        if (messageMetadata instanceof Map<?, ?> existing) {
            var md = (Map<String, Object>) existing;
            var original = new LinkedHashMap<String, Object>(md);
            Object contributions = md.computeIfAbsent("mergedMessageMetadata", k -> new ArrayList<Object>(List.of(original)));
            if (contributions instanceof List<?> list) {
                var out = (List<Object>) list;
                if (incoming.messageMetadata instanceof Map<?, ?> im && im.get("mergedMessageMetadata") instanceof List<?> nested) {
                    out.addAll(nested);
                } else {
                    out.add(incoming.messageMetadata);
                }
            }
        }
        if (incoming.prependContent != null) {
            prependContent = prependContent == null ? incoming.prependContent : prependContent + "\n\n" + incoming.prependContent;
        }
        prependImageBlocks = mergeBlocks(prependImageBlocks, incoming.prependImageBlocks);
        prependFileBlocks = mergeBlocks(prependFileBlocks, incoming.prependFileBlocks);
        userOrigin |= incoming.userOrigin;
    }

    private static Instant parse(String s) {
        try {
            return s == null ? null : Instant.parse(s);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code merge_block_arrays}. */
    @SuppressWarnings("unchecked")
    static Object mergeBlocks(Object first, Object second) {
        if (first instanceof List<?> a && second instanceof List<?> b) {
            var out = new ArrayList<Object>((List<Object>) a);
            out.addAll(b);
            return out;
        }
        return first != null ? first : second;
    }
}
