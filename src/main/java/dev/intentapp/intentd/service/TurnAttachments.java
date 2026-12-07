package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code TurnAttachmentRegistry}: resource blocks a binding registers during
 * a turn (a {@code ws.app.question.ask} card) and the turn end appends to the
 * assistant message. Entries expire after 10 minutes; at most 32 per agent.
 */
final class TurnAttachments {
    static final String ATTACHMENT_ID_KEY = "attachmentId";
    private static final long TTL_MS = 10 * 60_000;
    private static final int MAX_PER_AGENT = 32;

    enum Policy {
        AT_TOOL_RESULT,
        AT_TURN_END
    }

    record Attachment(String id, Policy policy, String mimeType,
                      String uri, String name, String text) {
        /** {@code resource_item}. */
        Map<String, Object> resourceItem() {
            var resource = new LinkedHashMap<String, Object>();
            resource.put("uri", uri);
            resource.put("name", name);
            resource.put("mimeType", mimeType);
            resource.put("text", text);
            var item = new LinkedHashMap<String, Object>();
            item.put("type", "resource");
            item.put("resource", resource);
            return item;
        }
    }

    private record Entry(Attachment attachment, long batch, long registeredAt) {}

    private final Map<String, List<Entry>> inner = new HashMap<>();
    private final AtomicLong batchSeq = new AtomicLong();

    /** {@code new_attachment_id}: {@code tar-} and 12 hex digits. */
    static String newId() {
        return "tar-" + UUID.randomUUID()
                            .toString()
                            .replace("-", "")
                            .substring(0, 12);
    }

    synchronized void register(String agentId, Attachment attachment) {
        long batch = batchSeq.getAndIncrement();
        var entries = inner.computeIfAbsent(agentId, k -> new ArrayList<>());
        evictExpired(entries);
        if (entries.size() >= MAX_PER_AGENT) {
            entries.removeFirst();
        }
        entries.add(new Entry(attachment, batch, System.currentTimeMillis()));
    }

    synchronized int pendingCountByMime(String agentId, String mimeType) {
        var entries = inner.get(agentId);
        if (entries == null) {
            return 0;
        }
        evictExpired(entries);
        return (int) entries.stream()
                            .filter(e -> e.attachment()
                                          .mimeType()
                                          .equals(mimeType))
                            .count();
    }

    synchronized List<Attachment> listByMime(String agentId, String mimeType) {
        var entries = inner.get(agentId);
        if (entries == null) {
            return List.of();
        }
        evictExpired(entries);
        return entries.stream()
                      .filter(e -> e.attachment()
                                    .mimeType()
                                    .equals(mimeType))
                      .map(Entry::attachment)
                      .toList();
    }

    synchronized int removeByMime(String agentId, String mimeType) {
        var entries = inner.get(agentId);
        if (entries == null) {
            return 0;
        }
        evictExpired(entries);
        int before = entries.size();
        entries.removeIf(e -> e.attachment()
                               .mimeType()
                               .equals(mimeType));
        if (entries.isEmpty()) {
            inner.remove(agentId);
        }
        return before - entries.size();
    }

    /**
     * {@code finish_turn}: the turn-end attachments, in registration order;
     * every entry of the agent is cleared.
     */
    synchronized List<Attachment> finishTurn(String agentId) {
        var entries = inner.remove(agentId);
        if (entries == null) {
            return List.of();
        }
        evictExpired(entries);
        return entries.stream()
                      .filter(e -> e.attachment().policy() == Policy.AT_TURN_END)
                      .map(Entry::attachment)
                      .toList();
    }

    private static void evictExpired(List<Entry> entries) {
        long now = System.currentTimeMillis();
        entries.removeIf(e -> now - e.registeredAt() >= TTL_MS);
    }
}
