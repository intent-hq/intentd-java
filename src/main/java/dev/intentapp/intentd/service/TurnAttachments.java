package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.json.Json;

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

    /**
     * {@code claim_at_tool_result_with_content} (#4703): claim {@code AtToolResult}
     * batches matching nonces in {@code echoedOutput} or {@code echoedContent},
     * falling back to FIFO for {@code workspace_api} or opencode {@code execute}
     * calls with terminal nested {@code workspace_api} metadata entries.
     */
    synchronized List<Attachment> claimAtToolResultWithContent(String agentId, Object echoedOutput, String echoedContent,
            String toolName, Object unidentifiedInput) {
        var entries = inner.get(agentId);
        if (entries == null) {
            return List.of();
        }
        evictExpired(entries);
        String echo = echoedOutput == null ? "" : Json.write(echoedOutput);
        String content = echoedContent == null ? "" : echoedContent;

        var matchedBatches = new ArrayList<Long>();
        if (!echo.isEmpty() || !content.isEmpty()) {
            for (var e : entries) {
                if (e.attachment().policy() != Policy.AT_TOOL_RESULT) {
                    continue;
                }
                String id = e.attachment().id();
                boolean hits = (!echo.isEmpty() && echo.contains(id))
                        || (!content.isEmpty() && content.contains(id));
                if (hits && !matchedBatches.contains(e.batch())) {
                    matchedBatches.add(e.batch());
                }
            }
        }

        if (matchedBatches.isEmpty()) {
            boolean isWorkspaceApi = (toolName != null && toolName.contains("workspace_api")) || isWorkspaceApiInput(unidentifiedInput);
            int fallbackLimit = isWorkspaceApi
                    ? 1
                    : "execute".equals(toolName) ? nestedWorkspaceApiCallCount(echoedOutput) : 0;
            if (fallbackLimit > 0) {
                for (var e : entries) {
                    if (e.attachment().policy() != Policy.AT_TOOL_RESULT) {
                        continue;
                    }
                    if (!matchedBatches.contains(e.batch())) {
                        matchedBatches.add(e.batch());
                        if (matchedBatches.size() == fallbackLimit) {
                            break;
                        }
                    }
                }
            }
        }

        if (matchedBatches.isEmpty()) {
            return List.of();
        }
        var claimed = new ArrayList<Attachment>();
        entries.removeIf(e -> {
            if (e.attachment().policy() == Policy.AT_TOOL_RESULT && matchedBatches.contains(e.batch())) {
                claimed.add(e.attachment());
                return true;
            }
            return false;
        });
        if (entries.isEmpty()) {
            inner.remove(agentId);
        }
        return claimed;
    }

    private static boolean isWorkspaceApiInput(Object input) {
        return input instanceof Map<?, ?> m && m.get("code") instanceof String && m.get("summary") instanceof String;
    }

    private static int nestedWorkspaceApiCallCount(Object output) {
        if (!(output instanceof Map<?, ?> m) || !(m.get("metadata") instanceof Map<?, ?> md) || !(md.get("toolCalls") instanceof List<?> calls)) {
            return 0;
        }
        int count = 0;
        for (Object o : calls) {
            if (o instanceof Map<?, ?> call
                    && call.get("tool") instanceof String tool
                    && isWorkspaceApiToolName(tool)
                    && call.get("status") instanceof String st
                    && ("completed".equals(st) || "error".equals(st) || "failed".equals(st))) {
                count++;
            }
        }
        return count;
    }

    private static boolean isWorkspaceApiToolName(String name) {
        String bare = name;
        if (bare.startsWith("mcp.")) {
            bare = bare.substring(4);
        } else if (bare.startsWith("mcp__")) {
            bare = bare.substring(5);
        } else if (bare.startsWith("mcp_")) {
            bare = bare.substring(4);
        }
        return switch (bare) {
            case "workspace_api", "workspace-mcp.workspace_api", "workspace_mcp.workspace_api", "workspace-mcp_workspace_api", "workspace-mcp__workspace_api" -> true;
            default -> false;
        };
    }

    private static void evictExpired(List<Entry> entries) {
        long now = System.currentTimeMillis();
        entries.removeIf(e -> now - e.registeredAt() >= TTL_MS);
    }
}
