package dev.intentapp.intentd.service;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentRuntime.Transcript;
import dev.intentapp.intentd.service.MessagePayloads.Decoded;
import dev.intentapp.intentd.service.Pagination.Window;
import dev.intentapp.intentd.store.Store;

/**
 * {@code agent.getConversation} (PROTOCOL §5.5): backward, forward and seek
 * pages over the message log, served through the shared projection (strip
 * anonymous tool blocks, degrade inline files, stamp synthetic block ids),
 * user-row authors and the slim projection with its page byte budget, plus
 * the opt-in in-progress tail row.
 */
final class Conversation {
    private final Store store;
    private final AgentRuntime runtime;

    Conversation(Store store, AgentRuntime runtime) {
        this.store = store;
        this.runtime = runtime;
    }

    /** The router's parse of {@code agent.getConversation}. */
    Map<String, Object> get(Map<String, Object> p, Session session, String agentId) {
        Long limit = p.get("limit") instanceof Long l
                ? l
                : p.get("limit") instanceof Double d ? (long) (double) d : null;
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        String token = p.get("nextToken") instanceof String t ? t : null;
        String aroundId = p.get("aroundMessageId") instanceof String a && !SkillService.rustTrim(a).isEmpty()
                ? a
                : null;
        Long aroundIndex = null;
        Object ai = p.get("aroundIndex");
        if (ai != null) {
            if (ai instanceof Long i && i >= 0) {
                aroundIndex = i;
            } else if (ai instanceof BigInteger b && b.signum() > 0) {
                aroundIndex = Long.MAX_VALUE;
            } else {
                throw RpcException.invalidParams("aroundIndex must be a non-negative integer");
            }
        }
        if (aroundId != null && aroundIndex != null) {
            throw RpcException.invalidParams("aroundMessageId and aroundIndex are mutually exclusive");
        }
        Object proj = p.get("projection");
        if (proj != null && !"slim".equals(proj)) {
            throw RpcException.invalidParams("projection must be \"slim\"");
        }
        boolean inProgress = false;
        Object ip = p.get("includeInProgress");
        if (ip != null) {
            if (!(ip instanceof Boolean b)) {
                throw RpcException.invalidParams("includeInProgress must be a boolean");
            }
            inProgress = b;
        }
        if (session == null || (ws != null && !ws.equals(session.workspaceId))) {
            throw RpcException.notFound("Agent not found");
        }
        return page(session, agentId, limit, token, aroundId, aroundIndex,
                inProgress);
    }

    /**
     * {@code agent_history_batch_op}: up to {@code limit} served slim rows
     * before {@code beforeSeq} (all rows when null), newest first, each cut
     * to the page budget alone, with the transcript-wide total.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> historyBatch(Session session, String agentId, Long beforeSeq,
            int limit) {
        var rows = store.tx(db -> store.rows(db, "SELECT id, agent_id, seq, role, content, metadata, created_at FROM agent_message WHERE agent_id = ? " + "AND (? IS NULL OR seq < ?) ORDER BY seq DESC LIMIT ?",
                agentId, beforeSeq, beforeSeq, (long) limit));
        long total = store.tx(db -> (Long) store.rows(db, "SELECT COUNT(*) AS n FROM agent_message WHERE agent_id = ?", agentId)
                .getFirst()
                .get("n"));
        var page = new ArrayList<Map<String, Object>>();
        for (var r : rows) {
            Object content = SerdeJson.parse((String) r.get("content"));
            Object metadata = r.get("metadata") instanceof String m ? SerdeJson.parse(m) : null;
            if (isQualifiedMonitor(content, metadata)) {
                continue;
            }
            page.add(
                    served(
                            (String) r.get("id"),
                            agentId,
                            (Long) r.get("seq"),
                            (String) r.get("role"),
                            content,
                            metadata,
                            (String) r.get("created_at")));
        }
        for (var m : page) {
            if ("user".equals(m.get("role"))) {
                var author = Principals.author(store, session.workspaceId, (Map<String, Object>) m.get("metadata"));
                if (author != null) {
                    m.put("author", author);
                }
            }
        }
        var thumbs = thumbnails(agentId,
                page.stream()
                    .map(m -> (String) m.get("id"))
                    .toList());
        for (var m : page) {
            if (m.get("contentBlocks") instanceof List<?> blocks) {
                ToolBlocks.slimMessageBlocks((List<Object>) blocks, thumbs.get((String) m.get("id")));
            }
            fitSlimRow(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", agentId);
        out.put("messages", page);
        out.put("totalMessages", total);
        return out;
    }

    private sealed interface Anchor permits Newest, Oldest, Target {}

    private record Newest() implements Anchor {}

    private record Oldest() implements Anchor {}

    private record Target(long global) implements Anchor {}

    @SuppressWarnings("unchecked")
    Map<String, Object> page(
            Session session,
            String agentId,
            Long limit,
            String token,
            String aroundId,
            Long aroundIndex,
            boolean includeInProgress) {
        boolean terminal = List.of("completed", "error", "deleted").contains(session.status);
        Transcript live = terminal || !runtime.isBusy(agentId)
                ? null
                : runtime.liveTurn(agentId);
        boolean turnInFlight = live != null && live.lastActivityAt != null;
        String lastStreamActivityAt = turnInFlight ? live.lastActivityAt : null;
        int total = (int) (long) store.tx(db -> (Long) store.rows(db, "SELECT COUNT(*) AS n FROM agent_message WHERE agent_id = ?", agentId)
                .getFirst()
                .get("n"));
        Anchor anchor = new Newest();
        Window seek;
        if (aroundId != null) {
            var rows = store.tx(db -> store.rows(db, "SELECT (SELECT COUNT(*) FROM agent_message p WHERE p.agent_id = m.agent_id AND p.seq < m.seq) AS idx " + "FROM agent_message m WHERE m.agent_id = ? AND m.id = ?",
                    agentId, aroundId));
            if (rows.isEmpty()) {
                throw RpcException.invalidParams("invalid params: unknown message id: " + aroundId);
            }
            int index = (int) Math.max(0, (Long) rows.getFirst().get("idx"));
            anchor = new Target(index);
            seek = Pagination.pageWindowAround(total, limit, index);
        } else if (aroundIndex != null) {
            int clamped = (int) Math.min(aroundIndex, Math.max(0, total - 1));
            anchor = new Target(clamped);
            seek = Pagination.pageWindowAround(total, limit, clamped);
        } else {
            seek = token == null ? null : Pagination.forwardPageWindow(total, limit, token);
            if (seek != null) {
                anchor = new Oldest();
            }
        }
        int start;
        int end;
        String nextToken;
        String prevToken = null;
        boolean hasPrev = seek != null;
        if (seek != null) {
            start = seek.start();
            end = seek.end();
            nextToken = seek.nextToken();
            prevToken = seek.prevToken();
        } else {
            var w = Pagination.pageWindow(total, limit, token);
            start = w.start();
            end = w.end();
            nextToken = w.nextToken();
        }
        int pageStart = start;
        int pageEnd = end;
        // The slim projection reads the page as stored (heavy bodies stay previews).
        var rows = store.tx(db -> store.rows(db, "SELECT id, agent_id, seq, role, content, metadata, created_at FROM agent_message WHERE agent_id = ? ORDER BY seq ASC LIMIT ? OFFSET ?",
                agentId, (long) (end - start), (long) start));
        var page = new ArrayList<Map<String, Object>>();
        for (var r : rows) {
            Object content = SerdeJson.parse((String) r.get("content"));
            Object metadata = r.get("metadata") instanceof String m ? SerdeJson.parse(m) : null;
            if (isQualifiedMonitor(content, metadata)) {
                continue; // no monitor delivery receipts are admitted yet
            }
            page.add(
                    served(
                            (String) r.get("id"),
                            agentId,
                            (Long) r.get("seq"),
                            (String) r.get("role"),
                            content,
                            metadata,
                            (String) r.get("created_at")));
        }
        for (var m : page) {
            if ("user".equals(m.get("role"))) {
                var author = Principals.author(store, session.workspaceId, (Map<String, Object>) m.get("metadata"));
                if (author != null) {
                    m.put("author", author);
                }
            }
        }
        var thumbs = thumbnails(agentId,
                page.stream()
                    .map(m -> (String) m.get("id"))
                    .toList());
        var sizes = new ArrayList<Integer>();
        for (var m : page) {
            if (m.get("contentBlocks") instanceof List<?> blocks) {
                ToolBlocks.slimMessageBlocks((List<Object>) blocks, thumbs.get((String) m.get("id")));
            }
            sizes.add((int) fitSlimRow(m));
        }
        Pagination.Anchor budgetAnchor = switch (anchor) {
            case Newest x -> new Pagination.Newest();
            case Oldest x -> new Pagination.Oldest();
            case Target t -> new Pagination.Target((int) Math.max(0, t.global() - start));
        };
        int[] kept = Pagination.budgetPage(sizes, budgetAnchor, ToolBlocks.SLIM_PAGE_BUDGET);
        if (kept[0] != 0 || kept[1] != page.size()) {
            var trimmed = new ArrayList<>(page.subList(kept[0], kept[1]));
            page.clear();
            page.addAll(trimmed);
            pageStart = start + kept[0];
            pageEnd = start + kept[1];
            nextToken = Pagination.remintBackward(start + kept[0]);
            if (hasPrev) {
                prevToken = Pagination.remintForward(start + kept[1], total);
            }
        }
        var messages = new ArrayList<Object>(page);
        if (includeInProgress && turnInFlight && pageEnd == total) {
            List<Map<String, Object>> blocks;
            String liveId;
            synchronized (live) {
                liveId = live.messageId;
                blocks = live.snapshotBlocks();
            }
            boolean persisted = page.stream().anyMatch(m -> liveId.equals(m.get("id")));
            if (!persisted) {
                var row = served(liveId, agentId, (long) total, "assistant",
                        Json.parse(Json.write(blocks)), null, live.lastActivityAt);
                ToolBlocks.slimMessageBlocks((List<Object>) row.get("contentBlocks"), null);
                fitSlimRow(row);
                row.put("inProgress", true);
                messages.add(row);
                Integer protect = switch (anchor) {
                    case Newest x -> null;
                    case Oldest x -> 0;
                    case Target t -> (int) Math.max(0, t.global() - pageStart);
                };
                var all = new ArrayList<Integer>();
                for (Object m : messages) {
                    all.add((int) ToolBlocks.serializedSize(m));
                }
                int lo = Pagination.budgetPage(all, new Pagination.Newest(), ToolBlocks.SLIM_PAGE_BUDGET)[0];
                if (protect != null) {
                    lo = Math.min(lo, protect);
                }
                if (lo > 0) {
                    messages.subList(0, lo).clear();
                    nextToken = Pagination.remintBackward(pageStart + lo);
                }
                long keptBytes = 0;
                for (int i = 0; i < messages.size() - 1; i++) {
                    keptBytes += ToolBlocks.serializedSize(messages.get(i));
                }
                var liveRow = (Map<String, Object>) messages.getLast();
                long liveBytes = ToolBlocks.serializedSize(liveRow);
                if (liveRow.get("contentBlocks") instanceof List<?> lb) {
                    ToolBlocks.fitOversizedSlimRow((List<Object>) lb, liveBytes, Math.max(0, ToolBlocks.SLIM_PAGE_BUDGET - keptBytes));
                }
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("agentId", agentId);
        result.put("messages", messages);
        result.put("truncated", nextToken != null);
        result.put("totalMessages", (long) total);
        result.put("nextToken", nextToken);
        result.put("turnInFlight", turnInFlight);
        result.put("lastStreamActivityAt", lastStreamActivityAt);
        if (hasPrev) {
            result.put("prevToken", prevToken);
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static long fitSlimRow(Map<String, Object> m) {
        long bytes = ToolBlocks.serializedSize(m);
        if (bytes > ToolBlocks.SLIM_PAGE_BUDGET && m.get("contentBlocks") instanceof List<?> blocks) {
            return ToolBlocks.fitOversizedSlimRow((List<Object>) blocks, bytes, ToolBlocks.SLIM_PAGE_BUDGET);
        }
        return bytes;
    }

    /**
     * {@code get_agent_message_thumbnails}: payload rows first, else the legacy
     * column.
     */
    private Map<String, Map<?, ?>> thumbnails(String agentId, List<String> ids) {
        var out = new LinkedHashMap<String, Map<?, ?>>();
        if (ids.isEmpty()) {
            return out;
        }
        String marks = String.join(",", Collections.nCopies(ids.size(), "?"));
        var args = new ArrayList<Object>();
        args.add(agentId);
        args.addAll(ids);
        var rows = store.tx(db -> store.rows(db, "SELECT m.id, m.thumbnails, p.encoding, p.body FROM agent_message m LEFT JOIN agent_message_payload p " + "ON p.message_id = m.id AND p.kind = 'thumbnails' " + "WHERE m.agent_id = ? AND (m.thumbnails IS NOT NULL OR p.body IS NOT NULL) AND m.id IN (" + marks + ")",
                args.toArray()));
        for (var r : rows) {
            Object v = null;
            if (r.get("encoding") instanceof String enc) {
                if (MessagePayloads.decode(enc, (byte[]) r.get("body")) instanceof Decoded d) {
                    v = d.value();
                }
            } else if (r.get("thumbnails") instanceof String raw) {
                try {
                    v = SerdeJson.parse(raw);
                } catch (RuntimeException e) {
                    v = null;
                }
            }
            if (v instanceof Map<?, ?> map) {
                out.put((String) r.get("id"), map);
            }
        }
        return out;
    }

    // ---- agent.getMessageBlock -------------------------------------------------------------------

    private static final long BLOCK_MAX = 480_000;
    private static final long BLOCK_MIN = 4_096;

    private static Long integerAtLeast(Object v, long min) {
        Long n = null;
        if (v instanceof Long l && l >= 0) {
            n = l;
        } else if (v instanceof BigInteger b && b.signum() > 0) {
            n = Long.MAX_VALUE;
        } else if (v instanceof Double d
                && d == Math.rint(d)
                && d >= 0
                && d < 9_007_199_254_740_992.0) {
            n = (long) (double) d;
        }
        return n != null && n >= min
                ? n
                : null;
    }

    private static String requireStr(Map<String, Object> p, String name) {
        if (!(p.get(name) instanceof String s)) {
            throw RpcException.invalidParams("Missing required parameter: " + name);
        }
        return s;
    }

    /** The router's parse of {@code agent.getMessageBlock}. */
    Map<String, Object> getMessageBlock(Map<String, Object> p, Session session, String agentId) {
        String messageId = requireStr(p, "messageId");
        String blockId = requireStr(p, "blockId");
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        Long offset = null;
        if (p.get("offset") != null) {
            offset = integerAtLeast(p.get("offset"), 0);
            if (offset == null) {
                throw RpcException.invalidParams("offset must be a non-negative integer");
            }
        }
        Long maxBytes = null;
        if (p.get("maxBytes") != null) {
            maxBytes = integerAtLeast(p.get("maxBytes"), 1);
            if (maxBytes == null) {
                throw RpcException.invalidParams("maxBytes must be a positive integer");
            }
        }
        if (session == null || (ws != null && !ws.equals(session.workspaceId))) {
            throw RpcException.notFound("Agent not found");
        }
        Object block = fullBlock(agentId, messageId, blockId);
        long cap = maxBytes == null ? BLOCK_MAX : Math.clamp(maxBytes, BLOCK_MIN, BLOCK_MAX);
        return pageBlock(block, offset == null ? 0 : offset, cap);
    }

    /** {@code agent_message_block_full_op}: the hydrated, served block. */
    @SuppressWarnings("unchecked")
    Object fullBlock(String agentId, String messageId, String blockId) {
        var rows = store.tx(db -> store.rows(db, "SELECT id, agent_id, seq, role, content, metadata, created_at FROM agent_message WHERE agent_id = ? AND id = ?",
                agentId, messageId));
        Map<String, Object> message;
        if (!rows.isEmpty()) {
            var r = rows.getFirst();
            Object content = SerdeJson.parse((String) r.get("content"));
            Object metadata = r.get("metadata") instanceof String m ? SerdeJson.parse(m) : null;
            if (content instanceof List<?> blocks) {
                var payloads = store.tx(db -> store.rows(db, "SELECT block_ordinal, kind, encoding, body FROM agent_message_payload WHERE kind IN ('tool_use_input', 'tool_result_output') AND message_id = ?",
                        messageId));
                for (var pr : payloads) {
                    if (MessagePayloads.decode((String) pr.get("encoding"), (byte[]) pr.get("body")) instanceof Decoded d) {
                        MessagePayloads.splice((List<Object>) blocks, (Long) pr.get("block_ordinal"),
                                (String) pr.get("kind"), d.value());
                    }
                }
                // mark_pruned_tool_bodies: a block whose full body the retention sweep replaced keeps its
                // preview and flags and gains inputPruned / outputPruned.
                var kinds = store.tx(db -> store.rows(db, "SELECT block_ordinal, kind FROM agent_message_payload WHERE message_id = ? AND block_ordinal >= 0", messageId));
                for (var k : kinds) {
                    String kind = (String) k.get("kind");
                    if (!kind.endsWith("_replay")) {
                        continue;
                    }
                    String full = kind.substring(0, kind.length() - "_replay".length());
                    long ordinal = (Long) k.get("block_ordinal");
                    boolean kept = kinds.stream().anyMatch(o -> full.equals(o.get("kind")) && Long.valueOf(ordinal).equals(o.get("block_ordinal")));
                    if (!kept && ordinal < ((List<Object>) blocks).size() && ((List<Object>) blocks).get((int) ordinal) instanceof Map<?, ?> b) {
                        ((Map<String, Object>) b).put(full.equals("tool_use_input") ? "inputPruned" : "outputPruned", true);
                    }
                }
            }
            if (isQualifiedMonitor(content, metadata)) {
                throw RpcException.notFound("Agent not found");
            }
            message = served(
                    messageId,
                    agentId,
                    (Long) r.get("seq"),
                    (String) r.get("role"),
                    content,
                    metadata,
                    (String) r.get("created_at"));
        } else {
            Transcript live = runtime.liveTurn(agentId);
            if (live == null || !live.messageId.equals(messageId)) {
                throw RpcException.invalidParams("invalid params: unknown message id: " + messageId);
            }
            List<Map<String, Object>> blocks;
            synchronized (live) {
                blocks = live.snapshotBlocks();
            }
            message = served(messageId, agentId, Long.MAX_VALUE, "assistant", Json.parse(Json.write(blocks)),
                    null, live.lastActivityAt);
        }
        if (message.get("contentBlocks") instanceof List<?> blocks) {
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m && blockId.equals(m.get("id"))) {
                    return b;
                }
            }
        }
        throw RpcException.invalidParams("invalid params: unknown block id: " + blockId);
    }

    private static String bodyField(Object block) {
        return switch (block instanceof Map<?, ?> m && m.get("type") instanceof String t
                ? t
                : "") {
            case "text", "thinking" -> "text";
            case "tool_use" -> "input";
            case "tool_result" -> "output";
            case "image" -> "data";
            default -> null;
        };
    }

    private static Map<String, Object> result(Object block, boolean truncated, String field,
            String encoding, Long total, Long next) {
        var out = new LinkedHashMap<String, Object>();
        out.put("block", block);
        out.put("truncated", truncated);
        out.put("field", field);
        out.put("encoding", encoding);
        out.put("totalBytes", total);
        out.put("nextOffset", next);
        return out;
    }

    private static Map<String, Object> stub(Map<?, ?> block, long cap) {
        var out = new LinkedHashMap<String, Object>();
        for (String key : List.of("id", "type")) {
            if (block.containsKey(key)) {
                out.put(key, block.get(key));
                if (ToolBlocks.serializedSize(out) > cap) {
                    out.remove(key);
                }
            }
        }
        return result(out, true, null, null, null, null);
    }

    private static RpcException offsetUnsupported() {
        return RpcException.invalidParams("invalid params: offset is not supported for this block");
    }

    private static Map<String, Object> unpaged(Object block, long offset, long cap) {
        if (offset != 0) {
            throw offsetUnsupported();
        }
        if (ToolBlocks.serializedSize(block) <= cap) {
            return result(block, false, null, null, null, null);
        }
        return stub(block instanceof Map<?, ?> m ? m : Map.of(), cap);
    }

    /** {@code page_message_block}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> pageBlock(Object blockValue, long offset, long cap) {
        String field = bodyField(blockValue);
        if (field != null && !((Map<?, ?>) blockValue).containsKey(field)) {
            field = null;
        }
        if (field == null) {
            return unpaged(blockValue, offset, cap);
        }
        var block = new LinkedHashMap<>((Map<String, Object>) blockValue);
        if (field.equals("data")) {
            if (!(block.get("data") instanceof String data)) {
                return unpaged(block, offset, cap);
            }
            long len = data.getBytes(StandardCharsets.UTF_8).length;
            if (offset != 0) {
                throw offsetUnsupported();
            }
            if (ToolBlocks.serializedSize(block) <= cap) {
                return result(block, false, field, null, len, null);
            }
            CatalogPage.swapRemove(block, "data");
            block.put("dataTruncated", true);
            block.put("dataBytes", len);
            if (ToolBlocks.serializedSize(block) <= cap) {
                return result(block, true, field, null, len, null);
            }
            return stub(block, cap);
        }
        Object body = block.get(field);
        String text = body instanceof String s ? s : Json.write(body);
        String encoding = body instanceof String ? "text" : "json";
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        long total = bytes.length;
        if (offset > total) {
            throw RpcException.invalidParams("invalid params: offset " + offset + " is past the end of the block body (" + total + " bytes)");
        }
        if (offset < total && (bytes[(int) offset] & 0xC0) == 0x80) {
            throw RpcException.invalidParams("invalid params: offset " + offset + " is not on a UTF-8 character boundary");
        }
        if (offset == 0 && ToolBlocks.serializedSize(block) <= cap) {
            return result(block, false, field, encoding, total, null);
        }
        block.put(field, "");
        long overhead = ToolBlocks.serializedSize(block);
        if (overhead > cap) {
            return stub(block, cap);
        }
        long room = cap - overhead;
        int end = (int) offset;
        while (end < bytes.length) {
            int lead = bytes[end] & 0xFF;
            int width = lead < 0x80
                    ? 1
                    : lead >= 0xF0
                            ? 4
                            : lead >= 0xE0 ? 3 : 2;
            long cost = switch (lead) {
                case '"', '\\', '\b', '\f', '\n', '\r', '\t' ->
                        2;
                default -> lead < 0x20 ? 6 : width;
            };
            if (cost > room) {
                break;
            }
            room -= cost;
            end += width;
        }
        if (end == offset && offset < total) {
            return stub(block, cap);
        }
        block.put(field,
                new String(bytes, (int) offset, end - (int) offset, StandardCharsets.UTF_8));
        return result(block, true, field, encoding, total,
                end < total ? (long) end : null);
    }

    // ---- agent.listUserMessages ----------------------------------------------------------------

    private static final String TEXT_SQL = "CASE WHEN json_valid(m.content) = 0 THEN m.content WHEN json_type(m.content) = 'text' THEN m.content ->> '$' " + "WHEN json_type(m.content) = 'array' THEN COALESCE((SELECT group_concat(m.content ->> (je.fullkey || '.text'), ' ' ORDER BY je.key) " + "FROM json_each(m.content) AS je WHERE json_type(m.content, je.fullkey || '.text') = 'text'), '') ELSE json(m.content) END";

    private static final String QUALIFIED_SQL = "(COALESCE(json_extract(m.metadata, '$.type') = 'pr_monitor_wake' AND (json_type(m.metadata, '$.resource') IS NOT NULL " + "OR json_type(m.metadata, '$.availability') IS NOT NULL), 0) OR CASE WHEN json_valid(m.content) AND json_type(m.content) = 'array' THEN EXISTS(" + "SELECT 1 FROM json_each(m.content) block WHERE json_extract(m.content, block.fullkey || '.messageMetadata.type') = 'pr_monitor_wake' " + "AND (json_type(m.content, block.fullkey || '.messageMetadata.resource') IS NOT NULL " + "OR json_type(m.content, block.fullkey || '.messageMetadata.availability') IS NOT NULL)) ELSE 0 END)";

    /** {@code project_user_message_index_metadata}. */
    static Map<String, Object> indexMetadata(Object metadata) {
        if (!(metadata instanceof Map<?, ?> source)) {
            return null;
        }
        var out = new LinkedHashMap<String, Object>();
        for (String key : List.of("type", "source", "fromAgentId", "fromPrincipalId")) {
            if (source.get(key) instanceof String v) {
                out.put(key, v);
            }
        }
        if (source.get("queueInfo") instanceof Map<?, ?> q) {
            var projected = new LinkedHashMap<String, Object>();
            if (q.get("queuedAt") instanceof String v) {
                projected.put("queuedAt", v);
            }
            if (q.get("waitedMs") instanceof Number v) {
                projected.put("waitedMs", v);
            }
            if (q.get("batchId") instanceof String v) {
                projected.put("batchId", v);
            }
            if (!projected.isEmpty()) {
                out.put("queueInfo", projected);
            }
        }
        return out.isEmpty() ? null : out;
    }

    /** The router's parse of {@code agent.listUserMessages}. */
    Map<String, Object> listUserMessages(Map<String, Object> p, Session session, String agentId) {
        String ws = p.get("workspaceId") instanceof String w && !w.isEmpty()
                ? w
                : null;
        Long previewParam = p.get("previewChars") instanceof Long l
                ? l
                : p.get("previewChars") instanceof Double d ? (long) (double) d : null;
        Long limitParam = p.get("limit") instanceof Long l
                ? l
                : p.get("limit") instanceof Double d ? (long) (double) d : null;
        String token = null;
        if (p.get("nextToken") != null) {
            if (!(p.get("nextToken") instanceof String t)) {
                throw RpcException.invalidParams("nextToken must be a string");
            }
            token = t;
        }
        Long beforeSeq = null;
        if (token != null) {
            Long seq = null;
            if (token.startsWith("um1:")) {
                String digits = token.substring(4);
                if (digits.matches("[+-]?[0-9]+")) {
                    try {
                        seq = Long.parseLong(digits.startsWith("+") ? digits.substring(1) : digits);
                    } catch (NumberFormatException e) {
                        seq = null;
                    }
                }
            }
            if (seq == null || seq < 0) {
                throw RpcException.invalidParams("invalid params: invalid nextToken: " + token);
            }
            beforeSeq = seq;
        }
        if (session == null || (ws != null && !ws.equals(session.workspaceId))) {
            throw RpcException.notFound("Agent not found");
        }
        long previewChars = Math.clamp(previewParam == null ? 300 : previewParam, 1, 2000);
        long limit = Math.clamp(limitParam == null ? 100 : limitParam, 1, 500);
        Long before = beforeSeq;
        var rows = store.tx(db -> {
            var args = new ArrayList<Object>(List.of(previewChars, agentId));
            if (before != null) {
                args.add(before);
            }
            args.add(limit + 1);
            return store.rows(db, "SELECT m.id, m.seq, substr("
                    + TEXT_SQL
                    + ", 1, ?) AS preview, m.metadata, m.created_at, "
                    + QUALIFIED_SQL
                    + " AS qualified_monitor FROM agent_message m WHERE m.agent_id = ? AND m.role = 'user' "
                    + (before != null ? "AND m.seq < ? " : "")
                    + "ORDER BY m.seq DESC LIMIT ?",
                    args.toArray());
        });
        Long nextBefore = null;
        if (rows.size() > limit) {
            rows = new ArrayList<>(rows.subList(0, (int) limit));
            nextBefore = (Long) rows.getLast().get("seq");
        }
        rows = new ArrayList<>(rows.reversed());
        var items = new ArrayList<Map<String, Object>>();
        var seqs = new ArrayList<Long>();
        for (var r : rows) {
            if (r.get("qualified_monitor") instanceof Long q && q != 0) {
                continue; // no monitor delivery receipts are admitted yet
            }
            var item = new LinkedHashMap<String, Object>();
            item.put("id", r.get("id"));
            item.put("preview", r.get("preview") instanceof String pv ? pv : "");
            item.put("createdAt", r.get("created_at"));
            var md = r.get("metadata") instanceof String raw ? indexMetadata(SerdeJson.parse(raw)) : null;
            if (md != null) {
                item.put("metadata", md);
            }
            items.add(item);
            seqs.add((Long) r.get("seq"));
        }
        var sizes = items.stream()
                         .map(i -> (int) ToolBlocks.serializedSize(i))
                         .toList();
        int lo = Pagination.budgetPage(sizes, new Pagination.Newest(), 480_000)[0];
        items.subList(0, lo).clear();
        if (items.size() == 1) {
            ScriptService.boundRow(items.getFirst(), 480_000, List.of("id", "preview", "createdAt"));
        }
        if (lo > 0) {
            nextBefore = seqs.get(lo);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", agentId);
        out.put("items", items);
        out.put("total", (long) items.size());
        out.put("nextToken", nextBefore == null ? null : "um1:" + nextBefore);
        return out;
    }

    /** {@code is_qualified_monitor_envelope}. */
    static boolean isQualifiedMonitor(Object content, Object metadata) {
        if (qualifiedMeta(metadata)) {
            return true;
        }
        if (content instanceof List<?> blocks) {
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m && qualifiedMeta(m.get("messageMetadata"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean qualifiedMeta(Object metadata) {
        return metadata instanceof Map<?, ?> m
                && "pr_monitor_wake".equals(m.get("type"))
                && (m.containsKey("resource") || m.containsKey("availability"));
    }

    /**
     * {@code project_served_message} on one row, shaped as the wire
     * {@code AgentMessage} ({@code contentBlocks}, {@code timestamp},
     * {@code appMessageId} lifted from the metadata).
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> served(
            String id,
            String agentId,
            Long seq,
            String role,
            Object content,
            Object metadata,
            String createdAt) {
        if (content instanceof List<?> raw) {
            var blocks = new ArrayList<Object>(raw);
            stripAnonymousToolBlocks(blocks);
            ToolBlocks.degradeInlineFileBlocks(blocks);
            for (int i = 0; i < blocks.size(); i++) {
                if (blocks.get(i) instanceof Map<?, ?> b && !(b.get("id") instanceof String bid && !bid.isEmpty())) {
                    var copy = new LinkedHashMap<>((Map<String, Object>) b);
                    copy.put("id", id + ":" + i);
                    blocks.set(i, copy);
                }
            }
            content = blocks;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("agentId", agentId);
        m.put("seq", seq);
        m.put("role", role);
        m.put("contentBlocks", content);
        if (metadata != null) {
            m.put("metadata", metadata);
        }
        if (metadata instanceof Map<?, ?> md && md.get("userAppMessageId") instanceof String app && !SkillService.rustTrim(app).isEmpty()) {
            m.put("appMessageId", SkillService.rustTrim(app));
        }
        m.put("timestamp", createdAt);
        return m;
    }

    private static boolean anonymousToolUse(Object b) {
        return b instanceof Map<?, ?> m && "tool_use".equals(m.get("type")) && !(m.get("name") instanceof String n && !SkillService.rustTrim(n).isEmpty());
    }

    /** {@code strip_anonymous_tool_blocks}. */
    static void stripAnonymousToolBlocks(List<Object> blocks) {
        if (blocks.stream().noneMatch(Conversation::anonymousToolUse)) {
            return;
        }
        var ids = new HashSet<String>();
        for (Object b : blocks) {
            if (anonymousToolUse(b) && ((Map<?, ?>) b).get("toolCallId") instanceof String id) {
                ids.add(id);
            }
        }
        blocks.removeIf(b -> {
            if (!(b instanceof Map<?, ?> m)) {
                return false;
            }
            if ("tool_use".equals(m.get("type"))) {
                return anonymousToolUse(b);
            }
            if ("tool_result".equals(m.get("type"))) {
                return m.get("tool_use_id") instanceof String id && ids.contains(id);
            }
            return false;
        });
    }
}
