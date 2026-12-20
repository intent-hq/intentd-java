package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * intentd's {@code tool_block.rs}: the persisted {@code tool_use} block
 * factory, the proposal-resource lift, and the slim conversation projection
 * (per-body previews, image thumbnails, the single-row bound).
 */
final class ToolBlocks {
    private ToolBlocks() {}

    /** {@code SLIM_PROJECTION_BUDGET_BYTES}. */
    static final long SLIM_BUDGET = 2048;

    /** {@code SLIM_PAGE_BUDGET_BYTES}. */
    static final long SLIM_PAGE_BUDGET = 480_000;

    static final String PROPOSAL_MIME = "application/vnd.intent.proposal+json";

    private static final long COLLAPSED_PROPOSAL_MAX_BYTES = 256 * 1024;

    private static final List<String> PROPOSAL_KINDS = List.of("workspace-create", "workspace-transfer", "settings-change",
            "specialist-edit", "bulk-op", "rpc-call");

    /** {@code serialized_size}: the compact JSON byte length. */
    static long serializedSize(Object value) {
        return Json.write(value).getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code attach_acp_title}: {@code input} with {@code _acpTitle} when the
     * title is non-empty.
     */
    @SuppressWarnings("unchecked")
    static Object attachAcpTitle(Object input, String title) {
        if (title.isEmpty()) {
            return input == null ? new LinkedHashMap<String, Object>() : input;
        }
        LinkedHashMap<String, Object> obj;
        if (input instanceof Map<?, ?> m) {
            obj = new LinkedHashMap<>((Map<String, Object>) m);
        } else if (input == null) {
            obj = new LinkedHashMap<>();
        } else {
            return input;
        }
        obj.put("_acpTitle", title);
        return obj;
    }

    /** {@code mcp_identity_value}: normalized {@code {server, tool}} or null. */
    static Map<String, Object> mcpIdentityValue(Object value) {
        if (!(value instanceof Map<?, ?> obj)) {
            return null;
        }
        if (!(obj.get("server") instanceof String server)
                || server.isEmpty()
                || !(obj.get("tool") instanceof String tool)
                || tool.isEmpty()) {
            return null;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("server", server);
        out.put("tool", tool);
        return out;
    }

    /** {@code build_tool_use_block}. */
    static Map<String, Object> toolUseBlock(
            String blockId,
            String name,
            String title,
            Object input,
            String toolCallId,
            String toolKind,
            String status,
            Object mcp) {
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "tool_use");
        block.put("id", blockId);
        block.put("name", name);
        block.put("input", attachAcpTitle(input, title));
        block.put("toolCallId", toolCallId);
        var meta = new LinkedHashMap<String, Object>();
        meta.put("toolKind", toolKind);
        meta.put("status", status);
        Map<String, Object> cleanMcp = mcpIdentityValue(mcp);
        if (cleanMcp != null) {
            meta.put("mcp", cleanMcp);
        }
        block.put("metadata", meta);
        return block;
    }

    // ---- proposals ------------------------------------------------------------------------------

    /** {@code find_proposal_resource}. */
    static Map<?, ?> findProposalResource(Object output) {
        if (!(output instanceof List<?> items)) {
            return null;
        }
        for (Object item : items) {
            if (item instanceof Map<?, ?> m
                    && "resource".equals(m.get("type"))
                    && m.get("resource") instanceof Map<?, ?> r
                    && PROPOSAL_MIME.equals(r.get("mimeType"))
                    && r.get("text") instanceof String) {
                return m;
            }
        }
        return null;
    }

    /** {@code build_proposal_resource_block}: the item with the block id stamped. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> proposalResourceBlock(String blockId, Object item) {
        var block = item instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : null;
        if (block == null) {
            return null;
        }
        block.put("id", blockId);
        return block;
    }

    /** {@code lift_proposal_resource}. */
    static Object liftProposalResource(Object output) {
        Map<?, ?> item = findProposalResource(output);
        if (item != null) {
            return Json.parse(Json.write(item));
        }
        return rebuildCollapsed(output);
    }

    private static Object rebuildCollapsed(Object output) {
        String text = output instanceof String s
                ? s
                : output instanceof Map<?, ?> m && m.get("output") instanceof String s
                        ? s
                        : null;
        if (text == null || text.getBytes(StandardCharsets.UTF_8).length > COLLAPSED_PROPOSAL_MAX_BYTES || !text.stripLeading().startsWith("{")) {
            return null;
        }
        Object parsed = parseOrNull(text);
        if (parsed == null) {
            String repaired = repairWrappedJson(text);
            parsed = repaired == null ? null : parseOrNull(repaired);
        }
        if (!(parsed instanceof Map<?, ?> obj) || !Boolean.TRUE.equals(obj.get("ok"))) {
            return null;
        }
        Object proposal = obj.get("proposal");
        if (!isValidProposal(proposal)) {
            return null;
        }
        return proposalResourceItem(proposal);
    }

    private static Object parseOrNull(String text) {
        try {
            return SerdeJson.parse(text);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code repair_wrapped_json}: drop raw control characters inside string
     * literals; null when none.
     */
    static String repairWrappedJson(String text) {
        var out = new StringBuilder(text.length());
        boolean inString = false;
        boolean escaped = false;
        boolean removed = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (inString && c < 0x20) {
                removed = true;
                continue;
            }
            if (escaped) {
                escaped = false;
            } else if (c == '\\' && inString) {
                escaped = true;
            } else if (c == '"') {
                inString = !inString;
            }
            out.append(c);
        }
        return removed ? out.toString() : null;
    }

    /** {@code is_valid_proposal}. */
    static boolean isValidProposal(Object value) {
        return value instanceof Map<?, ?> obj
                && obj.get("kind") instanceof String k
                && PROPOSAL_KINDS.contains(k)
                && obj.get("preview") instanceof Map<?, ?> p
                && p.get("title") instanceof String t
                && !t.isEmpty()
                && obj.get("payload") instanceof Map<?, ?>;
    }

    /** {@code proposal_resource_uri}. */
    static String proposalResourceUri(Object proposal) {
        Map<?, ?> p = proposal instanceof Map<?, ?> m ? m : Map.of();
        String kind = p.get("kind") instanceof String k ? k : "unknown";
        String id = p.get("applyToolCallId") instanceof String a
                ? a
                : p.get("preview") instanceof Map<?, ?> pv && pv.get("title") instanceof String t
                        ? t
                        : "untitled";
        var enc = new StringBuilder();
        for (byte b : id.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xFF;
            if ((c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-'
                    || c == '_'
                    || c == '.'
                    || c == '~') {
                enc.append((char) c);
            } else {
                enc.append('%').append(String.format("%02X", c));
            }
        }
        return "intent-proposal://" + kind + "/" + enc;
    }

    private static Map<String, Object> proposalResourceItem(Object proposal) {
        String name = proposal instanceof Map<?, ?> m && m.get("preview") instanceof Map<?, ?> p && p.get("title") instanceof String t
                ? t
                : "Proposal";
        var resource = new LinkedHashMap<String, Object>();
        resource.put("uri", proposalResourceUri(proposal));
        resource.put("name", name);
        resource.put("mimeType", PROPOSAL_MIME);
        resource.put("text", Json.write(proposal));
        var item = new LinkedHashMap<String, Object>();
        item.put("type", "resource");
        item.put("resource", resource);
        return item;
    }

    // ---- serve-time passes ----------------------------------------------------------------------

    /** {@code degrade_inline_file_blocks}. */
    static void degradeInlineFileBlocks(List<Object> blocks) {
        for (int i = 0; i < blocks.size(); i++) {
            if (!(blocks.get(i) instanceof Map<?, ?> block) || !"file".equals(block.get("type"))) {
                continue;
            }
            if (block.get("attachmentId") instanceof String ref && !ref.strip().isEmpty()) {
                continue;
            }
            String name = block.get("fileName") instanceof String n ? n.strip() : "";
            var degraded = new LinkedHashMap<String, Object>();
            if (block.get("id") instanceof String id && !id.isEmpty()) {
                degraded.put("id", id);
            }
            degraded.put("type", "text");
            degraded.put("text", name.isEmpty() ? "Attached file" : "Attached file: " + name);
            blocks.set(i, degraded);
        }
    }

    /**
     * {@code slim_heavy_body}: cap an over-threshold body in place; the
     * original body, or null.
     */
    @SuppressWarnings("unchecked")
    static Object slimHeavyBody(Object blockValue, String field, String truncatedFlag,
            String bytesFlag, long threshold) {
        if (!(blockValue instanceof Map<?, ?> raw)) {
            return null;
        }
        var block = (Map<String, Object>) raw;
        if (Boolean.TRUE.equals(block.get(truncatedFlag)) || !block.containsKey(field)) {
            return null;
        }
        Object body = block.get(field);
        long size = AgentPreview.slimBodySize(body);
        if (size <= threshold) {
            return null;
        }
        Object capped = AgentPreview.capJsonValue(body, new long[] {SLIM_BUDGET});
        block.put(field, capped);
        block.put(truncatedFlag, true);
        block.put(bytesFlag, size);
        return body; // a null body measures 4 bytes and never crosses a threshold
    }

    /** {@code slim_tool_block}. */
    static void slimToolBlock(Object block) {
        if (block instanceof Map<?, ?> m) {
            if ("tool_use".equals(m.get("type"))) {
                slimHeavyBody(block, "input", "inputTruncated", "inputBytes", SLIM_BUDGET);
            } else if ("tool_result".equals(m.get("type"))) {
                slimHeavyBody(block, "output", "outputTruncated", "outputBytes", SLIM_BUDGET);
            }
        }
    }

    /** {@code slim_message_blocks}. */
    static void slimMessageBlocks(List<Object> blocks, Map<?, ?> thumbnails) {
        int imageOrdinal = 0;
        for (Object block : blocks) {
            if (block instanceof Map<?, ?> m && "image".equals(m.get("type"))) {
                slimImage(block, imageOrdinal++, thumbnails);
            } else {
                slimToolBlock(block);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void slimImage(Object blockValue, int ordinal,
            Map<?, ?> thumbnails) {
        var block = (Map<String, Object>) blockValue;
        if (!(block.get("data") instanceof String data)) {
            return;
        }
        long len = data.getBytes(StandardCharsets.UTF_8).length;
        if (len <= SLIM_BUDGET) {
            return;
        }
        if (thumbnails != null
                && thumbnails.get(Integer.toString(ordinal)) instanceof Map<?, ?> t
                && t.get("data") instanceof String td
                && t.get("mimeType") instanceof String tm) {
            block.put("data", td);
            block.put("mimeType", tm);
            block.put("dataIsThumbnail", true);
        } else {
            CatalogPage.swapRemove(block, "data");
        }
        block.put("dataTruncated", true);
        block.put("dataBytes", len);
    }

    /**
     * {@code fit_oversized_slim_row}: bound one over-budget row's blocks; its
     * size afterwards.
     */
    @SuppressWarnings("unchecked")
    static long fitOversizedSlimRow(List<Object> blocks, long rowBytes, long budget) {
        if (rowBytes <= budget) {
            return rowBytes;
        }
        long size = rowBytes;
        for (Object b : blocks) {
            if (!(b instanceof Map<?, ?> raw)) {
                continue;
            }
            var block = (Map<String, Object>) raw;
            if (!("text".equals(block.get("type")) || "thinking".equals(block.get("type"))) || block.containsKey("textTruncated")) {
                continue;
            }
            if (!(block.get("text") instanceof String text)) {
                continue;
            }
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            if (bytes.length <= SLIM_BUDGET) {
                continue;
            }
            int cut = (int) SLIM_BUDGET;
            while (cut > 0 && (bytes[cut] & 0xC0) == 0x80) {
                cut--;
            }
            long before = serializedSize(block);
            block.put("text", new String(bytes, 0, cut, StandardCharsets.UTF_8));
            block.put("textTruncated", true);
            block.put("textBytes", (long) bytes.length);
            size = size - before + serializedSize(block);
        }
        for (int i = blocks.size() - 1;
             i >= 0 && size > budget;
             i--) {
            Object block = blocks.get(i);
            long before = serializedSize(block);
            var stub = new LinkedHashMap<String, Object>();
            if (block instanceof Map<?, ?> m) {
                if (m.containsKey("id")) {
                    stub.put("id", m.get("id"));
                }
                if (m.containsKey("type")) {
                    stub.put("type", m.get("type"));
                }
            }
            stub.put("bodyOmitted", true);
            blocks.set(i, stub);
            size = size - before + serializedSize(stub);
        }
        return size;
    }
}
