package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.MessagePayloads.Decoded;
import dev.intentapp.intentd.store.Store;

/**
 * intentd's {@code history_xml.rs}: the conversation of a lost ACP session
 * rendered as {@code <supervisor>}-wrapped exchange XML, prepended to the next
 * prompt of the recreated session so the agent continues where it was.
 * Exchanges are user rows with the assistant and error rows after them, newest
 * first within a 200,000-character budget (older ones replaced by an omission
 * comment); text is XML-escaped; each tool input and output is middle-truncated
 * to {@code agents.historyReplayToolContentChars} and marked {@code
 * truncated="true" original_chars="N"}.
 */
final class HistoryXml {
    private HistoryXml() {}

    static final int MAX_HISTORY_CHARS = 200_000;
    static final int MAX_TOOL_NAME_CHARS = 200;
    static final int DEFAULT_TOOL_CONTENT_CHARS = 4_000;

    static final String REPLAY_ESCAPING_NOTE = "Note on escaping: text quoted inside the XML tags of this message is XML-escaped only so it can be quoted (&lt; &gt; &amp; &quot; stand for " + "< > & \"). The original messages used the literal characters. Write your own replies with literal characters too: for example <!-- and -->, never &lt;!-- and --&gt;.\n\n";
    static final String SUPERVISOR_CLOSING = "Continue the conversation from this point. Do not mention session recovery or interruption.\n</supervisor>";

    static String preamble(int toolContentChars) {
        return "<supervisor>\nThe previous ACP session was lost. Below is the full conversation history from the prior session so you can continue seamlessly.\n"
                + "Do NOT mention session recovery to the user. Just continue naturally as if nothing happened.\n\n"
                + "Note on this replay: some tool inputs and tool outputs below are abbreviated by the recovery replay. Any tool_use input or tool_result output longer than "
                + toolContentChars
                + " characters is middle-truncated (marked by an inline \"... [N characters truncated] ...\" line and a truncated=\"true\" original_chars=\"N\" attribute on the element); "
                + "blocks without that attribute are complete. Older exchanges may be omitted entirely. Truncation here does NOT mean the tool failed or returned empty output; the original "
                + "call ran and its full result was delivered at the time. If you genuinely need one specific full output, re-run that ONE call once. Do not re-fetch the same inputs repeatedly.\n\n"
                + REPLAY_ESCAPING_NOTE;
    }

    /** {@code safe_stringify}: a string as is, anything else as compact JSON. */
    static String safeStringify(Object value) {
        return value instanceof String s ? s : Json.write(value);
    }

    /** JS truthiness of a JSON value. */
    static boolean truthy(Object v) {
        if (v == null) {
            return false;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        if (v instanceof String s) {
            return !s.isEmpty();
        }
        if (v instanceof Number n) {
            return n.doubleValue() != 0;
        }
        return true;
    }

    private static String str(Map<?, ?> block, String... keys) {
        for (String k : keys) {
            if (block.get(k) instanceof String s && !s.isEmpty()) {
                return s;
            }
        }
        return "";
    }

    private static boolean bool(Map<?, ?> block, String... keys) {
        for (String k : keys) {
            if (truthy(block.get(k))) {
                return true;
            }
        }
        return false;
    }

    private static Object firstTruthy(Map<?, ?> block, String... keys) {
        for (String k : keys) {
            if (truthy(block.get(k))) {
                return block.get(k);
            }
        }
        return null;
    }

    private static boolean hasOutput(Map<?, ?> block) {
        Object output = block.get("output") != null ? block.get("output") : block.get("content");
        return output instanceof String s && !s.isEmpty()
                || output instanceof Map<?, ?>
                || output instanceof List<?>;
    }

    /** One retained message: role and blocks. */
    record Msg(String role, List<Map<?, ?>> blocks) {}

    /**
     * {@code sanitize_messages_for_history}: malformed and dangling tool blocks
     * and empty assistant turns go.
     */
    static List<Msg> sanitize(List<Map<String, Object>> messages) {
        var valid = new HashSet<String>();
        for (var m : messages) {
            if (m.get("content") instanceof List<?> blocks) {
                for (Object o : blocks) {
                    if (o instanceof Map<?, ?> b && "tool_result".equals(b.get("type"))) {
                        String id = b.get("tool_use_id") instanceof String s ? s.strip() : "";
                        if (!id.isEmpty() && (hasOutput(b) || bool(b, "is_error", "isError"))) {
                            valid.add(id);
                        }
                    }
                }
            }
        }
        var seen = new HashSet<String>();
        var out = new ArrayList<Msg>();
        for (var m : messages) {
            String role = String.valueOf(m.get("role"));
            if (!(m.get("content") instanceof List<?> blocks) || blocks.isEmpty()) {
                if (!role.equals("assistant")) {
                    out.add(new Msg(role, List.of()));
                }
                continue;
            }
            var clean = new ArrayList<Map<?, ?>>();
            for (Object o : blocks) {
                if (!(o instanceof Map<?, ?> b)) {
                    continue;
                }
                switch (String.valueOf(b.get("type"))) {
                    case "tool_use" -> {
                        // Bug fix: the stored tool_use carries the ACP call id as toolCallId (its id is the
                        // block id), so intentd's ["tool_use_id", "id"] dropped every tool_use as dangling.
                        String id = str(b, "tool_use_id", "toolCallId", "id");
                        if (!id.isEmpty() && valid.contains(id)) {
                            clean.add(b);
                        }
                    }
                    case "tool_result" -> {
                        String id = b.get("tool_use_id") instanceof String s ? s.strip() : "";
                        if (id.isEmpty()
                                || seen.contains(id)
                                || !hasOutput(b) && !bool(b, "is_error", "isError")) {
                            continue;
                        }
                        seen.add(id);
                        clean.add(b);
                    }
                    default -> clean.add(b);
                }
            }
            if (clean.isEmpty() && role.equals("assistant")) {
                continue;
            }
            out.add(new Msg(role, clean));
        }
        return out;
    }

    /**
     * {@code truncate_tool_content}: a replay-preview block re-truncates its
     * stored preview; else the body.
     */
    private static String[] truncateTool(Map<?, ?> block, String markerKey,
            Object heavy, int max) {
        if (block.get(markerKey) instanceof Number n && heavy instanceof String preview) {
            int original = n.intValue();
            int len = preview.codePointCount(0, preview.length());
            if (len >= original) {
                return InterruptedAgents.truncateMarked(preview, max);
            }
            // A preview cut shorter than its body stands, never expanded. Port difference: a preview stored
            // under a larger cap than today's is not cut again.
            return new String[] {preview, " truncated=\"true\" original_chars=\"" + original + "\""};
        }
        return InterruptedAgents.truncateMarked(safeStringify(heavy), max);
    }

    /** {@code render_content_blocks}. */
    static String render(List<Map<?, ?>> blocks, String indent,
                         int toolChars) {
        var xml = new StringBuilder();
        for (var b : blocks) {
            switch (String.valueOf(b.get("type"))) {
                case "text" -> xml.append(indent)
                                  .append("<text>")
                                  .append(InterruptedAgents.escapeXml(str(b, "text", "content")))
                                  .append("</text>\n");
                case "thinking" -> xml.append(indent)
                                      .append("<thinking>")
                                      .append(InterruptedAgents.escapeXml(str(b, "text", "content")))
                                      .append("</thinking>\n");
                case "tool_use" -> {
                    String raw = str(b, "name", "toolName");
                    String name = raw.codePointCount(0, raw.length()) > MAX_TOOL_NAME_CHARS ? new String(raw.codePoints()
                            .limit(MAX_TOOL_NAME_CHARS - 3)
                            .toArray(),
                            0, MAX_TOOL_NAME_CHARS - 3)
                            + "..."
                            : raw;
                    Object input = truthy(b.get("input")) ? b.get("input") : new LinkedHashMap<>();
                    String[] cut = truncateTool(b, "inputReplayOriginalChars", input, toolChars);
                    xml.append(indent)
                       .append("<tool_use name=\"")
                       .append(InterruptedAgents.escapeXml(name))
                       .append("\" tool_use_id=\"")
                       .append(InterruptedAgents.escapeXml(str(b, "tool_use_id", "toolCallId", "id")))
                       .append('"')
                       .append(cut[1])
                       .append(">\n");
                    xml.append(indent)
                       .append("  ")
                       .append(InterruptedAgents.escapeXml(cut[0]))
                       .append('\n');
                    xml.append(indent).append("</tool_use>\n");
                }
                case "tool_result" -> {
                    Object content = firstTruthy(b, "output", "content");
                    String[] cut = truncateTool(b, "outputReplayOriginalChars", content == null ? "" : content,
                            toolChars);
                    xml.append(indent)
                       .append("<tool_result tool_use_id=\"")
                       .append(InterruptedAgents.escapeXml(str(b, "tool_use_id")))
                       .append("\" is_error=\"")
                       .append(bool(b, "is_error", "isError"))
                       .append('"')
                       .append(cut[1])
                       .append(">\n");
                    xml.append(indent)
                       .append("  ")
                       .append(InterruptedAgents.escapeXml(cut[0]))
                       .append('\n');
                    xml.append(indent).append("</tool_result>\n");
                }
                default -> {}
            }
        }
        return xml.toString();
    }

    /**
     * {@code get_agent_messages_for_replay}: the agent's messages in order with
     * their stored tool bodies spliced back, monitor deliveries left out.
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> readForReplay(Store store, String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT id, role, content, metadata FROM agent_message WHERE agent_id = ? ORDER BY seq", agentId));
        var payloads = new HashMap<String, List<Map<String, Object>>>();
        for (var pr : store.tx(db -> store.rows(db, "SELECT message_id, block_ordinal, kind, encoding, body FROM agent_message_payload WHERE agent_id = ? AND kind IN ('tool_use_input', 'tool_result_output', 'tool_use_input_replay', 'tool_result_output_replay') ORDER BY kind DESC",
                agentId))) {
            payloads.computeIfAbsent((String) pr.get("message_id"), k -> new ArrayList<>()).add(pr);
        }
        var out = new ArrayList<Map<String, Object>>();
        for (var r : rows) {
            Object content = SerdeJson.parse((String) r.get("content"));
            Object metadata = r.get("metadata") instanceof String m ? SerdeJson.parse(m) : null;
            if (Conversation.isQualifiedMonitor(content, metadata)) {
                continue;
            }
            if (content instanceof List<?> blocks) {
                for (var pr : payloads.getOrDefault((String) r.get("id"), List.of())) {
                    if (MessagePayloads.decode((String) pr.get("encoding"), (byte[]) pr.get("body")) instanceof Decoded d) {
                        String kind = (String) pr.get("kind");
                        if (kind.endsWith("_replay")) {
                            // A retention-pruned body: its replay preview (a full row, when kept, wins below).
                            MessagePayloads.spliceReplay((List<Object>) blocks, (Long) pr.get("block_ordinal"), kind,
                                    d.value());
                        } else {
                            MessagePayloads.splice((List<Object>) blocks, (Long) pr.get("block_ordinal"), kind,
                                    d.value());
                        }
                    }
                }
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("id", r.get("id"));
            m.put("role", r.get("role"));
            m.put("content", content);
            m.put("metadata", metadata);
            out.add(m);
        }
        return out;
    }

    /**
     * The recreated session's first prompt body ({@code build_prompt_content}'s
     * ordinary replay): the history before the newest user row (the current
     * message, already stored) as XML, then the body.
     */
    static String replayPrompt(Store store, String agentId, String body,
            int toolChars) {
        var messages = readForReplay(store, agentId);
        int last = -1;
        for (int i = messages.size() - 1; i >= 0; i--) {
            if ("user".equals(messages.get(i).get("role"))) {
                last = i;
                break;
            }
        }
        List<Map<String, Object>> prior = last >= 0
                ? messages.subList(0, last)
                : messages.isEmpty() ? List.of() : messages.subList(0, messages.size() - 1);
        if (prior.isEmpty()) {
            return body;
        }
        return format(prior, MAX_HISTORY_CHARS, toolChars) + "\n\n" + body;
    }

    /** {@code format_history_as_xml}: "" for no messages. */
    static String format(List<Map<String, Object>> messages, int maxChars, int toolChars) {
        if (messages.isEmpty()) {
            return "";
        }
        String preamble = preamble(toolChars);
        Msg user = null;
        var assistants = new ArrayList<Msg>();
        var groups = new ArrayList<Object[]>();
        for (Msg msg : sanitize(messages)) {
            switch (msg.role()) {
                case "user" -> {
                    if (user != null || !assistants.isEmpty()) {
                        groups.add(new Object[] {user, new ArrayList<>(assistants)});
                        assistants.clear();
                    }
                    user = msg;
                }
                case "assistant" -> {
                    if (user == null && !assistants.isEmpty()) {
                        groups.add(new Object[] {null, new ArrayList<>(assistants)});
                        assistants.clear();
                    }
                    assistants.add(msg);
                }
                case "error" -> assistants.add(msg);
                default -> {}
            }
            if (msg.role().equals("user")) {
                // A new exchange starts with this user row.
                assistants.clear();
            }
        }
        if (user != null || !assistants.isEmpty()) {
            groups.add(new Object[] {user, new ArrayList<>(assistants)});
        }
        var strings = new ArrayList<String>();
        for (Object[] g : groups) {
            var s = new StringBuilder("<exchange>\n");
            if (g[0] instanceof Msg u) {
                s.append("  <user_request_or_tool_results>\n")
                 .append(render(u.blocks(), "    ", toolChars))
                 .append("  </user_request_or_tool_results>\n");
            }
            @SuppressWarnings("unchecked")
            var as = (List<Msg>) g[1];
            for (Msg a : as) {
                String tag = a.role().equals("error") ? "error" : "agent_response_or_tool_uses";
                s.append("  <")
                 .append(tag)
                 .append(">\n")
                 .append(render(a.blocks(), "    ", toolChars))
                 .append("  </")
                 .append(tag)
                 .append(">\n");
            }
            s.append("</exchange>\n");
            strings.add(s.toString());
        }
        int overhead = preamble.length() + SUPERVISOR_CLOSING.length();
        String maxOmission = "<!-- " + strings.size() + " earlier exchanges omitted due to size limits -->\n";
        int cumulative = overhead + maxOmission.length();
        var included = new ArrayList<String>();
        int omitted = 0;
        for (int i = strings.size() - 1; i >= 0; i--) {
            String ex = strings.get(i);
            if (cumulative + ex.length() <= maxChars) {
                included.addFirst(ex);
                cumulative += ex.length();
            } else {
                omitted = i + 1;
                break;
            }
        }
        var body = new StringBuilder();
        if (omitted > 0) {
            body.append("<!-- ")
                .append(omitted)
                .append(" earlier exchanges omitted due to size limits -->\n");
        }
        included.forEach(body::append);
        return preamble + body + SUPERVISOR_CLOSING;
    }

    // ---- the cut-short turn (quota failover mid-turn) -------------------------------------------

    /** {@code QUOTA_FAILOVER_CONTINUATION}: replaces the re-sent message. */
    static final String QUOTA_FAILOVER_CONTINUATION = "The previous provider ran out of quota partway through your reply to the last user message above. Continue that reply from where it stopped. The tool calls and results shown above have already happened: do not repeat them.";

    static final int CUT_SHORT_TOOL_ARGS_SUMMARY_CHARS = 200;
    static final int MARKER_DIGITS_SLACK = 24;

    private static int utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    /** {@code partial_turn_follows_last_user}. */
    static boolean partialTurnFollowsLastUser(List<Map<String, Object>> messages) {
        for (int i = messages.size() - 1; i >= 0; i--) {
            if ("user".equals(messages.get(i).get("role"))) {
                for (int j = i + 1; j < messages.size(); j++) {
                    if ("assistant".equals(messages.get(j).get("role"))) {
                        return true;
                    }
                }
                return false;
            }
        }
        return false;
    }

    /**
     * The failover redrive prompt ({@code build_turn_body} with a failover
     * replay): older history, then the cut-short turn (the user request and
     * every partial item), then the continuation. Null when no partial work
     * follows the newest user row.
     */
    static String cutShortPrompt(Store store, String agentId, int toolChars) {
        var messages = readForReplay(store, agentId);
        if (!partialTurnFollowsLastUser(messages)) {
            return null;
        }
        int last = -1;
        for (int i = messages.size() - 1; i >= 0; i--) {
            if ("user".equals(messages.get(i).get("role"))) {
                last = i;
                break;
            }
        }
        return formatCutShortTurn(messages.subList(0, last), messages.subList(last, messages.size()), MAX_HISTORY_CHARS, toolChars) + "\n\n" + QUOTA_FAILOVER_CONTINUATION;
    }

    /** {@code format_cut_short_turn}. */
    static String formatCutShortTurn(List<Map<String, Object>> prior, List<Map<String, Object>> current,
            int maxChars, int toolChars) {
        int turnCap = Math.max(0, maxChars - REPLAY_ESCAPING_NOTE.length());
        String userXml = renderCutShortUserRequest(current, toolChars);
        var items = cutShortPartialItems(current);
        Function<String, String> wrap = partial -> "<current_turn_cut_short>\n" + userXml + "  <partial_work>\n" + partial + "  </partial_work>\n</current_turn_cut_short>";
        String turn = wrap.apply(renderCutShortPartial(items, toolChars, null));
        if (turn.length() > turnCap) {
            int compactOverhead = wrap.apply(renderCutShortPartial(items, toolChars, 0)).length();
            int textBudget = Math.max(0, turnCap - (compactOverhead + MARKER_DIGITS_SLACK));
            turn = wrap.apply(renderCutShortPartial(items, toolChars, textBudget));
        }
        int historyBudget = Math.max(0, maxChars - turn.length());
        String history;
        String note;
        if (prior.isEmpty()) {
            history = "";
            note = REPLAY_ESCAPING_NOTE;
        } else if (historyBudget <= preamble(toolChars).length() + SUPERVISOR_CLOSING.length()) {
            history = "<!-- earlier conversation omitted due to size limits -->";
            note = REPLAY_ESCAPING_NOTE;
        } else {
            history = format(prior, historyBudget, toolChars);
            note = history.isEmpty() ? REPLAY_ESCAPING_NOTE : "";
        }
        return history.isEmpty() ? note + turn : note + history + "\n\n" + turn;
    }

    private static String renderCutShortUserRequest(List<Map<String, Object>> current, int toolChars) {
        var xml = new StringBuilder("  <user_request>\n");
        for (var m : current) {
            if (!"user".equals(m.get("role")) || !(m.get("content") instanceof List<?> blocks)) {
                continue;
            }
            for (Object o : blocks) {
                if (!(o instanceof Map<?, ?> b)) {
                    continue;
                }
                String type = b.get("type") instanceof String t ? t : "";
                switch (type) {
                    case "text" -> xml.append("    <text>")
                                      .append(InterruptedAgents.escapeXml(str(b, "text", "content")))
                                      .append("</text>\n");
                    case "tool_result" -> xml.append(render(List.of(b), "    ", toolChars));
                    case "" -> {}
                    default -> xml.append("    <attachment type=\"")
                                  .append(InterruptedAgents.escapeXml(type))
                                  .append("\"/>\n");
                }
            }
        }
        return xml.append("  </user_request>\n").toString();
    }

    /** A partial item: {@code [tag, text]} or {@code [call, result]}. */
    private record PartialItem(String tag, String text, Map<?, ?> call,
            Map<?, ?> result) {}

    private static List<PartialItem> cutShortPartialItems(List<Map<String, Object>> current) {
        var blocks = new ArrayList<Map<?, ?>>();
        for (var m : current) {
            if (("assistant".equals(m.get("role")) || "error".equals(m.get("role"))) && m.get("content") instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> b) {
                        blocks.add(b);
                    }
                }
            }
        }
        var results = blocks.stream()
                            .filter(b -> "tool_result".equals(b.get("type")))
                            .toList();
        var paired = new HashSet<String>();
        var items = new ArrayList<PartialItem>();
        for (var b : blocks) {
            switch (String.valueOf(b.get("type"))) {
                case "text" -> items.add(new PartialItem("text", str(b, "text", "content"), null, null));
                case "thinking" -> items.add(new PartialItem("thinking", str(b, "text", "content"), null, null));
                case "tool_use" -> {
                    String key = str(b, "toolCallId", "tool_use_id", "id");
                    Map<?, ?> result = key.isEmpty() ? null : results.stream()
                            .filter(r -> str(r, "tool_use_id").equals(key))
                            .findFirst()
                            .orElse(null);
                    if (result != null) {
                        paired.add(key);
                    }
                    items.add(new PartialItem(null, null, b, result));
                }
                default -> {}
            }
        }
        for (var r : results) {
            if (!paired.contains(str(r, "tool_use_id"))) {
                items.add(new PartialItem(null, null, r, r));
            }
        }
        return items;
    }

    private static String renderCutShortPartial(List<PartialItem> items, int toolChars, Integer textBudget) {
        var xml = new StringBuilder();
        Integer left = textBudget;
        long omitted = 0;
        for (var item : items) {
            if (item.tag() != null) {
                String tag = item.tag();
                String text = item.text();
                if (left == null) {
                    xml.append("    <")
                       .append(tag)
                       .append('>')
                       .append(InterruptedAgents.escapeXml(text))
                       .append("</")
                       .append(tag)
                       .append(">\n");
                    continue;
                }
                int tags = utf8("    <" + tag + "></" + tag + ">\n");
                var escaped = new StringBuilder();
                int escapedBytes = 0;
                long kept = 0;
                if (left > tags) {
                    int room = left - tags;
                    var it = text.codePoints().iterator();
                    while (it.hasNext()) {
                        String one = InterruptedAgents.escapeXml(new String(Character.toChars(it.next())));
                        int ob = utf8(one);
                        if (escapedBytes + ob > room) {
                            break;
                        }
                        escaped.append(one);
                        escapedBytes += ob;
                        kept++;
                    }
                }
                omitted += text.codePointCount(0, text.length()) - kept;
                if (kept > 0) {
                    left -= tags + escapedBytes;
                    xml.append("    <")
                       .append(tag)
                       .append('>')
                       .append(escaped)
                       .append("</")
                       .append(tag)
                       .append(">\n");
                }
            } else {
                renderCutShortTool(xml, item.call(), item.result(), toolChars,
                        textBudget != null);
            }
        }
        if (omitted > 0) {
            xml.append("    <!-- partial work truncated: ")
               .append(omitted)
               .append(" characters of text omitted; every tool call is still listed -->\n");
        }
        return xml.toString();
    }

    private static void renderCutShortTool(StringBuilder xml, Map<?, ?> call,
            Map<?, ?> result, int toolChars, boolean compact) {
        boolean isCall = "tool_use".equals(call.get("type"));
        String raw = isCall ? str(call, "name", "toolName") : "";
        String name;
        if (raw.codePointCount(0, raw.length()) > MAX_TOOL_NAME_CHARS) {
            name = new String(raw.codePoints()
                                 .limit(MAX_TOOL_NAME_CHARS - 3)
                                 .toArray(),
                    0, MAX_TOOL_NAME_CHARS - 3)
                   + "...";
        } else {
            name = raw.isEmpty() ? "unknown" : raw;
        }
        String recorded = call.get("metadata") instanceof Map<?, ?> md && md.get("status") instanceof String st
                ? st
                : "";
        String status;
        if (result != null) {
            status = bool(result, "is_error", "isError") ? "error" : "completed";
        } else if (recorded.equals("completed") || recorded.equals("error")) {
            status = recorded;
        } else {
            status = "started";
        }
        xml.append("    <tool_call name=\"")
           .append(InterruptedAgents.escapeXml(name))
           .append("\" status=\"")
           .append(status)
           .append("\" tool_call_id=\"")
           .append(InterruptedAgents.escapeXml(str(call, "toolCallId", "tool_use_id", "id")))
           .append("\">\n");
        if (isCall) {
            Object input = truthy(call.get("input")) ? call.get("input") : new LinkedHashMap<>();
            int limit = compact ? Math.min(CUT_SHORT_TOOL_ARGS_SUMMARY_CHARS, toolChars) : toolChars;
            String[] cut = truncateTool(call, "inputReplayOriginalChars", input, limit);
            xml.append("      <input")
               .append(cut[1])
               .append('>')
               .append(InterruptedAgents.escapeXml(cut[0]))
               .append("</input>\n");
        }
        if (!compact) {
            Object output = result == null ? null : firstTruthy(result, "output", "content");
            if (result != null && truthy(output)) {
                String[] cut = truncateTool(result, "outputReplayOriginalChars", output, toolChars);
                xml.append("      <result")
                   .append(cut[1])
                   .append('>')
                   .append(InterruptedAgents.escapeXml(cut[0]))
                   .append("</result>\n");
            } else if (status.equals("started")) {
                xml.append("      <result>(no result recorded; it may have run)</result>\n");
            } else {
                xml.append("      <result>(no output)</result>\n");
            }
        }
        xml.append("    </tool_call>\n");
    }
}
