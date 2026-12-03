package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import dev.intentapp.intentd.json.Json;

/**
 * Agent preview fields (intentd {@code agent_ops} preview helpers and
 * {@code intent_core::last_tool_use_preview}): {@code lastAgentResponse},
 * {@code digest}, {@code lastUserMessage} from text blocks, the persisted
 * preview columns (JSON arrays of capped text blocks), and the {@code
 * lastToolUse} preview. Offsets are in UTF-16 units where intentd's are
 * bytes; every marker is ASCII, so the cuts fall on the same characters.
 */
final class AgentPreview {
    private AgentPreview() {}

    /** {@code PROJECTION_TEXT_BLOCK_CAP}: characters kept per preview block. */
    static final int PROJECTION_TEXT_BLOCK_CAP = 4096;

    /** {@code PREVIEW_RESPONSE_CAP}: characters of an event's live preview. */
    static final int PREVIEW_RESPONSE_CAP = 500;

    /** {@code SLIM_PROJECTION_BUDGET_BYTES}. */
    static final int SLIM_BUDGET = 2048;

    /** {@code (lastAgentResponse, digest)}; either may be null. */
    record Preview(String response, String digest) {}

    // ---- text blocks ----------------------------------------------------------------------------

    /**
     * {@code text_blocks}: the {@code text} strings of {@code type: "text"}
     * blocks.
     */
    static List<String> textBlocks(Object content) {
        var out = new ArrayList<String>();
        if (content instanceof List<?> blocks) {
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m && "text".equals(m.get("type")) && m.get("text") instanceof String t) {
                    out.add(t);
                }
            }
        }
        return out;
    }

    /**
     * {@code preview_col_value}: the column's JSON array; assistant blocks
     * keep their last 4096 characters, others their first.
     */
    static String previewColumn(String role, Object content) {
        var out = new ArrayList<Object>();
        for (String t : textBlocks(content)) {
            int[] cps = t.codePoints().toArray();
            if (cps.length <= PROJECTION_TEXT_BLOCK_CAP) {
                out.add(t);
            } else if (role.equals("assistant")) {
                out.add(new String(cps, cps.length - PROJECTION_TEXT_BLOCK_CAP, PROJECTION_TEXT_BLOCK_CAP));
            } else {
                out.add(new String(cps, 0, PROJECTION_TEXT_BLOCK_CAP));
            }
        }
        return Json.write(out);
    }

    /** {@code decode_preview_col}: null, or a corrupt value, reads as null. */
    static List<String> decodeColumn(Object raw) {
        if (!(raw instanceof String s)) {
            return null;
        }
        try {
            if (Json.parse(s) instanceof List<?> l) {
                var out = new ArrayList<String>();
                for (Object o : l) {
                    if (!(o instanceof String str)) {
                        return null;
                    }
                    out.add(str);
                }
                return out;
            }
        } catch (RuntimeException e) {
            // corrupt: degrade to none
        }
        return null;
    }

    /** {@code user_text_from_blocks}. */
    static String userText(List<String> blocks) {
        String text = SkillService.rustTrim(String.join("\n", blocks));
        return text.isEmpty() ? null : text;
    }

    /** {@code last_response_and_digest_from_blocks}. */
    static Preview lastResponseAndDigest(List<String> blocks) {
        String digest = null;
        String last = null;
        for (String block : blocks) {
            String text = SkillService.rustTrim(block);
            if (text.isEmpty()) {
                continue;
            }
            if (digest == null) {
                String d = captureSpan(text, "<agent_digest>", "</agent_digest>");
                if (d != null) {
                    digest = SkillService.rustTrim(d);
                }
            }
            String cleaned = cleanResponseText(text);
            if (!cleaned.isEmpty()) {
                String line = null;
                for (String l : SkillService.lines(cleaned)) {
                    if (!SkillService.rustTrim(l).isEmpty()) {
                        line = SkillService.rustTrim(l);
                    }
                }
                last = line != null ? line : firstChars(cleaned, 200);
            }
        }
        return new Preview(last, digest);
    }

    /**
     * {@code live_response_and_digest_from_blocks}: with the final block
     * still streaming, the response ignores its unfinished last line.
     */
    static Preview liveResponseAndDigest(List<String> blocks, boolean finalBlockOpen) {
        if (!finalBlockOpen) {
            return lastResponseAndDigest(blocks);
        }
        String digest = lastResponseAndDigest(blocks).digest();
        var clipped = new ArrayList<>(blocks);
        if (!clipped.isEmpty()) {
            String last = clipped.removeLast();
            int i = last.lastIndexOf('\n');
            if (i >= 0) {
                clipped.add(last.substring(0, i + 1));
            }
        }
        return new Preview(lastResponseAndDigest(clipped).response(), digest);
    }

    /** {@code stamp_preview}: the response capped to its last 500 characters. */
    static void stamp(Map<String, Object> data, Preview p) {
        if (p.response() != null) {
            int[] cps = p.response()
                         .codePoints()
                         .toArray();
            data.put("lastAgentResponse",
                    cps.length > PREVIEW_RESPONSE_CAP ? "..." + new String(cps, cps.length - PREVIEW_RESPONSE_CAP, PREVIEW_RESPONSE_CAP) : p.response());
        }
        if (p.digest() != null) {
            data.put("digest", p.digest());
        }
    }

    private static String firstChars(String s, int n) {
        return s.codePoints()
                .limit(n)
                .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                .toString();
    }

    // ---- cleaning -------------------------------------------------------------------------------

    /** {@code clean_response_text}. */
    static String cleanResponseText(String text) {
        String cleaned = stripSpans(text, "<agent_digest>", "</agent_digest>");
        cleaned = stripGroupTags(cleaned);
        cleaned = stripPromptBlocks(cleaned);
        return SkillService.rustTrim(cleaned);
    }

    /** {@code strip_spans}: an unclosed span runs to the end. */
    static String stripSpans(String s, String start, String end) {
        var out = new StringBuilder(s.length());
        String rest = s;
        int i;
        while ((i = rest.indexOf(start)) >= 0) {
            out.append(rest, 0, i);
            String after = rest.substring(i + start.length());
            int j = after.indexOf(end);
            if (j >= 0) {
                rest = after.substring(j + end.length());
            } else {
                rest = "";
                break;
            }
        }
        out.append(rest);
        return out.toString();
    }

    /** {@code strip_spans_capture}: the first span's inner text. */
    static String captureSpan(String s, String start, String end) {
        int i = s.indexOf(start);
        if (i < 0) {
            return null;
        }
        String after = s.substring(i + start.length());
        int j = after.indexOf(end);
        return j < 0 ? null : after.substring(0, j);
    }

    /** {@code strip_group_tags}. */
    static String stripGroupTags(String s) {
        var out = new StringBuilder(s.length());
        String rest = s;
        int i;
        while ((i = rest.indexOf('<')) >= 0) {
            String tail = rest.substring(i);
            if (tail.startsWith("<group:") || tail.startsWith("</group")) {
                int j = tail.indexOf('>');
                if (j >= 0) {
                    out.append(rest, 0, i);
                    rest = tail.substring(j + 1);
                    continue;
                }
            }
            out.append(rest, 0, i + 1);
            rest = rest.substring(i + 1);
        }
        out.append(rest);
        return out.toString();
    }

    private static String trimEndSpaceTabCr(String s) {
        int e = s.length();
        while (e > 0
                && (s.charAt(e - 1) == ' ' || s.charAt(e - 1) == '\t' || s.charAt(e - 1) == '\r')) {
            e--;
        }
        return s.substring(0, e);
    }

    private static String trimStartSpaceTab(String s) {
        int b = 0;
        while (b < s.length() && (s.charAt(b) == ' ' || s.charAt(b) == '\t')) {
            b++;
        }
        return s.substring(b);
    }

    /** {@code prompt_opener_at}: {offset, escaped ? 1 : 0}, or null. */
    private static int[] promptOpenerAt(String line) {
        line = trimEndSpaceTabCr(line);
        String[] markers = {"<!--", "&lt;!--"};
        for (int k = 0; k < 2; k++) {
            int pos = line.lastIndexOf(markers[k]);
            if (pos < 0) {
                continue;
            }
            String rest = trimStartSpaceTab(line.substring(pos + markers[k].length()));
            if (rest.equals("suggested-prompts")) {
                return new int[] {pos, k};
            }
        }
        return null;
    }

    /** {@code is_prompt_closer}. */
    private static boolean isPromptCloser(String line, boolean escaped) {
        String closer = escaped ? "--&gt;" : "-->";
        line = trimEndSpaceTabCr(line);
        if (trimStartSpaceTab(line).equals(closer)) {
            return true;
        }
        if (!line.endsWith(closer)) {
            return false;
        }
        String rest = line.substring(0, line.length() - closer.length());
        return !SkillService.rustTrim(rest).isEmpty() && !rest.contains("<!--") && !rest.contains("&lt;!--");
    }

    /** {@code strip_prompt_blocks}. */
    static String stripPromptBlocks(String s) {
        String[][] inline = {{"<!-- suggested-prompts", "-->"}, {"&lt;!-- suggested-prompts", "--&gt;"}};
        if (!s.contains("suggested-prompts")) {
            return s;
        }
        var lineStart = new ArrayList<Integer>();
        var lineText = new ArrayList<String>();
        int offset = 0;
        while (true) {
            int nl = s.indexOf('\n', offset);
            String line = nl < 0 ? s.substring(offset) : s.substring(offset, nl);
            lineStart.add(offset);
            lineText.add(line);
            if (nl < 0) {
                break;
            }
            offset = nl + 1;
        }
        // Block openers in text order: {offset, line index, escaped}.
        var blocks = new ArrayList<int[]>();
        for (int i = 0; i < lineText.size(); i++) {
            int[] o = promptOpenerAt(lineText.get(i));
            if (o != null) {
                blocks.add(new int[] {lineStart.get(i) + o[0], i, o[1]});
            }
        }
        var out = new StringBuilder(s.length());
        int at = 0;
        int bi = 0;
        Integer[] marks = new Integer[2];
        for (int k = 0; k < 2; k++) {
            int m = s.indexOf(inline[k][0]);
            marks[k] = m < 0 ? null : m;
        }
        while (at < s.length()) {
            while (bi < blocks.size() && blocks.get(bi)[0] < at) {
                bi++;
            }
            for (int k = 0; k < 2; k++) {
                if (marks[k] != null && marks[k] < at) {
                    int m = s.indexOf(inline[k][0], at);
                    marks[k] = m < 0 ? null : m;
                }
            }
            int ik = -1;
            for (int k = 0; k < 2; k++) {
                if (marks[k] != null && (ik < 0 || marks[k] < marks[ik])) {
                    ik = k;
                }
            }
            int[] block = bi < blocks.size() ? blocks.get(bi) : null;
            if (block != null && (ik < 0 || block[0] <= marks[ik])) {
                out.append(s, at, block[0]);
                int[] next = bi + 1 < blocks.size() ? blocks.get(bi + 1) : null;
                int limit = next == null ? lineText.size() : next[1];
                Integer close = null;
                for (int j = block[1] + 1; j < limit; j++) {
                    if (isPromptCloser(lineText.get(j), block[2] == 1)) {
                        close = j;
                        break;
                    }
                }
                if (close != null) {
                    at = lineStart.get(close) + lineText.get(close).length();
                } else if (next != null) {
                    at = next[0];
                } else {
                    at = s.length();
                }
            } else if (ik >= 0) {
                int pos = marks[ik];
                out.append(s, at, pos);
                int from = pos + inline[ik][0].length();
                int limit = Math.max(block == null ? s.length() : block[0], from);
                int j = s.substring(from, limit).indexOf(inline[ik][1]);
                at = j < 0 ? limit : from + j + inline[ik][1].length();
            } else {
                out.append(s, at, s.length());
                at = s.length();
            }
        }
        return out.toString();
    }

    // ---- lastToolUse ----------------------------------------------------------------------------

    /**
     * {@code slim_body_size}: a string's UTF-8 length, else its compact JSON
     * length.
     */
    static long slimBodySize(Object body) {
        if (body instanceof String s) {
            return s.getBytes(StandardCharsets.UTF_8).length;
        }
        return Json.write(body).getBytes(StandardCharsets.UTF_8).length;
    }

    /** {@code cap_json_value}; {@code budget[0]} is the shared remaining budget. */
    static Object capJsonValue(Object value, long[] budget) {
        switch (value) {
            case String s -> {
                byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
                int end = (int) Math.min(budget[0], bytes.length);
                while (end > 0 && end < bytes.length && (bytes[end] & 0xC0) == 0x80) {
                    end--;
                }
                budget[0] = Math.max(0, budget[0] - (end + 2));
                return new String(bytes, 0, end, StandardCharsets.UTF_8);
            }
            case List<?> items -> {
                var out = new ArrayList<Object>();
                for (Object item : items) {
                    if (budget[0] == 0) {
                        break;
                    }
                    budget[0] = Math.max(0, budget[0] - 2);
                    out.add(capJsonValue(item, budget));
                }
                return out;
            }
            case Map<?, ?> map -> {
                var entries = new ArrayList<Entry<?, ?>>(map.entrySet());
                entries.sort(Comparator.comparingLong(e -> slimBodySize(e.getValue())));
                var out = new LinkedHashMap<String, Object>();
                for (var e : entries) {
                    if (budget[0] == 0) {
                        break;
                    }
                    String key = (String) e.getKey();
                    long charge = key.getBytes(StandardCharsets.UTF_8).length + 4L;
                    if (charge > budget[0]) {
                        continue;
                    }
                    budget[0] -= charge;
                    out.put(key, capJsonValue(e.getValue(), budget));
                }
                return out;
            }
            case null, default -> {
                budget[0] = Math.max(0, budget[0] - 8);
                return value;
            }
        }
    }

    /**
     * {@code last_tool_use_preview}: the last {@code tool_use} block's name and
     * bounded input.
     */
    static Map<String, Object> lastToolUse(Object content) {
        if (!(content instanceof List<?> blocks)) {
            return null;
        }
        Map<?, ?> block = null;
        for (int i = blocks.size() - 1; i >= 0; i--) {
            if (blocks.get(i) instanceof Map<?, ?> m && "tool_use".equals(m.get("type"))) {
                block = m;
                break;
            }
        }
        if (block == null) {
            return null;
        }
        var preview = new LinkedHashMap<String, Object>();
        preview.put("name", block.get("name") instanceof String n ? n : "");
        if (block.containsKey("input")) {
            Object input = block.get("input");
            if (Boolean.TRUE.equals(block.get("inputTruncated"))) {
                preview.put("input", input);
                preview.put("inputTruncated", true);
                if (block.containsKey("inputBytes")) {
                    preview.put("inputBytes", block.get("inputBytes"));
                }
            } else {
                long size = slimBodySize(input);
                if (size <= SLIM_BUDGET) {
                    preview.put("input", input);
                } else {
                    preview.put("input", capJsonValue(input, new long[] {SLIM_BUDGET}));
                    preview.put("inputTruncated", true);
                    preview.put("inputBytes", size);
                }
            }
        }
        return preview;
    }
}
