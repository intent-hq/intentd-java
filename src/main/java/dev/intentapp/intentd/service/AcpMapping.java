package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * {@code session/update} → mapped update (intentd {@code
 * intent_acp::session::map_notification}): message / thought chunks, tool
 * calls with the derived tool name and kind, usage updates and notices.
 * Parsing follows the ACP schema's leniency (an unknown tool kind is
 * {@code other}, a bad status is {@code pending}, bad content items are
 * skipped); a missing required field drops the update.
 */
final class AcpMapping {
    private AcpMapping() {}

    sealed interface Mapped permits Chunk, ToolCall, Usage, Notice, AvailableCommands {}

    /**
     * {@code content} is the event payload; {@code text} the transcript text of
     * a text block.
     */
    record Chunk(Object content, String text, boolean thought) implements Mapped {}

    /** The MCP server and tool a tool call invoked (§7.1 {@code mcp}). */
    record McpIdentity(String server, String tool) {
        static McpIdentity of(String server, String tool) {
            return server != null
                            && !server.isEmpty()
                            && tool != null
                            && !tool.isEmpty()
                    ? new McpIdentity(server, tool)
                    : null;
        }

        /**
         * Claude Code's SDK tool name {@code mcp__<server>__<tool>}, split the
         * way {@code claude-agent-acp}'s {@code mcpToolName} splits it.
         */
        static McpIdentity fromClaudeToolName(String name) {
            if (name == null || !name.startsWith("mcp__")) {
                return null;
            }
            String rest = name.substring("mcp__".length());
            int sep = rest.indexOf("__");
            if (sep < 0) {
                return null;
            }
            return of(rest.substring(0, sep), rest.substring(sep + 2));
        }

        /**
         * The identity carried in adapter metadata: Claude Code's
         * {@code _meta.claudeCode.toolName} or Antigravity's {@code _meta.mcp}.
         */
        static McpIdentity fromMeta(Map<String, Object> meta) {
            if (meta == null) {
                return null;
            }
            if (meta.get("claudeCode") instanceof Map<?, ?> cc && cc.get("toolName") instanceof String name) {
                return fromClaudeToolName(name);
            }
            if (!Boolean.TRUE.equals(meta.get("is_mcp_tool_call"))) {
                return null;
            }
            if (meta.get("mcp") instanceof Map<?, ?> m && m.get("server") instanceof String server && m.get("tool") instanceof String tool) {
                return of(server, tool);
            }
            return null;
        }

        static McpIdentity fromMap(Object raw) {
            if (raw instanceof Map<?, ?> m && m.get("server") instanceof String server && m.get("tool") instanceof String tool) {
                return of(server, tool);
            }
            return null;
        }

        String toolName() {
            return stripAffix(server + "_" + tool);
        }

        Map<String, Object> toMap() {
            var m = new LinkedHashMap<String, Object>();
            m.put("server", server);
            m.put("tool", tool);
            return m;
        }
    }

    record ToolCall(
            String toolCallId,
            String toolName,
            boolean nameAuthoritative,
            McpIdentity mcp,
            String title,
            String toolKind,
            Object input,
            Object output,
            String contentText,
            String status,
            boolean keepsStatus,
            long[] editLines)
            implements Mapped {
        ToolCall(
                String toolCallId,
                String toolName,
                boolean nameAuthoritative,
                McpIdentity mcp,
                String title,
                String toolKind,
                Object input,
                Object output,
                String status,
                boolean keepsStatus,
                long[] editLines) {
            this(
                    toolCallId,
                    toolName,
                    nameAuthoritative,
                    mcp,
                    title,
                    toolKind,
                    input,
                    output,
                    null,
                    status,
                    keepsStatus,
                    editLines);
        }
    }

    record Usage(long used, long size, Double costAmount,
                 String costCurrency)
            implements Mapped {}

    record Notice(Map<String, Object> notice) implements Mapped {}

    record AvailableCommands(boolean compactable) implements Mapped {}

    /** {@code map_notification}: null when not a mapped {@code session/update}. */
    @SuppressWarnings("unchecked")
    static Mapped map(String method, Object params) {
        if (!"session/update".equals(method)
                || !(params instanceof Map<?, ?> p)
                || !(p.get("sessionId") instanceof String)
                || !(p.get("update") instanceof Map<?, ?> u)) {
            return null;
        }
        var update = (Map<String, Object>) u;
        if (!(update.get("sessionUpdate") instanceof String kind)) {
            return null;
        }
        return switch (kind) {
            case "agent_message_chunk", "agent_thought_chunk" -> chunk(update.get("content"), kind.equals("agent_thought_chunk"));
            case "tool_call" -> toolCall(update);
            case "tool_call_update" -> toolCallUpdate(update);
            case "usage_update" -> usage(update);
            case "available_commands_update" -> availableCommands(update);
            case "notice" ->
                    update.get("severity") instanceof String && update.get("title") instanceof String
                            ? new Notice(update)
                            : null;
            default -> null;
        };
    }

    private static Chunk chunk(Object content, boolean thought) {
        if (!(content instanceof Map<?, ?> block) || !(block.get("type") instanceof String type)) {
            return null;
        }
        if (type.equals("text")) {
            if (!(block.get("text") instanceof String text)) {
                return null;
            }
            return new Chunk(text, text, thought);
        }
        Map<String, Object> typed = normalizeBlock(block);
        return typed == null ? null : new Chunk(typed, null, thought);
    }

    private static AvailableCommands availableCommands(Map<String, Object> update) {
        boolean compact = false;
        if (update.get("availableCommands") instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> m && m.get("name") instanceof String name && name.strip().equalsIgnoreCase("compact")) {
                    compact = true;
                    break;
                }
            }
        }
        return new AvailableCommands(compact);
    }

    /**
     * A {@code ContentBlock} as the ACP schema re-serializes it: the tag
     * first, declared fields in order, unknown fields dropped, lenient
     * ({@code DefaultOnError}) fields that fail omitted; null when a required
     * field fails (the notification does not parse).
     */
    static Map<String, Object> normalizeBlock(Map<?, ?> b) {
        if (!(b.get("type") instanceof String type)) {
            return null;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("type", type);
        switch (type) {
            case "text" -> {
                putAnnotations(out, b);
                if (!(b.get("text") instanceof String t)) {
                    return null;
                }
                out.put("text", t);
            }
            case "image", "audio" -> {
                putAnnotations(out, b);
                if (!(b.get("data") instanceof String d) || !(b.get("mimeType") instanceof String mt)) {
                    return null;
                }
                out.put("data", d);
                out.put("mimeType", mt);
                if (type.equals("image") && b.get("uri") instanceof String u) {
                    out.put("uri", u);
                }
            }
            case "resource_link" -> {
                putAnnotations(out, b);
                putString(out, b, "description");
                putString(out, b, "mimeType");
                if (!(b.get("name") instanceof String n) || !(b.get("uri") instanceof String u)) {
                    return null;
                }
                out.put("name", n);
                if (b.get("size") instanceof Long size) {
                    out.put("size", size);
                }
                putString(out, b, "title");
                out.put("uri", u);
            }
            case "resource" -> {
                putAnnotations(out, b);
                if (!(b.get("resource") instanceof Map<?, ?> r)) {
                    return null;
                }
                var res = new LinkedHashMap<String, Object>();
                if (r.get("text") instanceof String t && r.get("uri") instanceof String u) {
                    putString(res, r, "mimeType");
                    res.put("text", t);
                    res.put("uri", u);
                } else if (r.get("blob") instanceof String blob && r.get("uri") instanceof String u) {
                    res.put("blob", blob);
                    putString(res, r, "mimeType");
                    res.put("uri", u);
                } else {
                    return null;
                }
                putMeta(res, r);
                out.put("resource", res);
            }
            default -> {
                return null;
            }
        }
        putMeta(out, b);
        return out;
    }

    private static void putString(Map<String, Object> out, Map<?, ?> b,
            String key) {
        if (b.get(key) instanceof String s) {
            out.put(key, s);
        }
    }

    private static void putMeta(Map<String, Object> out, Map<?, ?> b) {
        if (b.get("_meta") instanceof Map<?, ?> m) {
            out.put("_meta", m);
        }
    }

    private static void putAnnotations(Map<String, Object> out, Map<?, ?> b) {
        if (!(b.get("annotations") instanceof Map<?, ?> a)) {
            return;
        }
        var ann = new LinkedHashMap<String, Object>();
        if (a.get("audience") instanceof List<?> roles) {
            var kept = new ArrayList<Object>();
            for (Object r : roles) {
                if ("assistant".equals(r) || "user".equals(r)) {
                    kept.add(r);
                }
            }
            ann.put("audience", kept);
        }
        putString(ann, a, "lastModified");
        if (a.get("priority") instanceof Number n) {
            ann.put("priority", n.doubleValue());
        }
        putMeta(ann, a);
        out.put("annotations", ann);
    }

    private static Usage usage(Map<String, Object> u) {
        if (!(u.get("used") instanceof Long used)
                || used < 0
                || !(u.get("size") instanceof Long size)
                || size < 0) {
            return null;
        }
        Double amount = null;
        String currency = null;
        if (u.get("cost") instanceof Map<?, ?> c && c.get("amount") instanceof Number a && c.get("currency") instanceof String cur) {
            amount = a.doubleValue();
            currency = cur;
        }
        return new Usage(used, size, amount, currency);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> meta(Object raw) {
        return raw instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    private static Object rawValue(Map<String, Object> u, String key) {
        return u.get(key);
    }

    private static ToolCall toolCall(Map<String, Object> u) {
        if (!(u.get("toolCallId") instanceof String id) || !(u.get("title") instanceof String title)) {
            return null;
        }
        Object rawInput = rawValue(u, "rawInput");
        Object[] resolved = resolveInputAndName(title, rawInput, meta(u.get("_meta")));
        String name = (String) resolved[1];
        List<Map<String, Object>> content = contentItems(u.get("content"));
        return new ToolCall(
                id,
                name,
                (Boolean) resolved[2],
                (McpIdentity) resolved[3],
                title,
                toolKindWord(kindOf(u.get("kind")), name),
                resolved[0],
                u.get("rawOutput"),
                content.isEmpty() ? null : contentText(content),
                statusWord(statusOf(u.get("status"))),
                false,
                content.isEmpty() ? null : editLines(content));
    }

    private static ToolCall toolCallUpdate(Map<String, Object> u) {
        if (!(u.get("toolCallId") instanceof String id)) {
            return null;
        }
        String title = u.get("title") instanceof String t ? t : "";
        Object rawInput = rawValue(u, "rawInput");
        Map<String, Object> meta = meta(u.get("_meta"));
        Object[] resolved = resolveInputAndName(title, rawInput, meta);
        String name = (String) resolved[1];
        // Option<ToolCallStatus> with DefaultOnError: an invalid value is absent.
        String status = u.get("status") instanceof String st && List.of("pending", "in_progress", "completed", "failed").contains(st)
                ? st
                : null;
        boolean keeps = status == null && meta != null && backgrounded(meta);
        List<Map<String, Object>> content = u.get("content") instanceof List<?> ? contentItems(u.get("content")) : null;
        long[] lines = content != null ? editLines(content) : null;
        return new ToolCall(
                id,
                name,
                (Boolean) resolved[2],
                (McpIdentity) resolved[3],
                title,
                toolKindWord(kindOf(u.get("kind")), name),
                resolved[0],
                u.get("rawOutput"),
                content != null ? contentText(content) : null,
                status == null ? "started" : statusWord(status),
                keeps,
                lines);
    }

    /**
     * Extract text payloads from ACP {@code content} items (text and
     * text-resource blocks, #4703).
     */
    private static String contentText(List<Map<String, Object>> content) {
        var out = new StringBuilder();
        for (var item : content) {
            if (!"content".equals(item.get("type")) || !(item.get("content") instanceof Map<?, ?> wrapped)) {
                continue;
            }
            String piece = null;
            if ("text".equals(wrapped.get("type")) && wrapped.get("text") instanceof String t) {
                piece = t;
            } else if ("resource".equals(wrapped.get("type")) && wrapped.get("resource") instanceof Map<?, ?> res && res.get("text") instanceof String t) {
                piece = t;
            }
            if (piece == null || piece.isEmpty()) {
                continue;
            }
            if (!out.isEmpty()) {
                out.append('\n');
            }
            out.append(piece);
        }
        return out.toString();
    }

    static boolean backgrounded(Map<String, Object> meta) {
        return meta.get("jetbrains") instanceof Map<?, ?> j
                && j.get("air") instanceof Map<?, ?> a
                && a.get("asyncTasks") instanceof Map<?, ?> t
                && Boolean.TRUE.equals(t.get("backgrounded"));
    }

    static String kindOf(Object raw) {
        if (raw instanceof String s && List.of("read", "edit", "delete", "move", "search", "execute",
                "think", "fetch", "switch_mode")
                .contains(s)) {
            return s;
        }
        return "other";
    }

    static String statusOf(Object raw) {
        if (raw instanceof String s && List.of("pending", "in_progress", "completed", "failed").contains(s)) {
            return s;
        }
        return "pending";
    }

    static String statusWord(String status) {
        return switch (status) {
            case "completed" -> "completed";
            case "failed" -> "error";
            default -> "started";
        };
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> contentItems(Object raw) {
        if (!(raw instanceof List<?> items)) {
            return List.of();
        }
        var out = new ArrayList<Map<String, Object>>();
        for (Object o : items) {
            if (o instanceof Map<?, ?> m && validContent(m)) {
                out.add((Map<String, Object>) m);
            }
        }
        return out;
    }

    /**
     * Whether a {@code ToolCallContent} item deserializes (invalid items are
     * skipped).
     */
    static boolean validContent(Map<?, ?> m) {
        if (!(m.get("type") instanceof String type)) {
            return false;
        }
        return switch (type) {
            case "diff" -> m.get("path") instanceof String && m.get("newText") instanceof String;
            case "terminal" -> m.get("terminalId") instanceof String;
            case "content" -> m.get("content") instanceof Map<?, ?> block && validBlock(block);
            default -> false;
        };
    }

    /** Whether a {@code ContentBlock} deserializes. */
    static boolean validBlock(Map<?, ?> b) {
        if (!(b.get("type") instanceof String type)) {
            return false;
        }
        return switch (type) {
            case "text" -> b.get("text") instanceof String;
            case "image", "audio" ->
                    b.get("data") instanceof String && b.get("mimeType") instanceof String;
            case "resource_link" -> b.get("name") instanceof String && b.get("uri") instanceof String;
            case "resource" -> b.get("resource") instanceof Map;
            default -> false;
        };
    }

    /** Lines added / deleted by the {@code diff} items: new − LCS and old − LCS. */
    static long[] editLines(List<Map<String, Object>> content) {
        long added = 0;
        long deleted = 0;
        for (var item : content) {
            if (!"diff".equals(item.get("type")) || !(item.get("path") instanceof String) || !(item.get("newText") instanceof String nt)) {
                continue;
            }
            List<String> old = item.get("oldText") instanceof String ot ? SkillService.lines(ot) : List.of();
            List<String> neu = SkillService.lines(nt);
            int lcs = lcs(old, neu);
            deleted += old.size() - lcs;
            added += neu.size() - lcs;
        }
        return new long[] {added, deleted};
    }

    /** Myers' O(ND) shortest edit; LCS = (n + m − D) / 2. */
    static int lcs(List<String> a, List<String> b) {
        int n = a.size();
        int m = b.size();
        int max = n + m;
        if (max == 0) {
            return 0;
        }
        int[] v = new int[2 * max + 2];
        for (int d = 0; d <= max; d++) {
            for (int k = -d; k <= d; k += 2) {
                int x = (k == -d || (k != d && v[k - 1 + max] < v[k + 1 + max]))
                        ? v[k + 1 + max]
                        : v[k - 1 + max] + 1;
                int y = x - k;
                while (x < n && y < m && a.get(x).equals(b.get(y))) {
                    x++;
                    y++;
                }
                v[k + max] = x;
                if (x >= n && y >= m) {
                    return (n + m - d) / 2;
                }
            }
        }
        return 0;
    }

    /** {@code resolve_input_and_name}: [input, name, authoritative, mcp]. */
    @SuppressWarnings("unchecked")
    static Object[] resolveInputAndName(String title, Object rawInput, Map<String, Object> meta) {
        McpIdentity mcp = McpIdentity.fromMeta(meta);
        if (mcp != null) {
            String name = mcp.toolName();
            boolean isAntigravity = meta != null && meta.containsKey("is_mcp_tool_call");
            if (isAntigravity
                    && title.equals(mcp.server() + "_" + mcp.tool())
                    && rawInput instanceof Map<?, ?> ri
                    && ri.get("arguments") instanceof Map<?, ?> args
                    && ri.keySet()
                         .stream()
                         .allMatch(k -> k.equals("arguments") || k.equals("_acpTitle"))) {
                var input = new LinkedHashMap<String, Object>((Map<String, Object>) args);
                if (ri.containsKey("_acpTitle")) {
                    input.put("_acpTitle", ri.get("_acpTitle"));
                }
                return new Object[] {input, name, true, mcp};
            }
            return new Object[] {rawInput, name, true, mcp};
        }
        Object[] codex = unwrapCodex(rawInput);
        if (codex != null) {
            return new Object[] {codex[0], deriveInner((String) codex[1], codex[0], false)[0], true, codex[2]};
        }
        Object[] d = deriveInner(title, rawInput, true);
        return new Object[] {rawInput, d[0], d[1], null};
    }

    @SuppressWarnings("unchecked")
    private static Object[] unwrapCodex(Object rawInput) {
        if (!(rawInput instanceof Map<?, ?> obj)
                || !(obj.get("arguments") instanceof Map<?, ?> args)
                || !(obj.get("tool") instanceof String tool)
                || !(obj.get("server") instanceof String server)) {
            return null;
        }
        var unwrapped = new LinkedHashMap<String, Object>((Map<String, Object>) args);
        if (obj.get("_acpTitle") != null) {
            unwrapped.put("_acpTitle", obj.get("_acpTitle"));
        }
        return new Object[] {unwrapped, server + "_" + tool, McpIdentity.of(server, tool)};
    }

    static boolean isWorkspaceApiInput(Object input) {
        return input instanceof Map<?, ?> obj
                && obj.get("code") instanceof String c
                && !c.isEmpty()
                && obj.get("summary") instanceof String
                && (!obj.containsKey("toolSummary") || obj.get("toolSummary") instanceof String)
                && obj.keySet()
                      .stream()
                      .allMatch(k ->
                              k.equals("code")
                                      || k.equals("summary")
                                      || k.equals("toolSummary")
                                      || k.equals("_acpTitle"));
    }

    /** {@code derive_tool_name_inner}: [name, authoritative]. */
    static Object[] deriveInner(String title, Object rawInput, boolean inferWorkspaceApi) {
        String rewritten = splitMcpTitle(title, "mcp.", ".");
        if (rewritten == null) {
            rewritten = splitMcpTitle(title, "mcp__", "__");
        }
        if (rewritten == null) {
            rewritten = splitAntigravityMcpTitle(title);
        }
        if (rewritten != null) {
            return new Object[] {stripAffix(rewritten), true};
        }
        if (inferWorkspaceApi && isWorkspaceApiInput(rawInput)) {
            return new Object[] {"workspace_api", false};
        }
        String prefix = splitNamePrefix(title);
        if (prefix != null) {
            return new Object[] {stripAffix(prefix), false};
        }
        String stripped = stripAffix(title);
        if (!stripped.equals(title)) {
            return new Object[] {stripped, false};
        }
        if (title.equals("webfetch")) {
            return new Object[] {"web-fetch", false};
        }
        if (rawInput != null) {
            String fromInput = fromInput(title, rawInput);
            if (fromInput != null) {
                return new Object[] {fromInput, false};
            }
        }
        return new Object[] {stripped, false};
    }

    private static String stripRunMcpTitleWrapper(String title) {
        String rest = null;
        if (title.startsWith("Run ")) {
            rest = title.substring("Run ".length());
        } else if (title.startsWith("Running ")) {
            rest = title.substring("Running ".length());
        }
        if (rest != null) {
            return rest.endsWith("?") ? rest.substring(0, rest.length() - 1) : rest;
        }
        return title;
    }

    private static String splitMcpTitle(String title, String prefix, String sep) {
        String candidate = stripRunMcpTitleWrapper(title);
        if (candidate.codePoints().anyMatch(Plugins::rustWhitespace) || !candidate.startsWith(prefix)) {
            return null;
        }
        String rest = candidate.substring(prefix.length());
        int at = rest.indexOf(sep);
        if (at <= 0 || at + sep.length() >= rest.length()) {
            return null;
        }
        return rest.substring(0, at) + "_" + rest.substring(at + sep.length());
    }

    private static String splitAntigravityMcpTitle(String title) {
        String candidate = stripRunMcpTitleWrapper(title);
        if (candidate.codePoints().anyMatch(Plugins::rustWhitespace) || !candidate.startsWith("mcp_")) {
            return null;
        }
        String rest = candidate.substring("mcp_".length());
        if (rest.startsWith("_")) {
            return null;
        }
        int at = rest.indexOf('_');
        if (at <= 0 || at + 1 >= rest.length()) {
            return null;
        }
        return rest;
    }

    static String splitNamePrefix(String title) {
        int colon = title.indexOf(':');
        if (colon <= 0) {
            return null;
        }
        String name = title.substring(0, colon);
        for (char c : name.toCharArray()) {
            if (!((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_'
                    || c == '-')) {
                return null;
            }
        }
        if (colon + 1 >= title.length()) {
            return null;
        }
        char after = title.charAt(colon + 1);
        return after == ' ' || after == '\t'
                ? name
                : null;
    }

    static String stripAffix(String name) {
        String cur = name;
        while (true) {
            if (cur.endsWith("_workspace-mcp") && cur.length() > "_workspace-mcp".length()) {
                cur = cur.substring(0, cur.length() - "_workspace-mcp".length());
                continue;
            }
            if (cur.startsWith("workspace-mcp_") && cur.length() > "workspace-mcp_".length()) {
                cur = cur.substring("workspace-mcp_".length());
                continue;
            }
            return cur;
        }
    }

    private static boolean nonEmpty(Object v) {
        return v instanceof String s && !s.isEmpty();
    }

    static String fromInput(String title, Object input) {
        if (!(input instanceof Map<?, ?> obj)) {
            return null;
        }
        if (nonEmpty(obj.get("CommandLine")) && nonEmpty(obj.get("Cwd"))) {
            return "run_command";
        }
        if (title.equals("Running client_view_file") && nonEmpty(obj.get("absolute_path"))) {
            return "client_view_file";
        }
        if ((title.equals("Run client_create_file?") || title.equals("Running client_create_file"))
                && nonEmpty(obj.get("target_file"))
                && obj.get("code_content") instanceof String) {
            return "client_create_file";
        }
        if (obj.get("command") instanceof String cmd && List.of("str_replace", "insert", "create").contains(cmd)) {
            return "str-replace-editor";
        }
        if (obj.containsKey("file_content") && nonEmpty(obj.get("path")) && obj.containsKey("instructions_reminder")) {
            return "save-file";
        }
        if (nonEmpty(obj.get("path")) && obj.containsKey("view_range")) {
            return "view";
        }
        if (obj.containsKey("information_request")) {
            return title.toLowerCase(Locale.ROOT).contains("conversation") ? "conversation-retrieval" : "codebase-retrieval";
        }
        if (obj.get("file_paths") instanceof List) {
            return "remove-files";
        }
        if (obj.get("input") instanceof String s && s.contains("*** Begin Patch")) {
            return "apply_patch";
        }
        if (nonEmpty(obj.get("filePath"))) {
            if (obj.containsKey("oldString") || obj.containsKey("newString")) {
                return "edit";
            }
            if (obj.containsKey("content")) {
                return "write";
            }
            return "read";
        }
        if (nonEmpty(obj.get("command"))
                && nonEmpty(obj.get("cwd"))
                && !obj.containsKey("wait")
                && !obj.containsKey("max_wait_seconds")) {
            return "bash";
        }
        if (nonEmpty(obj.get("url"))) {
            return "web-fetch";
        }
        return null;
    }

    /** {@code tool_kind_word}. */
    static String toolKindWord(String kind, String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        if (lower.startsWith("git") || lower.contains(" git ")) {
            return "git";
        }
        if (lower.contains("note")) {
            return "note";
        }
        if (lower.equals("codebase-retrieval") || lower.equals("conversation-retrieval")) {
            return "search";
        }
        return switch (kind) {
            case "read", "edit", "delete", "move" -> "file";
            case "search" -> "search";
            case "execute" -> "terminal";
            default -> "other";
        };
    }
}
