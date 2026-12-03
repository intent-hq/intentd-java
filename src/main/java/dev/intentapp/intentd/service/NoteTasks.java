package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code note.listTasks}: intentd's {@code note_ops::parse_tasks} (checkbox
 * rows) and {@code note_read_bounds::note_tasks_page} (paging, including a row
 * whose text alone overflows the budget). {@link NoteService} mirrors a linked
 * task note's {@code dependsOn} / {@code conflictsWith} / {@code
 * unmetDependsOn} onto its row.
 */
final class NoteTasks {
    static final int DEFAULT_LIMIT = 1_000;
    static final int MAX_LIMIT = 2_000;

    private NoteTasks() {}

    /**
     * One checkbox line; the relation lists are empty unless the linked task
     * note has them.
     */
    record Row(
            long lineNumber,
            String text,
            String status,
            String taskNoteId,
            List<String> dependsOn,
            List<String> conflictsWith,
            List<String> unmetDependsOn) {
        Row withRelations(TaskMeta task, Map<String, String> statusById) {
            return new Row(lineNumber, text, status, taskNoteId, task.dependsOn(),
                    task.conflictsWith(), task.unmet(statusById));
        }

        Map<String, Object> toWire(String servedText) {
            var m = new LinkedHashMap<String, Object>();
            m.put("lineNumber", lineNumber);
            m.put("text", servedText);
            m.put("status", status);
            m.put("taskNoteId", taskNoteId);
            m.put("linkedTaskNoteId", taskNoteId);
            if (!dependsOn.isEmpty()) {
                m.put("dependsOn", dependsOn);
            }
            if (!conflictsWith.isEmpty()) {
                m.put("conflictsWith", conflictsWith);
            }
            if (!unmetDependsOn.isEmpty()) {
                m.put("unmetDependsOn", unmetDependsOn);
            }
            return m;
        }
    }

    private static boolean isJsSpace(char c) {
        return c == ' '
                || c == '\t'
                || c == '\n'
                || c == '\r'
                || c == 0x0B
                || c == 0x0C;
    }

    /**
     * {@code parse_tasks}: every {@code - [ ] text} / {@code * [x] text} line,
     * numbered from 1.
     */
    static List<Row> parse(String content) {
        var rows = new ArrayList<Row>();
        String[] lines = content.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String[] match = matchTaskLine(lines[i]);
            if (match == null) {
                continue;
            }
            char checkbox = match[0].charAt(0);
            String taskText = match[1];
            String[] link = findTaskLink(taskText);
            String status = switch (checkbox) {
                case 'x', 'X' -> "done";
                case '/' -> "in-progress";
                default -> "todo";
            };
            String text = link != null ? link[0] : SetContentRules.trimUnicode(stripAgentComments(taskText));
            rows.add(
                    new Row(
                            i + 1,
                            text,
                            status,
                            link != null ? link[1] : null,
                            List.of(),
                            List.of(),
                            List.of()));
        }
        return rows;
    }

    /** {@code match_task_line}: {checkbox, rest}, or null. */
    private static String[] matchTaskLine(String line) {
        int i = 0;
        int n = line.length();
        while (i < n && isJsSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || (line.charAt(i) != '-' && line.charAt(i) != '*')) {
            return null;
        }
        i++;
        while (i < n && isJsSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || line.charAt(i) != '[') {
            return null;
        }
        i++;
        if (i >= n || " xX/".indexOf(line.charAt(i)) < 0) {
            return null;
        }
        char checkbox = line.charAt(i++);
        if (i >= n || line.charAt(i) != ']') {
            return null;
        }
        i++;
        while (i < n && isJsSpace(line.charAt(i))) {
            i++;
        }
        String rest = line.substring(i);
        return rest.isEmpty() ? null : new String[] {String.valueOf(checkbox), rest};
    }

    /**
     * {@code find_task_link}: the first {@code
     * [label](intent://local/task/<id>)} as {label, id}.
     */
    static String[] findTaskLinkPublic(String s) {
        return findTaskLink(s);
    }

    private static String[] findTaskLink(String s) {
        final String prefix = "](intent://local/task/";
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) != '[') {
                continue;
            }
            int labelStart = i + 1;
            int j = labelStart;
            while (j < s.length() && s.charAt(j) != ']') {
                j++;
            }
            if (j < s.length() && j > labelStart && s.startsWith(prefix, j)) {
                int idStart = j + prefix.length();
                int close = s.indexOf(')', idStart);
                if (close > idStart) {
                    return new String[] {s.substring(labelStart, j), s.substring(idStart, close)};
                }
            }
        }
        return null;
    }

    /**
     * {@code strip_agent_comments}: drops {@code <!--agent:...-->} comments
     * with a non-empty, {@code >}-free body.
     */
    private static String stripAgentComments(String s) {
        final String open = "<!--agent:";
        var out = new StringBuilder();
        String rest = s;
        int start;
        while ((start = rest.indexOf(open)) >= 0) {
            out.append(rest, 0, start);
            String after = rest.substring(start + open.length());
            int gt = after.indexOf("-->");
            if (gt >= 0) {
                String inner = after.substring(0, gt);
                if (!inner.isEmpty() && !inner.contains(">")) {
                    rest = after.substring(gt + 3);
                    continue;
                }
            }
            out.append(open);
            rest = after;
        }
        return out.append(rest).toString();
    }

    /** The JSON-escaped size of one code point, as serde_json writes it. */
    private static int escapedLen(int cp) {
        if (cp == '"'
                || cp == '\\'
                || cp == '\n'
                || cp == '\r'
                || cp == '\t'
                || cp == '\b'
                || cp == '\f') {
            return 2;
        }
        if (cp < 0x20) {
            return 6;
        }
        return cp < 0x80
                ? 1
                : cp < 0x800
                        ? 2
                        : cp < 0x10000 ? 3 : 4;
    }

    /**
     * {@code escaped_prefix}: the longest prefix whose escaped size fits {@code
     * budget}.
     */
    private static String escapedPrefix(String s, long budget) {
        long used = 0;
        int i = 0;
        while (i < s.length()) {
            int cp = s.codePointAt(i);
            int cost = escapedLen(cp);
            if (used + cost > budget) {
                break;
            }
            used += cost;
            i += Character.charCount(cp);
        }
        return s.substring(0, i);
    }

    /**
     * Rust's {@code usize::from_str}: ASCII digits with an optional leading
     * {@code +}, else -1.
     */
    private static long parseUsize(String s) {
        String digits = s.startsWith("+") ? s.substring(1) : s;
        if (digits.isEmpty() || !digits.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return -1;
        }
        try {
            return Long.parseLong(digits);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static int utf8Len(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * {@code note_tasks_page}: one page of rows and its {@code nextToken} (null
     * on the last page).
     */
    static Map<String, Object> page(List<Row> rows, String workspaceId, String noteId,
            int limit, String nextToken, long budget) {
        String scope = "note.listTasks:" + workspaceId + ":" + noteId;
        int start = 0;
        int textOffset = 0;
        if (nextToken != null) {
            String key = NoteReadBounds.parsePageToken(nextToken, scope)[0];
            int at = key.indexOf('@');
            if (at >= 0) {
                long line = parseUsize(key.substring(0, at));
                long offset = parseUsize(key.substring(at + 1));
                int idx = -1;
                for (int k = 0;
                     k < rows.size() && line >= 0;
                     k++) {
                    if (rows.get(k).lineNumber() == line) {
                        idx = k;
                        break;
                    }
                }
                if (offset < 0 || idx < 0) {
                    throw RpcException.invalidParams("invalid nextToken");
                }
                byte[] text = rows.get(idx)
                                  .text()
                                  .getBytes(StandardCharsets.UTF_8);
                if (offset == 0 || offset >= text.length || (text[(int) offset] & 0xC0) == 0x80) {
                    throw RpcException.invalidParams("invalid nextToken");
                }
                start = idx;
                textOffset = (int) offset;
            } else {
                long after = parseUsize(key);
                if (after < 0) {
                    throw RpcException.invalidParams("invalid nextToken");
                }
                while (start < rows.size() && rows.get(start).lineNumber() <= after) {
                    start++;
                }
            }
        }
        var out = new ArrayList<Object>();
        String next = null;
        long used = 2;
        for (int idx = start; idx < rows.size(); idx++) {
            Row r = rows.get(idx);
            if (out.size() >= limit) {
                next = NoteReadBounds.pageToken(scope, Long.toString(rows.get(idx - 1).lineNumber()),
                        "line");
                break;
            }
            int offset = textOffset;
            textOffset = 0;
            byte[] full = r.text().getBytes(StandardCharsets.UTF_8);
            String rest = new String(full, offset, full.length - offset, StandardCharsets.UTF_8);
            Map<String, Object> value = r.toWire(rest);
            if (offset > 0) {
                value.put("textOffset", (long) offset);
            }
            long cost = NoteReadBounds.jsonLen(value) + 1;
            if (used + cost <= budget) {
                used += cost;
                out.add(value);
                continue;
            }
            if (!out.isEmpty()) {
                next = NoteReadBounds.pageToken(scope, Long.toString(rows.get(idx - 1).lineNumber()),
                        "line");
                break;
            }
            // The first row alone overflows: serve a prefix of its text and resume inside it.
            Map<String, Object> shell = r.toWire("");
            shell.put("textTruncated", true);
            if (offset > 0) {
                shell.put("textOffset", (long) offset);
            }
            long room = Math.max(0, budget - (used + 1 + NoteReadBounds.jsonLen(shell)));
            String cut = escapedPrefix(rest, room);
            if (cut.isEmpty() && !rest.isEmpty()) {
                cut = rest.substring(0, rest.offsetByCodePoints(0, 1));
            }
            shell.put("text", cut);
            if (cut.length() == rest.length()) {
                NoteReadBounds.swapRemove(shell, "textTruncated");
            }
            out.add(shell);
            if (cut.length() == rest.length()) {
                next = idx + 1 < rows.size() ? NoteReadBounds.pageToken(scope, Long.toString(r.lineNumber()), "line") : null;
            } else {
                next = NoteReadBounds.pageToken(scope, r.lineNumber() + "@" + (offset + utf8Len(cut)), "line");
            }
            break;
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("tasks", out);
        result.put("nextToken", next);
        return result;
    }
}
