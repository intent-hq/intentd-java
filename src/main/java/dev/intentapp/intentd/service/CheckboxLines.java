package dev.intentapp.intentd.service;

/**
 * The checkbox-line helpers behind {@code task.updateStatus} and {@code
 * task.update}, ported from intentd's {@code note_ops}: only {@code -} bullets
 * and the {@code [ ]} / {@code [x]} / {@code [/]} markers count here (unlike
 * {@code note.listTasks}, which also takes {@code *} and {@code [X]}).
 */
final class CheckboxLines {
    private CheckboxLines() {}

    /** One line rewrite by {@link #applyLineUpdate}. */
    record LineUpdate(String content, String previousText, String newText,
                      String statusWord) {}

    /** {@code checkbox_for}: a status word's marker, or null. */
    static String checkboxFor(String word) {
        return switch (word) {
            case "todo" -> "[ ]";
            case "in-progress" -> "[/]";
            case "done" -> "[x]";
            default -> null;
        };
    }

    /** {@code status_word_for_task_status}. */
    static String statusWordFor(String taskStatus) {
        return switch (taskStatus) {
            case "complete" -> "done";
            case "in_progress" -> "in-progress";
            default -> "todo";
        };
    }

    private static String wordFromMarker(char c) {
        return switch (c) {
            case 'x' -> "done";
            case '/' -> "in-progress";
            default -> "todo";
        };
    }

    private static boolean isLineSpace(char c) {
        return c == ' '
                || c == '\t'
                || c == 0x0B
                || c == 0x0C;
    }

    /**
     * {@code parse_dash_checkbox}: {box start, index after the box, marker},
     * or null.
     */
    static int[] parse(String line) {
        int i = 0;
        int n = line.length();
        while (i < n && isLineSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || line.charAt(i) != '-') {
            return null;
        }
        i++;
        while (i < n && isLineSpace(line.charAt(i))) {
            i++;
        }
        if (i >= n || line.charAt(i) != '[') {
            return null;
        }
        int boxStart = i++;
        if (i >= n) {
            return null;
        }
        char cb = line.charAt(i);
        if (cb != ' ' && cb != 'x' && cb != '/') {
            return null;
        }
        i++;
        if (i >= n || line.charAt(i) != ']') {
            return null;
        }
        return new int[] {boxStart, i + 1, cb};
    }

    /**
     * {@code linked_task_for_text}: the task id linked by the line {@code
     * task.updateStatus} would rewrite (exact text, else link label, else
     * containment), or null.
     */
    static String linkedTaskForText(String content, String taskText) {
        String normalized = SetContentRules.trimUnicode(taskText);
        String[] lines = content.split("\n", -1);
        String hit = null;
        int after = 0;
        for (String line : lines) {
            int[] box = parse(line);
            if (box != null && SetContentRules.trimUnicode(line.substring(box[1])).equals(normalized)) {
                hit = line;
                after = box[1];
                break;
            }
        }
        if (hit == null) {
            for (String line : lines) {
                int[] box = parse(line);
                String[] link = box == null ? null : NoteTasks.findTaskLinkPublic(line.substring(box[1]));
                if (link != null && SetContentRules.trimUnicode(link[0]).equals(normalized)) {
                    hit = line;
                    after = box[1];
                    break;
                }
            }
        }
        if (hit == null) {
            for (String line : lines) {
                int[] box = parse(line);
                if (box != null && line.contains(normalized)) {
                    hit = line;
                    after = box[1];
                    break;
                }
            }
        }
        if (hit == null) {
            return null;
        }
        String[] link = NoteTasks.findTaskLinkPublic(hit.substring(after));
        return link == null ? null : link[1];
    }

    /**
     * {@code linked_task_at_line}: the task id linked by checkbox line {@code
     * line} (1-based), or null.
     */
    static String linkedTaskAtLine(String content, long line) {
        String[] lines = content.split("\n", -1);
        if (line < 1 || line > lines.length) {
            return null;
        }
        String current = lines[(int) (line - 1)];
        int[] box = parse(current);
        if (box == null) {
            return null;
        }
        String[] link = NoteTasks.findTaskLinkPublic(current.substring(box[1]));
        return link == null ? null : link[1];
    }

    /**
     * {@code apply_task_status}: every exact-text line gets {@code checkbox};
     * else the first line containing the text; else {@code -32603}.
     */
    static String applyStatus(String content, String taskText, String checkbox) {
        String normalized = SetContentRules.trimUnicode(taskText);
        String[] lines = content.split("\n", -1);
        String[] out = lines.clone();
        boolean found = false;
        for (int i = 0; i < lines.length; i++) {
            int[] box = parse(lines[i]);
            if (box != null && SetContentRules.trimUnicode(lines[i].substring(box[1])).equals(normalized)) {
                found = true;
                out[i] = lines[i].substring(0, box[0]) + checkbox + lines[i].substring(box[1]);
            }
        }
        if (found) {
            return String.join("\n", out);
        }
        for (int i = 0; i < lines.length; i++) {
            int[] box = parse(lines[i]);
            if (box != null && lines[i].contains(normalized)) {
                out[i] = lines[i].substring(0, box[0]) + checkbox + lines[i].substring(box[1]);
                return String.join("\n", out);
            }
        }
        throw SetContentRules.internal("Task not found: \"" + normalized + "\". Make sure the task text matches exactly.");
    }

    /**
     * {@code apply_task_line_update}: rewrite line {@code line} (1-based, at
     * least 1) as {@code <prefix><marker> <text>}, checking {@code expected}.
     */
    static LineUpdate applyLineUpdate(String content, long line, String text,
            String status, String expected) {
        String[] lines = content.split("\n", -1);
        if (line > lines.length) {
            throw SetContentRules.internal("Line " + line + " does not exist. Note has " + lines.length + " lines.");
        }
        int index = (int) (line - 1);
        String current = lines[index];
        int[] box = parse(current);
        if (box == null) {
            int count = current.codePointCount(0, current.length());
            String trunc = count > 50 ? current.substring(0, current.offsetByCodePoints(0, 50)) : current;
            throw SetContentRules.internal("Line "
                    + line
                    + " is not a task. Expected format: \"- [ ] task text\". Found: \""
                    + trunc
                    + (count > 50 ? "..." : "")
                    + "\"");
        }
        String prefix = current.substring(0, box[0]);
        String currentText = SetContentRules.trimUnicodeStart(current.substring(box[1]));
        if (expected != null) {
            String want = SetContentRules.trimUnicode(expected);
            String actual = SetContentRules.trimUnicode(currentText);
            if (!want.equals(actual)) {
                throw SetContentRules.internal("Conflict detected: Task content has changed.\nExpected: \"" + want + "\"\nActual: \"" + actual + "\"\nAnother agent may have modified this task. Please re-read the note and try again.");
            }
        }
        String next = status != null ? status : wordFromMarker((char) box[2]);
        String checkbox = checkboxFor(next);
        if (checkbox == null) {
            throw SetContentRules.internal("Status must be 'todo', 'in-progress', or 'done'");
        }
        String finalText = text != null ? SetContentRules.trimUnicode(text) : currentText;
        lines[index] = prefix + checkbox + " " + finalText;
        return new LineUpdate(String.join("\n", lines), currentText, finalText, next);
    }
}
