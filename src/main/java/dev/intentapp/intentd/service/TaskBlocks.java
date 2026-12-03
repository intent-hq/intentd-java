package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.List;

/**
 * The {@code @@@task} block parser, ported from intentd's {@code note_ops}
 * ({@code scan_blocks}, {@code parse_fence_header}, {@code
 * extract_task_blocks}). A block is {@code @@@task [attrs]\n# Title\nbody@@@};
 * the fence line may carry {@code key=}, {@code dependsOn=}, {@code
 * conflictsWith=} and {@code effort=}.
 */
final class TaskBlocks {
    private TaskBlocks() {}

    /** One parsed block: title, body and raw header attributes. */
    record Block(
            String title,
            String content,
            String key,
            List<String> dependsOn,
            List<String> conflictsWith,
            String effort,
            List<String> issues) {
        /** {@code task_block_label}. */
        String label() {
            return key == null ? "\"" + title + "\"" : "\"" + title + "\" (key=" + key + ")";
        }
    }

    /** Valid blocks, and the content with each replaced by a placeholder. */
    record Extracted(List<Block> blocks, String contentWithoutBlocks) {}

    private static final class Header {
        String key;
        String effort;
        List<String> dependsOn = List.of();
        List<String> conflictsWith = List.of();
        final List<String> issues = new ArrayList<>();
    }

    private record Scanned(int start, int end, Header header,
                           String body) {}

    private static boolean isJsSpace(char c) {
        return c == ' '
                || c == '\t'
                || c == '\n'
                || c == '\r'
                || c == 0x0B
                || c == 0x0C;
    }

    /** {@code has_task_blocks}: at least one fence-and-close pair. */
    static boolean hasBlocks(String content) {
        return !scan(content).isEmpty();
    }

    /** {@code match_h1}: the trimmed title of a single-{@code #} heading. */
    private static String matchH1(String line) {
        if (!line.startsWith("#") || line.startsWith("##")) {
            return null;
        }
        String rest = line.substring(1);
        int k = 0;
        while (k < rest.length() && isJsSpace(rest.charAt(k))) {
            k++;
        }
        if (k == 0 || k == rest.length()) {
            return null;
        }
        String title = SetContentRules.trimUnicode(rest.substring(k));
        return title.isEmpty() ? null : title;
    }

    /** {@code parse_task_block_content}: the first H1 is the title. */
    private static Block parseBody(String body, Header h) {
        String[] lines = body.replace("\r\n", "\n")
                             .replace('\r', '\n')
                             .split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String title = matchH1(lines[i]);
            if (title != null) {
                var rest = new StringBuilder();
                for (int j = i + 1; j < lines.length; j++) {
                    if (j > i + 1) {
                        rest.append('\n');
                    }
                    rest.append(lines[j]);
                }
                return new Block(title, SetContentRules.trimUnicode(rest.toString()), h.key, h.dependsOn, h.conflictsWith,
                        h.effort, List.copyOf(h.issues));
            }
        }
        return null;
    }

    /** Rust's {@code split_whitespace} (Unicode White_Space). */
    private static List<String> splitWhitespace(String s) {
        var out = new ArrayList<String>();
        int i = 0;
        while (i < s.length()) {
            while (i < s.length() && SetContentRules.isUnicodeWhiteSpace(s.codePointAt(i))) {
                i += Character.charCount(s.codePointAt(i));
            }
            int start = i;
            while (i < s.length() && !SetContentRules.isUnicodeWhiteSpace(s.codePointAt(i))) {
                i += Character.charCount(s.codePointAt(i));
            }
            if (i > start) {
                out.add(s.substring(start, i));
            }
        }
        return out;
    }

    /**
     * {@code parse_fence_header}: null when the text is not attribute-shaped
     * (then the line is not a fence).
     */
    private static Header parseHeader(String text) {
        var h = new Header();
        String trimmed = SetContentRules.trimUnicode(text);
        if (trimmed.isEmpty()) {
            return h;
        }
        List<String> tokens = splitWhitespace(trimmed);
        var attrs = new ArrayList<String>();
        for (int idx = 0; idx < tokens.size(); idx++) {
            var acc = new StringBuilder(tokens.get(idx));
            while (idx + 1 < tokens.size() && (acc.toString().endsWith(",") || tokens.get(idx + 1).startsWith(","))) {
                acc.append(tokens.get(++idx));
            }
            attrs.add(acc.toString());
        }
        var seen = new ArrayList<String>();
        for (String attr : attrs) {
            int eq = attr.indexOf('=');
            if (eq < 0) {
                return null;
            }
            String name = attr.substring(0, eq);
            String value = attr.substring(eq + 1);
            if (name.isEmpty() || !name.chars().allMatch(c -> c < 128 && Character.isLetterOrDigit(c))) {
                return null;
            }
            if (seen.contains(name)) {
                h.issues.add("duplicate attribute `" + name + "` (first occurrence kept)");
                continue;
            }
            seen.add(name);
            switch (name) {
                case "key" -> h.key = scalar(name, value, h.issues);
                case "effort" -> h.effort = scalar(name, value, h.issues);
                case "dependsOn" -> h.dependsOn = list(name, value, h.issues);
                case "conflictsWith" -> h.conflictsWith = list(name, value, h.issues);
                default -> h.issues.add("unknown attribute `" + name + "` on task block header");
            }
        }
        return h;
    }

    private static String scalar(String name, String value, List<String> issues) {
        if (value.isEmpty()) {
            issues.add("empty value for attribute `" + name + "`");
            return null;
        }
        if (value.contains(",") || value.contains("=")) {
            issues.add("malformed value `" + value + "` for attribute `" + name + "` (expected a single bare token; attributes are separated by whitespace)");
            return null;
        }
        return value;
    }

    private static List<String> list(String name, String value, List<String> issues) {
        var items = new ArrayList<String>();
        boolean any = false;
        for (String raw : value.split(",", -1)) {
            String item = SetContentRules.trimUnicode(raw);
            if (item.isEmpty()) {
                continue;
            }
            any = true;
            if (item.contains("=")) {
                issues.add("malformed item `" + item + "` in attribute `" + name + "` (attributes are separated by whitespace, not commas)");
            } else {
                items.add(item);
            }
        }
        if (!any) {
            issues.add("empty value for attribute `" + name + "`");
        }
        return List.copyOf(items);
    }

    /** {@code scan_blocks}. */
    private static List<Scanned> scan(String content) {
        final String fence = "@@@task";
        var out = new ArrayList<Scanned>();
        int i = 0;
        int pos;
        while ((pos = content.indexOf(fence, i)) >= 0) {
            int j = pos + fence.length();
            if (j < content.length() && content.charAt(j) == 's') {
                j++;
            }
            if (j < content.length() && " \t\r\n".indexOf(content.charAt(j)) < 0) {
                i = pos + fence.length();
                continue;
            }
            int lineEnd = content.indexOf('\n', j);
            if (lineEnd < 0) {
                i = pos + fence.length();
                continue;
            }
            String raw = content.substring(j, lineEnd);
            String headerText = raw.endsWith("\r") ? raw.substring(0, raw.length() - 1) : raw;
            Header header = headerText.indexOf('\r') >= 0 ? null : parseHeader(headerText);
            if (header == null) {
                i = pos + fence.length();
                continue;
            }
            int bodyStart = lineEnd + 1;
            int close = content.indexOf("@@@", bodyStart);
            if (close < 0) {
                break;
            }
            out.add(new Scanned(pos, close + 3, header, content.substring(bodyStart, close)));
            i = close + 3;
        }
        return out;
    }

    /**
     * {@code extract_task_blocks}: valid blocks become {@code <!--
     * task-block-placeholder-N -->}, invalid ones {@code <!--
     * invalid-task-block-removed -->}.
     */
    static Extracted extract(String content) {
        var blocks = new ArrayList<Block>();
        var out = new StringBuilder();
        int cursor = 0;
        for (Scanned s : scan(content)) {
            out.append(content, cursor, s.start());
            Block b = parseBody(s.body(), s.header());
            if (b != null) {
                out.append("<!-- task-block-placeholder-")
                   .append(blocks.size())
                   .append(" -->");
                blocks.add(b);
            } else {
                out.append("<!-- invalid-task-block-removed -->");
            }
            cursor = s.end();
        }
        out.append(content.substring(cursor));
        return new Extracted(blocks, out.toString());
    }
}
