package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * The pure rules of {@code note.setContent}, ported from intentd's {@code
 * note_ops.rs} ({@code normalize_set_content}, {@code validate_set_content})
 * and {@code note_write.rs} ({@code check_set_content_reduction}, {@code
 * check_content_base}).
 */
final class SetContentRules {
    private SetContentRules() {}

    /** How the text to persist was resolved, as intentd's merge trace names it. */
    enum Outcome {
        EXACT,
        MERGED,
        LWW_NO_BASE
    }

    /** The whitespace {@code note_ops::is_js_space_char} accepts. */
    private static boolean isJsSpace(int c) {
        return c == ' '
                || c == '\t'
                || c == '\n'
                || c == '\r'
                || c == 0x0B
                || c == 0x0C;
    }

    /** Rust's {@code char::is_whitespace}: the Unicode White_Space property. */
    private static boolean isUnicodeWhiteSpace(int c) {
        return (c >= 0x09 && c <= 0x0D)
                || c == 0x20
                || c == 0x85
                || c == 0xA0
                || c == 0x1680
                || (c >= 0x2000 && c <= 0x200A)
                || c == 0x2028
                || c == 0x2029
                || c == 0x202F
                || c == 0x205F
                || c == 0x3000;
    }

    /** Rust's {@code str::trim_start} (Unicode White_Space). */
    static String trimUnicodeStart(String s) {
        int i = 0;
        while (i < s.length() && isUnicodeWhiteSpace(s.codePointAt(i))) {
            i += Character.charCount(s.codePointAt(i));
        }
        return s.substring(i);
    }

    /** Rust's {@code str::trim} (Unicode White_Space). */
    static String trimUnicode(String s) {
        String t = trimUnicodeStart(s);
        int end = t.length();
        while (end > 0 && isUnicodeWhiteSpace(t.codePointBefore(end))) {
            end -= Character.charCount(t.codePointBefore(end));
        }
        return t.substring(0, end);
    }

    private static String removeFirstCodePoint(String s) {
        return s.isEmpty() ? s : s.substring(s.offsetByCodePoints(0, 1));
    }

    private static String removeLastCodePoint(String s) {
        return s.isEmpty() ? s : s.substring(0, s.offsetByCodePoints(s.length(), -1));
    }

    /**
     * {@code normalize_set_content}: strips one wrapping quote (a leading
     * {@code \"} loses only its backslash, as in intentd) and, for a one-line
     * {@code "key": value} payload, keeps the value.
     */
    static String normalize(String content) {
        String clean = content;
        if (clean.startsWith("\"") || clean.startsWith("\\\"")) {
            clean = removeFirstCodePoint(clean);
            if (clean.endsWith("\"") || clean.endsWith("\\\"")) {
                clean = removeLastCodePoint(clean);
            }
        }
        if (clean.contains("\": ") && !clean.contains("\n")) {
            String extracted = colonExtract(clean);
            if (extracted != null) {
                clean = extracted;
            }
        }
        return clean;
    }

    private static String colonExtract(String s) {
        int idx = s.indexOf(':');
        if (idx < 0) {
            return null;
        }
        int i = idx + 1;
        while (i < s.length() && isJsSpace(s.charAt(i))) {
            i++;
        }
        String rest = s.substring(i);
        if (rest.startsWith("\"")) {
            rest = rest.substring(1);
        }
        return rest.isEmpty() ? null : rest;
    }

    /**
     * {@code trim_note_edges}: drops trailing whitespace and leading blank
     * lines, keeping the first text line's indentation. {@code note.create}
     * applies it, like every agent and tool write.
     */
    static String trimNoteEdges(String content) {
        int end = content.length();
        while (end > 0) {
            int cp = content.codePointBefore(end);
            if (!isUnicodeWhiteSpace(cp)) {
                break;
            }
            end -= Character.charCount(cp);
        }
        String body = content.substring(0, end);
        int lead = 0;
        while (lead < body.length()) {
            int cp = body.codePointAt(lead);
            if (!isUnicodeWhiteSpace(cp)) {
                break;
            }
            lead += Character.charCount(cp);
        }
        int firstLine = body.lastIndexOf('\n', lead - 1) + 1;
        return body.substring(firstLine);
    }

    /**
     * {@code validate_set_content}: rejects truncated-looking or blank text
     * with {@code -32603}.
     */
    static void validate(String content) {
        if (content.codePointCount(0, content.length()) < 50 && !content.contains("\n") && content.endsWith("...")) {
            throw internal("Content appears to be truncated. Please provide the complete content.");
        }
        if (content.codePoints().allMatch(SetContentRules::isUnicodeWhiteSpace)) {
            throw internal("Content cannot be empty.");
        }
    }

    /**
     * {@code check_set_content_reduction}: an unconfirmed write more than 50 %
     * shorter than {@code baseline} (the writer's base when known, else the
     * stored text) fails with {@code -32603}.
     */
    static void checkReduction(String baseline, String incoming, boolean confirmReplacement) {
        if (baseline.isEmpty() || confirmReplacement) {
            return;
        }
        long oldLen = baseline.codePointCount(0, baseline.length());
        long newLen = incoming.codePointCount(0, incoming.length());
        double reduction = ((double) oldLen - newLen) / oldLen * 100.0;
        if (reduction > 50.0) {
            throw internal("⚠️ CONTENT REDUCTION DETECTED: Your new content ("
                    + newLen
                    + " chars) is "
                    + Math.round(reduction)
                    + "% shorter than the existing content ("
                    + oldLen
                    + " chars).\n\nThis will REPLACE the entire note. If you intended to:\n- ADD content: Use note.add instead\n- EDIT a section: Use note.edit instead\n- PROCEED with replacement: Call note.setContent again with confirmReplacement=true");
        }
    }

    /**
     * {@code check_content_base}: {@code baseContentBytes} must equal the UTF-8
     * size of the resolved base: the stored text on the exact path, the
     * snapshot on the merge path. The last-writer-wins path has no known base,
     * so a guarded write always fails there.
     */
    static void checkContentBase(long expected, Outcome outcome, String mergeBase,
            String current) {
        Long resolved = switch (outcome) {
            case EXACT -> (long) current.getBytes(StandardCharsets.UTF_8).length;
            case MERGED -> (long) mergeBase.getBytes(StandardCharsets.UTF_8).length;
            case LWW_NO_BASE -> null;
        };
        if (resolved != null && resolved == expected) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "content-base-mismatch");
        data.put("baseContentBytes", expected);
        data.put("resolvedBaseBytes", resolved);
        throw new RpcException(RpcException.INVALID_PARAMS, "Content base does not match the stored note; re-read the full note and retry.", data);
    }

    static RpcException internal(String message) {
        return new RpcException(RpcException.INTERNAL, message, null);
    }
}
