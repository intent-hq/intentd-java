package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;

/**
 * Text helpers for terminal and script output: intentd's {@code
 * intent_core::ansi::strip_ansi} and the line pages of {@code
 * pagination.rs} ({@code paginate_text_lines}, {@code tail_within_json_bytes}).
 */
final class TerminalText {
    private TerminalText() {}

    static final int OUTPUT_TAIL_MAX_JSON_BYTES = 480_000;
    static final int DEFAULT_PAGE_LIMIT = 50;
    static final int MAX_PAGE_LIMIT = 200;

    // ---- ANSI ---------------------------------------------------------------------------------

    private static final char ESC = 0x1b;
    private static final char BEL = 0x07;

    /**
     * {@code strip_ansi}: escape sequences and control characters out; tab, LF,
     * CR kept.
     */
    static String stripAnsi(String input) {
        var out = new StringBuilder(input.length());
        int kept = 0;
        int i = 0;
        while (i < input.length()) {
            char c = input.charAt(i);
            int skipTo;
            if (c == ESC) {
                skipTo = escapeEnd(input, i);
            } else if (c == '\t' || c == '\n' || c == '\r') {
                i++;
                continue;
            } else if (c <= 0x1f
                    || c == 0x7f
                    || (c >= 0x80 && c <= 0x9f)) {
                skipTo = i + 1;
            } else {
                i++;
                continue;
            }
            out.append(input, kept, i);
            i = skipTo;
            kept = i;
        }
        out.append(input, kept, input.length());
        return out.toString();
    }

    private static int at(String s, int i) {
        return i < s.length() ? s.charAt(i) : -1;
    }

    private static int escapeEnd(String s, int start) {
        int next = at(s, start + 1);
        if (next < 0) {
            return s.length();
        }
        if (next == '[') {
            return csiEnd(s, start + 2);
        }
        if (next == ']'
                || next == 'P'
                || next == 'X'
                || next == '^'
                || next == '_') {
            return stringSequenceEnd(s, start + 2);
        }
        if (next >= 0x20 && next <= 0x2f) {
            int j = start + 2;
            while (at(s, j) >= 0x20 && at(s, j) <= 0x2f) {
                j++;
            }
            int b = at(s, j);
            if (b < 0) {
                return s.length();
            }
            return b >= 0x30 && b <= 0x7e
                    ? j + 1
                    : j;
        }
        if (next >= 0x30 && next <= 0x7e) {
            return start + 2;
        }
        return start + 1;
    }

    private static int csiEnd(String s, int from) {
        int j = from;
        while (at(s, j) >= 0x20 && at(s, j) <= 0x3f) {
            j++;
        }
        int b = at(s, j);
        if (b < 0) {
            return s.length();
        }
        return b >= 0x40 && b <= 0x7e
                ? j + 1
                : j;
    }

    private static int stringSequenceEnd(String s, int from) {
        int firstNewline = -1;
        int j = from;
        while (j < s.length()) {
            char c = s.charAt(j);
            if (c == BEL) {
                return j + 1;
            }
            if (c == ESC && at(s, j + 1) == '\\') {
                return j + 2;
            }
            if (c == ESC) {
                break;
            }
            if (c == '\n' && firstNewline < 0) {
                firstNewline = j;
            }
            j++;
        }
        return firstNewline >= 0 ? firstNewline : j;
    }

    // ---- JSON-size bounds ---------------------------------------------------------------------

    /** {@code json_escaped_len} of one code point. */
    static int jsonEscapedLen(int cp) {
        return switch (cp) {
            case '"', '\\', '\n', '\r', '\t', '\b', '\f' ->
                    2;
            default ->
                    cp < 0x20
                            ? 6
                            : cp < 0x80
                                    ? 1
                                    : cp < 0x800
                                            ? 2
                                            : cp < 0x10000 ? 3 : 4;
        };
    }

    record Tail(String text, boolean cut) {}

    /**
     * {@code tail_within_json_bytes}: the longest suffix whose JSON-escaped size
     * fits {@code budget}, cut back to a line start when it was cut.
     */
    static Tail tailWithinJsonBytes(String text, int budget) {
        long used = 0;
        int start = text.length();
        int i = text.length();
        while (i > 0) {
            int cp = text.codePointBefore(i);
            int ci = i - Character.charCount(cp);
            int len = jsonEscapedLen(cp);
            if (used + len > budget) {
                String kept = text.substring(start);
                if (cp == '\n') {
                    return new Tail(kept, true);
                }
                int n = kept.indexOf('\n');
                return new Tail(n >= 0 && n + 1 < kept.length()
                        ? kept.substring(n + 1)
                        : kept,
                        true);
            }
            used += len;
            start = ci;
            i = ci;
        }
        return new Tail(text, false);
    }

    // ---- line pages ---------------------------------------------------------------------------

    static String encodeToken(Map<String, Object> cursor) {
        return Base64.getEncoder()
                .withoutPadding()
                .encodeToString(Json.write(cursor).getBytes(StandardCharsets.UTF_8));
    }

    static Map<?, ?> decodeToken(String token) {
        try {
            byte[] bytes = Base64.getDecoder().decode(token.endsWith("=") ? "!" : token);
            return Json.parse(new String(bytes, StandardCharsets.UTF_8)) instanceof Map<?, ?> m ? m : null;
        } catch (IllegalArgumentException | ParseException e) {
            return null;
        }
    }

    static int clampLimit(Long limit) {
        return limit == null ? DEFAULT_PAGE_LIMIT : (int) Math.clamp(limit, 1, MAX_PAGE_LIMIT);
    }

    record Window(int start, int end, String nextToken) {}

    /**
     * {@code page_window}: newest-first pages of a list, continued by {@code
     * {b: start}}.
     */
    static Window pageWindow(int len, Long limit, String token) {
        int lim = clampLimit(limit);
        int end = len;
        if (token != null
                && decodeToken(token) instanceof Map<?, ?> m
                && m.get("b") instanceof Long b
                && b >= 0) {
            end = (int) Math.min(b, len);
        }
        int start = Math.max(0, end - lim);
        return new Window(start, end,
                start > 0 ? encodeToken(Map.of("b", (long) start)) : null);
    }

    private static int utf8Len(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * The prefix of {@code s} of at most {@code bytes} UTF-8 bytes, on a char
     * boundary.
     */
    private static String utf8Prefix(String s, int bytes) {
        int used = 0;
        int i = 0;
        while (i < s.length()) {
            int cp = s.codePointAt(i);
            int len = cp < 0x80
                    ? 1
                    : cp < 0x800
                            ? 2
                            : cp < 0x10000 ? 3 : 4;
            if (used + len > bytes) {
                break;
            }
            used += len;
            i += Character.charCount(cp);
        }
        return s.substring(0, i);
    }

    /**
     * {@code paginate_text_lines}: newest-first pages of lines ({@code
     * items}, {@code nextToken}), bounded to the reply size; a line too
     * long for one page continues on the next ({@code lineContinues}).
     */
    static Map<String, Object> paginateTextLines(String text, Long limit, String token) {
        var lines = new ArrayList<>(List.of(text.split("\n", -1)));
        while (!lines.isEmpty() && SetContentRules.trimUnicode(lines.getLast()).isEmpty()) {
            lines.removeLast();
        }
        Window win = pageWindow(lines.size(), limit, token);
        Integer cut = null;
        if (token != null
                && decodeToken(token) instanceof Map<?, ?> m
                && m.get("b") instanceof Long b
                && m.get("c") instanceof Long c
                && b == win.end()
                && win.end() > win.start()
                && c >= 0) {
            cut = (int) (long) c;
        }
        var window = new ArrayList<>(lines.subList(win.start(), win.end()));
        if (cut != null && !window.isEmpty()) {
            window.set(window.size() - 1, utf8Prefix(window.getLast(), cut));
        }
        return boundTextPage(window, win.start(), win.nextToken());
    }

    /** {@code bound_text_page}. */
    static Map<String, Object> boundTextPage(List<String> window, int start, String nextToken) {
        var items = new ArrayList<Object>();
        long used = 0;
        int firstKept = start + window.size();
        int[] resume = null;
        for (int i = window.size() - 1; i >= 0; i--) {
            String line = window.get(i);
            long len = line.codePoints()
                           .map(TerminalText::jsonEscapedLen)
                           .asLongStream()
                           .sum()
                    + 3;
            if (used + len > OUTPUT_TAIL_MAX_JSON_BYTES) {
                if (items.isEmpty()) {
                    String tail = tailWithinJsonBytes(line, OUTPUT_TAIL_MAX_JSON_BYTES - 3).text();
                    items.add(tail);
                    resume = new int[] {firstKept, utf8Len(line) - utf8Len(tail)};
                }
                break;
            }
            used += len;
            items.add(line);
            firstKept--;
        }
        String token;
        if (resume != null) {
            var cursor = new LinkedHashMap<String, Object>();
            cursor.put("b", (long) resume[0]);
            cursor.put("c", (long) resume[1]);
            token = encodeToken(cursor);
        } else if (firstKept > start) {
            token = encodeToken(Map.of("b", (long) firstKept));
        } else {
            token = nextToken;
        }
        var page = new LinkedHashMap<String, Object>();
        page.put("items", items);
        page.put("nextToken", token);
        if (resume != null) {
            page.put("lineContinues", true);
        }
        return page;
    }
}
