package dev.intentapp.intentd.config;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * A TOML document that keeps its text: {@link #values()} parses it into nested
 * maps, and {@link #set} / {@link #remove} edit one dotted key in place the way
 * intentd's {@code toml_edit} {@code doc_set} / {@code doc_remove} do — an
 * existing key keeps its line and the comments above it, a new key goes at the
 * end of its table, a missing table is added with a {@code [a.b]} header.
 * Values are strings, {@code Long}, {@code Double}, {@code Boolean}, lists and
 * maps; dates and times are kept as strings.
 */
public final class Toml {
    /** A parse failure, with its 1-based line. */
    public static final class ParseException extends RuntimeException {
        ParseException(int line, String message) {
            super("TOML parse error at line " + line + ": " + message);
        }
    }

    /** One {@code key = value} entry: its full path and its line span (inclusive). */
    private record Entry(List<String> path, int start, int end,
                         String keyText, boolean inlineParent) {}

    /** One {@code [table]} header and the line it is on. */
    private record Header(List<String> path, int line, boolean arrayTable) {}

    private final List<String> lines;
    private Map<String, Object> values;
    private List<Entry> entries;
    private List<Header> headers;

    public Toml(String text) {
        lines = new ArrayList<>(List.of(text.split("\n", -1)));
        if (lines.size() > 1 && lines.getLast().isEmpty()) {
            lines.removeLast();
        } else if (lines.size() == 1 && lines.getFirst().isEmpty()) {
            lines.clear();
        }
        reparse();
    }

    public String text() {
        return lines.isEmpty() ? "" : String.join("\n", lines) + "\n";
    }

    /** The parsed document. */
    public Map<String, Object> values() {
        return values;
    }

    /** The value at a dotted path, or null. */
    public Object get(String dotted) {
        Object cur = values;
        for (String seg : dotted.split("\\.", -1)) {
            if (!(cur instanceof Map<?, ?> m) || !m.containsKey(seg)) {
                return null;
            }
            cur = m.get(seg);
        }
        return cur;
    }

    // ---- editing ---------------------------------------------------------------------------

    /** {@code doc_set}: a null value removes the key. */
    public void set(String dotted, Object value) {
        if (value == null) {
            remove(dotted);
            return;
        }
        List<String> path = List.of(dotted.split("\\.", -1));
        List<String> parent = path.subList(0, path.size() - 1);
        String rendered = render(value);
        for (Entry e : entries) {
            if (e.path().equals(path) && !e.inlineParent()) {
                String first = lines.get(e.start());
                int eq = keyEnd(first);
                String head = first.substring(0, eq + 1);
                for (int i = e.end();
                     i > e.start();
                     i--) {
                    lines.remove(i);
                }
                lines.set(e.start(), head + " " + rendered);
                reparse();
                return;
            }
        }
        // A parent held as an inline table (or an inline-table entry): rewrite that entry's value.
        for (int depth = parent.size();
             depth >= 1;
             depth--) {
            List<String> owner = path.subList(0, depth);
            for (Entry e : entries) {
                if (e.path().equals(owner) && get(String.join(".", owner)) instanceof Map<?, ?>) {
                    @SuppressWarnings("unchecked")
                    var copy = deepCopy((Map<String, Object>) get(String.join(".", owner)));
                    putPath(copy, path.subList(depth, path.size()), value);
                    set(String.join(".", owner), copy);
                    return;
                }
            }
        }
        // A parent made of dotted keys in an enclosing section: add another dotted key there.
        Entry dottedEntry = null;
        List<String> dottedSection = null;
        for (Entry e : entries) {
            List<String> sec = sectionPath(e.start());
            if (!e.inlineParent()
                    && e.path().size() > parent.size()
                    && e.path()
                        .subList(0, parent.size())
                        .equals(parent)
                    && sec.size() < parent.size()
                    && parent.subList(0, sec.size()).equals(sec)) {
                dottedEntry = e;
                dottedSection = sec;
            }
        }
        if (dottedEntry != null) {
            String key = String.join(".",
                    path.subList(dottedSection.size(), path.size())
                        .stream()
                        .map(Toml::renderKey)
                        .toList());
            lines.add(dottedEntry.end() + 1, key + " = " + rendered);
            reparse();
            return;
        }
        String line = renderKey(path.getLast()) + " = " + rendered;
        Header table = null;
        for (Header h : headers) {
            if (!h.arrayTable() && h.path().equals(parent)) {
                table = h;
            }
        }
        if (parent.isEmpty() || table != null) {
            int start = parent.isEmpty() ? -1 : table.line();
            int insertAt = start + 1;
            for (Entry e : entries) {
                if (e.start() > start && sectionStart(e.start()) == start) {
                    insertAt = Math.max(insertAt, e.end() + 1);
                }
            }
            lines.add(insertAt, line);
        } else {
            // A missing table: before its first sub-table header if one exists, else at the end.
            int at = lines.size();
            for (Header h : headers) {
                if (h.path().size() > parent.size() && h.path()
                        .subList(0, parent.size())
                        .equals(parent)) {
                    at = h.line();
                    break;
                }
            }
            var block = new ArrayList<String>();
            if (at > 0 && !lines.get(at - 1).isBlank() && at == lines.size()) {
                block.add("");
            }
            block.add("[" + String.join(".",
                    parent.stream()
                          .map(Toml::renderKey)
                          .toList())
                    + "]");
            block.add(line);
            if (at < lines.size()) {
                block.add("");
            }
            lines.addAll(at, block);
        }
        reparse();
    }

    /**
     * {@code doc_remove}: the key, and the blank and comment lines above it
     * (toml_edit keeps those as the key's decor).
     */
    public void remove(String dotted) {
        List<String> path = List.of(dotted.split("\\.", -1));
        for (Entry e : entries) {
            if (e.path().equals(path) && !e.inlineParent()) {
                int from = e.start();
                while (from > 0
                        && isDecor(lines.get(from - 1))
                        && sectionStart(from - 1) == sectionStart(e.start())
                        && from - 1 != sectionStart(e.start())) {
                    from--;
                }
                for (int i = e.end();
                     i >= from;
                     i--) {
                    lines.remove(i);
                }
                reparse();
                return;
            }
        }
        for (int depth = path.size() - 1; depth >= 1; depth--) {
            List<String> owner = path.subList(0, depth);
            for (Entry e : entries) {
                if (e.path().equals(owner) && get(String.join(".", owner)) instanceof Map<?, ?>) {
                    @SuppressWarnings("unchecked")
                    var copy = deepCopy((Map<String, Object>) get(String.join(".", owner)));
                    Map<String, Object> cur = copy;
                    for (String seg : path.subList(depth, path.size() - 1)) {
                        if (!(cur.get(seg) instanceof Map<?, ?>)) {
                            return;
                        }
                        @SuppressWarnings("unchecked")
                        var next = (Map<String, Object>) cur.get(seg);
                        cur = next;
                    }
                    if (cur.remove(path.getLast()) != null) {
                        set(String.join(".", owner), copy);
                    }
                    return;
                }
            }
        }
    }

    private static boolean isDecor(String line) {
        String t = line.strip();
        return t.isEmpty() || t.startsWith("#");
    }

    /** The table path of the section holding {@code line} (empty for the root). */
    private List<String> sectionPath(int line) {
        List<String> owner = List.of();
        for (Header h : headers) {
            if (h.line() <= line) {
                owner = h.path();
            }
        }
        return owner;
    }

    /** The header line owning {@code line}, or -1 for the root section. */
    private int sectionStart(int line) {
        int owner = -1;
        for (Header h : headers) {
            if (h.line() <= line) {
                owner = h.line();
            }
        }
        return owner;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> deepCopy(Map<String, Object> m) {
        var out = new LinkedHashMap<String, Object>();
        m.forEach((k, v) -> out.put(k, v instanceof Map<?, ?> mm ? deepCopy((Map<String, Object>) mm) : v));
        return out;
    }

    @SuppressWarnings("unchecked")
    private static void putPath(Map<String, Object> m, List<String> path, Object value) {
        Map<String, Object> cur = m;
        for (String seg : path.subList(0, path.size() - 1)) {
            cur = (Map<String, Object>) cur.computeIfAbsent(seg, k -> new LinkedHashMap<String, Object>());
        }
        cur.put(path.getLast(), value);
    }

    // ---- rendering (toml_edit's default formatting) ----------------------------------------

    private static boolean isBare(String key) {
        return !key.isEmpty() && key.chars().allMatch(c ->
                (c >= 'A' && c <= 'Z')
                        || (c >= 'a' && c <= 'z')
                        || (c >= '0' && c <= '9')
                        || c == '_'
                        || c == '-');
    }

    static String renderKey(String key) {
        return isBare(key) ? key : renderString(key);
    }

    static String renderString(String s) {
        boolean control = s.chars().anyMatch(c -> (c < 0x20 && c != '\t') || c == 0x7F);
        if (!control
                && (s.indexOf('"') >= 0 || s.indexOf('\\') >= 0)
                && s.indexOf('\'') < 0) {
            return "'" + s + "'";
        }
        var out = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20 || c == 0x7F) {
                        out.append(String.format("\\u%04X", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }

    @SuppressWarnings("unchecked")
    static String render(Object value) {
        return switch (value) {
            case String s -> renderString(s);
            case Boolean b -> b.toString();
            case Long l -> l.toString();
            case Integer i -> i.toString();
            case Double d -> renderFloat(d);
            case List<?> list -> list.isEmpty() ? "[]" : "[" + String.join(", ",
                    list.stream()
                        .map(Toml::render)
                        .toList())
                    + "]";
            case Map<?, ?> map -> {
                if (map.isEmpty()) {
                    yield "{}";
                }
                var parts = new ArrayList<String>();
                ((Map<String, Object>) map).forEach((k, v) -> parts.add(renderKey(k) + " = " + render(v)));
                yield "{ " + String.join(", ", parts) + " }";
            }
            default -> throw new IllegalArgumentException("cannot encode " + value + " in TOML");
        };
    }

    static String renderFloat(double d) {
        if (Double.isNaN(d)) {
            return "nan";
        }
        if (Double.isInfinite(d)) {
            return d > 0 ? "inf" : "-inf";
        }
        String plain = rustDisplay(d);
        return plain.contains(".") ? plain : plain + ".0";
    }

    /**
     * Rust's {@code f64} Display: the shortest round-trip digits, never an
     * exponent.
     */
    public static String rustDisplay(double d) {
        if (d == 0) {
            return (1 / d < 0) ? "-0" : "0";
        }
        return (d < 0 ? "-" : "") + Json.shortest(Math.abs(d)).toPlainString();
    }

    /**
     * Rust's {@code str} Debug: quoted; {@code \0 \t \r \n \\ \"} escaped;
     * non-printable characters (control, format, private use, unassigned,
     * separators other than space) and grapheme extenders as a backslash, "u"
     * and the hex code point in braces.
     */
    private static final int[] OTHER_GRAPHEME_EXTEND = {
        0x09BE,
        0x09D7,
        0x0B3E,
        0x0B57,
        0x0BBE,
        0x0BD7,
        0x0CC0,
        0x0CC2,
        0x0CC7,
        0x0CC8,
        0x0CCA,
        0x0CCB,
        0x0CD5,
        0x0CD6,
        0x0D3E,
        0x0D57,
        0x0DCF,
        0x0DDF,
        0x1715,
        0x1734,
        0x1B35,
        0x1B3B,
        0x1B3D,
        0x1B43,
        0x1B44,
        0x1BAA,
        0x1BF2,
        0x1BF3,
        0x200C,
        0x302E,
        0x302F,
        0xA953,
        0xA9C0,
        0xFF9E,
        0xFF9F,
        0x111C0,
        0x11235,
        0x1133E,
        0x1134D,
        0x11357,
        0x113B8,
        0x113C2,
        0x113C5,
        0x113C7,
        0x113C8,
        0x113C9,
        0x113CF,
        0x114B0,
        0x114BD,
        0x115AF,
        0x116B6,
        0x11930,
        0x1193D,
        0x1D165,
        0x1D16E,
        0x1D16F,
        0x1D170,
        0x1D171,
        0x1D172
    };

    /**
     * Unicode's {@code Other_Grapheme_Extend}: grapheme extenders that are not
     * marks.
     */
    private static boolean isOtherGraphemeExtend(int cp) {
        return (cp >= 0xE0020 && cp <= 0xE007F) || Arrays.binarySearch(OTHER_GRAPHEME_EXTEND, cp) >= 0;
    }

    public static String rustDebug(String s) {
        var out = new StringBuilder("\"");
        s.codePoints().forEach(cp -> {
            switch (cp) {
                case 0 -> out.append("\\0");
                case '\t' -> out.append("\\t");
                case '\r' -> out.append("\\r");
                case '\n' -> out.append("\\n");
                case '\\' -> out.append("\\\\");
                case '"' -> out.append("\\\"");
                default -> {
                    int type = Character.getType(cp);
                    boolean hidden = cp != ' ' && switch (type) {
                                case Character.CONTROL, Character.FORMAT, Character.SURROGATE, Character.PRIVATE_USE, Character.UNASSIGNED, Character.LINE_SEPARATOR, Character.PARAGRAPH_SEPARATOR, Character.SPACE_SEPARATOR, Character.NON_SPACING_MARK, Character.ENCLOSING_MARK ->
                                        true;
                                default -> false;
                            };
                    if (cp >= 0x323B0 && cp <= 0x3347F) {
                        hidden = false; // CJK Extension J: assigned in Rust's newer Unicode tables
                    }
                    if (hidden || isOtherGraphemeExtend(cp)) {
                        out.append("\\u{")
                           .append(Integer.toHexString(cp))
                           .append('}');
                    } else {
                        out.appendCodePoint(cp);
                    }
                }
            }
        });
        return out.append('"').toString();
    }

    // ---- parsing ---------------------------------------------------------------------------

    private void reparse() {
        var p = new Parser(lines);
        values = p.root;
        entries = p.entries;
        headers = p.headers;
    }

    /** End (index of {@code =}) of the key part of a key-value line. */
    private static int keyEnd(String line) {
        boolean inBasic = false;
        boolean inLiteral = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inBasic) {
                if (c == '\\') {
                    i++;
                } else if (c == '"') {
                    inBasic = false;
                }
            } else if (inLiteral) {
                if (c == '\'') {
                    inLiteral = false;
                }
            } else if (c == '"') {
                inBasic = true;
            } else if (c == '\'') {
                inLiteral = true;
            } else if (c == '=') {
                return i;
            }
        }
        return -1;
    }

    private static final class Parser {
        final Map<String, Object> root = new LinkedHashMap<>();
        final List<Entry> entries = new ArrayList<>();
        final List<Header> headers = new ArrayList<>();
        private final String src;
        private final int[] lineStarts;
        private int pos;
        private Map<String, Object> table = root;
        private List<String> tablePath = List.of();

        Parser(List<String> lines) {
            src = String.join("\n", lines);
            lineStarts = new int[lines.size() + 1];
            int off = 0;
            for (int i = 0; i < lines.size(); i++) {
                lineStarts[i] = off;
                off += lines.get(i).length() + 1;
            }
            lineStarts[lines.size()] = off;
            while (true) {
                skipWsCommentsNewlines();
                if (pos >= src.length()) {
                    break;
                }
                if (peek() == '[') {
                    header();
                } else {
                    keyValue(table, tablePath, false);
                    skipWs();
                    comment();
                    if (pos < src.length() && peek() != '\n' && peek() != '\r') {
                        throw error("expected a newline after a value");
                    }
                }
            }
        }

        private int lineOf(int offset) {
            int lo = 0;
            int hi = lineStarts.length - 1;
            while (lo < hi) {
                int mid = (lo + hi + 1) / 2;
                if (lineStarts[mid] <= offset) {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            return lo;
        }

        private ParseException error(String message) {
            return new ParseException(lineOf(Math.min(pos, Math.max(0, src.length() - 1))) + 1,
                    message);
        }

        private char peek() {
            return src.charAt(pos);
        }

        private void skipWs() {
            while (pos < src.length() && (peek() == ' ' || peek() == '\t')) {
                pos++;
            }
        }

        private void comment() {
            if (pos < src.length() && peek() == '#') {
                while (pos < src.length() && peek() != '\n') {
                    pos++;
                }
            }
        }

        private void skipWsCommentsNewlines() {
            while (pos < src.length()) {
                char c = peek();
                if (c == ' '
                        || c == '\t'
                        || c == '\n'
                        || c == '\r') {
                    pos++;
                } else if (c == '#') {
                    comment();
                } else {
                    return;
                }
            }
        }

        @SuppressWarnings("unchecked")
        private void header() {
            int start = pos;
            boolean array = src.startsWith("[[", pos);
            pos += array ? 2 : 1;
            skipWs();
            List<String> path = key();
            skipWs();
            if (!src.startsWith(array ? "]]" : "]", pos)) {
                throw error("unterminated table header");
            }
            pos += array ? 2 : 1;
            skipWs();
            comment();
            headers.add(new Header(path, lineOf(start), array));
            Map<String, Object> cur = root;
            for (int i = 0; i < path.size(); i++) {
                String seg = path.get(i);
                boolean last = i == path.size() - 1;
                Object next = cur.get(seg);
                if (last && array) {
                    List<Object> list = next instanceof List<?> l ? (List<Object>) l : new ArrayList<>();
                    cur.put(seg, list);
                    var t = new LinkedHashMap<String, Object>();
                    list.add(t);
                    cur = t;
                } else {
                    if (next instanceof List<?> l && !l.isEmpty() && l.getLast() instanceof Map<?, ?> m) {
                        cur = (Map<String, Object>) m;
                        continue;
                    }
                    if (!(next instanceof Map<?, ?>)) {
                        next = new LinkedHashMap<String, Object>();
                        cur.put(seg, next);
                    }
                    cur = (Map<String, Object>) next;
                }
            }
            table = cur;
            tablePath = path;
        }

        private List<String> key() {
            var parts = new ArrayList<String>();
            while (true) {
                skipWs();
                if (pos >= src.length()) {
                    throw error("expected a key");
                }
                char c = peek();
                if (c == '"') {
                    parts.add(basicString());
                } else if (c == '\'') {
                    parts.add(literalString());
                } else {
                    int start = pos;
                    while (pos < src.length() && isBare(String.valueOf(peek()))) {
                        pos++;
                    }
                    if (start == pos) {
                        throw error("expected a key");
                    }
                    parts.add(src.substring(start, pos));
                }
                skipWs();
                if (pos < src.length() && peek() == '.') {
                    pos++;
                    continue;
                }
                return parts;
            }
        }

        @SuppressWarnings("unchecked")
        private void keyValue(Map<String, Object> into, List<String> prefix, boolean inline) {
            int start = pos;
            String keyText;
            List<String> key = key();
            keyText = src.substring(start, pos);
            if (pos >= src.length() || peek() != '=') {
                throw error("expected '=' after a key");
            }
            pos++;
            skipWs();
            Object value = value();
            Map<String, Object> cur = into;
            for (String seg : key.subList(0, key.size() - 1)) {
                Object next = cur.get(seg);
                if (!(next instanceof Map<?, ?>)) {
                    next = new LinkedHashMap<String, Object>();
                    cur.put(seg, next);
                }
                cur = (Map<String, Object>) next;
            }
            if (cur.containsKey(key.getLast())) {
                throw error("duplicate key " + String.join(".", key));
            }
            cur.put(key.getLast(), value);
            if (!inline) {
                var full = new ArrayList<>(prefix);
                full.addAll(key);
                entries.add(new Entry(List.copyOf(full), lineOf(start),
                        lineOf(Math.max(start, pos - 1)), keyText, false));
            }
        }

        private Object value() {
            if (pos >= src.length()) {
                throw error("expected a value");
            }
            char c = peek();
            if (src.startsWith("\"\"\"", pos)) {
                return multilineBasic();
            }
            if (src.startsWith("'''", pos)) {
                return multilineLiteral();
            }
            if (c == '"') {
                return basicString();
            }
            if (c == '\'') {
                return literalString();
            }
            if (c == '[') {
                return array();
            }
            if (c == '{') {
                return inlineTable();
            }
            if (src.startsWith("true", pos)) {
                pos += 4;
                return true;
            }
            if (src.startsWith("false", pos)) {
                pos += 5;
                return false;
            }
            int start = pos;
            while (pos < src.length() && "0123456789+-._:eExXoObBabcdefABCDEFintTzZ ".indexOf(peek()) >= 0) {
                if (peek() == ' ' && !(pos + 1 < src.length() && Character.isDigit(src.charAt(pos + 1)) && pos - start == 10)) {
                    break;
                }
                pos++;
            }
            String raw = src.substring(start, pos);
            if (raw.isEmpty()) {
                throw error("invalid value");
            }
            return scalar(raw);
        }

        private Object scalar(String raw) {
            String t = raw.replace("_", "");
            try {
                if (t.matches("[+-]?inf")) {
                    return t.startsWith("-") ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
                }
                if (t.matches("[+-]?nan")) {
                    return Double.NaN;
                }
                if (t.startsWith("0x")) {
                    return Long.parseLong(t.substring(2), 16);
                }
                if (t.startsWith("0o")) {
                    return Long.parseLong(t.substring(2), 8);
                }
                if (t.startsWith("0b")) {
                    return Long.parseLong(t.substring(2), 2);
                }
                if (t.matches("[+-]?\\d+")) {
                    return Long.parseLong(t);
                }
                if (t.matches("[+-]?\\d+(\\.\\d+)?([eE][+-]?\\d+)?")) {
                    return Double.parseDouble(t);
                }
            } catch (NumberFormatException e) {
                throw error("invalid number " + raw);
            }
            if (raw.matches("\\d{4}-\\d{2}-\\d{2}.*|\\d{2}:\\d{2}.*")) {
                return raw.strip();
            }
            throw error("invalid value " + raw);
        }

        private String basicString() {
            pos++;
            var out = new StringBuilder();
            while (true) {
                if (pos >= src.length() || peek() == '\n') {
                    throw error("unterminated string");
                }
                char c = src.charAt(pos++);
                if (c == '"') {
                    return out.toString();
                }
                if (c == '\\') {
                    escape(out);
                } else {
                    out.append(c);
                }
            }
        }

        private void escape(StringBuilder out) {
            char e = src.charAt(pos++);
            switch (e) {
                case 'b' -> out.append('\b');
                case 't' -> out.append('\t');
                case 'n' -> out.append('\n');
                case 'f' -> out.append('\f');
                case 'r' -> out.append('\r');
                case 'e' -> out.append('\u001b');
                case '"' -> out.append('"');
                case '\\' -> out.append('\\');
                case 'u' -> {
                    out.appendCodePoint(Integer.parseInt(src.substring(pos, pos + 4), 16));
                    pos += 4;
                }
                case 'U' -> {
                    out.appendCodePoint(Integer.parseInt(src.substring(pos, pos + 8), 16));
                    pos += 8;
                }
                default -> throw error("invalid escape \\" + e);
            }
        }

        private String literalString() {
            pos++;
            int end = src.indexOf('\'', pos);
            int nl = src.indexOf('\n', pos);
            if (end < 0 || (nl >= 0 && nl < end)) {
                throw error("unterminated string");
            }
            String s = src.substring(pos, end);
            pos = end + 1;
            return s;
        }

        private String multilineBasic() {
            pos += 3;
            if (src.startsWith("\n", pos)) {
                pos++;
            } else if (src.startsWith("\r\n", pos)) {
                pos += 2;
            }
            var out = new StringBuilder();
            while (true) {
                if (pos >= src.length()) {
                    throw error("unterminated string");
                }
                if (src.startsWith("\"\"\"", pos)) {
                    pos += 3;
                    while (pos < src.length() && peek() == '"' && out.length() < Integer.MAX_VALUE) {
                        out.append('"');
                        pos++;
                    }
                    return out.toString();
                }
                char c = src.charAt(pos++);
                if (c == '\\') {
                    int save = pos;
                    while (pos < src.length() && (peek() == ' ' || peek() == '\t')) {
                        pos++;
                    }
                    if (pos < src.length() && (peek() == '\n' || peek() == '\r')) {
                        while (pos < src.length() && Character.isWhitespace(peek())) {
                            pos++;
                        }
                    } else {
                        pos = save;
                        escape(out);
                    }
                } else {
                    out.append(c);
                }
            }
        }

        private String multilineLiteral() {
            pos += 3;
            if (src.startsWith("\n", pos)) {
                pos++;
            } else if (src.startsWith("\r\n", pos)) {
                pos += 2;
            }
            int end = src.indexOf("'''", pos);
            if (end < 0) {
                throw error("unterminated string");
            }
            while (end + 3 < src.length() && src.charAt(end + 3) == '\'') {
                end++;
            }
            String s = src.substring(pos, end);
            pos = end + 3;
            return s;
        }

        private List<Object> array() {
            pos++;
            var out = new ArrayList<Object>();
            while (true) {
                skipWsCommentsNewlines();
                if (pos >= src.length()) {
                    throw error("unterminated array");
                }
                if (peek() == ']') {
                    pos++;
                    return out;
                }
                out.add(value());
                skipWsCommentsNewlines();
                if (pos < src.length() && peek() == ',') {
                    pos++;
                } else if (pos < src.length() && peek() != ']') {
                    throw error("expected ',' or ']' in an array");
                }
            }
        }

        private Map<String, Object> inlineTable() {
            pos++;
            var out = new LinkedHashMap<String, Object>();
            skipWs();
            if (pos < src.length() && peek() == '}') {
                pos++;
                return out;
            }
            while (true) {
                skipWs();
                keyValue(out, List.of(), true);
                skipWs();
                if (pos < src.length() && peek() == ',') {
                    pos++;
                } else if (pos < src.length() && peek() == '}') {
                    pos++;
                    return out;
                } else {
                    throw error("expected ',' or '}' in an inline table");
                }
            }
        }
    }
}
