package dev.intentapp.intentd.json;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Reflection-free JSON codec. Objects decode to {@code LinkedHashMap<String,
 * Object>}, arrays to {@code ArrayList<Object>}, integral numbers to {@code
 * Long}, other numbers to {@code Double}.
 */
public final class Json {
    private Json() {}

    public static final class ParseException extends RuntimeException {
        public ParseException(String message) {
            super(message);
        }
    }

    public static Object parse(String text) {
        var parser = new Parser(text);
        parser.skipWhitespace();
        Object value = parser.readValue();
        parser.skipWhitespace();
        if (parser.pos != text.length()) {
            throw parser.error("trailing characters");
        }
        return value;
    }

    /**
     * The first JSON value of {@code text}, ignoring whatever follows it
     * (serde_json's {@code StreamDeserializer::next}).
     */
    public static Object parsePrefix(String text) {
        var parser = new Parser(text);
        parser.skipWhitespace();
        return parser.readValue();
    }

    private static final String[] ESCAPE = new String[128];

    static {
        for (int i = 0; i < 0x20; i++) {
            ESCAPE[i] = String.format("\\u%04x", i);
        }
        ESCAPE['"'] = "\\\"";
        ESCAPE['\\'] = "\\\\";
        ESCAPE['\b'] = "\\b";
        ESCAPE['\f'] = "\\f";
        ESCAPE['\n'] = "\\n";
        ESCAPE['\r'] = "\\r";
        ESCAPE['\t'] = "\\t";
    }

    private static final int POOL_MAX_BUFFERS = 16;
    private static final int POOL_MAX_CAPACITY = 256 * 1024;
    private static final ConcurrentLinkedQueue<StringBuilder> WRITE_POOL = new ConcurrentLinkedQueue<>();
    private static final AtomicInteger WRITE_POOL_SIZE = new AtomicInteger();

    private static StringBuilder borrowBuffer() {
        StringBuilder sb = WRITE_POOL.poll();
        if (sb != null) {
            WRITE_POOL_SIZE.decrementAndGet();
            return sb;
        }
        return new StringBuilder(1024);
    }

    private static void returnBuffer(StringBuilder sb) {
        if (sb.capacity() <= POOL_MAX_CAPACITY && WRITE_POOL_SIZE.incrementAndGet() <= POOL_MAX_BUFFERS) {
            sb.setLength(0);
            WRITE_POOL.offer(sb);
        } else {
            if (sb.capacity() <= POOL_MAX_CAPACITY) {
                WRITE_POOL_SIZE.decrementAndGet();
            }
        }
    }

    public static String write(Object value) {
        StringBuilder out = borrowBuffer();
        try {
            write(value, out);
            return out.toString();
        } finally {
            returnBuffer(out);
        }
    }

    /**
     * serde_json's {@code to_string_pretty}: two-space indent, {@code ": "}
     * after keys, {@code {}} and {@code []} for empty containers.
     */
    public static String writePretty(Object value) {
        StringBuilder out = borrowBuffer();
        try {
            writePretty(value, out, 0);
            return out.toString();
        } finally {
            returnBuffer(out);
        }
    }

    @SuppressWarnings("unchecked")
    private static void writePretty(Object value, StringBuilder out, int depth) {
        String pad = "  ".repeat(depth + 1);
        switch (value) {
            case null -> out.append("null");
            case Map<?, ?> map when !map.isEmpty() -> {
                out.append("{\n");
                boolean first = true;
                for (var entry : ((Map<String, Object>) map).entrySet()) {
                    if (!first) {
                        out.append(",\n");
                    }
                    first = false;
                    out.append(pad);
                    writeString(entry.getKey(), out);
                    out.append(": ");
                    writePretty(entry.getValue(), out, depth + 1);
                }
                out.append('\n')
                   .append("  ".repeat(depth))
                   .append('}');
            }
            case List<?> list when !list.isEmpty() -> {
                out.append("[\n");
                boolean first = true;
                for (Object item : list) {
                    if (!first) {
                        out.append(",\n");
                    }
                    first = false;
                    out.append(pad);
                    writePretty(item, out, depth + 1);
                }
                out.append('\n')
                   .append("  ".repeat(depth))
                   .append(']');
            }
            default -> write(value, out);
        }
    }

    @SuppressWarnings("unchecked")
    private static void write(Object value, StringBuilder out) {
        switch (value) {
            case null -> out.append("null");
            case String s -> writeString(s, out);
            case Boolean b -> out.append(b.booleanValue());
            case Long l -> out.append(l.longValue());
            case Integer i -> out.append(i.intValue());
            case Double d when d.isNaN() || d.isInfinite() -> out.append("null");
            case Float f when f.isNaN() || f.isInfinite() -> out.append("null");
            case Double d -> out.append(formatDouble(d));
            case Float f -> out.append(formatDouble(f.doubleValue()));
            case Number n -> out.append(n);
            case Map<?, ?> map -> {
                out.append('{');
                boolean first = true;
                for (var entry : ((Map<String, Object>) map).entrySet()) {
                    if (!first) {
                        out.append(',');
                    }
                    first = false;
                    writeString(entry.getKey(), out);
                    out.append(':');
                    write(entry.getValue(), out);
                }
                out.append('}');
            }
            case Iterable<?> list -> {
                out.append('[');
                boolean first = true;
                for (Object item : list) {
                    if (!first) {
                        out.append(',');
                    }
                    first = false;
                    write(item, out);
                }
                out.append(']');
            }
            default -> writeString(value.toString(), out);
        }
    }

    /**
     * A finite double as serde_json writes it (ryu): the shortest digits that
     * round-trip, plain between 1e-5 and 1e16, else {@code 1.5e-7} style.
     */
    static String formatDouble(double d) {
        return writeDouble(d);
    }

    /**
     * serde_json's text for a finite double (also its {@code Unexpected::Float}
     * text).
     */
    public static String writeDouble(double d) {
        if (d == 0) {
            return (1 / d < 0) ? "-0.0" : "0.0";
        }
        var dec = shortest(Math.abs(d));
        String digits = dec.unscaledValue().toString();
        int length = digits.length();
        int k = -dec.scale();
        int kk = length + k;
        var out = new StringBuilder(d < 0 ? "-" : "");
        if (k >= 0 && kk <= 16) {
            out.append(digits)
               .append("0".repeat(k))
               .append(".0");
        } else if (kk > 0 && kk <= 16) {
            out.append(digits, 0, kk)
               .append('.')
               .append(digits, kk, length);
        } else if (kk > -5 && kk <= 0) {
            out.append("0.")
               .append("0".repeat(-kk))
               .append(digits);
        } else if (length == 1) {
            out.append(digits)
               .append('e')
               .append(kk - 1 > 0 ? "+" : "")
               .append(kk - 1);
        } else {
            out.append(digits, 0, 1)
               .append('.')
               .append(digits, 1, length)
               .append('e')
               .append(kk - 1 > 0 ? "+" : "")
               .append(kk - 1);
        }
        return out.toString();
    }

    /**
     * ryu's choice for a positive finite double: the fewest significant
     * digits that parse back to {@code d}, and of those the closest to its
     * exact value ({@code Double.toString} can keep an extra digit, as in
     * {@code 4.9E-324}).
     */
    public static BigDecimal shortest(double d) {
        var exact = new BigDecimal(d);
        for (int p = 1; p <= 17; p++) {
            BigDecimal best = null;
            for (var mode : new RoundingMode[] {RoundingMode.FLOOR, RoundingMode.CEILING}) {
                var c = exact.round(new MathContext(p, mode));
                if (c.doubleValue() != d) {
                    continue;
                }
                int cmp = best == null ? -1 : c.subtract(exact)
                        .abs()
                        .compareTo(best.subtract(exact).abs());
                if (cmp < 0 || (cmp == 0 && !c.unscaledValue().testBit(0))) {
                    best = c; // a tie goes to the even last digit
                }
            }
            if (best != null) {
                return best.stripTrailingZeros();
            }
        }
        return new BigDecimal(Double.toString(d)).stripTrailingZeros();
    }

    private static void writeString(String s, StringBuilder out) {
        out.append('"');
        int len = s.length();
        int start = 0;
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c < 128) {
                String esc = ESCAPE[c];
                if (esc != null) {
                    if (i > start) {
                        out.append(s, start, i);
                    }
                    out.append(esc);
                    start = i + 1;
                }
            }
        }
        if (start < len) {
            out.append(s, start, len);
        }
        out.append('"');
    }

    private static final class Parser {
        private static final int MAX_DEPTH = 512;
        private final String text;
        private int pos;
        private int depth;

        Parser(String text) {
            this.text = text;
        }

        ParseException error(String message) {
            return new ParseException(message + " at offset " + pos);
        }

        void skipWhitespace() {
            while (pos < text.length()) {
                char c = text.charAt(pos);
                if (c != ' '
                        && c != '\t'
                        && c != '\n'
                        && c != '\r') {
                    break;
                }
                pos++;
            }
        }

        Object readValue() {
            if (pos >= text.length()) {
                throw error("unexpected end of input");
            }
            char c = text.charAt(pos);
            return switch (c) {
                case '{' -> readObject();
                case '[' -> readArray();
                case '"' -> readString();
                case 't' -> literal("true", Boolean.TRUE);
                case 'f' -> literal("false", Boolean.FALSE);
                case 'n' -> literal("null", null);
                default -> {
                    if (c == '-' || (c >= '0' && c <= '9')) {
                        yield readNumber();
                    }
                    throw error("unexpected character '" + c + "'");
                }
            };
        }

        Object literal(String word, Object value) {
            if (!text.startsWith(word, pos)) {
                throw error("invalid literal");
            }
            pos += word.length();
            return value;
        }

        Map<String, Object> readObject() {
            enter();
            pos++;
            var map = new LinkedHashMap<String, Object>();
            skipWhitespace();
            if (peek() == '}') {
                pos++;
                depth--;
                return map;
            }
            while (true) {
                skipWhitespace();
                if (peek() != '"') {
                    throw error("expected object key");
                }
                String key = readString();
                skipWhitespace();
                expect(':');
                skipWhitespace();
                map.put(key, readValue());
                skipWhitespace();
                char c = next();
                if (c == '}') {
                    break;
                }
                if (c != ',') {
                    throw error("expected ',' or '}'");
                }
            }
            depth--;
            return map;
        }

        List<Object> readArray() {
            enter();
            pos++;
            var list = new ArrayList<Object>();
            skipWhitespace();
            if (peek() == ']') {
                pos++;
                depth--;
                return list;
            }
            while (true) {
                skipWhitespace();
                list.add(readValue());
                skipWhitespace();
                char c = next();
                if (c == ']') {
                    break;
                }
                if (c != ',') {
                    throw error("expected ',' or ']'");
                }
            }
            depth--;
            return list;
        }

        String readString() {
            pos++;
            int len = text.length();
            int start = pos;
            StringBuilder sb = null;
            while (pos < len) {
                char c = text.charAt(pos++);
                if (c == '"') {
                    if (sb == null) {
                        return text.substring(start, pos - 1);
                    }
                    if (pos - 1 > start) {
                        sb.append(text, start, pos - 1);
                    }
                    return sb.toString();
                }
                if (c < 0x20) {
                    throw error("control character in string");
                }
                if (c != '\\') {
                    continue;
                }
                if (sb == null) {
                    sb = new StringBuilder(Math.max(16, (pos - start) + 16));
                }
                if (pos - 1 > start) {
                    sb.append(text, start, pos - 1);
                }
                char e = next();
                switch (e) {
                    case '"', '\\', '/' -> sb.append(e);
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case 'b' -> sb.append('\b');
                    case 'f' -> sb.append('\f');
                    case 'u' -> {
                        if (pos + 4 > len) {
                            throw error("bad unicode escape");
                        }
                        try {
                            sb.append((char) Integer.parseInt(text, pos, pos + 4, 16));
                        } catch (NumberFormatException ex) {
                            throw error("bad unicode escape");
                        }
                        pos += 4;
                    }
                    default -> throw error("bad escape");
                }
                start = pos;
            }
            throw error("unterminated string");
        }

        Number readNumber() {
            int start = pos;
            if (peek() == '-') {
                pos++;
            }
            boolean integral = true;
            while (pos < text.length()) {
                char c = text.charAt(pos);
                if (c >= '0' && c <= '9') {
                    pos++;
                } else if (c == '.'
                        || c == 'e'
                        || c == 'E'
                        || c == '+'
                        || c == '-') {
                    integral = false;
                    pos++;
                } else {
                    break;
                }
            }
            String raw = text.substring(start, pos);
            try {
                if (integral) {
                    try {
                        return Long.parseLong(raw);
                    } catch (NumberFormatException overflow) {
                        return Double.parseDouble(raw);
                    }
                }
                return Double.parseDouble(raw);
            } catch (NumberFormatException ex) {
                throw error("invalid number");
            }
        }

        void enter() {
            if (++depth > MAX_DEPTH) {
                throw error("nesting too deep");
            }
        }

        char peek() {
            if (pos >= text.length()) {
                throw error("unexpected end of input");
            }
            return text.charAt(pos);
        }

        char next() {
            char c = peek();
            pos++;
            return c;
        }

        void expect(char c) {
            if (next() != c) {
                throw error("expected '" + c + "'");
            }
        }
    }
}
