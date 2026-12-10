package dev.intentapp.intentd.json;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.RandomAccess;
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

    /**
     * 0 = plain ASCII byte, >0 = two-byte escape char ('"', '\\', 'b', 'f',
     * 'n', 'r', 't'), -1 = \\u00xx.
     */
    private static final byte[] ESCAPE_TAG = new byte[128];

    private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] DIGIT_TENS = new byte[100];
    private static final byte[] DIGIT_ONES = new byte[100];
    private static final byte[] MIN_LONG_BYTES = "-9223372036854775808".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] NULL_BYTES = "null".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] TRUE_BYTES = "true".getBytes(StandardCharsets.ISO_8859_1);
    private static final byte[] FALSE_BYTES = "false".getBytes(StandardCharsets.ISO_8859_1);

    static {
        for (int i = 0; i < 0x20; i++) {
            ESCAPE[i] = String.format("\\u%04x", i);
            ESCAPE_TAG[i] = -1;
        }
        ESCAPE['"'] = "\\\"";
        ESCAPE_TAG['"'] = '"';
        ESCAPE['\\'] = "\\\\";
        ESCAPE_TAG['\\'] = '\\';
        ESCAPE['\b'] = "\\b";
        ESCAPE_TAG['\b'] = 'b';
        ESCAPE['\f'] = "\\f";
        ESCAPE_TAG['\f'] = 'f';
        ESCAPE['\n'] = "\\n";
        ESCAPE_TAG['\n'] = 'n';
        ESCAPE['\r'] = "\\r";
        ESCAPE_TAG['\r'] = 'r';
        ESCAPE['\t'] = "\\t";
        ESCAPE_TAG['\t'] = 't';
        for (int i = 0; i < 100; i++) {
            DIGIT_TENS[i] = (byte) ('0' + (i / 10));
            DIGIT_ONES[i] = (byte) ('0' + (i % 10));
        }
    }

    private static final int POOL_MAX_BUFFERS = 16;
    private static final int POOL_MAX_CAPACITY = 256 * 1024;
    private static final ConcurrentLinkedQueue<StringBuilder> WRITE_POOL = new ConcurrentLinkedQueue<>();
    private static final AtomicInteger WRITE_POOL_SIZE = new AtomicInteger();
    private static final ConcurrentLinkedQueue<ByteBuf> BYTE_POOL = new ConcurrentLinkedQueue<>();
    private static final AtomicInteger BYTE_POOL_SIZE = new AtomicInteger();

    private static final class ByteBuf {
        byte[] buf = new byte[1024];
        char[] cbuf = new char[1024];
        int pos;
        boolean asciiOnly = true;
        final Writer writer = new Writer(this);

        void reset() {
            pos = 0;
            asciiOnly = true;
            if (cbuf.length > 16 * 1024) {
                cbuf = new char[1024];
            }
        }

        void ensure(int extra) {
            int need = pos + extra;
            if (need > buf.length) {
                int cap = buf.length << 1;
                if (cap < need) {
                    cap = need;
                }
                buf = Arrays.copyOf(buf, cap);
            }
        }

        void writeByte(int b) {
            ensure(1);
            buf[pos++] = (byte) b;
        }

        void writeBytes(byte[] src) {
            int n = src.length;
            ensure(n);
            System.arraycopy(src, 0, buf, pos, n);
            pos += n;
        }

        void writeAscii(String s) {
            int n = s.length();
            ensure(n);
            byte[] b = buf;
            int p = pos;
            for (int i = 0; i < n; i++) {
                b[p++] = (byte) s.charAt(i);
            }
            pos = p;
        }

        void writeLong(long v) {
            if (v == Long.MIN_VALUE) {
                writeBytes(MIN_LONG_BYTES);
                return;
            }
            ensure(20);
            byte[] b = buf;
            int p = pos;
            if (v < 0) {
                b[p++] = '-';
                v = -v;
            }
            if (v < 10) {
                b[p++] = (byte) ('0' + v);
                pos = p;
                return;
            }
            int digits = longDigits(v);
            int end = p + digits;
            pos = end;
            while (v >= 100) {
                long q = v / 100;
                int r = (int) (v - q * 100);
                v = q;
                b[--end] = DIGIT_ONES[r];
                b[--end] = DIGIT_TENS[r];
            }
            if (v >= 10) {
                int r = (int) v;
                b[--end] = DIGIT_ONES[r];
                b[--end] = DIGIT_TENS[r];
            } else {
                b[--end] = (byte) ('0' + v);
            }
        }

        private static int longDigits(long v) {
            long p = 10;
            for (int i = 1; i < 19; i++) {
                if (v < p) {
                    return i;
                }
                p *= 10;
            }
            return 19;
        }

        void writeString(String s) {
            writeString(s, false);
        }

        void writeKey(String s) {
            writeString(s, true);
        }

        private void writeString(String s, boolean colon) {
            int len = s.length();
            ensure(len + 3);
            if (len > cbuf.length) {
                cbuf = new char[Math.max(cbuf.length << 1, len)];
            }
            s.getChars(0, len, cbuf, 0);
            char[] cs = cbuf;
            byte[] b = buf;
            int p = pos;
            b[p++] = '"';
            for (int i = 0; i < len; i++) {
                char c = cs[i];
                if (c >= 128 || ESCAPE_TAG[c] != 0) {
                    pos = p;
                    writeStringSlow(cs, i, len, colon);
                    return;
                }
                b[p++] = (byte) c;
            }
            b[p++] = '"';
            if (colon) {
                b[p++] = ':';
            }
            pos = p;
        }

        private void writeStringSlow(char[] cs, int i, int len,
                boolean colon) {
            ensure((len - i) * 6 + 3);
            byte[] b = buf;
            int p = pos;
            for (; i < len; i++) {
                char c = cs[i];
                if (c < 128) {
                    byte tag = ESCAPE_TAG[c];
                    if (tag == 0) {
                        b[p++] = (byte) c;
                    } else if (tag > 0) {
                        b[p++] = '\\';
                        b[p++] = tag;
                    } else {
                        b[p++] = '\\';
                        b[p++] = 'u';
                        b[p++] = '0';
                        b[p++] = '0';
                        b[p++] = HEX[(c >> 4) & 0xF];
                        b[p++] = HEX[c & 0xF];
                    }
                } else {
                    asciiOnly = false;
                    if (c < 0x800) {
                        b[p++] = (byte) (0xC0 | (c >> 6));
                        b[p++] = (byte) (0x80 | (c & 0x3F));
                    } else if (Character.isHighSurrogate(c) && i + 1 < len && Character.isLowSurrogate(cs[i + 1])) {
                        int cp = Character.toCodePoint(c, cs[++i]);
                        b[p++] = (byte) (0xF0 | (cp >> 18));
                        b[p++] = (byte) (0x80 | ((cp >> 12) & 0x3F));
                        b[p++] = (byte) (0x80 | ((cp >> 6) & 0x3F));
                        b[p++] = (byte) (0x80 | (cp & 0x3F));
                    } else {
                        b[p++] = (byte) (0xE0 | (c >> 12));
                        b[p++] = (byte) (0x80 | ((c >> 6) & 0x3F));
                        b[p++] = (byte) (0x80 | (c & 0x3F));
                    }
                }
            }
            b[p++] = '"';
            if (colon) {
                b[p++] = ':';
            }
            pos = p;
        }

        String toStringResult() {
            return new String(buf, 0, pos, asciiOnly ? StandardCharsets.ISO_8859_1 : StandardCharsets.UTF_8);
        }

        byte[] toBytesResult() {
            return Arrays.copyOf(buf, pos);
        }
    }

    /**
     * Streaming JSON writer backed by {@link Json}'s pooled UTF-8 byte buffer.
     * Used by {@link JsonWritable} implementations to serialize fields directly
     * without allocating intermediate {@code Map}s or {@code String}s.
     */
    public static final class Writer {
        private final ByteBuf out;

        private Writer(ByteBuf out) {
            this.out = out;
        }

        public Writer beginObject() {
            out.writeByte('{');
            return this;
        }

        public Writer endObject() {
            out.writeByte('}');
            return this;
        }

        public Writer beginArray() {
            out.writeByte('[');
            return this;
        }

        public Writer endArray() {
            out.writeByte(']');
            return this;
        }

        public Writer comma() {
            out.writeByte(',');
            return this;
        }

        /**
         * Writes a pre-formatted ASCII JSON fragment (such as constant
         * keys/prefixes).
         */
        public Writer raw(String asciiJson) {
            out.writeAscii(asciiJson);
            return this;
        }

        /** Writes a quoted JSON object key followed by {@code ':'}. */
        public Writer key(String name) {
            out.writeKey(name);
            return this;
        }

        public Writer string(String value) {
            if (value == null) {
                out.writeBytes(NULL_BYTES);
            } else {
                out.writeString(value);
            }
            return this;
        }

        public Writer number(long value) {
            out.writeLong(value);
            return this;
        }

        public Writer number(double value) {
            if (Double.isNaN(value) || Double.isInfinite(value)) {
                out.writeBytes(NULL_BYTES);
            } else {
                out.writeAscii(formatDouble(value));
            }
            return this;
        }

        public Writer bool(boolean value) {
            out.writeBytes(value ? TRUE_BYTES : FALSE_BYTES);
            return this;
        }

        public Writer nullValue() {
            out.writeBytes(NULL_BYTES);
            return this;
        }

        public Writer value(Object value) {
            Json.write(value, out);
            return this;
        }
    }

    private static ByteBuf borrowByteBuf() {
        ByteBuf bb = BYTE_POOL.poll();
        if (bb != null) {
            BYTE_POOL_SIZE.decrementAndGet();
            return bb;
        }
        return new ByteBuf();
    }

    private static void returnByteBuf(ByteBuf bb) {
        if (bb.buf.length <= POOL_MAX_CAPACITY && BYTE_POOL_SIZE.incrementAndGet() <= POOL_MAX_BUFFERS) {
            bb.reset();
            BYTE_POOL.offer(bb);
        } else if (bb.buf.length <= POOL_MAX_CAPACITY) {
            BYTE_POOL_SIZE.decrementAndGet();
        }
    }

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
        ByteBuf out = borrowByteBuf();
        try {
            write(value, out);
            return out.toStringResult();
        } finally {
            returnByteBuf(out);
        }
    }

    /**
     * Encodes {@code value} directly to UTF-8 bytes without an intermediate
     * {@code String}.
     */
    public static byte[] writeUtf8(Object value) {
        ByteBuf out = borrowByteBuf();
        try {
            write(value, out);
            return out.toBytesResult();
        } finally {
            returnByteBuf(out);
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
    private static void write(Object value, ByteBuf out) {
        switch (value) {
            case null -> out.writeBytes(NULL_BYTES);
            case JsonWritable w -> w.writeTo(out.writer);
            case String s -> out.writeString(s);
            case Boolean b -> out.writeBytes(b.booleanValue() ? TRUE_BYTES : FALSE_BYTES);
            case Long l -> out.writeLong(l.longValue());
            case Integer i -> out.writeLong(i.intValue());
            case Double d when d.isNaN() || d.isInfinite() -> out.writeBytes(NULL_BYTES);
            case Float f when f.isNaN() || f.isInfinite() -> out.writeBytes(NULL_BYTES);
            case Double d -> out.writeAscii(formatDouble(d));
            case Float f -> out.writeAscii(formatDouble(f.doubleValue()));
            case Number n -> out.writeAscii(n.toString());
            case Map<?, ?> map -> {
                out.writeByte('{');
                boolean first = true;
                for (var entry : ((Map<String, Object>) map).entrySet()) {
                    if (!first) {
                        out.writeByte(',');
                    }
                    first = false;
                    out.writeKey(entry.getKey());
                    write(entry.getValue(), out);
                }
                out.writeByte('}');
            }
            case List<?> list when list instanceof RandomAccess -> {
                out.writeByte('[');
                for (int i = 0, n = list.size();
                     i < n;
                     i++) {
                    if (i > 0) {
                        out.writeByte(',');
                    }
                    write(list.get(i), out);
                }
                out.writeByte(']');
            }
            case Iterable<?> list -> {
                out.writeByte('[');
                boolean first = true;
                for (Object item : list) {
                    if (!first) {
                        out.writeByte(',');
                    }
                    first = false;
                    write(item, out);
                }
                out.writeByte(']');
            }
            default -> out.writeString(value.toString());
        }
    }

    @SuppressWarnings("unchecked")
    private static void write(Object value, StringBuilder out) {
        switch (value) {
            case null -> out.append("null");
            case JsonWritable w -> out.append(Json.write(w));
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
     * text), using the JDK's built-in Schubfach {@link Double#toString(double)}
     * instead of allocating {@link BigDecimal}.
     */
    public static String writeDouble(double d) {
        if (d == 0) {
            return (1 / d < 0) ? "-0.0" : "0.0";
        }
        double abs = Math.abs(d);
        if (abs >= 1e-3 && abs < 1e7) {
            return Double.toString(d);
        }
        // Parse Schubfach digits and exponent from Double.toString(abs) without BigDecimal.
        String raw = Double.toString(abs);
        int eIdx = raw.indexOf('E');
        String mantissa = eIdx >= 0 ? raw.substring(0, eIdx) : raw;
        int exp = eIdx >= 0 ? Integer.parseInt(raw.substring(eIdx + 1)) : 0;
        int dot = mantissa.indexOf('.');
        String digits;
        int fracLen;
        if (dot >= 0) {
            digits = mantissa.substring(0, dot) + mantissa.substring(dot + 1);
            fracLen = mantissa.length() - dot - 1;
        } else {
            digits = mantissa;
            fracLen = 0;
        }
        int end = digits.length();
        while (end > 1 && digits.charAt(end - 1) == '0') {
            end--;
            fracLen--;
        }
        int start = 0;
        while (start < end - 1 && digits.charAt(start) == '0') {
            start++;
        }
        digits = digits.substring(start, end);
        int length = digits.length();
        int k = exp - fracLen;
        int kk = length + k;
        var out = new StringBuilder(24);
        if (d < 0) {
            out.append('-');
        }
        if (k >= 0 && kk <= 16) {
            out.append(digits);
            for (int i = 0; i < k; i++) {
                out.append('0');
            }
            out.append(".0");
        } else if (kk > 0 && kk <= 16) {
            out.append(digits, 0, kk)
               .append('.')
               .append(digits, kk, length);
        } else if (kk > -5 && kk <= 0) {
            out.append("0.");
            for (int i = 0; i < -kk; i++) {
                out.append('0');
            }
            out.append(digits);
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
