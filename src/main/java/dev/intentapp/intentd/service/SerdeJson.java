package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;

/**
 * {@code serde_json::from_str::<Value>} (serde_json 1 with {@code
 * float_roundtrip} and {@code preserve_order}) with its exact error text:
 * {@code "<reason> at line L column C"}, columns counted in UTF-8 bytes.
 * Values are Long / BigInteger (u64) / Double / String / Boolean / null /
 * List / LinkedHashMap (a repeated key keeps its first position and its last
 * value).
 */
final class SerdeJson {
    private SerdeJson() {}

    static final class Error extends RuntimeException {
        Error(String message) {
            super(message, null, false, false);
        }
    }

    static Object parse(String text) {
        var p = new SerdeJson.P(text.getBytes(StandardCharsets.UTF_8));
        Object v = p.value();
        if (p.whitespace() >= 0) {
            throw p.peekError("trailing characters");
        }
        return v;
    }

    private static final class P {
        final byte[] s;
        int i;
        int depth = 128;

        P(byte[] s) {
            this.s = s;
        }

        Error at(String reason, int index) {
            int start = 0;
            int line = 1;
            for (int k = 0; k < index; k++) {
                if (s[k] == '\n') {
                    start = k + 1;
                    line++;
                }
            }
            return new Error(reason + " at line " + line + " column " + (index - start));
        }

        Error error(String reason) {
            return at(reason, i);
        }

        Error peekError(String reason) {
            return at(reason, Math.min(s.length, i + 1));
        }

        int peek() {
            return i < s.length ? s[i] & 0xff : -1;
        }

        int peekOrNull() {
            return i < s.length ? s[i] & 0xff : 0;
        }

        int next() {
            return i < s.length ? s[i++] & 0xff : -1;
        }

        int whitespace() {
            while (i < s.length
                    && (s[i] == ' '
                            || s[i] == '\n'
                            || s[i] == '\t'
                            || s[i] == '\r')) {
                i++;
            }
            return peek();
        }

        Object value() {
            int c = whitespace();
            if (c < 0) {
                throw peekError("EOF while parsing a value");
            }
            switch (c) {
                case 'n' -> {
                    i++;
                    ident("ull");
                    return null;
                }
                case 't' -> {
                    i++;
                    ident("rue");
                    return true;
                }
                case 'f' -> {
                    i++;
                    ident("alse");
                    return false;
                }
                case '-' -> {
                    i++;
                    return integer(false);
                }
                case '"' -> {
                    i++;
                    return string();
                }
                case '[' -> {
                    recurse();
                    i++;
                    var out = new ArrayList<Object>();
                    boolean first = true;
                    while (true) {
                        int p = whitespace();
                        if (p < 0) {
                            throw peekError("EOF while parsing a list");
                        }
                        if (p == ']') {
                            break;
                        }
                        if (first) {
                            first = false;
                        } else if (p == ',') {
                            i++;
                            int q = whitespace();
                            if (q == ']') {
                                throw peekError("trailing comma");
                            }
                            if (q < 0) {
                                throw peekError("EOF while parsing a value");
                            }
                        } else {
                            throw peekError("expected `,` or `]`");
                        }
                        out.add(value());
                    }
                    depth++;
                    endSeq();
                    return out;
                }
                case '{' -> {
                    recurse();
                    i++;
                    var out = new LinkedHashMap<String, Object>();
                    boolean first = true;
                    while (true) {
                        int p = whitespace();
                        if (p < 0) {
                            throw peekError("EOF while parsing an object");
                        }
                        if (p == '}') {
                            break;
                        }
                        if (first) {
                            first = false;
                            if (p != '"') {
                                throw peekError("key must be a string");
                            }
                        } else if (p == ',') {
                            i++;
                            int q = whitespace();
                            if (q == '}') {
                                throw peekError("trailing comma");
                            }
                            if (q < 0) {
                                throw peekError("EOF while parsing a value");
                            }
                            if (q != '"') {
                                throw peekError("key must be a string");
                            }
                        } else {
                            throw peekError("expected `,` or `}`");
                        }
                        i++;
                        String key = string();
                        int colon = whitespace();
                        if (colon < 0) {
                            throw peekError("EOF while parsing an object");
                        }
                        if (colon != ':') {
                            throw peekError("expected `:`");
                        }
                        i++;
                        out.put(key, value());
                    }
                    depth++;
                    endMap();
                    return out;
                }
                default -> {
                    if (c >= '0' && c <= '9') {
                        return integer(true);
                    }
                    throw peekError("expected value");
                }
            }
        }

        void recurse() {
            depth--;
            if (depth == 0) {
                throw peekError("recursion limit exceeded");
            }
        }

        void endSeq() {
            int c = whitespace();
            if (c == ']') {
                i++;
                return;
            }
            if (c < 0) {
                throw peekError("EOF while parsing a list");
            }
            throw peekError("trailing characters");
        }

        void endMap() {
            int c = whitespace();
            if (c == '}') {
                i++;
                return;
            }
            if (c < 0) {
                throw peekError("EOF while parsing an object");
            }
            throw peekError("trailing characters");
        }

        void ident(String rest) {
            for (char e : rest.toCharArray()) {
                int c = next();
                if (c < 0) {
                    throw error("EOF while parsing a value");
                }
                if (c != e) {
                    throw error("expected ident");
                }
            }
        }

        // ---- numbers ----

        Object integer(boolean positive) {
            int c = next();
            if (c < 0) {
                throw error("EOF while parsing a value");
            }
            var digits = new StringBuilder();
            if (c == '0') {
                int p = peekOrNull();
                if (p >= '0' && p <= '9') {
                    throw peekError("invalid number");
                }
                digits.append('0');
            } else if (c >= '1' && c <= '9') {
                digits.append((char) c);
                while (peekOrNull() >= '0' && peekOrNull() <= '9') {
                    digits.append((char) next());
                }
            } else {
                throw error("invalid number");
            }
            int fraction = 0;
            boolean isFloat = false;
            if (peekOrNull() == '.') {
                isFloat = true;
                i++;
                while (peekOrNull() >= '0' && peekOrNull() <= '9') {
                    digits.append((char) next());
                    fraction++;
                }
                if (fraction == 0) {
                    throw peek() >= 0 ? peekError("invalid number") : peekError("EOF while parsing a value");
                }
            }
            long exp = 0;
            if (peekOrNull() == 'e' || peekOrNull() == 'E') {
                isFloat = true;
                i++;
                boolean positiveExp = true;
                if (peekOrNull() == '+') {
                    i++;
                } else if (peekOrNull() == '-') {
                    i++;
                    positiveExp = false;
                }
                int n = next();
                if (n < 0) {
                    throw error("EOF while parsing a value");
                }
                if (n < '0' || n > '9') {
                    throw error("invalid number");
                }
                int e = n - '0';
                boolean zero = digits.chars().allMatch(d -> d == '0');
                while (peekOrNull() >= '0' && peekOrNull() <= '9') {
                    int d = next() - '0';
                    if (e >= Integer.MAX_VALUE / 10 && (e > Integer.MAX_VALUE / 10 || d > Integer.MAX_VALUE % 10)) {
                        if (!zero && positiveExp) {
                            throw error("number out of range");
                        }
                        while (peekOrNull() >= '0' && peekOrNull() <= '9') {
                            i++;
                        }
                        return positive ? 0.0 : -0.0;
                    }
                    e = e * 10 + d;
                }
                exp = positiveExp ? e : -(long) e;
            }
            if (!isFloat) {
                var n = new BigInteger(digits.toString());
                if (positive) {
                    if (n.bitLength() <= 64) {
                        return n.bitLength() < 64 ? (Object) n.longValue() : n;
                    }
                } else if (n.signum() != 0 && n.negate().bitLength() < 64) {
                    return n.negate().longValue();
                }
            }
            double f = toDouble(digits.toString(), exp - fraction);
            if (Double.isInfinite(f)) {
                throw error("number out of range");
            }
            return positive ? f : -f;
        }

        /** The correctly rounded value of {@code digits × 10^exp}. */
        static double toDouble(String digits, long exp) {
            String d = digits.replaceFirst("^0+", "");
            if (d.isEmpty()) {
                return 0.0;
            }
            long magnitude = exp + d.length() - 1;
            if (magnitude > 400) {
                return Double.POSITIVE_INFINITY;
            }
            if (magnitude < -400) {
                return 0.0;
            }
            return new BigDecimal(new BigInteger(d), (int) -exp).doubleValue();
        }

        // ---- strings ----

        String string() {
            var out = new ByteArrayOutputStream();
            int start = i;
            while (true) {
                while (i < s.length
                        && s[i] != '"'
                        && s[i] != '\\'
                        && (s[i] & 0xff) >= 0x20) {
                    i++;
                }
                if (i == s.length) {
                    throw error("EOF while parsing a string");
                }
                byte b = s[i];
                if (b == '"') {
                    out.write(s, start, i - start);
                    i++;
                    return out.toString(StandardCharsets.UTF_8);
                }
                if (b == '\\') {
                    out.write(s, start, i - start);
                    i++;
                    escape(out);
                    start = i;
                } else {
                    i++;
                    throw error("control character (\\u0000-\\u001F) found while parsing a string");
                }
            }
        }

        void escape(ByteArrayOutputStream out) {
            int c = next();
            if (c < 0) {
                throw error("EOF while parsing a string");
            }
            switch (c) {
                case '"' -> out.write('"');
                case '\\' -> out.write('\\');
                case '/' -> out.write('/');
                case 'b' -> out.write(8);
                case 'f' -> out.write(12);
                case 'n' -> out.write('\n');
                case 'r' -> out.write('\r');
                case 't' -> out.write('\t');
                case 'u' -> unicode(out);
                default -> throw error("invalid escape");
            }
        }

        int hex4() {
            if (s.length - i < 4) {
                i = s.length;
                throw error("EOF while parsing a string");
            }
            int v = 0;
            boolean ok = true;
            for (int k = 0; k < 4; k++) {
                int d = Character.digit(s[i + k] & 0xff, 16);
                if (d < 0 || (s[i + k] & 0xff) > 0x7f) {
                    ok = false;
                }
                v = v * 16 + Math.max(d, 0);
            }
            i += 4;
            if (!ok) {
                throw error("invalid escape");
            }
            return v;
        }

        void unicode(ByteArrayOutputStream out) {
            int n = hex4();
            if (n >= 0xDC00 && n <= 0xDFFF) {
                throw error("lone leading surrogate in hex escape");
            }
            if (n < 0xD800 || n > 0xDBFF) {
                out.writeBytes(new String(Character.toChars(n)).getBytes(StandardCharsets.UTF_8));
                return;
            }
            for (char want : new char[] {'\\', 'u'}) {
                if (i >= s.length) {
                    throw error("EOF while parsing a string");
                }
                boolean match = s[i] == want;
                i++;
                if (!match) {
                    throw error("unexpected end of hex escape");
                }
            }
            int n2 = hex4();
            if (n2 < 0xDC00 || n2 > 0xDFFF) {
                throw error("lone leading surrogate in hex escape");
            }
            int cp = (((n - 0xD800) << 10) | (n2 - 0xDC00)) + 0x10000;
            out.writeBytes(new String(Character.toChars(cp)).getBytes(StandardCharsets.UTF_8));
        }
    }
}
