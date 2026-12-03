package dev.intentapp.intentd.service;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

import dev.intentapp.intentd.json.Json;
import org.snakeyaml.engine.v2.api.LoadSettings;
import org.snakeyaml.engine.v2.api.lowlevel.Parse;
import org.snakeyaml.engine.v2.common.Anchor;
import org.snakeyaml.engine.v2.common.ScalarStyle;
import org.snakeyaml.engine.v2.events.AliasEvent;
import org.snakeyaml.engine.v2.events.CollectionStartEvent;
import org.snakeyaml.engine.v2.events.DocumentStartEvent;
import org.snakeyaml.engine.v2.events.Event;
import org.snakeyaml.engine.v2.events.Event.ID;
import org.snakeyaml.engine.v2.events.MappingStartEvent;
import org.snakeyaml.engine.v2.events.NodeEvent;
import org.snakeyaml.engine.v2.events.ScalarEvent;
import org.snakeyaml.engine.v2.events.SequenceStartEvent;

/**
 * {@code serde_yaml::from_str::<serde_json::Value>} (serde_yaml 0.9) on
 * SnakeYAML Engine's event stream: one document (none is null), local tags
 * ({@code !x}) fail like serde_yaml's enums, standard tags check their value,
 * plain scalars resolve by serde_yaml's own rules (null / bool / u64 / i64 /
 * float, YAML 1.2 leading-zero strings), keys become strings, integers past
 * i64 / u64 fail, and non-finite floats become null. Any failure throws.
 */
final class SerdeYaml {
    private SerdeYaml() {}

    static final String BOOL = "tag:yaml.org,2002:bool";
    static final String INT = "tag:yaml.org,2002:int";
    static final String FLOAT = "tag:yaml.org,2002:float";
    static final String NULL = "tag:yaml.org,2002:null";
    static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    private static IllegalArgumentException fail(String m) {
        return new IllegalArgumentException(m);
    }

    static Object parse(String text) {
        var events = new ArrayList<Event>();
        for (Event e : new Parse(LoadSettings.builder().build()).parseString(text)) {
            events.add(e);
        }
        int docs = 0;
        int start = -1;
        var anchors = new HashMap<String, Integer>();
        var aliases = new HashMap<Integer, Integer>();
        for (int i = 0; i < events.size(); i++) {
            Event e = events.get(i);
            if (e instanceof DocumentStartEvent) {
                docs++;
                if (start < 0) {
                    start = i + 1;
                }
            }
            if (e instanceof AliasEvent a) {
                aliases.put(i, anchors.getOrDefault(a.getAlias().getValue(), -1));
            } else if (e instanceof NodeEvent n && n.getAnchor().isPresent()) {
                anchors.put(n.getAnchor()
                             .get()
                             .getValue(),
                        i);
            }
        }
        if (docs == 0) {
            return null;
        }
        if (docs > 1) {
            throw fail("deserializing from YAML containing more than one document is not supported");
        }
        return new Reader(events, aliases).value(new int[] {start}, 0);
    }

    private record Reader(List<Event> events, Map<Integer, Integer> aliases) {
        Object value(int[] pos, int depth) {
            if (depth > 128) {
                throw fail("recursion limit exceeded");
            }
            int here = pos[0];
            Event e = events.get(pos[0]++);
            if (e instanceof AliasEvent) {
                int at = aliases.get(here);
                if (at < 0) {
                    throw fail("unknown anchor");
                }
                return value(new int[] {at}, depth + 1);
            }
            if (e instanceof ScalarEvent s) {
                if (local(s.getTag())) {
                    throw fail("invalid type: enum");
                }
                return scalar(s);
            }
            if (e instanceof SequenceStartEvent seq) {
                if (local(seq.getTag())) {
                    throw fail("invalid type: enum");
                }
                var out = new ArrayList<Object>();
                while (!events.get(pos[0])
                              .getEventId()
                              .equals(ID.SequenceEnd)) {
                    out.add(value(pos, depth + 1));
                }
                pos[0]++;
                return out;
            }
            if (e instanceof MappingStartEvent map) {
                if (local(map.getTag())) {
                    throw fail("invalid type: enum");
                }
                var out = new LinkedHashMap<String, Object>();
                while (!events.get(pos[0])
                              .getEventId()
                              .equals(ID.MappingEnd)) {
                    String key = key(pos, depth + 1);
                    out.put(key, value(pos, depth + 1));
                }
                pos[0]++;
                return out;
            }
            throw fail("unexpected event " + e.getEventId());
        }

        /** A map key deserialized as a string ({@code KeyClassifier}). */
        String key(int[] pos, int depth) {
            Event e = events.get(pos[0]);
            if (e instanceof AliasEvent) {
                int at = aliases.get(pos[0]);
                pos[0]++;
                if (at < 0) {
                    throw fail("unknown anchor");
                }
                return key(new int[] {at}, depth + 1);
            }
            if (e instanceof ScalarEvent s) {
                pos[0]++;
                if (local(s.getTag())) {
                    throw fail("invalid type: enum");
                }
                return s.getValue();
            }
            throw fail("expected a string key");
        }
    }

    // ---- serde_yaml::Value ----------------------------------------------------------------------

    /**
     * A {@code serde_yaml::Number}: an integer (u64 / i64, non-negative ones
     * are PosInt) or a float; floats equal when both are NaN.
     */
    record YNum(BigInteger integer, double floating) {
        static YNum of(Object n) {
            return n instanceof Long l ? new YNum(BigInteger.valueOf(l), 0) : new YNum((BigInteger) n, 0);
        }

        static YNum ofFloat(double d) {
            return new YNum(null, d);
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof YNum other)) {
                return false;
            }
            if (integer != null || other.integer != null) {
                return integer != null && integer.equals(other.integer);
            }
            return (Double.isNaN(floating) && Double.isNaN(other.floating)) || floating == other.floating;
        }

        @Override
        public int hashCode() {
            if (integer != null) {
                return integer.hashCode();
            }
            return Double.isNaN(floating) || floating == 0
                    ? 0
                    : Double.hashCode(floating);
        }

        /** {@code Display}: decimal integers, ryu floats, {@code .nan} / {@code .inf}. */
        @Override
        public String toString() {
            if (integer != null) {
                return integer.toString();
            }
            if (Double.isNaN(floating)) {
                return ".nan";
            }
            if (Double.isInfinite(floating)) {
                return floating < 0 ? "-.inf" : ".inf";
            }
            // ryu directly: serde_json adds "+" to positive exponents, serde_yaml does not
            return Json.writeDouble(floating).replace("e+", "e");
        }
    }

    /** {@code Value::Tagged}; tags compare without their leading {@code !}. */
    record Tagged(String tag, Object value) {
        static String nobang(String t) {
            return t.startsWith("!") && t.length() > 1
                    ? t.substring(1)
                    : t;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Tagged t && nobang(tag).equals(nobang(t.tag)) && Objects.equals(value, t.value);
        }

        @Override
        public int hashCode() {
            return nobang(tag).hashCode() * 31 + Objects.hashCode(value);
        }
    }

    /** {@code untag_ref}. */
    static Object untag(Object v) {
        while (v instanceof Tagged t) {
            v = t.value();
        }
        return v;
    }

    /**
     * {@code serde_yaml::from_str::<serde_yaml::Value>}: null, Boolean,
     * String, {@link YNum}, List, LinkedHashMap (any keys; a duplicate key
     * fails) and {@link Tagged} for local tags. Any failure throws.
     */
    static Object parseValue(String text) {
        var events = new ArrayList<Event>();
        for (Event e : new Parse(LoadSettings.builder().build()).parseString(text)) {
            events.add(e);
        }
        int docs = 0;
        int start = -1;
        var anchors = new HashMap<String, Integer>();
        var aliases = new HashMap<Integer, Integer>();
        for (int i = 0; i < events.size(); i++) {
            Event e = events.get(i);
            if (e instanceof DocumentStartEvent) {
                docs++;
                if (start < 0) {
                    start = i + 1;
                }
            }
            if (e instanceof AliasEvent a) {
                aliases.put(i, anchors.getOrDefault(a.getAlias().getValue(), -1));
            } else if (e instanceof NodeEvent n && n.getAnchor().isPresent()) {
                anchors.put(n.getAnchor()
                             .get()
                             .getValue(),
                        i);
            }
        }
        if (docs == 0) {
            return null;
        }
        if (docs > 1) {
            throw fail("deserializing from YAML containing more than one document is not supported");
        }
        return new ValueReader(events, aliases).value(new int[] {start}, 0, false);
    }

    /**
     * {@code parse_tag}: a tag starting with {@code !}, without it (a bare
     * {@code !} stays).
     */
    private static String enumTag(Optional<String> tag) {
        if (tag.isEmpty() || !tag.get().startsWith("!")) {
            return null;
        }
        String t = tag.get();
        return t.length() > 1 ? t.substring(1) : t;
    }

    private record ValueReader(List<Event> events, Map<Integer, Integer> aliases) {
        Object value(int[] pos, int depth, boolean taggedAlready) {
            if (depth > 128) {
                throw fail("recursion limit exceeded");
            }
            int here = pos[0];
            Event e = events.get(pos[0]);
            if (e instanceof AliasEvent) {
                pos[0]++;
                int at = aliases.get(here);
                if (at < 0) {
                    throw fail("unknown anchor");
                }
                return value(new int[] {at}, depth + 1, false);
            }
            Optional<String> tag = e instanceof ScalarEvent s
                    ? s.getTag()
                    : e instanceof CollectionStartEvent c ? c.getTag() : Optional.empty();
            String enumTag = taggedAlready ? null : enumTag(tag);
            if (enumTag != null) {
                return new Tagged(enumTag, value(pos, depth, true));
            }
            pos[0]++;
            if (e instanceof ScalarEvent s) {
                return scalarValue(s, taggedAlready);
            }
            if (e instanceof SequenceStartEvent) {
                var out = new ArrayList<Object>();
                while (!events.get(pos[0])
                              .getEventId()
                              .equals(ID.SequenceEnd)) {
                    out.add(value(pos, depth + 1, false));
                }
                pos[0]++;
                return out;
            }
            if (e instanceof MappingStartEvent) {
                var out = new LinkedHashMap<Object, Object>();
                while (!events.get(pos[0])
                              .getEventId()
                              .equals(ID.MappingEnd)) {
                    Object key = value(pos, depth + 1, false);
                    if (out.containsKey(key)) {
                        throw fail("duplicate entry");
                    }
                    out.put(key, value(pos, depth + 1, false));
                }
                pos[0]++;
                return out;
            }
            throw fail("unexpected event " + e.getEventId());
        }
    }

    /** {@code visit_scalar} for a Value. */
    static Object scalarValue(ScalarEvent s, boolean taggedAlready) {
        String v = s.getValue();
        Optional<String> tag = s.getTag();
        if (tag.isPresent() && !taggedAlready) {
            switch (tag.get()) {
                case BOOL -> {
                    Boolean b = parseBool(v);
                    if (b == null) {
                        throw fail("expected a boolean");
                    }
                    return b;
                }
                case INT -> {
                    Object n = visitInt(v);
                    if (n == null) {
                        throw fail("expected an integer");
                    }
                    return YNum.of(n);
                }
                case FLOAT -> {
                    Double d = parseF64(v);
                    if (d == null) {
                        throw fail("expected a float");
                    }
                    return YNum.ofFloat(d);
                }
                case NULL -> {
                    if (!isNull(v)) {
                        throw fail("expected null");
                    }
                    return null;
                }
                default -> {
                    return v;
                }
            }
        }
        if (s.getScalarStyle() == ScalarStyle.PLAIN) {
            if (v.isEmpty() || isNull(v)) {
                return null;
            }
            Boolean b = parseBool(v);
            if (b != null) {
                return b;
            }
            Object n = visitInt(v);
            if (n != null) {
                return YNum.of(n);
            }
            if (!digitsButNotNumber(v)) {
                Double d = parseF64(v);
                if (d != null) {
                    return YNum.ofFloat(d);
                }
            }
        }
        return v;
    }

    private static boolean local(Optional<String> tag) {
        return tag.isPresent() && tag.get().startsWith("!");
    }

    static Object scalar(ScalarEvent s) {
        String v = s.getValue();
        Optional<String> tag = s.getTag();
        if (tag.isPresent()) {
            switch (tag.get()) {
                case BOOL -> {
                    Boolean b = parseBool(v);
                    if (b == null) {
                        throw fail("expected a boolean");
                    }
                    return b;
                }
                case INT -> {
                    Object n = visitInt(v);
                    if (n == null) {
                        throw fail("expected an integer");
                    }
                    return n;
                }
                case FLOAT -> {
                    Double d = parseF64(v);
                    if (d == null) {
                        throw fail("expected a float");
                    }
                    return d.isInfinite() || d.isNaN()
                            ? null
                            : d;
                }
                case NULL -> {
                    if (!isNull(v)) {
                        throw fail("expected null");
                    }
                    return null;
                }
                default -> {
                    return v;
                }
            }
        }
        if (s.getScalarStyle() == ScalarStyle.PLAIN) {
            return untagged(v);
        }
        return v;
    }

    static boolean isNull(String v) {
        return v.equals("null")
                || v.equals("Null")
                || v.equals("NULL")
                || v.equals("~");
    }

    static Boolean parseBool(String v) {
        return switch (v) {
            case "true", "True", "TRUE" -> true;
            case "false", "False", "FALSE" -> false;
            default -> null;
        };
    }

    /** {@code visit_untagged_scalar}. */
    static Object untagged(String v) {
        if (v.isEmpty() || isNull(v)) {
            return null;
        }
        Boolean b = parseBool(v);
        if (b != null) {
            return b;
        }
        Object n = visitInt(v);
        if (n != null) {
            return n;
        }
        if (!digitsButNotNumber(v)) {
            Double d = parseF64(v);
            if (d != null) {
                return d.isInfinite() || d.isNaN()
                        ? null
                        : d;
            }
        }
        return v;
    }

    static boolean digitsButNotNumber(String s) {
        String t = s.startsWith("-") || s.startsWith("+")
                ? s.substring(1)
                : s;
        return t.length() > 1 && t.charAt(0) == '0' && t.substring(1)
                .chars()
                .allMatch(c -> c >= '0' && c <= '9');
    }

    private static boolean startsSign(String s) {
        return s.startsWith("+") || s.startsWith("-");
    }

    /** Rust's {@code from_str_radix} (a leading sign allowed, digits only). */
    private static BigInteger radix(String s, int radix) {
        String body = s;
        boolean negative = false;
        if (body.startsWith("+")) {
            body = body.substring(1);
        } else if (body.startsWith("-")) {
            body = body.substring(1);
            negative = true;
        }
        if (body.isEmpty()) {
            return null;
        }
        for (int i = 0; i < body.length(); i++) {
            if (Character.digit(body.charAt(i), radix) < 0 || body.charAt(i) > 0x7f) {
                return null;
            }
        }
        BigInteger n = new BigInteger(body, radix);
        return negative ? n.negate() : n;
    }

    private static BigInteger unsigned(String scalar) {
        String up = scalar.startsWith("+") ? scalar.substring(1) : scalar;
        for (String[] p : new String[][] {{"0x", "16"}, {"0o", "8"}, {"0b", "2"}}) {
            if (up.startsWith(p[0])) {
                String rest = up.substring(2);
                if (startsSign(rest)) {
                    return null;
                }
                BigInteger n = radix(rest, Integer.parseInt(p[1]));
                if (n != null && n.signum() >= 0) {
                    return n;
                }
            }
        }
        if (startsSign(up) || digitsButNotNumber(scalar)) {
            return null;
        }
        BigInteger n = radix(up, 10);
        return n != null && n.signum() >= 0
                ? n
                : null;
    }

    private static BigInteger negative(String scalar) {
        for (String[] p : new String[][] {{"-0x", "16"}, {"-0o", "8"}, {"-0b", "2"}}) {
            if (scalar.startsWith(p[0])) {
                BigInteger n = radix("-" + scalar.substring(3), Integer.parseInt(p[1]));
                if (n != null) {
                    return n;
                }
            }
        }
        if (digitsButNotNumber(scalar)) {
            return null;
        }
        return radix(scalar, 10);
    }

    static final BigInteger U128_MAX = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);

    /**
     * {@code visit_int}: Long / BigInteger (u64), null when not an int. A
     * u128 / i128 that is past u64 / i64 fails (neither Value visitor takes
     * 128-bit integers); past those it is not an int (the float rules apply).
     */
    static Object visitInt(String v) {
        BigInteger u = unsigned(v);
        if (u != null && u.compareTo(U64_MAX) <= 0) {
            return u.bitLength() < 64 ? (Object) u.longValue() : u;
        }
        BigInteger n = negative(v);
        if (n != null && n.bitLength() < 64) {
            return n.longValue();
        }
        if ((u != null && u.compareTo(U128_MAX) <= 0)
                || (n != null && n.bitLength() < 128)) {
            throw fail("invalid type: integer `" + v + "` as i128");
        }
        return null;
    }

    private static final Pattern FLOAT_SYNTAX = Pattern.compile("[+-]?(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?");

    /** {@code parse_f64}. */
    static Double parseF64(String scalar) {
        String up = scalar;
        if (scalar.startsWith("+")) {
            up = scalar.substring(1);
            if (startsSign(up)) {
                return null;
            }
        }
        if (up.equals(".inf") || up.equals(".Inf") || up.equals(".INF")) {
            return Double.POSITIVE_INFINITY;
        }
        if (scalar.equals("-.inf") || scalar.equals("-.Inf") || scalar.equals("-.INF")) {
            return Double.NEGATIVE_INFINITY;
        }
        if (scalar.equals(".nan") || scalar.equals(".NaN") || scalar.equals(".NAN")) {
            return Double.NaN;
        }
        if (FLOAT_SYNTAX.matcher(up).matches()) {
            double d = Double.parseDouble(up);
            if (Double.isFinite(d)) {
                return d;
            }
        }
        return null;
    }

    @SuppressWarnings("unused")
    private static Optional<Anchor> anchorOf(CollectionStartEvent e) {
        return e.getAnchor();
    }
}
