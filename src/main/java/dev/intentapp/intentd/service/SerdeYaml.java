package dev.intentapp.intentd.service;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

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

    /**
     * {@code visit_int}: Long / BigInteger (u64), null when not an int; past
     * i64 / u64 fails.
     */
    static Object visitInt(String v) {
        BigInteger u = unsigned(v);
        if (u != null) {
            if (u.compareTo(U64_MAX) <= 0) {
                return u.bitLength() < 64 ? (Object) u.longValue() : u;
            }
            throw fail("JSON number out of range");
        }
        BigInteger n = negative(v);
        if (n != null) {
            if (n.bitLength() < 64) {
                return n.longValue();
            }
            throw fail("JSON number out of range");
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
