package dev.intentapp.intentd.mcp;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

/**
 * The {@code toon-format} 0.7.0 encoder ({@code encode_default}: comma
 * delimiter, two-space indent) intentd uses for structured {@code
 * workspace_api} results: objects as {@code key: value} lines, primitive
 * arrays inline, uniform object arrays and keyed objects as tables (nested
 * uniform objects become field groups), everything else as list items.
 */
public final class Toon {
    private Toon() {}

    static final int MAX_DEPTH = 256;

    /** A depth past {@link #MAX_DEPTH}. */
    public static final class ToonError extends Exception {
        ToonError(String m) {
            super(m, null, false, false);
        }
    }

    private record Field(String name, List<Field> children) {}

    public static String encode(Object value) throws ToonError {
        Object v = normalize(value, 0);
        var lines = new ArrayList<String>();
        if (v instanceof List<?> arr) {
            arrayLines(null, arr, 0, lines);
        } else if (v instanceof Map<?, ?> obj) {
            List<Field> fields = keyedTabularFields(obj);
            if (fields != null) {
                keyedObjectLines(null, obj, fields, 0, lines);
            } else {
                objectLines(obj, 0, lines);
            }
        } else if (v instanceof String s && s.startsWith("﻿")) {
            lines.add(quote(s));
        } else {
            lines.add(primitive(v));
        }
        return String.join("\n", lines);
    }

    // ---- numbers -------------------------------------------------------------------------------

    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    /**
     * serde_json numbers as toon {@code Number}: Long / BigInteger (u64) /
     * Double.
     */
    private static Object normalize(Object v, int depth) {
        if (depth > MAX_DEPTH) {
            return v;
        }
        if (v instanceof Double d) {
            if (d.isNaN() || d.isInfinite()) {
                return null;
            }
            if (d == 0.0) {
                return 0L;
            }
            return d;
        }
        if (v instanceof BigInteger b && (b.signum() < 0 || b.compareTo(U64_MAX) > 0)) {
            return b.doubleValue();
        }
        if (v instanceof BigDecimal b) {
            return normalize(b.doubleValue(), depth);
        }
        if (v instanceof Map<?, ?> m) {
            var out = new LinkedHashMap<String, Object>();
            m.forEach((k, val) -> out.put(String.valueOf(k), normalize(val, depth + 1)));
            return out;
        }
        if (v instanceof List<?> l) {
            var out = new ArrayList<Object>(l.size());
            for (Object o : l) {
                out.add(normalize(o, depth + 1));
            }
            return out;
        }
        return v;
    }

    static String number(Object n) {
        if (n instanceof Long || n instanceof Integer) {
            return n.toString();
        }
        if (n instanceof BigInteger b) {
            return b.toString();
        }
        double f = ((Number) n).doubleValue();
        if (Double.isFinite(f)
                && f == Math.rint(f)
                && f >= -9.223372036854775808E18
                && f < 9.223372036854775807E18) {
            return Long.toString((long) f);
        }
        if (Double.isFinite(f)
                && f == Math.rint(f)
                && f >= 0
                && f < 1.8446744073709551615E19) {
            return new BigDecimal(f)
                    .toBigInteger()
                    .toString();
        }
        String s = new BigDecimal(Double.toString(f)).toPlainString();
        if (!s.contains(".")) {
            return s;
        }
        int dot = s.indexOf('.');
        String intPart = s.substring(0, dot);
        String frac = s.substring(dot + 1);
        int end = frac.length();
        while (end > 0 && frac.charAt(end - 1) == '0') {
            end--;
        }
        frac = frac.substring(0, end);
        return frac.isEmpty() ? intPart : intPart + "." + frac;
    }

    // ---- strings -------------------------------------------------------------------------------

    static String escape(String s) {
        var r = new StringBuilder(s.length());
        s.codePoints().forEach(ch -> {
            switch (ch) {
                case '\\' -> r.append("\\\\");
                case '"' -> r.append("\\\"");
                case '\n' -> r.append("\\n");
                case '\r' -> r.append("\\r");
                case '\t' -> r.append("\\t");
                default -> {
                    if (ch <= 0x1F) {
                        r.append(String.format("\\u%04x", ch));
                    } else {
                        r.appendCodePoint(ch);
                    }
                }
            }
        });
        return r.toString();
    }

    static String quote(String s) {
        return "\"" + escape(s) + "\"";
    }

    static boolean validUnquotedKey(String key) {
        byte[] b = key.getBytes(StandardCharsets.UTF_8);
        if (b.length == 0) {
            return false;
        }
        int first = b[0] & 0xFF;
        if (!((first >= 'a' && first <= 'z')
                || (first >= 'A' && first <= 'Z')
                || first == '_')) {
            return false;
        }
        for (int i = 1; i < b.length; i++) {
            int c = b[i] & 0xFF;
            if (!((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '_'
                    || c == '.')) {
                return false;
            }
        }
        return true;
    }

    static boolean numericLike(String s) {
        int i = 0;
        int n = s.length();
        if (i < n && (s.charAt(0) == '+' || s.charAt(0) == '-')) {
            i = 1;
        }
        int intStart = i;
        while (i < n && Character.isDigit(s.charAt(i)) && s.charAt(i) < 128) {
            i++;
        }
        if (i == intStart) {
            return false;
        }
        if (i < n && s.charAt(i) == '.') {
            i++;
            int fs = i;
            while (i < n && s.charAt(i) >= '0' && s.charAt(i) <= '9') {
                i++;
            }
            if (i == fs) {
                return false;
            }
        }
        if (i < n && (s.charAt(i) == 'e' || s.charAt(i) == 'E')) {
            i++;
            if (i < n && (s.charAt(i) == '+' || s.charAt(i) == '-')) {
                i++;
            }
            int es = i;
            while (i < n && s.charAt(i) >= '0' && s.charAt(i) <= '9') {
                i++;
            }
            if (i == es) {
                return false;
            }
        }
        return i == n;
    }

    static boolean needsQuoting(String s) {
        if (s.isEmpty()) {
            return true;
        }
        if (s.startsWith(" ")
                || s.startsWith("\t")
                || s.endsWith(" ")
                || s.endsWith("\t")) {
            return true;
        }
        if (s.equals("null")
                || s.equals("true")
                || s.equals("false")
                || numericLike(s)) {
            return true;
        }
        for (char c : new char[] {':', '"', '\\', '[', ']', '{',
                '}'}) {
            if (s.indexOf(c) >= 0) {
                return true;
            }
        }
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) <= 0x1F) {
                return true;
            }
        }
        if (s.indexOf(',') >= 0) {
            return true;
        }
        return s.startsWith("-") || s.startsWith("#");
    }

    static String key(String k) {
        return validUnquotedKey(k) ? k : quote(k);
    }

    static boolean isPrimitive(Object v) {
        return !(v instanceof List<?>) && !(v instanceof Map<?, ?>);
    }

    static String primitive(Object v) {
        return switch (v) {
            case null -> "null";
            case Boolean b -> b.toString();
            case String s -> needsQuoting(s) ? quote(s) : s;
            case Number n -> number(n);
            default -> String.valueOf(v);
        };
    }

    private static String joinPrimitives(List<?> values) {
        var parts = new ArrayList<String>();
        for (Object o : values) {
            parts.add(primitive(o));
        }
        return String.join(",", parts);
    }

    // ---- tabular detection ---------------------------------------------------------------------

    private static List<Field> tabularFields(List<?> rows) {
        if (rows.isEmpty()) {
            return null;
        }
        var objs = new ArrayList<Map<?, ?>>();
        for (Object r : rows) {
            if (!(r instanceof Map<?, ?> m)) {
                return null;
            }
            objs.add(m);
        }
        return fieldsFromObjects(objs, 0);
    }

    private static List<Field> keyedTabularFields(Map<?, ?> obj) {
        if (obj.size() < 2) {
            return null;
        }
        var objs = new ArrayList<Map<?, ?>>();
        for (Object v : obj.values()) {
            if (!(v instanceof Map<?, ?> m) || m.isEmpty()) {
                return null;
            }
            objs.add(m);
        }
        return fieldsFromObjects(objs, 0);
    }

    private static List<Field> fieldsFromObjects(List<Map<?, ?>> objects, int depth) {
        var firstKeys = new ArrayList<Object>(objects.get(0).keySet());
        if (firstKeys.isEmpty()) {
            return null;
        }
        for (Map<?, ?> o : objects) {
            if (o.size() != firstKeys.size()) {
                return null;
            }
            for (Object k : firstKeys) {
                if (!o.containsKey(k)) {
                    return null;
                }
            }
        }
        var fields = new ArrayList<Field>();
        for (Object k : firstKeys) {
            var values = new ArrayList<Object>();
            for (Map<?, ?> o : objects) {
                values.add(o.get(k));
            }
            Field f = classify(String.valueOf(k), values, depth);
            if (f == null) {
                return null;
            }
            fields.add(f);
        }
        return fields;
    }

    private static Field classify(String name, List<Object> values, int depth) {
        if (values.stream().allMatch(Toon::isPrimitive)) {
            return new Field(name, null);
        }
        if (depth >= MAX_DEPTH) {
            return null;
        }
        var objs = new ArrayList<Map<?, ?>>();
        for (Object v : values) {
            if (!(v instanceof Map<?, ?> m) || m.isEmpty()) {
                return null;
            }
            objs.add(m);
        }
        List<Field> children = fieldsFromObjects(objs, depth + 1);
        return children == null ? null : new Field(name, children);
    }

    private static void rowLeaves(Map<?, ?> row, List<Field> fields,
            List<Object> leaves) {
        for (Field f : fields) {
            Object v = row.get(f.name());
            if (f.children() != null) {
                rowLeaves((Map<?, ?>) v, f.children(), leaves);
            } else {
                leaves.add(v);
            }
        }
    }

    // ---- lines ---------------------------------------------------------------------------------

    private static String header(int length, String k, List<Field> fields,
            boolean keyed) {
        var h = new StringBuilder();
        if (k != null) {
            h.append(key(k));
        }
        h.append('[').append(length);
        if (keyed) {
            h.append(':');
        }
        h.append(']');
        if (fields != null) {
            h.append('{');
            fieldSegment(fields, h);
            h.append('}');
        }
        h.append(':');
        return h.toString();
    }

    private static void fieldSegment(List<Field> fields, StringBuilder out) {
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) {
                out.append(',');
            }
            out.append(key(fields.get(i).name()));
            if (fields.get(i).children() != null) {
                out.append('{');
                fieldSegment(fields.get(i).children(), out);
                out.append('}');
            }
        }
    }

    private static void push(List<String> lines, int depth, String content) {
        lines.add("  ".repeat(depth) + content);
    }

    private static void pushItem(List<String> lines, int depth, String content) {
        lines.add("  ".repeat(depth) + "- " + content);
    }

    private static void checkDepth(int depth) throws ToonError {
        if (depth > MAX_DEPTH) {
            throw new ToonError("Maximum nesting depth of " + MAX_DEPTH + " exceeded");
        }
    }

    private static void objectLines(Map<?, ?> obj, int depth,
            List<String> lines)
            throws ToonError {
        checkDepth(depth);
        for (var e : obj.entrySet()) {
            keyValueLines(String.valueOf(e.getKey()), e.getValue(), depth, lines);
        }
    }

    private static void keyValueLines(String k, Object value, int depth,
            List<String> lines)
            throws ToonError {
        if (value instanceof List<?> arr) {
            arrayLines(k, arr, depth, lines);
        } else if (value instanceof Map<?, ?> obj) {
            List<Field> fields = keyedTabularFields(obj);
            if (fields != null) {
                keyedObjectLines(k, obj, fields, depth, lines);
                return;
            }
            push(lines, depth, key(k) + ":");
            if (!obj.isEmpty()) {
                objectLines(obj, depth + 1, lines);
            }
        } else {
            push(lines, depth, key(k) + ": " + primitive(value));
        }
    }

    private static void keyedObjectLines(String k, Map<?, ?> obj,
            List<Field> fields, int depth, List<String> lines) {
        push(lines, depth, header(obj.size(), k, fields, true));
        keyedRows(obj, fields, depth + 1, lines);
    }

    private static void keyedRows(Map<?, ?> obj, List<Field> fields,
            int depth, List<String> lines) {
        for (var e : obj.entrySet()) {
            var leaves = new ArrayList<Object>();
            rowLeaves((Map<?, ?>) e.getValue(), fields, leaves);
            push(lines, depth, key(String.valueOf(e.getKey())) + ": " + joinPrimitives(leaves));
        }
    }

    private static String inlineArray(List<?> values, String k) {
        String h = header(values.size(), k, null, false);
        return values.isEmpty() ? h : h + " " + joinPrimitives(values);
    }

    private static void arrayLines(String k, List<?> arr, int depth,
            List<String> lines)
            throws ToonError {
        checkDepth(depth);
        if (arr.isEmpty()) {
            push(lines, depth,
                    k != null ? key(k) + ": []" : "[]");
            return;
        }
        if (arr.stream().allMatch(Toon::isPrimitive)) {
            push(lines, depth, inlineArray(arr, k));
            return;
        }
        if (arr.stream().allMatch(v -> v instanceof List<?>) && arr.stream().allMatch(v -> ((List<?>) v).stream().allMatch(Toon::isPrimitive))) {
            push(lines, depth, header(arr.size(), k, null, false));
            for (Object v : arr) {
                pushItem(lines, depth + 1, inlineArray((List<?>) v, null));
            }
            return;
        }
        if (arr.stream().allMatch(v -> v instanceof Map<?, ?>)) {
            List<Field> fields = tabularFields(arr);
            if (fields != null) {
                push(lines, depth, header(arr.size(), k, fields, false));
                tabularRows(arr, fields, depth + 1, lines);
                return;
            }
        }
        push(lines, depth, header(arr.size(), k, null, false));
        for (Object item : arr) {
            listItem(item, depth + 1, lines);
        }
    }

    private static void tabularRows(List<?> rows, List<Field> fields, int depth,
            List<String> lines) {
        for (Object r : rows) {
            var leaves = new ArrayList<Object>();
            rowLeaves((Map<?, ?>) r, fields, leaves);
            push(lines, depth, joinPrimitives(leaves));
        }
    }

    private static void listItem(Object value, int depth, List<String> lines) throws ToonError {
        checkDepth(depth);
        if (value instanceof List<?> arr) {
            if (arr.stream().allMatch(Toon::isPrimitive)) {
                pushItem(lines, depth, inlineArray(arr, null));
            } else {
                pushItem(lines, depth, header(arr.size(), null, null, false));
                for (Object item : arr) {
                    listItem(item, depth + 1, lines);
                }
            }
        } else if (value instanceof Map<?, ?> obj) {
            objectAsListItem(obj, depth, lines);
        } else {
            pushItem(lines, depth, primitive(value));
        }
    }

    private static void objectAsListItem(Map<?, ?> obj, int depth,
            List<String> lines)
            throws ToonError {
        if (obj.isEmpty()) {
            push(lines, depth, "-");
            return;
        }
        var it = obj.entrySet().iterator();
        var first = it.next();
        String firstKey = String.valueOf(first.getKey());
        Object firstValue = first.getValue();
        var rest = new ArrayList<Entry<?, ?>>();
        it.forEachRemaining(rest::add);
        if (firstValue instanceof List<?> arr && !arr.isEmpty() && arr.stream().allMatch(v -> v instanceof Map<?, ?>)) {
            List<Field> fields = tabularFields(arr);
            if (fields != null) {
                pushItem(lines, depth, header(arr.size(), firstKey, fields, false));
                tabularRows(arr, fields, depth + 2, lines);
                for (var e : rest) {
                    keyValueLines(String.valueOf(e.getKey()), e.getValue(), depth + 1,
                            lines);
                }
                return;
            }
        }
        if (firstValue instanceof Map<?, ?> firstObj) {
            List<Field> fields = keyedTabularFields(firstObj);
            if (fields != null) {
                pushItem(lines, depth, header(firstObj.size(), firstKey, fields, true));
                keyedRows(firstObj, fields, depth + 2, lines);
                for (var e : rest) {
                    keyValueLines(String.valueOf(e.getKey()), e.getValue(), depth + 1,
                            lines);
                }
                return;
            }
        }
        String ek = key(firstKey);
        if (firstValue instanceof List<?> arr) {
            if (arr.isEmpty()) {
                pushItem(lines, depth, ek + ": []");
            } else if (arr.stream().allMatch(Toon::isPrimitive)) {
                pushItem(lines, depth, ek + inlineArray(arr, null));
            } else {
                pushItem(lines, depth, ek + header(arr.size(), null, null, false));
                for (Object item : arr) {
                    listItem(item, depth + 2, lines);
                }
            }
        } else if (firstValue instanceof Map<?, ?> firstObj) {
            pushItem(lines, depth, ek + ":");
            if (!firstObj.isEmpty()) {
                objectLines(firstObj, depth + 2, lines);
            }
        } else {
            pushItem(lines, depth, ek + ": " + primitive(firstValue));
        }
        for (var e : rest) {
            keyValueLines(String.valueOf(e.getKey()), e.getValue(), depth + 1,
                    lines);
        }
    }
}
