package dev.intentapp.intentd.service;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * intent-providers' Grok model parsers ({@code models.rs}): {@code grok models}
 * stdout (auth markers, a JSON payload, else text rows) and the JSON payload
 * shapes.
 */
final class GrokModels {
    private GrokModels() {}

    record Model(String modelId, String name, String description) {}

    record CommandOutput(Boolean authenticated, List<Model> models, String currentModelId) {}

    record Parsed(List<Model> models, String currentModelId) {}

    private static String valueToString(Object v) {
        return switch (v) {
            case String s -> s;
            case Number n -> Json.write(n);
            case null, default -> null;
        };
    }

    private static Long asI64(Object v) {
        return switch (v) {
            case Long l -> l;
            case Integer i -> (long) i;
            case BigInteger b when b.bitLength() < 64 -> b.longValue();
            case null, default -> null;
        };
    }

    static String thousandsSeparated(long n) {
        String digits = n == Long.MIN_VALUE ? "9223372036854775808" : Long.toString(Math.abs(n));
        var out = new StringBuilder();
        for (int i = 0; i < digits.length(); i++) {
            if (i > 0 && (digits.length() - i) % 3 == 0) {
                out.append(',');
            }
            out.append(digits.charAt(i));
        }
        return n < 0 ? "-" + out : out.toString();
    }

    private static String description(Map<?, ?> model) {
        if (model.get("description") instanceof String d) {
            String t = SkillService.rustTrim(d);
            if (!t.isEmpty()) {
                return t;
            }
        }
        var parts = new ArrayList<String>();
        if (model.get("agentType") instanceof String a) {
            String t = SkillService.rustTrim(a);
            if (!t.isEmpty()) {
                parts.add(t);
            }
        }
        Object cw = model.containsKey("contextWindow")
                ? model.get("contextWindow")
                : model.containsKey("contextWindowTokens") ? model.get("contextWindowTokens") : model.get("maxContextTokens");
        Long n = asI64(cw);
        if (n != null) {
            parts.add(thousandsSeparated(n) + " token context");
        }
        return parts.isEmpty() ? null : String.join(" · ", parts);
    }

    private static Model fromValue(Object value) {
        if (!(value instanceof Map<?, ?> m)) {
            return null;
        }
        String id = valueToString(m.get("modelId"));
        if (id == null) {
            id = valueToString(m.get("id"));
        }
        if (id == null) {
            id = valueToString(m.get("value"));
        }
        if (id == null) {
            return null;
        }
        id = SkillService.rustTrim(id);
        if (id.isEmpty()) {
            return null;
        }
        String name = valueToString(m.get("name"));
        if (name == null) {
            name = valueToString(m.get("label"));
        }
        if (name == null) {
            name = valueToString(m.get("displayName"));
        }
        if (name != null) {
            name = SkillService.rustTrim(name);
        }
        if (name == null || name.isEmpty()) {
            name = id;
        }
        return new Model(id, name, description(m));
    }

    private static List<Model> modelsFromValue(Object value) {
        List<?> candidates = List.of();
        if (value instanceof List<?> l) {
            candidates = l;
        } else if (value instanceof Map<?, ?> m) {
            Object[] options = {
                m.get("availableModels"),
                m.get("models"),
                m.get("data"),
                m.get("modelState") instanceof Map<?, ?> s ? s.get("availableModels") : null,
                m.get("models") instanceof Map<?, ?> mm ? mm.get("availableModels") : null,
            };
            for (Object o : options) {
                if (o instanceof List<?> l) {
                    candidates = l;
                    break;
                }
            }
        }
        var seen = new HashSet<String>();
        var models = new ArrayList<Model>();
        for (Object c : candidates) {
            Model model = fromValue(c);
            if (model != null && seen.add(model.modelId())) {
                models.add(model);
            }
        }
        return models;
    }

    /** {@code parse_grok_initialize_models}. */
    static Parsed parseInitializeModels(Object result) {
        Object state = result;
        if (result instanceof Map<?, ?> r) {
            if (r.get("modelState") != null) {
                state = r.get("modelState");
            } else if (r.get("models") != null) {
                state = r.get("models");
            }
        }
        String current = null;
        if (state instanceof Map<?, ?> s && s.get("currentModelId") instanceof String c) {
            current = c;
        } else if (result instanceof Map<?, ?> r && r.get("currentModelId") instanceof String c) {
            current = c;
        }
        return new Parsed(modelsFromValue(state), current);
    }

    private static List<String> preambleStripped(String stdout) {
        var out = new ArrayList<String>();
        for (String line : SkillService.lines(stdout)) {
            String t = SkillService.rustTrim(line);
            if (!t.isEmpty() && !t.toLowerCase(Locale.ROOT).startsWith("update available")) {
                out.add(t);
            }
        }
        return out;
    }

    private static boolean asciiAlnum(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9');
    }

    static String labelFromModelId(String id) {
        String spaced = id.replace('-', ' ').replace('_', ' ');
        var out = new StringBuilder();
        boolean wordStart = true;
        for (int i = 0; i < spaced.length(); i++) {
            char c = spaced.charAt(i);
            if (wordStart && asciiAlnum(c)) {
                out.append(Character.toUpperCase(c));
                wordStart = false;
            } else {
                out.append(c);
                if (!(asciiAlnum(c) || c == '_')) {
                    wordStart = true;
                }
            }
        }
        return out.toString();
    }

    static boolean isModelIdLike(String v) {
        if (v.isEmpty()) {
            return false;
        }
        char first = v.charAt(0);
        if (!((first >= 'a' && first <= 'z')
                || (first >= 'A' && first <= 'Z'))) {
            return false;
        }
        for (int i = 1; i < v.length(); i++) {
            char c = v.charAt(i);
            if (!(asciiAlnum(c)
                    || c == '.'
                    || c == '_'
                    || c == ':'
                    || c == '/'
                    || c == '-')) {
                return false;
            }
        }
        return v.contains("-")
                || v.contains("/")
                || v.contains(":")
                || v.contains(".");
    }

    private static Object[] stripTrailingMarker(String value) {
        String end = SkillService.rustTrimEnd(value);
        for (String marker : List.of("(default)", "(current)")) {
            if (end.length() >= marker.length()) {
                int split = end.length() - marker.length();
                if (ModelNames.asciiEqIgnoreCase(end.substring(split), marker)) {
                    String head = SkillService.rustTrimEnd(end.substring(0, split));
                    if (head.length() < split) {
                        return new Object[] {head, true};
                    }
                }
            }
        }
        return new Object[] {end, false};
    }

    private static boolean wordBoundary(String s) {
        if (s.isEmpty()) {
            return true;
        }
        char c = s.charAt(0);
        return !(asciiAlnum(c) || c == '_');
    }

    private static boolean isHeaderOrStatusLine(String line) {
        String lower = line.toLowerCase(Locale.ROOT);
        if (lower.contains("logged in") || lower.contains("authenticated") || lower.contains("available model")) {
            return true;
        }
        if (lower.startsWith("model")) {
            String rest = lower.substring(5);
            if (wordBoundary(rest) || (rest.startsWith("id") && wordBoundary(rest.substring(2)))) {
                return true;
            }
        }
        return !line.isEmpty() && (line.chars().allMatch(c -> c == '-') || line.chars().allMatch(c -> c == '='));
    }

    private static List<String> splitOnColumnGaps(String line) {
        var columns = new ArrayList<String>();
        int start = 0;
        int i = 0;
        int n = line.length();
        while (i < n) {
            char c = line.charAt(i);
            boolean gap = c == '\t'
                    || (c == ' ' && i + 1 < n && line.charAt(i + 1) == ' ');
            if (gap) {
                if (start < i) {
                    columns.add(SkillService.rustTrim(line.substring(start, i)));
                }
                while (i < n && (line.charAt(i) == ' ' || line.charAt(i) == '\t')) {
                    i++;
                }
                start = i;
            } else {
                i++;
            }
        }
        if (start < n) {
            columns.add(SkillService.rustTrim(line.substring(start)));
        }
        columns.removeIf(String::isEmpty);
        return columns;
    }

    private static boolean leadingJunk(int cp) {
        return Character.isWhitespace(cp)
                || Character.isSpaceChar(cp)
                || cp == '•'
                || cp == '*'
                || cp == '-';
    }

    private static Object[] parseTextLine(String line) {
        if (isHeaderOrStatusLine(line)) {
            return null;
        }
        int at = 0;
        while (at < line.length()) {
            int cp = line.codePointAt(at);
            if (!leadingJunk(cp)) {
                break;
            }
            at += Character.charCount(cp);
        }
        Object[] stripped = stripTrailingMarker(line.substring(at));
        String cleaned = (String) stripped[0];
        boolean current = (Boolean) stripped[1];
        if (cleaned.isEmpty()) {
            return null;
        }
        List<String> columns;
        if (cleaned.contains("|")) {
            columns = new ArrayList<>();
            for (String c : cleaned.split("\\|", -1)) {
                String t = SkillService.rustTrim(c);
                if (!t.isEmpty()) {
                    columns.add(t);
                }
            }
        } else {
            columns = splitOnColumnGaps(cleaned);
        }
        String id;
        String label;
        List<String> desc;
        if (columns.size() > 1) {
            id = columns.get(0);
            label = columns.get(1);
            desc = columns.subList(2, columns.size());
        } else {
            var ws = SkillService.splitWhitespace(cleaned);
            id = ws.isEmpty() ? "" : ws.get(0);
            label = ws.size() > 1 ? ws.get(1) : null;
            desc = List.of();
        }
        if (id.isEmpty() || !isModelIdLike(id)) {
            return null;
        }
        String description = desc.isEmpty() ? null : String.join(" ", desc);
        String name = label != null && !label.equals(id)
                ? label
                : labelFromModelId(id);
        return new Object[] {new Model(id, name, description), current};
    }

    /** {@code parse_grok_models_command_output}. */
    static CommandOutput parseCommandOutput(String stdout) {
        var lines = preambleStripped(stdout);
        String text = String.join("\n", lines);
        String lower = text.toLowerCase(Locale.ROOT);
        Boolean authenticated = null;
        if (lower.contains("you are logged in")) {
            authenticated = true;
        } else if (lower.contains("you are not authenticated")
                || lower.contains("not logged in")
                || lower.contains("login required")
                || lower.contains("please login")
                || lower.contains("please log in")) {
            authenticated = false;
        }
        var candidates = new ArrayList<String>();
        candidates.add(text);
        candidates.addAll(lines);
        for (String c : candidates) {
            Object parsed;
            try {
                parsed = Json.parse(c);
            } catch (RuntimeException e) {
                continue;
            }
            Parsed p = parseInitializeModels(parsed);
            if (!p.models().isEmpty()) {
                return new CommandOutput(authenticated, p.models(), p.currentModelId());
            }
        }
        var models = new ArrayList<Model>();
        String current = null;
        for (String line : lines) {
            Object[] r = parseTextLine(line);
            if (r == null) {
                continue;
            }
            Model m = (Model) r[0];
            if ((Boolean) r[1]) {
                current = m.modelId();
            }
            models.add(m);
        }
        return new CommandOutput(authenticated, models, current);
    }

    /** {@code grok_wire_rows}. */
    static List<Map<String, Object>> wireRows(List<Model> models) {
        var rows = new ArrayList<Map<String, Object>>();
        for (Model m : models) {
            rows.add(ProviderModelParse.wireRow(m.modelId(), m.name(), "grok",
                    m.description()));
        }
        return rows;
    }
}
