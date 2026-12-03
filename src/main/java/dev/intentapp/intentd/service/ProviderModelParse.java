package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * intentd's {@code provider_models/parse.rs}: adapter payloads and CLI output
 * to PROTOCOL §5.30 model rows {@code {id, name, provider, description?,
 * effortLevels?, isDefault?}}.
 */
final class ProviderModelParse {
    private ProviderModelParse() {}

    static final List<String> CODEX_EFFORTS = List.of("low", "medium", "high", "xhigh", "max", "ultra");

    private static Map<?, ?> unwrap(Object payload) {
        Map<?, ?> p = payload instanceof Map<?, ?> m ? m : Map.of();
        if (p.containsKey("update")) {
            return p.get("update") instanceof Map<?, ?> u ? u : Map.of();
        }
        if (p.containsKey("sessionUpdate")) {
            return p.get("sessionUpdate") instanceof Map<?, ?> u ? u : Map.of();
        }
        return p;
    }

    private static List<?> nonEmptyList(Object v) {
        return v instanceof List<?> l && !l.isEmpty()
                ? l
                : null;
    }

    /** {@code extract_standard_available_models}. */
    static List<?> standardModels(Map<?, ?> update) {
        Object models = update.get("models");
        List<?> l = models instanceof Map<?, ?> m ? nonEmptyList(m.get("availableModels")) : null;
        if (l == null) {
            l = nonEmptyList(update.get("availableModels"));
        }
        if (l == null && models instanceof Map<?, ?> m) {
            l = nonEmptyList(m.get("available"));
        }
        if (l == null) {
            l = nonEmptyList(models);
        }
        return l;
    }

    private static Map<?, ?> modelSelect(Map<?, ?> update) {
        if (!(update.get("configOptions") instanceof List<?> options)) {
            return null;
        }
        for (String key : List.of("id", "category")) {
            for (Object o : options) {
                if (o instanceof Map<?, ?> m && "model".equals(m.get(key)) && nonEmptyList(m.get("options")) != null) {
                    return m;
                }
            }
        }
        return null;
    }

    /** {@code extract_config_options_models}. */
    static List<?> configOptionModels(Map<?, ?> update) {
        Map<?, ?> select = modelSelect(update);
        return select == null ? null : (List<?>) select.get("options");
    }

    static List<?> availableModels(Object payload) {
        Map<?, ?> update = unwrap(payload);
        List<?> l = standardModels(update);
        return l != null ? l : configOptionModels(update);
    }

    /** {@code extract_thought_level_values}. */
    static List<String> thoughtLevels(Object payload) {
        Map<?, ?> update = unwrap(payload);
        if (!(update.get("configOptions") instanceof List<?> options)) {
            return null;
        }
        Map<?, ?> option = null;
        for (Object o : options) {
            if (o instanceof Map<?, ?> m && "thought_level".equals(m.get("category")) && "select".equals(m.get("type"))) {
                option = m;
                break;
            }
        }
        if (option == null || !(option.get("options") instanceof List<?> entries)) {
            return null;
        }
        var values = new ArrayList<String>();
        for (Object entry : entries) {
            List<?> inner = entry instanceof Map<?, ?> em && em.get("options") instanceof List<?> l
                    ? l
                    : List.of(entry);
            for (Object e : inner) {
                if (e instanceof Map<?, ?> m && m.get("value") instanceof String v) {
                    String t = SkillService.rustTrim(v);
                    if (!t.isEmpty() && !ModelNames.asciiEqIgnoreCase(t, "default")) {
                        values.add(t);
                    }
                }
            }
        }
        return values.isEmpty() ? null : values;
    }

    record Fields(String id, String name, String description) {}

    /** {@code entry_fields}. */
    static Fields entryFields(Object entry) {
        if (!(entry instanceof Map<?, ?> m)) {
            return null;
        }
        String id = null;
        for (String k : List.of("modelId", "id", "value")) {
            if (m.get(k) instanceof String s) {
                id = SkillService.rustTrim(s);
                break;
            }
        }
        if (id == null || id.isEmpty()) {
            return null;
        }
        String name = null;
        for (String k : List.of("name", "displayName", "label")) {
            if (m.get(k) instanceof String s) {
                name = SkillService.rustTrim(s);
                break;
            }
        }
        if (name == null || name.isEmpty()) {
            name = id;
        }
        String description = m.get("description") instanceof String d && !SkillService.rustTrim(d).isEmpty()
                ? SkillService.rustTrim(d)
                : null;
        return new Fields(id, name, description);
    }

    /** {@code entry_effort_levels}. */
    static List<String> entryEffortLevels(Object entry) {
        if (!(entry instanceof Map<?, ?> m)) {
            return null;
        }
        for (String key : List.of("supportedEffortLevels", "effortLevels")) {
            if (!(m.get(key) instanceof List<?> raw)) {
                continue;
            }
            var levels = new ArrayList<String>();
            for (Object o : raw) {
                if (o instanceof String s && !SkillService.rustTrim(s).isEmpty()) {
                    levels.add(SkillService.rustTrim(s));
                }
            }
            if (!levels.isEmpty()) {
                return levels;
            }
        }
        return null;
    }

    static Map<String, Object> wireRow(String id, String name, String provider,
            String description) {
        var row = new LinkedHashMap<String, Object>();
        row.put("id", id);
        row.put("name", name);
        row.put("provider", provider);
        if (description != null) {
            row.put("description", description);
        }
        return row;
    }

    static Map<String, Object> withEffortLevels(Map<String, Object> row, List<String> levels) {
        if (levels != null) {
            row.put("effortLevels", new ArrayList<Object>(levels));
        }
        return row;
    }

    static String codexEffort(String value) {
        for (String e : CODEX_EFFORTS) {
            if (ModelNames.asciiEqIgnoreCase(value, e)) {
                return e;
            }
        }
        return ModelNames.asciiEqIgnoreCase(value, "none") ? "none" : null;
    }

    /** {@code strip_parenthesized_effort}: [base, level-or-null]. */
    static String[] stripParenthesizedEffort(String value) {
        String trimmed = SkillService.rustTrim(value);
        int open = trimmed.lastIndexOf('(');
        if (open < 0 || !trimmed.endsWith(")")) {
            return new String[] {trimmed, null};
        }
        String withoutClose = trimmed.substring(0, trimmed.length() - 1);
        if (open + 1 > withoutClose.length()) {
            return new String[] {trimmed, null};
        }
        String level = codexEffort(withoutClose.substring(open + 1));
        if (level == null) {
            return new String[] {trimmed, null};
        }
        String base = SkillService.rustTrimEnd(trimmed.substring(0, open));
        if (base.isEmpty()) {
            return new String[] {trimmed, null};
        }
        return new String[] {base, level};
    }

    /** {@code strip_codex_id_effort}. */
    static String[] stripCodexIdEffort(String id, String nameEffort) {
        int open = id.lastIndexOf('[');
        if (open >= 0 && id.endsWith("]")) {
            String withoutClose = id.substring(0, id.length() - 1);
            if (open + 1 <= withoutClose.length()) {
                String level = codexEffort(withoutClose.substring(open + 1));
                if (level != null) {
                    String base = SkillService.rustTrimEnd(id.substring(0, open));
                    if (!base.isEmpty()) {
                        return new String[] {base, level};
                    }
                }
            }
        }
        String[] paren = stripParenthesizedEffort(id);
        if (paren[1] != null) {
            return paren;
        }
        String lower = ModelNames.asciiLower(id);
        for (String effort : CODEX_EFFORTS) {
            for (char sep : new char[] {'/', ':'}) {
                String suffix = sep + effort;
                if (lower.endsWith(suffix) && id.length() > suffix.length()) {
                    return new String[] {id.substring(0, id.length() - suffix.length()), effort};
                }
            }
        }
        if (nameEffort != null) {
            for (char sep : new char[] {'-', '_'}) {
                String suffix = sep + nameEffort;
                if (lower.endsWith(suffix) && id.length() > suffix.length()) {
                    return new String[] {id.substring(0, id.length() - suffix.length()), nameEffort};
                }
            }
        }
        return new String[] {id, null};
    }

    private static void pushUnique(List<String> values, List<String> additions) {
        for (String v : additions) {
            if (!values.contains(v)) {
                values.add(v);
            }
        }
    }

    private static final class CodexGroup {
        String id;
        String name;
        String description;
        final List<String> adapterLevels = new ArrayList<>();
        final List<String> inferredLevels = new ArrayList<>();
    }

    private static List<CodexGroup> codexGroups(List<?> candidates, boolean inferVariantEffort) {
        var groups = new ArrayList<CodexGroup>();
        for (Object entry : candidates) {
            Fields f = entryFields(entry);
            if (f == null) {
                continue;
            }
            String[] nameSplit = stripParenthesizedEffort(f.name());
            String name = nameSplit[0];
            String nameEffort = nameSplit[1];
            String[] idSplit = stripCodexIdEffort(f.id(), nameEffort);
            String id = idSplit[0];
            String inferred = inferVariantEffort ? (idSplit[1] != null ? idSplit[1] : nameEffort) : null;
            if (name.equals(f.name()) && f.name().equals(f.id()) && !id.equals(f.id())) {
                name = id;
            }
            CodexGroup group = null;
            for (var g : groups) {
                if (ModelNames.asciiEqIgnoreCase(g.id, id)) {
                    group = g;
                    break;
                }
            }
            if (group == null) {
                group = new CodexGroup();
                group.id = id;
                group.name = name;
                groups.add(group);
            }
            if (inferred == null && group.description == null) {
                group.description = f.description();
            }
            List<String> levels = entryEffortLevels(entry);
            if (levels != null) {
                pushUnique(group.adapterLevels, levels);
            }
            if (inferred != null) {
                pushUnique(group.inferredLevels, List.of(inferred));
            }
        }
        return groups;
    }

    /** {@code parse_acp_models}. */
    static List<Map<String, Object>> parseAcpModels(Object payload, String provider) {
        return acpModelRows(payload, provider, availableModels(payload));
    }

    /** {@code parse_acp_config_option_models}. */
    static List<Map<String, Object>> parseAcpConfigOptionModels(Object payload, String provider) {
        Map<?, ?> update = unwrap(payload);
        List<?> c = configOptionModels(update);
        return acpModelRows(payload, provider,
                c != null ? c : standardModels(update));
    }

    private static List<Map<String, Object>> acpModelRows(Object payload, String provider,
            List<?> candidates) {
        var rows = new ArrayList<Map<String, Object>>();
        if (candidates == null) {
            return rows;
        }
        List<String> sessionLevels = thoughtLevels(payload);
        for (Object c : candidates) {
            List<?> entries = c instanceof Map<?, ?> m && m.get("options") instanceof List<?> inner && m.containsKey("group")
                    ? inner
                    : List.of(c);
            for (Object entry : entries) {
                Fields f = entryFields(entry);
                if (f == null) {
                    continue;
                }
                List<String> levels = entryEffortLevels(entry);
                rows.add(
                        withEffortLevels(
                                wireRow(f.id(), f.name(), provider,
                                        f.description()),
                                levels != null ? levels : sessionLevels));
            }
        }
        resolveDefaultRow(rows, modelCurrentValue(payload));
        return rows;
    }

    /** {@code extract_model_current_value}. */
    static String modelCurrentValue(Object payload) {
        Map<?, ?> select = modelSelect(unwrap(payload));
        if (select == null || !(select.get("currentValue") instanceof String v)) {
            return null;
        }
        String t = SkillService.rustTrim(v);
        return t.isEmpty() ? null : t;
    }

    static boolean isDefaultPseudoRow(Map<?, ?> row) {
        return row.get("id") instanceof String id && ModelNames.asciiEqIgnoreCase(id, "default");
    }

    private static String rowFamilyDisplay(Map<?, ?> row) {
        var candidates = new ArrayList<String>();
        for (String key : List.of("name", "description")) {
            if (row.get(key) instanceof String s) {
                candidates.add(s);
            }
        }
        return ModelNames.versionBearingDisplay(candidates);
    }

    private static Integer pseudoDefaultSibling(List<Map<String, Object>> rows, int pseudo) {
        String family = rowFamilyDisplay(rows.get(pseudo));
        if (family == null) {
            return null;
        }
        Integer found = null;
        for (int i = 0; i < rows.size(); i++) {
            if (i != pseudo && family.equals(rowFamilyDisplay(rows.get(i)))) {
                if (found != null) {
                    return null;
                }
                found = i;
            }
        }
        return found;
    }

    /** {@code resolve_default_row}. */
    static void resolveDefaultRow(List<Map<String, Object>> rows, String currentValue) {
        Integer pseudo = null;
        for (int i = 0; i < rows.size(); i++) {
            if (isDefaultPseudoRow(rows.get(i))) {
                pseudo = i;
                break;
            }
        }
        Integer target = null;
        if (currentValue != null && !ModelNames.asciiEqIgnoreCase(currentValue, "default")) {
            for (int i = 0; i < rows.size(); i++) {
                if (currentValue.equals(rows.get(i).get("id"))) {
                    target = i;
                    break;
                }
            }
        }
        if (target == null && pseudo != null) {
            target = pseudoDefaultSibling(rows, pseudo);
        }
        if (target != null) {
            rows.get(target).put("isDefault", true);
        }
        if (rows.stream().anyMatch(r -> !isDefaultPseudoRow(r))) {
            rows.removeIf(ProviderModelParse::isDefaultPseudoRow);
        }
    }

    /** {@code parse_codex_acp_models}. */
    static List<Map<String, Object>> parseCodexAcpModels(Object payload) {
        Map<?, ?> update = unwrap(payload);
        List<?> standard = standardModels(update);
        List<?> config = configOptionModels(update);
        List<?> candidates = standard != null ? standard : config;
        var out = new ArrayList<Map<String, Object>>();
        if (candidates == null) {
            return out;
        }
        var groups = codexGroups(candidates, true);
        if (standard != null && config != null) {
            for (var g : codexGroups(config, false)) {
                if (groups.stream().noneMatch(s -> ModelNames.asciiEqIgnoreCase(s.id, g.id))) {
                    groups.add(g);
                }
            }
        }
        for (var g : groups) {
            List<String> levels = null;
            if (!g.adapterLevels.isEmpty() || !g.inferredLevels.isEmpty()) {
                var l = new ArrayList<String>();
                for (String effort : CODEX_EFFORTS) {
                    boolean any = false;
                    for (String lvl : g.adapterLevels) {
                        any |= ModelNames.asciiEqIgnoreCase(lvl, effort);
                    }
                    for (String lvl : g.inferredLevels) {
                        any |= ModelNames.asciiEqIgnoreCase(lvl, effort);
                    }
                    if (any) {
                        l.add(effort);
                    }
                }
                pushUnique(l,
                        g.adapterLevels.stream()
                         .filter(lvl -> codexEffort(lvl) == null)
                         .toList());
                levels = l.isEmpty() ? null : l;
            }
            out.add(withEffortLevels(wireRow(g.id, g.name, "codex", g.description), levels));
        }
        return out;
    }

    private static String capitalize(String s) {
        if (s.isEmpty()) {
            return s;
        }
        int first = s.codePointAt(0);
        return new String(Character.toChars(first)).toUpperCase(Locale.ROOT) + s.substring(Character.charCount(first));
    }

    static final List<String> OPENCODE_NO_RETENTION_FREE_MODELS = List.of("opencode/deepseek-v4.1-flash-free", "opencode/hy4-flash-free", "opencode/mimo-v2.6-flash-free");

    private static boolean opencodeFree(String id) {
        if (!id.startsWith("opencode/")) {
            return false;
        }
        String model = id.substring("opencode/".length());
        return model.endsWith("-free") || model.equals("big-pickle");
    }

    private static String titleCaseModel(String modelId) {
        var words = new ArrayList<String>();
        for (String w : SkillService.splitWhitespace(modelId.replace('-', ' '))) {
            words.add(capitalize(w));
        }
        return String.join(" ", words);
    }

    /** {@code parse_opencode_models}. */
    static List<Map<String, Object>> parseOpencodeModels(String stdout) {
        var rows = new ArrayList<Map<String, Object>>();
        for (String line : SkillService.lines(stdout)) {
            String trimmed = SkillService.rustTrim(line);
            if (trimmed.isEmpty() || !trimmed.contains("/")) {
                continue;
            }
            int slash = trimmed.indexOf('/');
            String provider = trimmed.substring(0, slash);
            String model = trimmed.substring(slash + 1);
            if (provider.isEmpty() || model.isEmpty()) {
                continue;
            }
            rows.add(wireRow(trimmed, capitalize(provider) + " " + titleCaseModel(model), "opencode", null));
        }
        if (!rows.isEmpty() && rows.stream().allMatch(r -> opencodeFree((String) r.get("id")))) {
            for (String preferred : OPENCODE_NO_RETENTION_FREE_MODELS) {
                var hit = rows.stream()
                              .filter(r -> preferred.equals(r.get("id")))
                              .findFirst();
                if (hit.isPresent()) {
                    hit.get().put("isDefault", true);
                    break;
                }
            }
        } else if (rows.isEmpty()) {
            // vacuous "all free" with no rows: nothing to mark
        }
        return rows;
    }

    /** {@code clean_display_text} (intent-providers cursor). */
    static String cleanDisplayText(String text) {
        var sb = new StringBuilder();
        text.codePoints()
            .filter(c ->
                    c != 0x200B
                            && c != 0x200C
                            && c != 0x200D
                            && c != 0x2060
                            && c != 0xFEFF)
            .forEach(sb::appendCodePoint);
        return String.join(" ", SkillService.splitWhitespace(sb.toString()));
    }

    /** {@code parse_cursor_available_models}. */
    static List<Map<String, Object>> parseCursorAvailableModels(Object result) {
        var rows = new ArrayList<Map<String, Object>>();
        if (!(result instanceof Map<?, ?> r) || !(r.get("models") instanceof List<?> models)) {
            return rows;
        }
        for (Object o : models) {
            if (!(o instanceof Map<?, ?> m) || !(m.get("value") instanceof String v)) {
                continue;
            }
            String id = SkillService.rustTrim(v);
            if (id.isEmpty()) {
                continue;
            }
            String name = m.get("name") instanceof String n ? cleanDisplayText(n) : "";
            var row = wireRow(id, name.isEmpty() ? id : name, "cursor",
                    null);
            if (id.equals("default")) {
                row.put("isDefault", true);
            }
            rows.add(row);
        }
        return rows;
    }

    /** {@code is_auth_required_error}. */
    static boolean isAuthRequiredError(long code, String message) {
        if (code == 401) {
            return true;
        }
        String normalized = message.toLowerCase(Locale.ROOT)
                .replace('_', ' ')
                .replace('-', ' ');
        for (String needle : List.of(
                "auth required",
                "authentication required",
                "failed to authenticate: oauth session expired and could not be refreshed",
                "not logged in",
                "not authenticated",
                "unauthorized",
                "please login",
                "please log in",
                "please signin",
                "please sign in")) {
            if (normalized.contains(needle)) {
                return true;
            }
        }
        return false;
    }

    static String debug(Object v) {
        return Json.write(v);
    }
}
