package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Plugins.Paths;
import dev.intentapp.intentd.service.SkillService.Meta;
import dev.intentapp.intentd.store.Store;

/**
 * File-backed specialist definitions ({@code specialist.*}, PROTOCOL §5.11),
 * ported from intentd's {@code specialists.rs} and {@code
 * specialists/claude_agents.rs}: markdown files with a flat frontmatter,
 * resolved project → user → bundled (the embedded v3.19 bundle under an
 * on-disk bundled folder), plus read-only Claude agent files as a fallback.
 * The resolved provider / model fields of list and get come with the agent
 * model catalog (Phase 5b).
 */
public final class SpecialistService {
    static final List<String> OPTIONAL_KEYS = List.of("codingAgent", "model", "reasoningEffort", "roleReminder", "agentType", "role",
            "icon");
    static final List<String> INHERITED_KEYS = List.of("codingAgent", "model", "reasoningEffort", "agentType", "role", "icon");
    static final List<String> ROLE_VALUES = List.of("orchestrator", "internal", "");
    static final List<String> BASELINE_KEYS = List.of("name", "description", "behaviorPrompt", "roleReminder", "reasoningEffort", "modelOptions");
    static final List<String> RETIRED_KEYS = List.of("modelTier");

    /** The embedded bundle ({@code EMBEDDED_BUNDLED_V3_19}): id → content. */
    static final Map<String, String> EMBEDDED = loadEmbedded();

    private static Map<String, String> loadEmbedded() {
        var out = new LinkedHashMap<String, String>();
        try {
            String index = resource("index.txt");
            for (String id : index.split("\n")) {
                if (!id.isBlank()) {
                    out.put(id.strip(), resource(id.strip() + ".md"));
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("bundled specialists: " + e, e);
        }
        return out;
    }

    private static String resource(String name) throws IOException {
        try (InputStream in = SpecialistService.class.getResourceAsStream("/dev/intentapp/intentd/specialists/" + name)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private final Store store;
    private volatile SettingsService settings;

    public SpecialistService(Store store) {
        this.store = store;
    }

    public void useSettings(SettingsService settings) {
        this.settings = settings;
    }

    public void register(Router router) {
        router.register("specialist.list", (p, c) -> list(p));
        router.register("specialist.get", (p, c) -> get(p));
        router.register("specialist.create", (p, c) -> create(p));
        router.register("specialist.edit", (p, c) -> edit(p));
        router.register("specialist.delete", (p, c) -> delete(p));
    }

    // ---- tiers --------------------------------------------------------------------------------

    /** One resolution context ({@code SpecialistsService}). */
    record Tiers(Path userDir, Path bundledDir, Map<String, String> embedded) {}

    private static Path nonEmptyEnv(String name) {
        String v = System.getenv(name);
        return v == null || v.isEmpty()
                ? null
                : Path.of(v);
    }

    static Path defaultUserDir() {
        Path relocated = nonEmptyEnv("INTENTD_USER_SPECIALISTS_DIR");
        if (relocated != null) {
            return relocated;
        }
        String home = System.getenv("HOME");
        return home == null || home.isEmpty()
                ? null
                : Path.of(home, ".intent", "specialists");
    }

    /**
     * {@code home_for_user_dir}: the home whose skills a user tier sees (the
     * process home for a relocated tier, else the parent of {@code
     * <home>/.intent/specialists}).
     */
    static Path homeForUserDir(Path userDir) {
        if (userDir.equals(nonEmptyEnv("INTENTD_USER_SPECIALISTS_DIR"))) {
            return Paths.home();
        }
        Path intent = userDir.getParent();
        if (intent == null || intent.getFileName() == null || !intent.getFileName()
                .toString()
                .equals(".intent")) {
            return null;
        }
        return intent.getParent();
    }

    static Path defaultBundledDir() {
        Path env = nonEmptyEnv("INTENTD_BUNDLED_SPECIALISTS_DIR");
        if (env != null) {
            return env;
        }
        String prop = System.getProperty("intentd.executable");
        var exe = prop != null && !prop.isEmpty()
                ? Optional.of(prop)
                : ProcessHandle.current()
                        .info()
                        .command();
        return exe.map(Path::of)
                  .map(Path::getParent)
                  .map(d -> d.resolve("resources").resolve("specialists"))
                  .orElse(null);
    }

    /** Test seam: fixed tiers. */
    volatile Tiers override;

    Tiers tiers() {
        if (override != null) {
            return override;
        }
        Object dir = settings == null ? null : settings.effective("specialists.dir");
        if (dir instanceof String d && !d.isEmpty()) {
            return new Tiers(defaultUserDir(), Path.of(d), Map.of());
        }
        Path replacement = nonEmptyEnv("INTENTD_SPECIALISTS_DIR");
        if (replacement != null) {
            return new Tiers(defaultUserDir(), replacement, Map.of());
        }
        return new Tiers(defaultUserDir(), defaultBundledDir(), EMBEDDED);
    }

    // ---- validation and frontmatter -----------------------------------------------------------

    static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    /** Errors the router maps to the raw message (-32602). */
    static RpcException raw(String message) {
        return RpcException.invalidParams(message);
    }

    static void validateId(String id) {
        if (id.isEmpty()
                || id.equals(".")
                || id.equals("..")
                || id.contains("/")
                || id.contains("\\")) {
            throw raw("invalid specialist id: " + Toml.rustDebug(id));
        }
    }

    static String parseScope(String scope) {
        return switch (scope) {
            case "project", "user" -> scope;
            case "bundled" -> throw raw("bundled specialists are read-only");
            default -> throw raw("invalid scope: " + Toml.rustDebug(scope));
        };
    }

    static String escapeYaml(String v) {
        return v.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\t", "\\t");
    }

    static String unescapeYaml(String v) {
        var out = new StringBuilder();
        int i = 0;
        while (i < v.length()) {
            int c = v.codePointAt(i);
            i += Character.charCount(c);
            if (c != '\\') {
                out.appendCodePoint(c);
                continue;
            }
            if (i >= v.length()) {
                out.append('\\');
                continue;
            }
            int n = v.codePointAt(i);
            i += Character.charCount(n);
            switch (n) {
                case 'n' -> out.append('\n');
                case 't' -> out.append('\t');
                case '"' -> out.append('"');
                case '\'' -> out.append('\'');
                case '\\' -> out.append('\\');
                default -> out.append('\\').appendCodePoint(n);
            }
        }
        return out.toString();
    }

    record Frontmatter(Map<String, Object> fields, String body) {}

    /**
     * {@code parse_frontmatter}: flat {@code key: value} lines between ---
     * fences.
     */
    static Frontmatter parseFrontmatter(String content) {
        String norm = content.replace("\r\n", "\n");
        String[] lines = norm.split("\n", -1);
        if (!SetContentRules.trimUnicode(lines[0]).equals("---")) {
            return new Frontmatter(new LinkedHashMap<>(), SetContentRules.trimUnicode(norm));
        }
        var fm = new ArrayList<String>();
        var body = new ArrayList<String>();
        boolean end = false;
        for (int i = 1; i < lines.length; i++) {
            if (end) {
                body.add(lines[i]);
            } else if (SetContentRules.trimUnicode(lines[i]).equals("---")) {
                end = true;
            } else {
                fm.add(lines[i]);
            }
        }
        if (!end) {
            return new Frontmatter(new LinkedHashMap<>(), SetContentRules.trimUnicode(norm));
        }
        var map = new LinkedHashMap<String, Object>();
        for (String line : fm) {
            int colon = line.indexOf(':');
            if (colon < 0) {
                continue;
            }
            String key = SetContentRules.trimUnicode(line.substring(0, colon));
            if (key.isEmpty() || RETIRED_KEYS.contains(key)) {
                continue;
            }
            String value = SetContentRules.trimUnicode(line.substring(colon + 1));
            if (value.getBytes(StandardCharsets.UTF_8).length >= 2
                    && ((value.startsWith("\"") && value.endsWith("\""))
                            || (value.startsWith("'") && value.endsWith("'")))) {
                char quote = value.charAt(0);
                value = value.substring(1, value.length() - 1);
                if (quote == '"') {
                    value = unescapeYaml(value);
                }
            }
            map.put(key, value);
        }
        return new Frontmatter(map, SetContentRules.trimUnicode(String.join("\n", body)));
    }

    private static boolean blank(String s) {
        return SetContentRules.trimUnicode(s).isEmpty();
    }

    /** {@code normalize_model_option_entry}. */
    static Map<String, Object> normalizeModelOption(Object entry) {
        if (!(entry instanceof Map<?, ?> obj) || !(obj.get("model") instanceof String rawModel) || blank(rawModel)) {
            return null;
        }
        String provider;
        String model;
        int colon = rawModel.indexOf(':');
        if (colon >= 0) {
            String prefix = rawModel.substring(0, colon);
            String rest = rawModel.substring(colon + 1);
            if (blank(prefix) || blank(rest)) {
                return null;
            }
            provider = SetContentRules.trimUnicode(prefix);
            model = SetContentRules.trimUnicode(rest);
        } else {
            provider = obj.get("provider") instanceof String p && !blank(p)
                    ? p
                    : null;
            model = rawModel;
        }
        var out = new LinkedHashMap<String, Object>();
        if (provider != null) {
            out.put("provider", provider);
        }
        out.put("model", model);
        out.put("hint", obj.get("hint") instanceof String h ? h : "");
        if (obj.get("reasoningEffort") instanceof String e && !blank(e)) {
            out.put("reasoningEffort", e);
        }
        return out;
    }

    /** {@code validate_model_options_spec}: null when absent. */
    static List<Object> validateModelOptions(Map<?, ?> spec) {
        if (!spec.containsKey("modelOptions")) {
            return null;
        }
        if (!(spec.get("modelOptions") instanceof List<?> arr)) {
            throw raw("modelOptions must be an array of { provider?, model, hint } objects");
        }
        var out = new ArrayList<Object>();
        for (Object entry : arr) {
            if (!(entry instanceof Map<?, ?> e)) {
                throw raw("modelOptions entries must be { provider?, model, hint } objects");
            }
            if (e.containsKey("provider") && !(e.get("provider") instanceof String p && !blank(p))) {
                throw raw("modelOptions entry provider must be a non-empty string");
            }
            if (e.containsKey("hint") && !(e.get("hint") instanceof String)) {
                throw raw("modelOptions entry hint must be a string");
            }
            if (e.containsKey("reasoningEffort") && !(e.get("reasoningEffort") instanceof String)) {
                throw raw("modelOptions entry reasoningEffort must be a string");
            }
            var normalized = normalizeModelOption(e);
            if (normalized == null) {
                throw raw("modelOptions entry model must be a non-empty string");
            }
            out.add(normalized);
        }
        return out;
    }

    static void rejectCompoundModel(String param, String value) {
        if (value.contains(":")) {
            throw raw(param + " must be a bare model id without ':' (got \"" + value + "\"); pass the provider separately alongside the bare model");
        }
    }

    static List<Object> validateTeamAgents(Map<?, ?> spec) {
        if (!spec.containsKey("teamAgents")) {
            return null;
        }
        if (!(spec.get("teamAgents") instanceof List<?> arr)) {
            throw raw("teamAgents must be an array of specialist-id strings");
        }
        var out = new ArrayList<Object>();
        for (Object e : arr) {
            if (!(e instanceof String s) || blank(s)) {
                throw raw("teamAgents entries must be non-empty strings");
            }
            out.add(s);
        }
        return out;
    }

    static List<Object> validateAliases(Map<?, ?> spec) {
        if (!spec.containsKey("aliases")) {
            return null;
        }
        if (!(spec.get("aliases") instanceof List<?> arr)) {
            throw raw("aliases must be an array of specialist-id strings");
        }
        var out = new ArrayList<Object>();
        for (Object e : arr) {
            if (!(e instanceof String s) || blank(s)) {
                throw raw("aliases entries must be non-empty strings");
            }
            try {
                validateId(s);
            } catch (RpcException ex) {
                throw raw("aliases entries must be valid specialist ids: " + Toml.rustDebug(s));
            }
            out.add(s);
        }
        return out;
    }

    private static List<Object> lenientList(String raw, boolean modelOptions) {
        Object parsed;
        try {
            parsed = Json.parse(SetContentRules.trimUnicode(raw));
        } catch (ParseException e) {
            return null;
        }
        if (!(parsed instanceof List<?> arr)) {
            return null;
        }
        var out = new ArrayList<Object>();
        for (Object e : arr) {
            if (modelOptions) {
                var n = normalizeModelOption(e);
                if (n != null) {
                    out.add(n);
                }
            } else if (e instanceof String s && !blank(s)) {
                out.add(s);
            }
        }
        if (out.isEmpty() && !arr.isEmpty()) {
            return null;
        }
        return out;
    }

    static Boolean hiddenState(Object v) {
        if (v instanceof Boolean b) {
            return b;
        }
        if (v instanceof String s) {
            if (s.equalsIgnoreCase("true")) {
                return true;
            }
            if (s.equalsIgnoreCase("false")) {
                return false;
            }
        }
        return null;
    }

    /** {@code build_def_inheriting}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> buildDef(String id, String content, String source,
            Path path, Map<String, Object> inherited) {
        var fm = parseFrontmatter(content);
        Map<String, Object> f = fm.fields();
        if (f.get("model") instanceof String rawModel) {
            int colon = rawModel.indexOf(':');
            if (colon >= 0) {
                String prefix = rawModel.substring(0, colon);
                String rest = rawModel.substring(colon + 1);
                if (blank(prefix) || blank(rest)) {
                    f.remove("model");
                } else {
                    f.put("model", SetContentRules.trimUnicode(rest));
                    f.put("codingAgent", SetContentRules.trimUnicode(prefix));
                }
            }
        }
        var def = new LinkedHashMap<String, Object>();
        def.put("id", id);
        def.put("name",
                f.get("name") instanceof String n && !n.isEmpty()
                        ? n
                        : id);
        def.put("description", f.get("description") instanceof String d ? d : "");
        for (String key : OPTIONAL_KEYS) {
            String value = f.get(key) instanceof String s && (!key.equals("role") || ROLE_VALUES.contains(s))
                    ? s
                    : null;
            if (value != null && !value.isEmpty()) {
                def.put(key, value);
            } else if (value == null && INHERITED_KEYS.contains(key)) {
                if (inherited != null && inherited.get(key) instanceof String s && !s.isEmpty()) {
                    def.put(key, s);
                }
            }
        }
        for (String key : List.of("modelOptions", "teamAgents", "aliases")) {
            List<Object> entries = f.get(key) instanceof String s ? lenientList(s, key.equals("modelOptions")) : null;
            if (entries != null && !entries.isEmpty()) {
                def.put(key, entries);
            } else if (entries == null
                    && inherited != null
                    && inherited.get(key) instanceof List<?> l
                    && !l.isEmpty()) {
                def.put(key, new ArrayList<>(l));
            }
        }
        Boolean hidden = hiddenState(f.get("hidden"));
        if (hidden == null) {
            hidden = inherited != null && Boolean.TRUE.equals(inherited.get("hidden"));
        }
        if (hidden) {
            def.put("hidden", true);
        }
        def.put("prompt", fm.body());
        def.put("behaviorPrompt", fm.body());
        def.put("source", source);
        def.put("isCustomized", !source.equals("bundled"));
        if (!source.equals("bundled")) {
            def.put("path", path.toString());
        }
        return def;
    }

    /** {@code render_file}. */
    static String renderFile(String id, Map<?, ?> spec) {
        String name = spec.get("name") instanceof String s ? s : id;
        String description = spec.get("description") instanceof String s ? s : "";
        var fm = new ArrayList<String>();
        fm.add("name: \"" + escapeYaml(name) + "\"");
        fm.add("description: \"" + escapeYaml(description) + "\"");
        for (String key : OPTIONAL_KEYS) {
            if (spec.get(key) instanceof String v && (!v.isEmpty() || INHERITED_KEYS.contains(key))) {
                fm.add(key + ": \"" + escapeYaml(v) + "\"");
            }
        }
        for (String key : List.of("modelOptions", "teamAgents", "aliases")) {
            try {
                List<Object> v = switch (key) {
                    case "modelOptions" -> validateModelOptions(spec);
                    case "teamAgents" -> validateTeamAgents(spec);
                    default -> validateAliases(spec);
                };
                if (v != null) {
                    fm.add(key + ": " + Json.write(v));
                }
            } catch (RpcException e) {
                // render skips invalid values (create / edit validated them)
            }
        }
        Boolean hidden = hiddenState(spec.get("hidden"));
        if (hidden != null) {
            fm.add("hidden: " + hidden);
        }
        String prompt = spec.get("prompt") instanceof String p
                ? p
                : spec.get("behaviorPrompt") instanceof String b ? b : "";
        return "---\n" + String.join("\n", fm) + "\n---\n\n" + prompt;
    }

    // ---- catalog ------------------------------------------------------------------------------

    private static String readUtf8(Path p) {
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(Files.readAllBytes(p)))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        } catch (IOException e) {
            return null;
        }
    }

    /** Rust's {@code extension} / {@code file_stem}: [stem, ext] or null. */
    static String[] stemExt(String name) {
        int dot = name.lastIndexOf('.');
        if (dot <= 0) {
            return null;
        }
        return new String[] {name.substring(0, dot), name.substring(dot + 1)};
    }

    static void collectDir(Path dir, String source, TreeMap<String, Map<String, Object>> acc) {
        if (dir == null) {
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path p : entries) {
                String[] se = stemExt(p.getFileName().toString());
                if (se == null || !se[1].equals("md")) {
                    continue;
                }
                String content = readUtf8(p);
                if (content != null) {
                    acc.put(se[0], buildDef(se[0], content, source, p, acc.get(se[0])));
                }
            }
        } catch (IOException e) {
            // missing tier
        }
    }

    TreeMap<String, Map<String, Object>> baseCatalog(Tiers t) {
        var acc = new TreeMap<String, Map<String, Object>>();
        t.embedded().forEach((id, content) -> acc.put(id, buildDef(id, content, "bundled", Path.of(""), null)));
        collectDir(t.bundledDir(), "bundled", acc);
        return acc;
    }

    record Catalog(TreeMap<String, Map<String, Object>> definitions, List<Object> diagnostics) {}

    @SuppressWarnings("unchecked")
    Catalog catalog(Tiers t, Path workspace) {
        var acc = baseCatalog(t);
        collectDir(t.userDir(), "user", acc);
        if (workspace != null) {
            collectDir(workspace.resolve(".intent").resolve("specialists"), "project",
                    acc);
        }
        var nativeAliases = new TreeMap<String, String>();
        for (var e : acc.entrySet()) {
            if (e.getValue().get("aliases") instanceof List<?> aliases) {
                for (Object a : aliases) {
                    if (a instanceof String s) {
                        nativeAliases.putIfAbsent(s, e.getKey());
                    }
                }
            }
        }
        Catalog imports = ClaudeAgents.catalog(t.userDir(), workspace);
        for (var e : imports.definitions().entrySet()) {
            Map<String, Object> winner = acc.get(e.getKey());
            if (winner == null && nativeAliases.containsKey(e.getKey())) {
                winner = acc.get(nativeAliases.get(e.getKey()));
            }
            if (winner != null) {
                ClaudeAgents.addDiagnostic(imports.diagnostics(), ClaudeAgents.shadowed(e.getValue(), winner));
            } else {
                acc.put(e.getKey(), e.getValue());
            }
        }
        if (acc.values()
               .stream()
               .anyMatch(d -> d.containsKey("requiredSkills"))) {
            var available = new TreeSet<String>();
            Path home = t.userDir() == null ? null : homeForUserDir(t.userDir());
            for (Meta m : SkillService.discoverSync(workspace, home)) {
                available.add(m.name());
            }
            for (var d : acc.values()) {
                if (d.get("requiredSkills") instanceof List<?> req) {
                    var missing = req.stream()
                                     .filter(String.class::isInstance)
                                     .map(String.class::cast)
                                     .filter(n -> !available.contains(n))
                                     .toList();
                    if (!missing.isEmpty()) {
                        d.put("missingSkills", new ArrayList<Object>(missing));
                    }
                }
            }
        }
        return new Catalog(acc, imports.diagnostics());
    }

    Map<String, Object> resolveDirect(Tiers t, String id, Path workspace) {
        try {
            validateId(id);
        } catch (RpcException e) {
            return null;
        }
        String content = t.embedded().get(id);
        Map<String, Object> resolved = content == null ? null : buildDef(id, content, "bundled", Path.of(""), null);
        Path project = workspace == null ? null : workspace.resolve(".intent").resolve("specialists");
        Path[] dirs = {t.bundledDir(), t.userDir(), project};
        String[] sources = {"bundled", "user", "project"};
        for (int i = 0; i < 3; i++) {
            if (dirs[i] == null) {
                continue;
            }
            Path p = dirs[i].resolve(id + ".md");
            String c = readUtf8(p);
            if (c != null) {
                resolved = buildDef(id, c, sources[i], p, resolved);
            }
        }
        return resolved != null ? resolved : catalog(t, workspace)
                .definitions()
                .get(id);
    }

    /**
     * {@code alias_target}: the smallest canonical id whose {@code aliases}
     * claim {@code alias}.
     */
    String aliasTarget(Tiers t, String alias, Path workspace) {
        try {
            validateId(alias);
        } catch (RpcException e) {
            return null;
        }
        for (var e : catalog(t, workspace)
                .definitions()
                .entrySet()) {
            if (e.getValue().get("aliases") instanceof List<?> a && a.contains(alias)) {
                return e.getKey();
            }
        }
        return null;
    }

    /**
     * {@code canonical_id}: a known id, else the specialist claiming it as an
     * alias, else null.
     */
    String canonicalId(String id, Path workspace) {
        Tiers t = tiers();
        if (resolveDirect(t, id, workspace) != null) {
            return id;
        }
        return aliasTarget(t, id, workspace);
    }

    /** {@code resolve}: direct, else through an alias. */
    Map<String, Object> resolve(String id, Path workspace) {
        Tiers t = tiers();
        var def = resolveDirect(t, id, workspace);
        if (def != null) {
            return def;
        }
        String canonical = aliasTarget(t, id, workspace);
        return canonical == null ? null : resolveDirect(t, canonical, workspace);
    }

    /**
     * {@code canonical_id_or_err}: the strict form for the spawn / update seams
     * (retired ralph rejected).
     */
    String canonicalIdOrErr(String id, Path workspace) {
        var catalog = new TreeMap<>(catalog(tiers(), workspace).definitions());
        catalog.remove("ralph");
        String canonical = canonicalId(id, workspace);
        if (canonical != null && catalog.get(canonical) instanceof Map<String, Object> def) {
            if (def.get("unsupportedFields") instanceof List<?> fields) {
                throw RpcException.invalidParams("invalid params: Claude agent " + canonical + " uses settings Intent cannot apply: " + String.join(", ",
                        fields.stream()
                              .filter(String.class::isInstance)
                              .map(String.class::cast)
                              .toList())
                        + ". Edit the original agent file or create an Intent specialist with the required behavior.");
            }
            if (def.get("missingSkills") instanceof List<?> skills) {
                throw RpcException.invalidParams("invalid params: Claude agent " + canonical + " requires skills that are unavailable: " + String.join(", ",
                        skills.stream()
                              .filter(String.class::isInstance)
                              .map(String.class::cast)
                              .toList())
                        + ". Restore the required skills or update the original agent file.");
            }
            return canonical;
        }
        throw RpcException.invalidParams("invalid params: unknown specialist: " + id + " (known specialists: " + String.join(", ", catalog.keySet()) + "; aliases are accepted)");
    }

    /**
     * {@code resolve_is_orchestrator}: the folded {@code role} directive, else
     * the legacy name fallback.
     */
    boolean isOrchestrator(String id, Path workspace) {
        String canonical = canonicalId(id, workspace);
        String state = null; // null = absent, "" = cleared, else the role
        boolean unknown = canonical == null;
        if (!unknown) {
            Tiers t = tiers();
            var direct = resolveDirect(t, canonical, workspace);
            if (direct != null && direct.get("importedFrom") != null) {
                return false;
            }
            var contents = new ArrayList<String>();
            if (t.embedded().get(canonical) instanceof String c) {
                contents.add(c);
            }
            Path project = workspace == null ? null : workspace.resolve(".intent").resolve("specialists");
            for (Path dir : new Path[] {t.bundledDir(), t.userDir(), project}) {
                if (dir != null && readUtf8(dir.resolve(canonical + ".md")) instanceof String c) {
                    contents.add(c);
                }
            }
            for (String c : contents) {
                if (parseFrontmatter(c)
                        .fields()
                        .get("role") instanceof String v
                        && ROLE_VALUES.contains(v)) {
                    state = v;
                }
            }
        }
        if (state != null) {
            return state.equals("orchestrator");
        }
        return id.equals("spec-writer") || id.equals("coordinator");
    }

    /**
     * The prompt copies the plain-folder pass compares against (v3.8 developer
     * / pr-reviewer, v3.18 / v3.19 developer).
     */
    private static final List<String[]> PLAIN_FOLDER_CANDIDATES = List.of(
            new String[] {"developer", "v3.8-developer.md"},
            new String[] {"pr-reviewer", "v3.8-pr-reviewer.md"},
            new String[] {"developer", "v3.18-developer.md"},
            new String[] {"developer", "v3.19-developer.md"},
            new String[] {"pr-reviewer", "v3.23-pr-reviewer.md"});

    private static String withoutGithubReview(String body) {
        var out = new ArrayList<String>();
        boolean inSection = false;
        for (String line : SkillService.lines(body)) {
            if (line.startsWith("# ")) {
                inSection = "# GitHub Review".equals(line);
            }
            if (inSection || line.startsWith("4. Submit a GitHub review")) {
                continue;
            }
            out.add(line);
        }
        return String.join("\n", out)
                .replace(", and approve the PR on GitHub", "")
                .replace("; when they resolve every \uD83D\uDD34 issue, approve the PR on GitHub", "");
    }

    private static String versionedResource(String name) {
        try (InputStream in = SpecialistService.class.getResourceAsStream("/dev/intentapp/intentd/specialists-versions/" + name)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("versioned specialist: " + e, e);
        }
    }

    /**
     * The injection a session snapshots: behavior prompt (or null), name, role
     * reminder (or null).
     */
    record Injection(String behaviorPrompt, String name, String roleReminder) {}

    /** {@code resolve_prompt_injection_in}. */
    Injection promptInjection(String id, Path workspace, boolean plainFolder) {
        Tiers t = tiers();
        var resolved = resolve(id, workspace);
        if (resolved == null) {
            return null;
        }
        var def = new LinkedHashMap<String, Object>(resolved);
        boolean baseReplaced = t.embedded().isEmpty();
        if (plainFolder && !baseReplaced && "bundled".equals(def.get("source"))) {
            for (String[] c : PLAIN_FOLDER_CANDIDATES) {
                var fm = parseFrontmatter(versionedResource(c[1]));
                if (!c[0].equals(def.get("id")) || !fm.body().equals(def.get("behaviorPrompt"))) {
                    continue;
                }
                String body;
                if (c[0].equals("developer")) {
                    body = String.join("\n",
                            SkillService.lines(fm.body())
                                    .stream()
                                    .filter(line -> !line.startsWith("At the start of the conversation, when you've figured out the nature of the task, rename the branch") && !line.startsWith("- Commit your changes") && !line.startsWith("- Only open pull requests"))
                                    .toList());
                } else {
                    body = withoutGithubReview(fm.body())
                            .replace("PR review specialist conducting a code review for a pull request", "review specialist reviewing changes in this folder")
                            .replace("PR changes", "changes")
                            .replace("locations in the PR", "locations in the changes")
                            .replace("PR Review #[PR_NUMBER]", "Review findings");
                }
                def.put("behaviorPrompt", body);
                if (c[0].equals("pr-reviewer") && Objects.equals(def.get("name"),
                        fm.fields().get("name"))) {
                    def.put("name", "Reviewer");
                }
            }
        }
        String behavior = def.get("behaviorPrompt") instanceof String b && !SkillService.rustTrim(b).isEmpty()
                ? SkillService.rustTrim(b)
                : null;
        String name = def.get("name") instanceof String n && !n.isEmpty()
                ? n
                : id;
        String reminder = def.get("roleReminder") instanceof String r && !r.isEmpty()
                ? r
                : null;
        if (reminder == null) {
            String auto = autoRoleReminder(behavior == null ? "" : behavior);
            reminder = auto.isEmpty() ? null : auto;
        }
        return new Injection(behavior, name, reminder);
    }

    /** {@code first_hard_rule}. */
    static String firstHardRule(String prompt) {
        boolean inSection = false;
        for (String line : prompt.split("\n", -1)) {
            String trimmed = SkillService.rustTrim(line);
            if (!inSection) {
                if (trimmed.startsWith("##") && SkillService.rustTrim(trimmed.substring(2))
                        .toLowerCase(Locale.ROOT)
                        .startsWith("hard rules")) {
                    inSection = true;
                }
                continue;
            }
            if (trimmed.startsWith("##")) {
                break;
            }
            int digits = 0;
            while (digits < trimmed.length() && trimmed.charAt(digits) >= '0' && trimmed.charAt(digits) <= '9') {
                digits++;
            }
            if (digits == 0 || digits >= trimmed.length() || trimmed.charAt(digits) != '.') {
                continue;
            }
            String afterNum = SkillService.rustTrimStart(trimmed.substring(digits + 1));
            if (!afterNum.startsWith("**")) {
                continue;
            }
            String afterOpen = afterNum.substring(2);
            int end = afterOpen.indexOf("**");
            if (end < 0) {
                continue;
            }
            String inner = afterOpen.substring(0, end);
            if (inner.isEmpty() || inner.contains("*")) {
                continue;
            }
            return SkillService.rustTrim(inner);
        }
        return null;
    }

    /** {@code auto_generate_role_reminder}. */
    static String autoRoleReminder(String prompt) {
        if (prompt.isEmpty()) {
            return "";
        }
        String first = "";
        for (String line : prompt.split("\n", -1)) {
            String trimmed = SkillService.rustTrim(line);
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            if (trimmed.startsWith("**") && trimmed.endsWith("**")) {
                continue;
            }
            String stripped = trimmed.startsWith("**") ? trimmed.substring(2) : trimmed;
            stripped = stripped.endsWith("**") ? stripped.substring(0, stripped.length() - 2) : stripped;
            first = SkillService.rustTrim(stripped);
            break;
        }
        String rule = firstHardRule(prompt);
        if (rule != null) {
            return first.isEmpty() ? rule : first + " " + rule + ".";
        }
        return first;
    }

    /** {@code resolve_display_name}: the frontmatter {@code name}, or null. */
    String displayName(String id, Path workspace) {
        var def = resolve(id, workspace);
        return def != null && def.get("name") instanceof String n && !n.isEmpty()
                ? n
                : null;
    }

    Map<String, Object> inheritedBelow(Tiers t, String id, String scope,
            Path workspace) {
        String content = t.embedded().get(id);
        Map<String, Object> resolved = content == null ? null : buildDef(id, content, "bundled", Path.of(""), null);
        Path project = workspace == null ? null : workspace.resolve(".intent").resolve("specialists");
        Path[] dirs = {t.bundledDir(), t.userDir(), project};
        String[] sources = {"bundled", "user", "project"};
        for (int i = 0; i < 3; i++) {
            if (sources[i].equals(scope)) {
                break;
            }
            if (dirs[i] == null) {
                continue;
            }
            Path p = dirs[i].resolve(id + ".md");
            String c = readUtf8(p);
            if (c != null) {
                resolved = buildDef(id, c, sources[i], p, resolved);
            }
        }
        return resolved;
    }

    /** {@code attach_bundled_baselines}. */
    void attachBaselines(Tiers t, List<Map<String, Object>> defs) {
        TreeMap<String, Map<String, Object>> base = null;
        for (var def : defs) {
            boolean overrides = ("user".equals(def.get("source")) || "project".equals(def.get("source"))) && !def.containsKey("importedFrom");
            if (!overrides || !(def.get("id") instanceof String id)) {
                continue;
            }
            if (base == null) {
                base = baseCatalog(t);
            }
            var builtin = base.get(id);
            if (builtin == null) {
                continue;
            }
            var baseline = new LinkedHashMap<String, Object>();
            for (String key : BASELINE_KEYS) {
                if (builtin.containsKey(key)) {
                    baseline.put(key, builtin.get(key));
                }
            }
            def.put("bundled", baseline);
        }
    }

    // ---- methods ------------------------------------------------------------------------------

    private static String providerParam(Map<String, Object> raw) {
        String p = raw.get("provider") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (p != null && ProviderService.PROVIDERS.stream().noneMatch(x -> p.equals(x.get("id")) || ((List<?>) x.get("legacyAliases")).contains(p))) {
            throw raw("unknown provider: " + p);
        }
        return p;
    }

    // ---- the specialists watcher (events/specialists_watcher.rs) ------------------------------

    private final Map<String, long[]> watchPrints = new ConcurrentHashMap<>();

    /**
     * {@code SpecialistsWatcher}: a change in the user tier ({@code
     * ~/.intent/specialists}, Claude user agents) or a workspace's project tier
     * ({@code .intent/specialists}, {@code .claude/agents}) re-resolves that
     * workspace's set and publishes {@code specialists:changed} when it
     * changed. Port difference: a fingerprint of the folders is compared every
     * 2 s instead of OS file events with a 500 ms debounce.
     */
    public void startWatcher(EventBus events) {
        if (FileWatchers.disabled()) {
            return;
        }
        // OS events wake the check 500 ms after a burst (intentd's notify watcher); the fingerprint compare
        // stays the source of truth and also runs on a slow safety timer.
        var trigger = new DirTrigger("specialists-watcher", this::watchDirs, 1);
        long safety = DirTrigger.safetyMs(trigger.active());
        Thread.ofVirtual()
                .name("specialists-watcher")
                .start(() -> {
                    trigger.refresh();
                    while (true) {
                        try {
                            trigger.await(safety);
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            watchTick(events);
                            trigger.refresh();
                        } catch (RuntimeException e) {
                            // The next tick tries again.
                        }
                    }
                });
    }

    /** The specialist folders to watch: the user's, and each live workspace's. */
    private List<Path> watchDirs() {
        var out = new ArrayList<Path>();
        Tiers t = tiers();
        if (t.userDir() != null) {
            out.add(t.userDir());
            out.add(homeForUserDir(t.userDir())
                    .resolve(".claude")
                    .resolve("agents"));
        }
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND lower(status) NOT IN ('deleted', 'archived')"))) {
            try {
                Path path = workspacePathOf((String) r.get("id"));
                if (path != null) {
                    out.add(path.resolve(".intent").resolve("specialists"));
                    out.add(path.resolve(".claude").resolve("agents"));
                }
            } catch (RuntimeException e) {
                // a workspace without a folder has no specialist folders
            }
        }
        return out;
    }

    void watchTick(EventBus events) {
        Tiers t = tiers();
        Path claudeUser = t.userDir() == null ? null : homeForUserDir(t.userDir())
                .resolve(".claude")
                .resolve("agents");
        long user = dirPrint(t.userDir(), claudeUser);
        var live = new HashSet<String>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND lower(status) NOT IN ('deleted', 'archived')"))) {
            String ws = (String) r.get("id");
            Path path;
            try {
                path = workspacePathOf(ws);
            } catch (RuntimeException e) {
                continue;
            }
            live.add(ws);
            long dirs = 31 * user + dirPrint(path == null ? null : path.resolve(".intent").resolve("specialists"),
                    path == null ? null : path.resolve(".claude").resolve("agents"));
            long[] old = watchPrints.get(ws);
            if (old != null && old[0] == dirs) {
                continue;
            }
            long set = Json.write(listRaw(path)).hashCode();
            watchPrints.put(ws, new long[] {dirs, set});
            if (old != null && old[1] != set) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", ws);
                events.publish("specialists:changed", ws, data);
            }
        }
        watchPrints.keySet().retainAll(live);
    }

    /**
     * The folders' entries (names, sizes, modification times) and which folders
     * exist.
     */
    static long dirPrint(Path... dirs) {
        long h = 17;
        for (Path dir : dirs) {
            if (dir == null) {
                continue;
            }
            boolean exists = Files.isDirectory(dir);
            h = 31 * h
                + dir.hashCode()
                + (exists ? 1 : 0);
            if (!exists) {
                continue;
            }
            try (var list = Files.list(dir)) {
                for (Path f : list.sorted().toList()) {
                    h = 31 * h + f.hashCode();
                    try {
                        h = 31 * h + Files.size(f) + 7 * Files.getLastModifiedTime(f).toMillis();
                    } catch (IOException ignored) {
                        h = 31 * h + 3;
                    }
                }
            } catch (IOException | RuntimeException ignored) {
                h = 31 * h + 5;
            }
        }
        return h;
    }

    private Path workspacePathOf(String id) {
        var w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        for (String col : List.of("path", "worktree_path", "repository_path")) {
            String v = w.str(col);
            if (v != null && !v.isEmpty()) {
                return Path.of(v);
            }
        }
        return null;
    }

    private static Path optPath(Map<String, Object> raw) {
        return raw.get("workspacePath") instanceof String s ? Path.of(s) : null;
    }

    private static String requireStr(Map<String, Object> raw, String name) {
        if (raw.get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> list(Params p) {
        Map<String, Object> raw = p.raw();
        Path ws = null;
        if (raw.containsKey("includeProject") && raw.get("includeProject") != null && !(raw.get("includeProject") instanceof Boolean)) {
            throw RpcException.invalidParams("includeProject must be a boolean");
        }
        if (raw.containsKey("projectOnly") && raw.get("projectOnly") != null && !(raw.get("projectOnly") instanceof Boolean)) {
            throw RpcException.invalidParams("projectOnly must be a boolean");
        }
        boolean projectOnly = Boolean.TRUE.equals(raw.get("projectOnly"));
        if (Boolean.TRUE.equals(raw.get("includeProject")) || projectOnly) {
            if (!(raw.get("workspaceId") instanceof String id) || id.isEmpty()) {
                throw RpcException.invalidParams("Missing required parameter: workspaceId");
            }
            ws = workspacePathOf(id);
        }
        providerParam(raw);
        var listed = listRaw(ws);
        if (projectOnly && listed.get("specialists") instanceof List<?> specs) {
            var filtered = new ArrayList<Object>();
            for (Object item : specs) {
                if (item instanceof Map<?, ?> m && "project".equals(m.get("source"))) {
                    filtered.add(item);
                }
            }
            listed.put("specialists", filtered);
        }
        return page(listed, raw);
    }

    /** The unpaged {@code specialist.list} result. */
    @SuppressWarnings("unchecked")
    Map<String, Object> listRaw(Path ws) {
        Tiers t = tiers();
        Catalog cat = catalog(t, ws);
        cat.definitions().remove("ralph");
        var specs = new ArrayList<Object>(cat.definitions().values());
        attachBaselines(t, (List<Map<String, Object>>) (List<?>) specs);
        var out = new LinkedHashMap<String, Object>();
        out.put("specialists", specs);
        if (!cat.diagnostics().isEmpty()) {
            out.put("importDiagnostics", cat.diagnostics());
        }
        return out;
    }

    /** {@code page_specialist_list}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> page(Map<String, Object> listed, Map<String, Object> params) {
        var rows = (List<Object>) listed.remove("specialists");
        if (params.get("nextToken") != null) {
            CatalogPage.swapRemove(listed, "importDiagnostics");
        }
        listed.put("specialists", List.of());
        listed.put("nextToken", "x".repeat(96));
        int budget = CatalogPage.rowBudget(listed);
        var page = CatalogPage.pageRows(rows, params, "specialist.list", budget,
                row -> {
                    CatalogPage.omitBody(row, "behaviorPrompt");
                    CatalogPage.omitBody(row, "prompt");
                    if (row.containsKey("bundled")) {
                        CatalogPage.swapRemove(row, "bundled");
                        row.put("bundledOmitted", true);
                    }
                });
        listed.put("specialists", page.rows());
        listed.put("nextToken", page.nextToken());
        return listed;
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> get(Params p) {
        Map<String, Object> raw = p.raw();
        String id = requireStr(raw, "id");
        Path ws = optPath(raw);
        providerParam(raw);
        validateId(id);
        Tiers t = tiers();
        var cat = catalog(t, ws).definitions();
        Map<String, Object> def = cat.get(id);
        if (def == null) {
            def = cat.values()
                     .stream()
                     .filter(d -> d.get("aliases") instanceof List<?> a && a.contains(id))
                     .findFirst()
                     .orElse(null);
        }
        if (def == null) {
            throw RpcException.notFound("specialist not found: " + id);
        }
        attachBaselines(t, List.of(def));
        return Map.of("specialist", def);
    }

    private static void validateSpec(Map<?, ?> spec) {
        if (spec.get("model") instanceof String m) {
            rejectCompoundModel("model", m);
        }
        validateModelOptions(spec);
        if (spec.get("modelOptions") instanceof List<?> l) {
            for (int i = 0; i < l.size(); i++) {
                if (l.get(i) instanceof Map<?, ?> e && e.get("model") instanceof String m) {
                    rejectCompoundModel("modelOptions[" + i + "].model", m);
                }
            }
        }
        validateTeamAgents(spec);
        validateAliases(spec);
        if (spec.containsKey("role") && !(spec.get("role") instanceof String r && ROLE_VALUES.contains(r))) {
            throw raw("role must be \"orchestrator\", \"internal\", or \"\"");
        }
        if (spec.containsKey("icon") && !(spec.get("icon") instanceof String)) {
            throw raw("icon must be a string");
        }
    }

    private Path writableDir(Tiers t, String scope, Path ws) {
        Path dir;
        if (scope.equals("project")) {
            if (ws == null) {
                throw raw("workspacePath is required for project scope");
            }
            dir = ws.resolve(".intent").resolve("specialists");
        } else {
            if (t.userDir() == null) {
                throw RpcException.internal("user specialists directory unavailable");
            }
            dir = t.userDir();
        }
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw RpcException.internal("create specialists dir failed: " + FileService.ioText(e));
        }
        return dir;
    }

    private void rejectImported(Tiers t, String id, Path ws) {
        var def = resolveDirect(t, id, ws);
        if (def != null && def.containsKey("importedFrom")) {
            throw raw("Imported Claude agent " + id + " is read-only. Edit its original Claude file or create an Intent specialist override.");
        }
    }

    private Map<String, Object> write(String id, Object specRaw, String scope,
            Path ws, boolean create) {
        Tiers t = tiers();
        if (!create) {
            rejectImported(t, id, ws);
        }
        if (!(specRaw instanceof Map<?, ?> spec)) {
            throw raw("spec must be an object");
        }
        validateSpec(spec);
        Path dir = writableDir(t, scope, ws);
        Path path = dir.resolve(id + ".md");
        if (create && Files.exists(path)) {
            throw raw("specialist already exists in " + scope + " scope: " + id);
        }
        if (!create && !Files.exists(path)) {
            throw RpcException.notFound("specialist not found in " + scope + " scope: " + id);
        }
        String rendered = renderFile(id, spec);
        try {
            Files.writeString(path, rendered);
        } catch (IOException e) {
            throw RpcException.internal("write specialist file failed: " + FileService.ioText(e));
        }
        return Map.of("specialist", buildDef(id, rendered, scope, path, inheritedBelow(t, id, scope, ws)));
    }

    Map<String, Object> create(Params p) {
        Map<String, Object> raw = p.raw();
        String id = requireStr(raw, "id");
        if (!raw.containsKey("spec")) {
            throw RpcException.invalidParams("Missing required parameter: spec");
        }
        String scopeParam = raw.get("scope") instanceof String s ? s : null;
        validateId(id);
        String scope = parseScope(scopeParam == null ? "user" : scopeParam);
        return write(id, raw.get("spec"), scope, optPath(raw),
                true);
    }

    Map<String, Object> edit(Params p) {
        Map<String, Object> raw = p.raw();
        String id = requireStr(raw, "id");
        if (!raw.containsKey("spec")) {
            throw RpcException.invalidParams("Missing required parameter: spec");
        }
        String scopeParam = requireStr(raw, "scope");
        validateId(id);
        String scope = parseScope(scopeParam);
        return write(id, raw.get("spec"), scope, optPath(raw),
                false);
    }

    Map<String, Object> delete(Params p) {
        Map<String, Object> raw = p.raw();
        String id = requireStr(raw, "id");
        String scopeParam = requireStr(raw, "scope");
        Path ws = optPath(raw);
        validateId(id);
        String scope = parseScope(scopeParam);
        Tiers t = tiers();
        rejectImported(t, id, ws);
        Path dir;
        if (scope.equals("project")) {
            if (ws == null) {
                throw raw("workspacePath is required for project scope");
            }
            dir = ws.resolve(".intent").resolve("specialists");
        } else {
            if (t.userDir() == null) {
                throw RpcException.internal("user specialists directory unavailable");
            }
            dir = t.userDir();
        }
        Path path = dir.resolve(id + ".md");
        if (!Files.exists(path)) {
            throw RpcException.notFound("specialist not found in " + scope + " scope: " + id);
        }
        try {
            Files.delete(path);
        } catch (IOException e) {
            throw RpcException.internal("delete specialist file failed: " + FileService.ioText(e));
        }
        return Map.of("success", true);
    }

    // ---- Claude agents (claude_agents.rs) -----------------------------------------------------

    static final class ClaudeAgents {
        static final int MAX_DIRECTORIES = 256;
        static final int MAX_FILES = 512;
        static final int MAX_ENTRIES = 4096;
        static final int MAX_DEPTH = 8;
        static final long MAX_FILE_BYTES = 1_048_576;
        static final long MAX_TOTAL_FILE_BYTES = 32 * MAX_FILE_BYTES;
        static final int MAX_DIAGNOSTICS = 128;

        /** {@code user_root}. */
        static Path userRoot(Path intentRoot) {
            Path cfg = nonEmptyEnv("CLAUDE_CONFIG_DIR");
            if (cfg != null) {
                return cfg.resolve("agents");
            }
            if (intentRoot == null) {
                return null;
            }
            Path relocated = nonEmptyEnv("INTENTD_USER_SPECIALISTS_DIR");
            if (!intentRoot.equals(relocated) && (intentRoot.getFileName() == null || !intentRoot.getFileName()
                    .toString()
                    .equals("specialists"))) {
                return null;
            }
            Path home;
            if (intentRoot.equals(relocated)) {
                String h = System.getenv("HOME");
                home = h == null || h.isEmpty()
                        ? null
                        : Path.of(h);
            } else {
                Path intent = intentRoot.getParent();
                home = intent != null && intent.getFileName() != null && intent.getFileName()
                                .toString()
                                .equals(".intent")
                        ? intent.getParent()
                        : null;
            }
            return home == null ? null : home.resolve(".claude/agents");
        }

        static void addDiagnostic(List<Object> diagnostics, Map<String, Object> diagnostic) {
            if (diagnostics.size() >= MAX_DIAGNOSTICS) {
                return;
            }
            if (diagnostics.size() == MAX_DIAGNOSTICS - 1) {
                var d = new LinkedHashMap<String, Object>();
                d.put("path", diagnostic.get("path"));
                d.put("source", diagnostic.get("source"));
                d.put("isDirectory", Boolean.TRUE.equals(diagnostic.get("isDirectory")));
                d.put("code", "scan-limit");
                d.put("message", "Further import problems were omitted. Fix the listed files and refresh.");
                diagnostic = d;
            }
            diagnostics.add(diagnostic);
        }

        static Map<String, Object> shadowed(Map<String, Object> definition, Map<String, Object> winner) {
            var d = new LinkedHashMap<String, Object>();
            d.put("path", definition.get("path"));
            d.put("source", definition.get("source"));
            d.put("code", "shadowed");
            d.put("message", "Another definition with this name takes precedence.");
            d.put("specialistId", definition.get("id"));
            if (winner.get("path") instanceof String p && !p.isEmpty()) {
                d.put("winnerPath", p);
            }
            return d;
        }

        static Catalog catalog(Path userDir, Path workspace) {
            Path root = userRoot(userDir);
            Catalog cat = root == null ? new Catalog(new TreeMap<>(), new ArrayList<>()) : collect(root, "user");
            if (workspace != null) {
                Catalog project = collect(workspace.resolve(".claude/agents"), "project");
                for (Object d : project.diagnostics()) {
                    @SuppressWarnings("unchecked")
                    var dm = (Map<String, Object>) d;
                    addDiagnostic(cat.diagnostics(), dm);
                }
                for (var e : project.definitions().entrySet()) {
                    var previous = cat.definitions().put(e.getKey(), e.getValue());
                    if (previous != null) {
                        addDiagnostic(cat.diagnostics(), shadowed(previous, e.getValue()));
                    }
                }
            }
            return cat;
        }

        static Catalog collect(Path root, String source) {
            var scan = new Scan();
            scan.walk(root, source, 0);
            return new Catalog(scan.definitions, scan.diagnostics);
        }

        static final class Scan {
            final TreeMap<Path, Integer> directories = new TreeMap<>();
            final TreeSet<Path> files = new TreeSet<>();
            final TreeMap<String, Map<String, Object>> definitions = new TreeMap<>();
            final List<Object> diagnostics = new ArrayList<>();
            int entries;
            long[] fileBytes = {0};

            void problem(Path path, String source, String code,
                         String message) {
                var d = new LinkedHashMap<String, Object>();
                d.put("path", path.toString());
                d.put("source", source);
                d.put("code", code);
                d.put("message", message);
                d.put("isDirectory", Files.isDirectory(path));
                addDiagnostic(diagnostics, d);
            }

            void walk(Path path, String source, int depth) {
                if (depth > MAX_DEPTH) {
                    problem(path, source, "scan-limit", "This folder is nested too deeply. Move the agent closer to the agents folder.");
                    return;
                }
                Path canonical;
                try {
                    canonical = path.toRealPath();
                } catch (NoSuchFileException e) {
                    if (Files.isSymbolicLink(path)) {
                        problem(path, source, "broken-link", "This link cannot be resolved. Restore its target or repair the link.");
                    }
                    return;
                } catch (IOException e) {
                    if (Files.isSymbolicLink(path)) {
                        problem(path, source, "broken-link", "This link cannot be resolved. Restore its target or repair the link.");
                    } else {
                        problem(path, source, "unreadable", "This folder cannot be read. Check its permissions.");
                    }
                    return;
                }
                Integer previous = directories.get(canonical);
                if (previous != null && previous <= depth) {
                    return;
                }
                if (directories.size() >= MAX_DIRECTORIES && !directories.containsKey(canonical)) {
                    problem(path, source, "scan-limit", "The agents folder contains too many folders. Reduce the number of linked folders.");
                    return;
                }
                directories.put(canonical, depth);
                var list = new ArrayList<Path>();
                int remaining = Math.max(0, MAX_ENTRIES - entries);
                try (DirectoryStream<Path> ds = Files.newDirectoryStream(path)) {
                    for (Path p : ds) {
                        list.add(p);
                        if (list.size() > remaining) {
                            break;
                        }
                    }
                } catch (IOException e) {
                    problem(path, source, "unreadable", "This folder cannot be read. Check its permissions.");
                    return;
                }
                if (list.size() > remaining) {
                    entries = MAX_ENTRIES;
                    problem(path, source, "scan-limit", "This folder exceeds the remaining discovery limit and was not scanned. Split or reduce the agents folder.");
                    return;
                }
                entries += list.size();
                list.sort(
                        (a, b) -> a.getFileName()
                                   .toString()
                                   .compareTo(b.getFileName().toString()));
                for (Path p : list) {
                    if (!Files.exists(p)) {
                        problem(p, source, Files.isSymbolicLink(p) ? "broken-link" : "unreadable",
                                "This entry cannot be read. Check its target and permissions.");
                        continue;
                    }
                    if (Files.isDirectory(p)) {
                        if (!p.getFileName()
                              .toString()
                              .startsWith(".")) {
                            walk(p, source, depth + 1);
                        }
                        continue;
                    }
                    String[] se = stemExt(p.getFileName().toString());
                    if (se == null || !se[1].equals("md")) {
                        continue;
                    }
                    if (!Files.isRegularFile(p)) {
                        problem(p, source, "invalid", "An agent definition must be a regular Markdown file.");
                        continue;
                    }
                    Path real;
                    long size;
                    try {
                        real = p.toRealPath();
                        size = Files.size(p);
                    } catch (IOException e) {
                        continue;
                    }
                    if (files.contains(real)) {
                        continue;
                    }
                    if (files.size() >= MAX_FILES) {
                        problem(p, source, "scan-limit", "The agents folder contains too many Markdown files. Reduce the number of definitions.");
                        continue;
                    }
                    files.add(real);
                    if (size > MAX_FILE_BYTES) {
                        problem(p, source, "too-large", "This definition exceeds 1 MiB. Reduce its size to import it.");
                        continue;
                    }
                    Object result = readDefinition(p, source, fileBytes);
                    if (result instanceof String[] err) {
                        problem(p, source, err[0], err[1]);
                        continue;
                    }
                    @SuppressWarnings("unchecked")
                    var def = (Map<String, Object>) result;
                    String id = (String) def.get("id");
                    var winner = definitions.get(id);
                    if (winner != null) {
                        addDiagnostic(diagnostics, shadowed(def, winner));
                    } else {
                        definitions.put(id, def);
                    }
                }
            }
        }

        private static final String[] UNREADABLE = {"unreadable", "This definition cannot be read as UTF-8 text. Check its encoding and permissions."};

        /** {@code read_definition}: a definition, or {code, message}. */
        static Object readDefinition(Path path, String source, long[] bytesRead) {
            long budget = Math.min(Math.max(0, MAX_TOTAL_FILE_BYTES - bytesRead[0]), MAX_FILE_BYTES);
            String[] exhausted = {"scan-limit", "This agents folder reached the 32 MiB read limit. Reduce the total size of its definitions."};
            if (budget == 0) {
                return exhausted;
            }
            byte[] bytes;
            try (InputStream in = Files.newInputStream(path)) {
                bytes = in.readNBytes((int) budget + 1);
            } catch (IOException e) {
                return UNREADABLE;
            }
            bytesRead[0] += bytes.length;
            if (bytes.length > budget) {
                return budget < MAX_FILE_BYTES ? exhausted : new String[] {"too-large", "This definition exceeds 1 MiB. Reduce its size to import it."};
            }
            String content;
            try {
                content = StandardCharsets.UTF_8
                        .newDecoder()
                        .onMalformedInput(CodingErrorAction.REPORT)
                        .decode(ByteBuffer.wrap(bytes))
                        .toString();
            } catch (CharacterCodingException e) {
                return UNREADABLE;
            }
            return parseDefinition(content, source, path);
        }

        /** The definition (or error) of one Claude agent file's text. */
        @SuppressWarnings("unchecked")
        static Object parseDefinition(String raw, String source, Path path) {
            String content = raw.replace("\r\n", "\n");
            while (content.startsWith("\uFEFF")) {
                content = content.substring(1);
            }
            List<String> lines = rustLines(content);
            if (lines.isEmpty() || !SetContentRules.trimUnicode(lines.get(0)).equals("---")) {
                return new String[] {"invalid", "Add YAML frontmatter with a name and description, enclosed by --- lines."};
            }
            var fm = new StringBuilder();
            int i = 1;
            boolean closed = false;
            for (; i < lines.size(); i++) {
                if (SetContentRules.trimUnicode(lines.get(i)).equals("---")) {
                    closed = true;
                    i++;
                    break;
                }
                fm.append(lines.get(i)).append('\n');
            }
            if (!closed) {
                return new String[] {"invalid", "Close the YAML frontmatter with a --- line."};
            }
            Object parsed;
            try {
                parsed = SerdeYaml.parse(fm.toString());
            } catch (RuntimeException e) {
                return new String[] {"invalid", "The YAML frontmatter is invalid. Correct its syntax."};
            }
            if (!(parsed instanceof Map<?, ?> m)) {
                return new String[] {"invalid", "The YAML frontmatter must contain named fields."};
            }
            var metadata = (Map<String, Object>) m;
            if (!(metadata.get("name") instanceof String rawName)) {
                return new String[] {"invalid", "Add a text name to the YAML frontmatter."};
            }
            String name = SetContentRules.trimUnicode(rawName);
            try {
                validateId(name);
            } catch (RpcException e) {
                return new String[] {"invalid", "The agent name is not a valid specialist identifier."};
            }
            if (!(metadata.get("description") instanceof String rawDesc)) {
                return new String[] {"invalid", "Add a text description to the YAML frontmatter."};
            }
            String description = SetContentRules.trimUnicode(rawDesc);
            if (description.isEmpty()) {
                return new String[] {"invalid", "The description must not be empty."};
            }
            var unsupported = new TreeSet<String>();
            for (String key : metadata.keySet()) {
                if (!List.of("name", "description", "model", "skills", "color").contains(key)) {
                    unsupported.add(key);
                }
            }
            String prompt = SetContentRules.trimUnicode(String.join("\n", lines.subList(i, lines.size())));
            var required = new ArrayList<String>();
            if (metadata.containsKey("skills")) {
                Object skills = metadata.get("skills");
                if (skills instanceof List<?> names && names.stream().allMatch(String.class::isInstance)) {
                    if (names.stream()
                             .map(String.class::cast)
                             .anyMatch(n -> blank(n) || n.contains("\n") || n.contains("\r"))) {
                        unsupported.add("skills");
                    } else if (!names.isEmpty()) {
                        var sb = new StringBuilder(prompt);
                        sb.append("\n\n## Required skills\nBefore starting, load and follow these skills from the available skills catalog:\n");
                        for (Object o : names) {
                            String n = SetContentRules.trimUnicode((String) o);
                            if (required.contains(n)) {
                                continue;
                            }
                            required.add(n);
                            sb.append("- ")
                              .append(n)
                              .append('\n');
                        }
                        prompt = sb.toString();
                    }
                } else {
                    unsupported.add("skills");
                }
            }
            var def = new LinkedHashMap<String, Object>();
            def.put("id", name);
            def.put("name", name);
            def.put("description", description);
            def.put("codingAgent", "claude-code");
            def.put("prompt", prompt);
            def.put("behaviorPrompt", prompt);
            def.put("source", source);
            def.put("path", path.toString());
            def.put("isCustomized", false);
            def.put("importedFrom", "claude-code");
            if (metadata.containsKey("model")) {
                Object model = metadata.get("model");
                String mm = model instanceof String s ? SetContentRules.trimUnicode(s) : null;
                if (mm != null && (mm.equals("inherit") || mm.isEmpty())) {
                    // inherits the default
                } else if (mm != null && !mm.contains(":")) {
                    def.put("model", mm);
                } else {
                    unsupported.add("model");
                }
            }
            if (!unsupported.isEmpty()) {
                def.put("unsupportedFields", new ArrayList<Object>(unsupported));
            }
            if (!required.isEmpty()) {
                def.put("requiredSkills", new ArrayList<Object>(required));
            }
            return def;
        }

        /** Rust's {@code str::lines}: split on \n, one trailing \r per line dropped. */
        static List<String> rustLines(String s) {
            var out = new ArrayList<String>();
            if (s.isEmpty()) {
                return out;
            }
            String[] parts = s.split("\n", -1);
            int n = s.endsWith("\n") ? parts.length - 1 : parts.length;
            for (int i = 0; i < n; i++) {
                String l = parts[i];
                out.add(l.endsWith("\r") ? l.substring(0, l.length() - 1) : l);
            }
            return out;
        }
    }

    static boolean isDirectory(Path p) {
        return Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS);
    }
}
