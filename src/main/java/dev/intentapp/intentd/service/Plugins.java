package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;

/**
 * Agent Plugins v1 (intentd {@code plugins.rs}): app-wide plugins under
 * {@code ~/.intent/plugins/<name>/}. A bad {@code plugin.json} rejects the
 * plugin, a bad {@code skills/} or {@code mcp.json} drops that component,
 * and a bad skill or server entry drops only itself; each drop is a
 * diagnostic.
 */
final class Plugins {
    private Plugins() {}

    static final String PLUGIN_SCHEMA = "https://agent-plugins.org/schemas/1.0.0/plugin.schema.json";
    static final String MCP_SCHEMA = "https://agent-plugins.org/schemas/1.0.0/mcp.schema.json";
    static final String MANIFEST_FILE = "plugin.json";
    static final String MCP_FILE = "mcp.json";
    static final String SKILLS_DIR = "skills";
    static final String SKILL_FILE = "SKILL.md";
    static final String ROOT_VAR = "PLUGIN_ROOT";
    static final String DATA_VAR = "PLUGIN_DATA";
    static final String REGISTRY_FILE = "plugins.json";
    static final long MAX_MANIFEST_BYTES = 256 * 1024;
    static final int MAX_PLUGINS = 256;
    static final String USER_DIR_ENV = "INTENTD_USER_PLUGINS_DIR";
    static final String MCP_ID_PREFIX = "plugin:";
    static final List<String> MANIFEST_FIELDS = List.of("$schema", "name", "version", "description", "author", "homepage",
            "repository", "license", "keywords", "extensions");

    /** A failure carrying the Rust {@code String} error text. */
    static final class Reject extends Exception {
        Reject(String message) {
            super(message, null, false, false);
        }
    }

    /**
     * {@code PluginMcpServer}: stdio (command, args, env, cwd) or http / sse
     * (url, headers).
     */
    record McpServer(
            String transport,
            String command,
            List<String> args,
            TreeMap<String, String> env,
            Path cwd,
            String url,
            TreeMap<String, String> headers) {}

    record Skill(String directory, Path file) {}

    /** {@code PluginManifest} serialized (camelCase, absent fields skipped). */
    record Loaded(
            Path root,
            Path dataDir,
            String name,
            Map<String, Object> manifest,
            List<Skill> skills,
            TreeMap<String, McpServer> mcpServers,
            List<String> diagnostics) {}

    /** {@code RegistryEntry}. */
    record Entry(String source, String kind, boolean enabled,
                 Long installedAt) {
        static final Entry DEFAULT = new Entry(null, null, true, null);

        Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            if (source != null) {
                m.put("source", source);
            }
            if (kind != null) {
                m.put("kind", kind);
            }
            m.put("enabled", enabled);
            if (installedAt != null) {
                m.put("installedAt", installedAt);
            }
            return m;
        }
    }

    /**
     * {@code InstalledPlugin}: {@code plugin} when loaded, else directory +
     * rejection.
     */
    record Installed(Loaded plugin, String directory, Path rejectedRoot,
                     String reason, Entry entry) {
        String dirName() {
            return plugin != null ? plugin.name() : directory;
        }

        Loaded enabledPlugin() {
            return plugin != null && entry.enabled()
                    ? plugin
                    : null;
        }
    }

    // ---- paths --------------------------------------------------------------------------------

    /**
     * {@code PluginPaths}: {@code <base>/plugins/}, {@code
     * <base>/plugin-data/}, {@code <base>/plugins.json}.
     */
    record Paths(Path base) {
        static Path home() {
            for (String k : List.of("HOME", "USERPROFILE")) {
                String v = System.getenv(k);
                if (v != null) {
                    return v.isEmpty() ? null : Path.of(v);
                }
            }
            return null;
        }

        /** {@code ~/.intent}, or {@code INTENTD_USER_PLUGINS_DIR} when set. */
        static Paths user() {
            String dir = System.getenv(USER_DIR_ENV);
            if (dir != null && !dir.isEmpty()) {
                return new Paths(Path.of(dir));
            }
            Path home = home();
            return home == null ? null : new Paths(home.resolve(".intent"));
        }

        Path pluginsDir() {
            return base.resolve("plugins");
        }

        Path bundledSkillsDir() {
            return base.resolve("bundled-skills");
        }

        Path pluginDir(String name) {
            return pluginsDir().resolve(name);
        }

        Path dataDir(String name) {
            return base.resolve("plugin-data").resolve(name);
        }

        Path registryFile() {
            return base.resolve(REGISTRY_FILE);
        }

        /** {@code read_registry}: missing or invalid → every plugin enabled. */
        TreeMap<String, Entry> readRegistry() {
            var out = new TreeMap<String, Entry>(Plugins::byteOrder);
            String text;
            try {
                text = Files.readString(registryFile());
            } catch (IOException | RuntimeException e) {
                return out;
            }
            try {
                Object v = Json.parse(text);
                if (!(v instanceof Map<?, ?> root)) {
                    return new TreeMap<>(Plugins::byteOrder);
                }
                Object plugins = root.get("plugins");
                if (plugins == null) {
                    return out;
                }
                if (!(plugins instanceof Map<?, ?> map)) {
                    return new TreeMap<>(Plugins::byteOrder);
                }
                for (var e : map.entrySet()) {
                    Entry entry = parseEntry(e.getValue());
                    if (entry == null) {
                        return new TreeMap<>(Plugins::byteOrder);
                    }
                    out.put((String) e.getKey(), entry);
                }
                return out;
            } catch (ParseException e) {
                return new TreeMap<>(Plugins::byteOrder);
            }
        }

        /** serde's {@code RegistryEntry}: null when a field has the wrong type. */
        private static Entry parseEntry(Object raw) {
            if (!(raw instanceof Map<?, ?> m)) {
                return null;
            }
            Object source = m.get("source");
            Object kind = m.get("kind");
            Object enabled = m.get("enabled");
            Object at = m.get("installedAt");
            if ((source != null && !(source instanceof String))
                    || (kind != null && !"path".equals(kind) && !"git".equals(kind))
                    || (m.containsKey("enabled") && !(enabled instanceof Boolean))
                    || (at != null && !(at instanceof Long l && l >= 0))) {
                return null;
            }
            return new Entry((String) source, (String) kind,
                    enabled == null || (Boolean) enabled, (Long) at);
        }

        void writeRegistry(TreeMap<String, Entry> registry) throws IOException {
            Files.createDirectories(base);
            Path tmp = base.resolve("." + REGISTRY_FILE + "." + UUID.randomUUID());
            var plugins = new LinkedHashMap<String, Object>();
            registry.forEach((k, v) -> plugins.put(k, v.toWire()));
            var root = new LinkedHashMap<String, Object>();
            root.put("plugins", plugins);
            Files.writeString(tmp, Json.writePretty(root));
            Files.move(tmp, registryFile(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
    }

    // ---- load ---------------------------------------------------------------------------------

    /**
     * Spec §5.3 name rule: 1–64 of {@code [a-z0-9.-]}, alphanumeric ends, no
     * {@code --} / {@code ..}.
     */
    static boolean isValidPluginName(String name) {
        byte[] b = name.getBytes(StandardCharsets.UTF_8);
        if (b.length < 1 || b.length > 64) {
            return false;
        }
        for (byte c : b) {
            if (!((c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-'
                    || c == '.')) {
                return false;
            }
        }
        return alnum(b[0])
                && alnum(b[b.length - 1])
                && !name.contains("--")
                && !name.contains("..");
    }

    private static boolean alnum(byte c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9');
    }

    /** {@code load_plugin}. */
    static Loaded load(Path root, Path dataDir) throws Reject {
        Path canonical;
        try {
            canonical = root.toRealPath();
        } catch (IOException e) {
            throw new Reject("plugin directory is not readable: " + FileService.ioText(e));
        }
        if (!Files.isDirectory(canonical)) {
            throw new Reject("plugin path is not a directory");
        }
        var diagnostics = new ArrayList<String>();
        Path manifestPath;
        try {
            manifestPath = containedFile(canonical, MANIFEST_FILE);
        } catch (Reject e) {
            throw new Reject(MANIFEST_FILE + ": " + e.getMessage());
        }
        if (manifestPath == null) {
            throw new Reject(MANIFEST_FILE + " is missing");
        }
        Map<String, Object> manifest;
        String name;
        try {
            Object value = readJson(manifestPath);
            manifest = parseManifest(value, diagnostics);
            name = (String) manifest.get("name");
        } catch (Reject e) {
            throw new Reject(MANIFEST_FILE + ": " + e.getMessage());
        }
        List<Skill> skills;
        try {
            skills = discoverSkills(canonical, diagnostics);
        } catch (Reject e) {
            diagnostics.add(SKILLS_DIR + "/: " + e.getMessage() + "; skills disabled");
            skills = List.of();
        }
        TreeMap<String, McpServer> servers;
        try {
            servers = loadMcp(canonical, dataDir, diagnostics);
        } catch (Reject e) {
            diagnostics.add(MCP_FILE + ": " + e.getMessage() + "; MCP servers disabled");
            servers = new TreeMap<>();
        }
        return new Loaded(canonical, dataDir, name, manifest, skills, servers,
                diagnostics);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseManifest(Object value, List<String> diagnostics) throws Reject {
        if (!(value instanceof Map<?, ?> raw)) {
            throw new Reject("must be a JSON object");
        }
        var obj = (Map<String, Object>) raw;
        var unknown = new ArrayList<String>();
        for (String k : obj.keySet()) {
            if (!MANIFEST_FIELDS.contains(k)) {
                unknown.add(MANIFEST_FILE + ": unknown field `" + k + "` ignored");
            }
        }
        diagnostics.addAll(unknown);
        Object schema = obj.get("$schema");
        if (!obj.containsKey("$schema")) {
            throw new Reject("`$schema` is required");
        }
        if (!(schema instanceof String s)) {
            throw new Reject("`$schema` must be a string");
        }
        if (!s.equals(PLUGIN_SCHEMA)) {
            throw new Reject("unsupported `$schema` `" + s + "`");
        }
        if (!obj.containsKey("name")) {
            throw new Reject("`name` is required");
        }
        if (!(obj.get("name") instanceof String name)) {
            throw new Reject("`name` must be a string");
        }
        if (!isValidPluginName(name)) {
            throw new Reject("invalid `name` `" + name + "`");
        }
        Map<String, Object> author = null;
        if (obj.containsKey("author")) {
            if (!(obj.get("author") instanceof Map<?, ?> a)) {
                throw new Reject("`author` must be an object");
            }
            var am = (Map<String, Object>) a;
            for (String k : am.keySet()) {
                if (!List.of("name", "email", "url").contains(k)) {
                    throw new Reject("`author` has unknown field `" + k + "`");
                }
            }
            author = new LinkedHashMap<>();
            putOpt(author, "name", optString(am, "name", "author.name"));
            putOpt(author, "email", optString(am, "email", "author.email"));
            putOpt(author, "url", optString(am, "url", "author.url"));
        }
        var keywords = new ArrayList<Object>();
        if (obj.containsKey("keywords")) {
            if (!(obj.get("keywords") instanceof List<?> items)) {
                throw new Reject("`keywords` must be an array");
            }
            for (Object i : items) {
                if (!(i instanceof String)) {
                    throw new Reject("`keywords` must contain only strings");
                }
                keywords.add(i);
            }
        }
        if (obj.containsKey("extensions") && !(obj.get("extensions") instanceof Map)) {
            diagnostics.add(MANIFEST_FILE + ": `extensions` is not an object; ignored");
        }
        String version = optString(obj, "version", "version");
        String description = optString(obj, "description", "description");
        String homepage = optString(obj, "homepage", "homepage");
        String repository = optString(obj, "repository", "repository");
        String license = optString(obj, "license", "license");
        var out = new LinkedHashMap<String, Object>();
        out.put("name", name);
        putOpt(out, "version", version);
        putOpt(out, "description", description);
        if (author != null) {
            out.put("author", author);
        }
        putOpt(out, "homepage", homepage);
        putOpt(out, "repository", repository);
        putOpt(out, "license", license);
        if (!keywords.isEmpty()) {
            out.put("keywords", keywords);
        }
        return out;
    }

    private static void putOpt(Map<String, Object> m, String k, Object v) {
        if (v != null) {
            m.put(k, v);
        }
    }

    private static String optString(Map<String, Object> obj, String key, String label) throws Reject {
        if (!obj.containsKey(key)) {
            return null;
        }
        if (obj.get(key) instanceof String s) {
            return s;
        }
        throw new Reject("`" + label + "` must be a string");
    }

    private static boolean exists(Path p) {
        return Files.exists(p, LinkOption.NOFOLLOW_LINKS);
    }

    /** {@code contained_file}: null when absent. */
    private static Path containedFile(Path root, String relative) throws Reject {
        Path path = root.resolve(relative);
        if (!exists(path)) {
            return null;
        }
        Path resolved = contained(root, path);
        if (!Files.isRegularFile(resolved)) {
            throw new Reject("is not a regular file");
        }
        return resolved;
    }

    /** {@code contained}: canonical, inside the canonical root. */
    static Path contained(Path root, Path path) throws Reject {
        Path resolved;
        try {
            resolved = path.toRealPath();
        } catch (IOException e) {
            throw new Reject("cannot resolve `" + path + "`: " + FileService.ioText(e));
        }
        if (resolved.startsWith(root)) {
            return resolved;
        }
        throw new Reject("`" + path + "` resolves outside the plugin root");
    }

    private static Object readJson(Path path) throws Reject {
        long len;
        String text;
        try {
            len = Files.size(path);
            if (len > MAX_MANIFEST_BYTES) {
                throw new Reject("larger than " + MAX_MANIFEST_BYTES + " bytes");
            }
            text = readUtf8(path);
        } catch (IOException e) {
            throw new Reject(FileService.ioText(e));
        }
        try {
            return SerdeJson.parse(text);
        } catch (SerdeJson.Error e) {
            throw new Reject("invalid JSON: " + e.getMessage());
        }
    }

    /**
     * {@code std::fs::remove_dir_all}: a missing path fails; a link is removed,
     * not followed.
     */
    static void removeDirAll(Path dir) throws IOException {
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            throw new NoSuchFileException(dir.toString());
        }
        deleteTree(dir);
    }

    /** {@code let _ = remove_dir_all(..)}. */
    static void removeQuietly(Path dir) {
        try {
            removeDirAll(dir);
        } catch (IOException | RuntimeException e) {
            // ignored, as intentd does
        }
    }

    private static void deleteTree(Path dir) throws IOException {
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            Files.deleteIfExists(dir);
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path p : entries) {
                deleteTree(p);
            }
        }
        Files.deleteIfExists(dir);
    }

    /** {@code read_to_string}: strict UTF-8. */
    static String readUtf8(Path path) throws IOException {
        byte[] bytes = Files.readAllBytes(path);
        return StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
    }

    private static List<Skill> discoverSkills(Path root, List<String> diagnostics) throws Reject {
        Path dir = root.resolve(SKILLS_DIR);
        if (!exists(dir)) {
            return List.of();
        }
        dir = contained(root, dir);
        if (!Files.isDirectory(dir)) {
            throw new Reject("is not a directory");
        }
        var names = new ArrayList<String>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            for (Path p : ds) {
                names.add(p.getFileName().toString());
            }
        } catch (IOException e) {
            throw new Reject(FileService.ioText(e));
        }
        names.sort(Plugins::byteOrder);
        var skills = new ArrayList<Skill>();
        for (String directory : names) {
            Path file = dir.resolve(directory).resolve(SKILL_FILE);
            if (!exists(file)) {
                continue;
            }
            try {
                Path resolved = contained(root, file);
                if (Files.isRegularFile(resolved)) {
                    skills.add(new Skill(directory, resolved));
                } else {
                    diagnostics.add(SKILLS_DIR + "/" + directory + ": " + SKILL_FILE + " is not a file; skipped");
                }
            } catch (Reject e) {
                diagnostics.add(SKILLS_DIR
                        + "/"
                        + directory
                        + ": "
                        + e.getMessage()
                        + "; skipped");
            }
        }
        return skills;
    }

    /** Rust's {@code OsString} / {@code String} order: UTF-8 bytes. */
    static int byteOrder(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    @SuppressWarnings("unchecked")
    private static TreeMap<String, McpServer> loadMcp(Path root, Path dataDir, List<String> diagnostics) throws Reject {
        var out = new TreeMap<String, McpServer>(Plugins::byteOrder);
        Path path = containedFile(root, MCP_FILE);
        if (path == null) {
            return out;
        }
        Object value = readJson(path);
        if (!(value instanceof Map<?, ?> raw)) {
            throw new Reject("must be a JSON object");
        }
        var obj = (Map<String, Object>) raw;
        for (String k : obj.keySet()) {
            if (!k.equals("$schema") && !k.equals("mcpServers")) {
                throw new Reject("unknown top-level field `" + k + "`");
            }
        }
        if (!obj.containsKey("$schema")) {
            throw new Reject("`$schema` is required");
        }
        if (!MCP_SCHEMA.equals(obj.get("$schema"))) {
            throw new Reject("`$schema` must be `" + MCP_SCHEMA + "`");
        }
        if (!obj.containsKey("mcpServers")) {
            throw new Reject("`mcpServers` is required");
        }
        if (!(obj.get("mcpServers") instanceof Map<?, ?> servers)) {
            throw new Reject("`mcpServers` must be an object");
        }
        var skipped = new ArrayList<String>();
        for (var e : ((Map<String, Object>) servers).entrySet()) {
            try {
                out.put(e.getKey(), parseServer(e.getValue(), root, dataDir));
            } catch (Reject r) {
                skipped.add(MCP_FILE
                        + ": server `"
                        + e.getKey()
                        + "`: "
                        + r.getMessage()
                        + "; skipped");
            }
        }
        diagnostics.addAll(skipped);
        return out;
    }

    @SuppressWarnings("unchecked")
    private static McpServer parseServer(Object raw, Path root, Path dataDir) throws Reject {
        if (!(raw instanceof Map<?, ?> m)) {
            throw new Reject("must be an object");
        }
        var obj = (Map<String, Object>) m;
        if (!(obj.get("type") instanceof String kind)) {
            throw new Reject("`type` is required");
        }
        switch (kind) {
            case "stdio" -> {
                return parseStdio(obj, root, dataDir);
            }
            case "streamable-http", "sse" -> {
                if (!(obj.get("url") instanceof String url)) {
                    throw new Reject("`url` is required");
                }
                validateRemoteUrl(url);
                var headers = stringMap(obj, "headers");
                var seen = new TreeSet<String>();
                for (String k : headers.keySet()) {
                    if (!seen.add(asciiLower(k))) {
                        throw new Reject("duplicate header `" + k + "`");
                    }
                }
                return new McpServer(kind, null, null, null, null, url,
                        headers);
            }
            default -> throw new Reject("unsupported `type` `" + kind + "`");
        }
    }

    static String asciiLower(String s) {
        var b = new StringBuilder(s.length());
        for (char c : s.toCharArray()) {
            b.append(c >= 'A' && c <= 'Z'
                    ? (char) (c + 32)
                    : c);
        }
        return b.toString();
    }

    private static McpServer parseStdio(Map<String, Object> obj, Path root, Path dataDir) throws Reject {
        if (!(obj.get("command") instanceof String rawCommand)) {
            throw new Reject("`command` is required");
        }
        String command = resolveCommand(rawCommand, root);
        var args = new ArrayList<String>();
        if (obj.containsKey("args")) {
            if (!(obj.get("args") instanceof List<?> items)) {
                throw new Reject("`args` must be an array");
            }
            for (Object i : items) {
                if (!(i instanceof String s)) {
                    throw new Reject("`args` must contain only strings");
                }
                args.add(expand(s, root, dataDir));
            }
        }
        var env = stringMap(obj, "env");
        for (String k : env.keySet()) {
            if (k.equals(ROOT_VAR) || k.equals(DATA_VAR)) {
                throw new Reject("`env` must not set `" + k + "`");
            }
        }
        env.replaceAll((k, v) -> expand(v, root, dataDir));
        Path cwd;
        if (!obj.containsKey("cwd")) {
            cwd = root;
        } else if (obj.get("cwd") instanceof String s) {
            cwd = resolveCwd(s, root, dataDir);
        } else {
            throw new Reject("`cwd` must be a string");
        }
        return new McpServer("stdio", command, args, env, cwd, null,
                null);
    }

    private static String resolveCommand(String command, Path root) throws Reject {
        if (command.startsWith("./")) {
            String rest = command.substring(2);
            if (rest.isEmpty()) {
                throw new Reject("`command` must name a file");
            }
            Path path = contained(root, join(root, rest));
            if (!Files.isRegularFile(path)) {
                throw new Reject("`command` is not a file");
            }
            return path.toString();
        }
        boolean bare = !command.isEmpty()
                && command.indexOf('/') < 0
                && command.indexOf('\\') < 0
                && command.codePoints().noneMatch(Plugins::rustWhitespace)
                && !command.equals(".")
                && !command.equals("..");
        if (bare) {
            return command;
        }
        throw new Reject("`command` must be a bare executable name or a `./` path");
    }

    /** {@code char::is_whitespace} (Unicode White_Space). */
    static boolean rustWhitespace(int c) {
        return (c >= 0x09 && c <= 0x0d)
                || c == 0x20
                || c == 0x85
                || c == 0xa0
                || c == 0x1680
                || (c >= 0x2000 && c <= 0x200a)
                || c == 0x2028
                || c == 0x2029
                || c == 0x202f
                || c == 0x205f
                || c == 0x3000;
    }

    /** {@code Path::join}: an absolute {@code rest} replaces the base. */
    static Path join(Path base, String rest) {
        return rest.startsWith("/") ? Path.of(rest) : base.resolve(rest);
    }

    private static Path resolveCwd(String cwd, Path root, Path dataDir) throws Reject {
        if (cwd.startsWith("./")) {
            return containedDir(root, join(root, cwd.substring(2)));
        }
        for (String var : List.of(ROOT_VAR, DATA_VAR)) {
            Path base = var.equals(ROOT_VAR) ? root : dataDir;
            String token = "${" + var + "}";
            if (cwd.startsWith(token)) {
                String rest = cwd.substring(token.length());
                if (rest.isEmpty()) {
                    return base;
                }
                if (!rest.startsWith("/")) {
                    continue;
                }
                rest = rest.substring(1);
                if (var.equals(DATA_VAR)) {
                    Path out = lexicallyContained(base, rest);
                    if (out == null) {
                        throw new Reject("`cwd` `" + cwd + "` escapes " + DATA_VAR);
                    }
                    return out;
                }
                return containedDir(root, join(root, rest));
            }
        }
        throw new Reject("`cwd` must be a `./` path or start with `${PLUGIN_ROOT}` or `${PLUGIN_DATA}`");
    }

    private static Path containedDir(Path root, Path path) throws Reject {
        Path resolved = contained(root, path);
        if (Files.isDirectory(resolved)) {
            return resolved;
        }
        throw new Reject("`" + path + "` is not a directory");
    }

    private static Path lexicallyContained(Path base, String rest) {
        Path out = base;
        for (String part : rest.split("/", -1)) {
            if (part.isEmpty() || part.equals(".")) {
                continue;
            }
            if (part.equals("..")) {
                return null;
            }
            out = out.resolve(part);
        }
        return out;
    }

    /**
     * One non-recursive pass replacing {@code ${PLUGIN_ROOT}} and {@code
     * ${PLUGIN_DATA}}.
     */
    static String expand(String value, Path root, Path dataDir) {
        String rootToken = "${" + ROOT_VAR + "}";
        String dataToken = "${" + DATA_VAR + "}";
        var out = new StringBuilder();
        String rest = value;
        int start;
        while ((start = rest.indexOf("${")) >= 0) {
            out.append(rest, 0, start);
            String tail = rest.substring(start);
            if (tail.startsWith(rootToken)) {
                out.append(root);
                rest = tail.substring(rootToken.length());
            } else if (tail.startsWith(dataToken)) {
                out.append(dataDir);
                rest = tail.substring(dataToken.length());
            } else {
                out.append("${");
                rest = tail.substring(2);
            }
        }
        return out.append(rest).toString();
    }

    @SuppressWarnings("unchecked")
    private static TreeMap<String, String> stringMap(Map<String, Object> obj, String label) throws Reject {
        var out = new TreeMap<String, String>(Plugins::byteOrder);
        if (!obj.containsKey(label)) {
            return out;
        }
        if (!(obj.get(label) instanceof Map<?, ?> m)) {
            throw new Reject("`" + label + "` must be an object");
        }
        for (var e : ((Map<String, Object>) m).entrySet()) {
            if (!(e.getValue() instanceof String s)) {
                throw new Reject("`" + label + "` values must be strings");
            }
            out.put(e.getKey(), s);
        }
        return out;
    }

    private static void validateRemoteUrl(String raw) throws Reject {
        WhatwgUrl url;
        try {
            url = WhatwgUrl.parse(raw);
        } catch (WhatwgUrl.Error e) {
            throw new Reject("invalid `url`: " + e.getMessage());
        }
        if (!url.scheme().equals("http") && !url.scheme().equals("https")) {
            throw new Reject("`url` must use http or https");
        }
        if (!url.username().isEmpty() || url.password() != null) {
            throw new Reject("`url` must not contain user info");
        }
        if (url.fragment() != null) {
            throw new Reject("`url` must not contain a fragment");
        }
        String host = url.host();
        if (host == null) {
            throw new Reject("`url` must have a host");
        }
        boolean loopback = asciiLower(host).equals("localhost") || WhatwgUrl.isLoopbackIp(host);
        if (url.scheme().equals("http") && !loopback) {
            throw new Reject("`url` must use https for non-loopback hosts");
        }
    }

    // ---- installed ----------------------------------------------------------------------------

    /**
     * {@code list_installed}: every non-hidden directory under
     * {@code plugins/}, sorted, at most 256; a directory whose name differs
     * from its manifest name is rejected.
     */
    static List<Installed> listInstalled(Paths paths) {
        var registry = paths.readRegistry();
        var dirs = new ArrayList<String>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(paths.pluginsDir())) {
            for (Path p : ds) {
                String name = p.getFileName().toString();
                if (Files.isDirectory(p) && !name.startsWith(".")) {
                    dirs.add(name);
                }
            }
        } catch (IOException | RuntimeException e) {
            return List.of();
        }
        dirs.sort(Plugins::byteOrder);
        var out = new ArrayList<Installed>();
        for (String directory : dirs.subList(0, Math.min(dirs.size(), MAX_PLUGINS))) {
            Path path = paths.pluginsDir().resolve(directory);
            Entry entry = registry.getOrDefault(directory, Entry.DEFAULT);
            try {
                Loaded plugin = load(path, paths.dataDir(directory));
                if (plugin.name().equals(directory)) {
                    out.add(new Installed(plugin, null, null, null, entry));
                } else {
                    out.add(new Installed(null, directory, path, "directory name `" + directory + "` does not match plugin name `" + plugin.name() + "`", entry));
                }
            } catch (Reject r) {
                out.add(new Installed(null, directory, path, r.getMessage(), entry));
            }
        }
        return out;
    }

    /** Enabled, valid user plugins. */
    static List<Loaded> enabledUserPlugins() {
        Paths paths = Paths.user();
        if (paths == null) {
            return List.of();
        }
        var out = new ArrayList<Loaded>();
        for (Installed i : listInstalled(paths)) {
            if (i.enabledPlugin() != null) {
                out.add(i.enabledPlugin());
            }
        }
        return out;
    }

    /**
     * {@code mcp_server_name}: {@code <plugin>-<server>} limited to {@code
     * [A-Za-z0-9_-]}.
     */
    static String mcpServerName(String plugin, String server) {
        var out = new StringBuilder();
        (plugin + "-" + server).codePoints().forEach(c ->
                out.append((c < 128
                                && (Character.isLetterOrDigit(c) || c == '_' || c == '-'))
                        ? (char) c
                        : '_'));
        return out.toString();
    }

    static String skillName(String plugin, String skill) {
        return plugin + ":" + skill;
    }

    /** Wire shape of one installed plugin ({@code plugin.list} item). */
    static Map<String, Object> info(Installed p) {
        var obj = new LinkedHashMap<String, Object>();
        if (p.plugin() != null) {
            Loaded plugin = p.plugin();
            obj.putAll(plugin.manifest());
            obj.put("enabled", p.entry().enabled());
            obj.put("status", "ok");
            obj.put("path", plugin.root().toString());
            insertSource(obj, p.entry());
            obj.put("skills",
                    new ArrayList<Object>(plugin.skills()
                            .stream()
                            .map(Skill::directory)
                            .toList()));
            var servers = new ArrayList<Object>();
            plugin.mcpServers().forEach(
                    (server, config) -> {
                        var s = new LinkedHashMap<String, Object>();
                        s.put("id", MCP_ID_PREFIX + plugin.name() + "/" + server);
                        s.put("name", server);
                        s.put("sessionName", mcpServerName(plugin.name(), server));
                        s.put("transport", config.transport());
                        servers.add(s);
                    });
            obj.put("mcpServers", servers);
            obj.put("diagnostics", new ArrayList<Object>(plugin.diagnostics()));
        } else {
            obj.put("name", p.directory());
            obj.put("enabled", p.entry().enabled());
            obj.put("status", "invalid");
            obj.put("error", p.reason());
            obj.put("path", p.rejectedRoot().toString());
            obj.put("skills", new ArrayList<Object>());
            obj.put("mcpServers", new ArrayList<Object>());
            obj.put("diagnostics", new ArrayList<Object>());
            insertSource(obj, p.entry());
        }
        return obj;
    }

    private static void insertSource(Map<String, Object> obj, Entry entry) {
        if (entry.source() != null) {
            obj.put("source", entry.source());
        }
        if (entry.kind() != null) {
            obj.put("sourceKind", entry.kind());
        }
    }

    static Map<String, Object> listValue(Paths paths) {
        var plugins = new ArrayList<Object>();
        for (Installed i : listInstalled(paths)) {
            plugins.add(info(i));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("plugins", plugins);
        return out;
    }
}
