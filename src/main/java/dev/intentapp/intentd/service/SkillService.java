package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitOption;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Plugins.Installed;
import dev.intentapp.intentd.service.Plugins.Loaded;
import dev.intentapp.intentd.service.Plugins.Paths;
import dev.intentapp.intentd.service.Plugins.Skill;
import dev.intentapp.intentd.service.SerdeYaml.YNum;
import dev.intentapp.intentd.store.Store;

/**
 * Skill discovery and {@code skill.list} (intentd {@code skills.rs}): SKILL.md
 * files under eight tiers (higher wins a name collision), then enabled
 * plugins' {@code <plugin>:<skill>} entries, then the bundled {@code
 * intent-app} kit written to {@code <plugins base>/bundled-skills/}.
 */
public final class SkillService {
    static final String SKILL_FILENAME = "SKILL.md";
    static final int MAX_SCAN_DEPTH = 4;
    static final int MAX_SCANNED_DIRECTORIES = 2000;
    static final int MAX_SCANNED_ENTRIES = 20_000;
    static final long MAX_SKILL_BYTES = 1024 * 1024;
    static final long MAX_TOTAL_SKILL_BYTES = 32 * 1024 * 1024;

    /** Largest SKILL.md {@code skill.read} returns (#4286). */
    static final int MAX_READ_BYTES = 256 * 1024;

    static final String NO_WORKSPACE_CACHE_KEY = "__no_workspace__";
    static final Set<String> NOISE_DIRECTORIES = Set.of(".git", "node_modules", ".hg", ".svn", ".next", "dist",
            "build", "coverage", ".turbo");
    static final String BUNDLED_VERSION_FILE = ".intent-bundled-version";

    /** {@code SkillMetadata}; {@code mcpServers} is not serialized. */
    record Meta(
            String name,
            String description,
            String location,
            String resourceDirectory,
            String scope,
            String allowedTools,
            String compatibility,
            List<String> mcpServers) {
        Meta with(String newName, String newScope) {
            return new Meta(newName, description, location, resourceDirectory, newScope, allowedTools,
                    compatibility, mcpServers);
        }

        Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("name", name);
            m.put("description", description);
            m.put("location", location);
            if (resourceDirectory != null) {
                m.put("resourceDirectory", resourceDirectory);
            }
            m.put("scope", scope);
            if (allowedTools != null) {
                m.put("allowedTools", allowedTools);
            }
            if (compatibility != null) {
                m.put("compatibility", compatibility);
            }
            return m;
        }
    }

    private final Store store;
    private final EventBus events;

    /**
     * The last listed skills per normalized workspace path ({@code
     * DISCOVERY_CACHE}).
     */
    private final Map<String, List<Meta>> cache = new ConcurrentHashMap<>();

    public SkillService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    public void register(Router router) {
        router.register("skill.list", (p, c) -> list(p));
        router.register("skill.read", (p, c) -> read(p));
    }

    /**
     * {@code skill.read} (#4286): read-only text of a listed skill's own
     * {@code SKILL.md}, capped at 256 KiB.
     */
    Object read(Params p) {
        String wsId = p.requireString("workspaceId");
        String name = p.requireString("name");
        String path = workspacePath(wsId);
        List<Meta> skills = scan(normalize(path), null);
        Meta skill = skills.stream()
                           .filter(s -> name.equals(s.name()))
                           .findFirst()
                           .orElseThrow(() -> RpcException.notFound("Skill not found: " + name));
        Path location = Path.of(skill.location());
        byte[] bytes;
        try (InputStream in = Files.newInputStream(location)) {
            bytes = in.readNBytes(MAX_READ_BYTES + 1);
        } catch (IOException e) {
            throw RpcException.notFound("Skill file not found: " + name);
        }
        if (bytes.length > MAX_READ_BYTES) {
            throw RpcException.invalidParams("Skill " + name + " is larger than " + (MAX_READ_BYTES / 1024) + " KiB");
        }
        String content;
        try {
            content = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw RpcException.invalidParams("Skill " + name + " is not UTF-8 text");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("name", skill.name());
        out.put("location", skill.location());
        out.put("scope", skill.scope());
        out.put("content", content);
        return out;
    }

    // ---- skill.list ---------------------------------------------------------------------------

    Object list(Params p) {
        Map<String, Object> raw = p.raw();
        String wsId = raw.get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (raw.get("agentId") != null) {
            if (wsId == null) {
                throw RpcException.invalidParams("Missing required parameter: workspaceId");
            }
            if (!(raw.get("agentId") instanceof String agentId)) {
                throw RpcException.invalidParams("Missing required parameter: agentId");
            }
            workspacePath(wsId);
            var owner = store.tx(db -> store.rows(db, "SELECT 1 FROM agent_session WHERE id = ? AND workspace_id = ?", agentId, wsId));
            if (owner.isEmpty()) {
                throw RpcException.invalidParams("agent " + agentId + " is not in this workspace");
            }
            var copy = new LinkedHashMap<String, Object>(raw);
            copy.remove("agentId");
            @SuppressWarnings("unchecked")
            var local = (List<Object>) listRows(wsId);
            var remote = remoteSkills;
            if (remote != null) {
                var project = new ArrayList<Object>();
                for (Object o : local) {
                    if (o instanceof Map<?, ?> m && "project".equals(m.get("scope"))) {
                        project.add(o);
                    }
                }
                var result = remote.apply(agentId, project);
                if (result != null) {
                    @SuppressWarnings("unchecked")
                    var rows = (List<Object>) result.get("skills");
                    @SuppressWarnings("unchecked")
                    var env = (Map<String, Object>) envelope(rows, copy, wsId);
                    var out = new LinkedHashMap<String, Object>(env);
                    for (String k : List.of("stale", "unavailable")) {
                        if (result.get(k) != null) {
                            out.put(k, result.get(k));
                        }
                    }
                    return out;
                }
            }
            // An agent on the backend: the workspace list, always in the envelope.
            return envelope(local, copy, wsId);
        }
        if (wsId == null) {
            throw RpcException.invalidParams("Missing required parameter: workspaceId");
        }
        String path = workspacePath(wsId);
        String normalized = normalize(path);
        String key = normalized == null ? NO_WORKSPACE_CACHE_KEY : normalized;
        List<Meta> skills;
        boolean changed;
        synchronized (cache) {
            List<Meta> old = cache.get(key);
            skills = scan(normalized, null);
            cache.put(key, skills);
            changed = old == null ? !skills.isEmpty() : !old.equals(skills);
        }
        if (changed) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", wsId);
            events.publish("skills:changed", wsId, data);
        }
        var rows = new ArrayList<Object>();
        for (Meta m : skills) {
            rows.add(m.toWire());
        }
        return page(rows, raw, wsId);
    }

    // ---- the skills watcher (events/skills_watcher.rs) ---------------------------------------

    private final Map<String, Long> watchPrints = new ConcurrentHashMap<>();

    /**
     * {@code SkillsWatcher}: a change of a SKILL.md in a scan root (the four
     * user tiers and each active workspace's four project tiers), or a tier
     * folder appearing or going, rescans that workspace and publishes {@code
     * skills:changed} when its catalog changed. Port difference: a fingerprint
     * of the roots is compared every 2 s instead of OS file events with a 500
     * ms debounce.
     */
    public void startWatcher() {
        if (FileWatchers.disabled()) {
            return;
        }
        // OS events wake the check 500 ms after a burst (intentd's notify watcher); the fingerprint compare
        // stays the source of truth and also runs on a slow safety timer.
        var trigger = new DirTrigger("skills-watcher", this::watchDirs, 2);
        long safety = DirTrigger.safetyMs(trigger.active());
        Thread.ofVirtual()
                .name("skills-watcher")
                .start(() -> {
                    trigger.refresh();
                    while (true) {
                        try {
                            trigger.await(safety);
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            watchTick();
                            trigger.refresh();
                        } catch (RuntimeException e) {
                            // The next tick tries again.
                        }
                    }
                });
    }

    /**
     * The skill roots to watch: the user's, and each live workspace's project
     * roots.
     */
    private List<Path> watchDirs() {
        var out = new ArrayList<Path>();
        for (Target t : targets(null, null)) {
            if (t.scope().equals("user")) {
                out.add(t.root());
            }
        }
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND lower(status) NOT IN ('deleted', 'archived')"))) {
            try {
                String path = normalize(workspacePath((String) r.get("id")));
                for (Target t : targets(path, null)) {
                    if (t.scope().equals("project")) {
                        out.add(t.root());
                    }
                }
            } catch (RuntimeException e) {
                // a workspace without a folder has no project roots
            }
        }
        return out;
    }

    void watchTick() {
        long user = fingerprint(null, "user");
        var live = new HashSet<String>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND lower(status) NOT IN ('deleted', 'archived')"))) {
            String ws = (String) r.get("id");
            String path;
            try {
                path = normalize(workspacePath(ws));
            } catch (RuntimeException e) {
                continue;
            }
            live.add(ws);
            long print = 31 * user + fingerprint(path, "project");
            Long old = watchPrints.put(ws, print);
            if (old != null && old != print) {
                rescan(ws, path);
            }
        }
        watchPrints.keySet().retainAll(live);
    }

    /**
     * The scan roots' SKILL.md files (path, size, modification time) and which
     * roots exist.
     */
    static long fingerprint(String workspace, String scope) {
        long h = 1125899906842597L;
        for (Target t : targets(workspace, null)) {
            if (!t.scope().equals(scope)) {
                continue;
            }
            boolean exists = Files.isDirectory(t.root());
            h = 31 * h
                + t.root().hashCode()
                + (exists ? 1 : 0);
            if (!exists) {
                continue;
            }
            try (var walk = Files.walk(t.root(), 4, FileVisitOption.FOLLOW_LINKS)) {
                for (Path f : walk.filter(p -> p.getFileName() != null && p.getFileName()
                                          .toString()
                                          .equals("SKILL.md"))
                                  .sorted()
                                  .toList()) {
                    try {
                        h = 31 * h + f.hashCode();
                        h = 31 * h + Files.size(f);
                        h = 31 * h + Files.getLastModifiedTime(f).toMillis();
                    } catch (IOException ignored) {
                        h = 31 * h + 7;
                    }
                }
            } catch (IOException | RuntimeException ignored) {
                h = 31 * h + 3;
            }
        }
        return h;
    }

    /**
     * Rescan workspace {@code ws} into the cache, publishing {@code
     * skills:changed} when its catalog changed.
     */
    private void rescan(String ws, String normalized) {
        String key = normalized == null ? NO_WORKSPACE_CACHE_KEY : normalized;
        boolean changed;
        synchronized (cache) {
            List<Meta> old = cache.get(key);
            List<Meta> skills = scan(normalized, null);
            cache.put(key, skills);
            changed = old == null || !old.equals(skills);
        }
        if (changed) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            events.publish("skills:changed", ws, data);
        }
    }

    /** A remote agent's skills, set by the remote agents (null: not on a machine). */
    static volatile BiFunction<String, List<Object>, Map<String, Object>> remoteSkills;

    /**
     * The workspace's skill rows, name-sorted (the list without agentId,
     * unpaged).
     */
    private List<Object> listRows(String wsId) {
        String normalized = normalize(workspacePath(wsId));
        var rows = new ArrayList<Object>();
        for (Meta m : scan(normalized, null)) {
            rows.add(m.toWire());
        }
        return rows;
    }

    /** {@link #page} in its envelope form, whatever the params ask. */
    private static Object envelope(List<Object> rows, Map<String, Object> params, String wsId) {
        var p = new LinkedHashMap<String, Object>(params);
        if (!p.containsKey("limit") && !p.containsKey("nextToken")) {
            p.put("limit", 500L);
        }
        return page(rows, p, wsId);
    }

    /**
     * {@code page_skill_list}: the bare array unless {@code limit} / {@code
     * nextToken} ask for the envelope.
     */
    static Object page(List<Object> rows, Map<String, Object> params, String wsId) {
        boolean paged = CatalogPage.pagingRequested(params);
        String scope = "skill.list:" + wsId;
        var envelope = new LinkedHashMap<String, Object>();
        envelope.put("skills", List.of());
        envelope.put("nextToken", "x".repeat(128 + wsId.getBytes(StandardCharsets.UTF_8).length));
        var page = CatalogPage.pageRows(rows, params, scope, CatalogPage.rowBudget(envelope),
                row -> CatalogPage.omitBody(row, "description"));
        if (!paged) {
            return page.rows();
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("skills", page.rows());
        out.put("nextToken", page.nextToken());
        return out;
    }

    /** {@code worktree_path}: the worktree, else the repository path, else empty. */
    private String workspacePath(String id) {
        var w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        for (String col : List.of("worktree_path", "repository_path")) {
            String v = w.str(col);
            if (v != null && !v.isEmpty()) {
                return v;
            }
        }
        return "";
    }

    /** {@code normalize_workspace_path}: trimmed and canonical, else null. */
    static String normalize(String path) {
        String t = path.strip();
        if (t.isEmpty()) {
            return null;
        }
        try {
            return Path.of(t)
                    .toRealPath()
                    .toString();
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code discover_skills_for_prompt}: the workspace's skills (intentd's
     * cache only saves time).
     */
    static List<Meta> discoverForPrompt(Path workspace) {
        return discoverSync(workspace, null);
    }

    /**
     * {@code discover_skills_sync}: fresh discovery for a workspace path
     * (canonicalized) with an optional home override.
     */
    static List<Meta> discoverSync(Path workspace, Path home) {
        String ws = null;
        if (workspace != null) {
            try {
                ws = workspace.toRealPath().toString();
            } catch (IOException | RuntimeException e) {
                ws = null;
            }
        }
        return scan(ws, home, relocatedPlugins(home));
    }

    /**
     * Bug fix (intentd's specialists pass their derived home, so discovery
     * read and wrote {@code <home>/.intent} even when {@code
     * INTENTD_USER_PLUGINS_DIR} moves the user plugins): when the home is the
     * process home, use the user plugin paths.
     */
    private static Paths relocatedPlugins(Path home) {
        if (home == null || !home.equals(Paths.home())) {
            return null;
        }
        return Paths.user();
    }

    // ---- scan ---------------------------------------------------------------------------------

    private record Target(Path root, int precedence, String scope) {}

    private record Found(Meta meta, int precedence) {}

    /** {@code ScanState}: the shared bounds of one scan. */
    static final class ScanState {
        int scannedDirectories;
        int scannedEntries;
        final Map<Path, Integer> directories = new HashMap<>();
        long skillBytes;
        final Set<Path> files = new HashSet<>();
    }

    private static Path nonEmptyEnv(String name) {
        String v = System.getenv(name);
        return v == null || v.isEmpty()
                ? null
                : Path.of(v);
    }

    /** {@code get_scan_targets} in precedence order. */
    private static List<Target> targets(String workspace, Path homeOverride) {
        Path home = homeOverride != null ? homeOverride : Paths.home();
        Path claude = nonEmptyEnv("CLAUDE_CONFIG_DIR");
        if (claude == null && home != null) {
            claude = home.resolve(".claude");
        }
        var out = new ArrayList<Target>();
        if (home != null) {
            out.add(new Target(home.resolve(".agents/skills"), 1, "user"));
        }
        if (claude != null) {
            out.add(new Target(claude.resolve("skills"), 2, "user"));
        }
        if (home != null) {
            out.add(new Target(home.resolve(".augment/skills"), 3, "user"));
            out.add(new Target(home.resolve(".intent/skills"), 4, "user"));
        }
        if (workspace != null) {
            Path ws = Path.of(workspace);
            out.add(new Target(ws.resolve(".agents").resolve("skills"), 5,
                    "project"));
            out.add(new Target(ws.resolve(".claude").resolve("skills"), 6,
                    "project"));
            out.add(new Target(ws.resolve(".augment").resolve("skills"), 7,
                    "project"));
            out.add(new Target(ws.resolve(".intent").resolve("skills"), 8,
                    "project"));
        }
        return out;
    }

    /** {@code scan_skills_sync}: the name-sorted skills. */
    static List<Meta> scan(String workspace, Path homeOverride) {
        return scan(workspace, homeOverride, null);
    }

    /** {@code pluginOverride} replaces the plugin paths derived from the home. */
    static List<Meta> scan(String workspace, Path homeOverride, Paths pluginOverride) {
        var byName = new TreeMap<String, Found>(Plugins::byteOrder);
        var state = new ScanState();
        Paths pluginPaths = pluginOverride != null
                ? pluginOverride
                : homeOverride != null ? new Paths(homeOverride.resolve(".intent")) : Paths.user();
        var all = targets(workspace, homeOverride);
        for (Target target : all.reversed()) {
            for (Path file : findSkillFiles(target.root(), state)) {
                Meta parsed = parseSkillFile(file, state);
                if (parsed == null) {
                    continue;
                }
                Found existing = byName.get(parsed.name());
                if (existing == null || target.precedence() >= existing.precedence()) {
                    byName.put(
                            parsed.name(),
                            new Found(parsed.with(parsed.name(), target.scope()),
                                    target.precedence()));
                }
            }
        }
        if (pluginPaths != null) {
            for (Installed installed : Plugins.listInstalled(pluginPaths)) {
                Loaded plugin = installed.plugin();
                if (plugin == null || !installed.entry().enabled()) {
                    continue;
                }
                for (Skill skill : plugin.skills()) {
                    Meta parsed = parseSkillFile(skill.file(), state);
                    if (parsed == null) {
                        continue;
                    }
                    String name = Plugins.skillName(plugin.name(), parsed.name());
                    byName.putIfAbsent(name, new Found(parsed.with(name, parsed.scope()), 0));
                }
            }
            addBundledSkill(pluginPaths.bundledSkillsDir().resolve(IntentViewKit.SKILL_NAME),
                    IntentViewKit.skillVersion(), IntentViewKit.skillFiles(), byName, state);
            addBundledSkill(pluginPaths.bundledSkillsDir().resolve(IntentAppKit.SKILL_NAME),
                    IntentAppKit.skillVersion(), IntentAppKit.skillFiles(), byName, state);
        }
        var out = new ArrayList<Meta>();
        for (Found f : byName.values()) {
            out.add(f.meta());
        }
        return out;
    }

    private static List<Path> findSkillFiles(Path root, ScanState state) {
        if (!Files.exists(root)) {
            return List.of();
        }
        var out = new ArrayList<Path>();
        walk(root, 0, state, out);
        return out;
    }

    private static void walk(Path current, int depth, ScanState state,
            List<Path> out) {
        if (state.scannedDirectories >= MAX_SCANNED_DIRECTORIES) {
            return;
        }
        Path canonical;
        try {
            canonical = current.toRealPath();
        } catch (IOException | RuntimeException e) {
            return;
        }
        Integer best = state.directories.get(canonical);
        if (best != null && best <= depth) {
            return;
        }
        state.directories.put(canonical, depth);
        state.scannedDirectories++;
        var names = new ArrayList<String>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(current)) {
            var it = ds.iterator();
            while (state.scannedEntries < MAX_SCANNED_ENTRIES) {
                if (!it.hasNext()) {
                    break;
                }
                Path entry;
                try {
                    entry = it.next();
                } catch (RuntimeException e) {
                    break;
                }
                state.scannedEntries++;
                names.add(entry.getFileName().toString());
            }
        } catch (IOException | RuntimeException e) {
            return;
        }
        names.sort(Plugins::byteOrder);
        if (names.contains(SKILL_FILENAME)) {
            Path skill = current.resolve(SKILL_FILENAME);
            try {
                Path real = skill.toRealPath();
                if (Files.isRegularFile(skill) && state.files.add(real)) {
                    out.add(skill);
                }
                return;
            } catch (IOException | RuntimeException e) {
                // A broken SKILL.md link: keep descending.
            }
        }
        if (depth >= MAX_SCAN_DEPTH) {
            return;
        }
        for (String name : names) {
            if (NOISE_DIRECTORIES.contains(name)) {
                continue;
            }
            Path child = current.resolve(name);
            if (Files.isDirectory(child)) {
                walk(child, depth + 1, state, out);
                if (state.scannedDirectories >= MAX_SCANNED_DIRECTORIES) {
                    return;
                }
            }
        }
    }

    private static final Object BUNDLED_WRITE = new Object();

    private static void addBundledSkill(Path dir, String version, List<Entry<String, byte[]>> files,
            Map<String, Found> byName, ScanState state) {
        try {
            writeBundle(dir, version, files);
        } catch (IOException | RuntimeException e) {
            // intentd logs a warning and lists whatever is there.
        }
        Meta parsed = parseSkillFile(dir.resolve(SKILL_FILENAME), state);
        if (parsed != null) {
            byName.putIfAbsent(parsed.name(), new Found(parsed.with(parsed.name(), "user"), 0));
        }
    }

    /**
     * {@code write_bundled_skill}: rewrite the kit unless its marker names this
     * build's kit.
     */
    static void writeBundledSkill(Path dir) throws IOException {
        writeBundle(dir, IntentAppKit.skillVersion(), IntentAppKit.skillFiles());
    }

    static void writeBundle(Path dir, String version, List<Entry<String, byte[]>> files) throws IOException {
        if (current(dir, version)) {
            return;
        }
        synchronized (BUNDLED_WRITE) {
            if (current(dir, version)) {
                return;
            }
            Path parent = dir.getParent();
            Files.createDirectories(parent);
            String name = dir.getFileName() != null ? dir.getFileName().toString() : IntentAppKit.SKILL_NAME;
            Path staging = parent.resolve("." + name + ".tmp-" + ProcessHandle.current().pid());
            Plugins.removeQuietly(staging);
            for (var e : files) {
                Path file = staging.resolve(e.getKey());
                Files.createDirectories(file.getParent());
                Files.write(file, e.getValue());
            }
            Files.writeString(staging.resolve(BUNDLED_VERSION_FILE), version);
            try {
                Plugins.removeDirAll(dir);
            } catch (NoSuchFileException e) {
                // nothing to replace
            } catch (IOException e) {
                Plugins.removeQuietly(staging);
                throw e;
            }
            try {
                Files.move(staging, dir);
            } catch (IOException e) {
                Plugins.removeQuietly(staging);
                throw e;
            }
        }
    }

    private static boolean current(Path dir, String version) {
        try {
            return Files.readString(dir.resolve(BUNDLED_VERSION_FILE)).equals(version);
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    // ---- SKILL.md -----------------------------------------------------------------------------

    /**
     * {@code parse_skill_file}: null when unreadable, too large or missing name
     * / description.
     */
    static Meta parseSkillFile(Path path, ScanState state) {
        long len;
        try {
            if (!Files.isRegularFile(path)) {
                return null;
            }
            len = Files.size(path);
        } catch (IOException | RuntimeException e) {
            return null;
        }
        if (len > MAX_SKILL_BYTES) {
            return null;
        }
        long budget = Math.min(Math.max(0, MAX_TOTAL_SKILL_BYTES - state.skillBytes), MAX_SKILL_BYTES);
        if (budget == 0) {
            return null;
        }
        byte[] bytes;
        try (InputStream in = Files.newInputStream(path)) {
            bytes = in.readNBytes((int) budget + 1);
        } catch (IOException | RuntimeException e) {
            return null;
        }
        state.skillBytes += bytes.length;
        if (bytes.length > budget) {
            return null;
        }
        String content;
        try {
            content = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
        String[] fields = parseContent(content);
        if (fields == null || fields[0] == null || fields[1] == null) {
            return null;
        }
        String resource = null;
        try {
            Path parent = path.toRealPath().getParent();
            if (parent != null && !Objects.equals(parent, path.getParent())) {
                resource = parent.toString();
            }
        } catch (IOException | RuntimeException e) {
            resource = null;
        }
        return new Meta(fields[0], fields[1], path.toString(), resource, "user",
                fields[2], fields[3], mcpServerRefs(content));
    }

    /**
     * {@code mcp_server_refs}: the MCP servers whose tools {@code content}
     * names as {@code mcp__<server>__}, sorted (byte order).
     */
    static List<String> mcpServerRefs(String content) {
        var servers = new TreeSet<String>();
        int at = -1;
        while ((at = content.indexOf("mcp__", at + 1)) >= 0) {
            if (at > 0) {
                char prev = content.charAt(at - 1);
                if (prev < 128 && (Character.isLetterOrDigit(prev) || prev == '_')) {
                    continue;
                }
            }
            String rest = content.substring(at + 5);
            int end = rest.indexOf("__");
            if (end < 0) {
                continue;
            }
            String server = rest.substring(0, end);
            boolean ok = !server.isEmpty();
            for (int i = 0;
                 ok && i < server.length();
                 i++) {
                char c = server.charAt(i);
                ok = c < 128
                     && (Character.isLetterOrDigit(c) || c == '_' || c == '-');
            }
            if (ok) {
                servers.add(server);
            }
        }
        return List.copyOf(servers);
    }

    /**
     * {@code parse_skill_content}: name, description, allowed-tools,
     * compatibility; null without frontmatter.
     */
    static String[] parseContent(String content) {
        String normalized = content.replace("\r\n", "\n");
        if (!normalized.startsWith("---\n")) {
            return null;
        }
        String after = normalized.substring(4);
        int end = after.indexOf("\n---");
        if (end < 0) {
            return null;
        }
        String text = after.substring(0, end);
        Map<?, ?> yaml = frontmatter(text);
        if (yaml == null) {
            yaml = frontmatter(quoteMalformed(text));
        }
        if (yaml == null) {
            return null;
        }
        return new String[] {scalar(yaml, "name"), scalar(yaml, "description"), scalar(yaml, "allowed-tools"),
                scalar(yaml, "compatibility")};
    }

    /** {@code parse_frontmatter_yaml}: a mapping (tags removed), else null. */
    private static Map<?, ?> frontmatter(String text) {
        try {
            return SerdeYaml.untag(SerdeYaml.parseValue(text)) instanceof Map<?, ?> m ? m : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code normalize_scalar} of {@code mapping.get(key)}. */
    private static String scalar(Map<?, ?> yaml, String key) {
        return switch (yaml.get(key)) {
            case String s -> {
                String t = rustTrim(s);
                yield t.isEmpty() ? null : t;
            }
            case YNum n -> n.toString();
            case Boolean b -> b.toString();
            case null, default -> null;
        };
    }

    /** {@code str::trim}: Unicode White_Space at both ends. */
    /** Rust's {@code str::trim_end}. */
    static String rustTrimEnd(String s) {
        int b = s.length();
        while (b > 0 && Plugins.rustWhitespace(s.codePointBefore(b))) {
            b -= Character.charCount(s.codePointBefore(b));
        }
        return s.substring(0, b);
    }

    /**
     * Rust {@code str::split_whitespace}: non-empty runs between Unicode
     * whitespace.
     */
    static List<String> splitWhitespace(String s) {
        var out = new ArrayList<String>();
        int i = 0;
        while (i < s.length()) {
            while (i < s.length() && Plugins.rustWhitespace(s.codePointAt(i))) {
                i += Character.charCount(s.codePointAt(i));
            }
            int start = i;
            while (i < s.length() && !Plugins.rustWhitespace(s.codePointAt(i))) {
                i += Character.charCount(s.codePointAt(i));
            }
            if (i > start) {
                out.add(s.substring(start, i));
            }
        }
        return out;
    }

    static String rustTrimStart(String s) {
        int a = 0;
        while (a < s.length() && Plugins.rustWhitespace(s.codePointAt(a))) {
            a += Character.charCount(s.codePointAt(a));
        }
        return s.substring(a);
    }

    static String rustTrim(String s) {
        int a = 0;
        int b = s.length();
        while (a < b && Plugins.rustWhitespace(s.codePointAt(a))) {
            a += Character.charCount(s.codePointAt(a));
        }
        while (b > a && Plugins.rustWhitespace(s.codePointBefore(b))) {
            b -= Character.charCount(s.codePointBefore(b));
        }
        return s.substring(a, b);
    }

    /**
     * {@code str::lines}: split at {@code \n} (a preceding {@code \r} dropped);
     * no final empty line.
     */
    static List<String> lines(String text) {
        var out = new ArrayList<String>();
        int start = 0;
        while (start < text.length()) {
            int nl = text.indexOf('\n', start);
            if (nl < 0) {
                out.add(text.substring(start));
                break;
            }
            String line = text.substring(start, nl);
            out.add(line.endsWith("\r") ? line.substring(0, line.length() - 1) : line);
            start = nl + 1;
        }
        return out;
    }

    /**
     * {@code quote_malformed_scalar_values}: quote unquoted values that hold a
     * colon.
     */
    static String quoteMalformed(String text) {
        var out = new ArrayList<String>();
        for (String line : lines(text)) {
            int colon = line.indexOf(':');
            if (colon < 0) {
                out.add(line);
                continue;
            }
            String prefix = line.substring(0, colon + 1);
            String value = rustTrim(line.substring(colon + 1));
            if (value.isEmpty()
                    || value.startsWith("\"")
                    || value.startsWith("'")
                    || value.startsWith("[")
                    || value.startsWith("{")
                    || value.equals("|")
                    || value.equals(">")
                    || value.equals("|-")
                    || value.equals(">-")
                    || !value.contains(":")) {
                out.add(line);
                continue;
            }
            out.add(prefix + " \"" + value.replace("\"", "\\\"") + "\"");
        }
        return String.join("\n", out);
    }
}
