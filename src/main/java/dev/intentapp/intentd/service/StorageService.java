package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.RepoCacheUpkeep.Slot;
import dev.intentapp.intentd.store.Store;

/**
 * Storage monitoring, consumption-rate prediction and prioritized cleanup
 * ({@code storage_guard.rs}, intentd fe875285d; PROTOCOL §5.61
 * {@code storage.*}). Daemon-global and owner-only: the methods and the
 * {@code storage:*} events are on no guest or member allowlist.
 *
 * <p>Java differences: sizes are apparent sizes rounded up to 4 KiB blocks
 * (NIO has no {@code st_blocks}), with the same symlink, mount and hard-link
 * rules; the walk is one thread. Java has no per-agent temp root, so the
 * current daemon's {@code intentd-tmp-} root is inspected per folder only
 * when it exists. Java-only test seam: {@code INTENTD_TEST_STORAGE_TEMP_ROOTS}
 * (paths joined by {@code :}) replaces the OS temp roots, so tests never
 * list or delete the host's {@code /tmp}.
 */
public final class StorageService {
    static final String TEMP_ROOTS_ENV = "INTENTD_TEST_STORAGE_TEMP_ROOTS";

    static final long GIB = 1024L * 1024 * 1024;

    /** 100 MiB/h: below it there is no time-to-full prediction. */
    static final double RATE_NOISE_FLOOR = (100.0 * 1024 * 1024) / 3600.0;

    static final int MAX_HISTORY_POINTS = 288;
    static final int MAX_INVENTORY_ITEMS = 200;
    static final int MAX_RECENT_CLEANUPS = 50;
    static final int MAX_DELETE_BATCH = 100;
    static final Duration INVENTORY_STALE_AFTER = Duration.ofMinutes(15);
    static final Duration SAMPLE_INTERVAL = Duration.ofMinutes(5);
    static final long SAMPLE_RETENTION_DAYS = 30;
    static final long CLEANUP_LOG_RETENTION_DAYS = 90;
    static final long MIN_TEMP_ITEM_BYTES = 4 * 1024;
    static final long MIN_ARTIFACT_ITEM_BYTES = 64 * 1024;
    static final double OS_TEMP_GRACE_SECS = 3600.0;
    static final double TRASH_GRACE_SECS = 600.0;

    static final Set<String> BUILD_ARTIFACT_NAMES = Set.of(
            "target",
            "node_modules",
            ".svelte-kit",
            ".next",
            ".nuxt",
            ".turbo",
            ".vite",
            ".parcel-cache",
            ".cache",
            "dist",
            "build",
            "out",
            ".venv",
            "venv",
            "__pycache__",
            ".pytest_cache",
            ".mypy_cache",
            ".ruff_cache",
            "DerivedData",
            ".build",
            ".gradle",
            ".dev",
            "ct-full-runs",
            "playwright-report",
            "test-results",
            ".nextest",
            ".angular",
            "coverage",
            ".nyc_output",
            "Pods");

    static final List<String> INTENT_TEMP_PREFIXES = List.of(
            "intentd-tmp-",
            "intentd-codex-home-",
            "intentd-npx-",
            "intentd-test-",
            "intentd-askpass-",
            "intentd-sandbox-",
            "intentd-git-",
            "intentd-agent-cfg-",
            "intentd-agent-logs-",
            "intentd-chief-cwd-",
            "intentd-sf-",
            "intent-acp-",
            "intent-live-rig-",
            "cloudlands-");

    /** {@code StoragePolicy}. */
    record Policy(boolean autoCleanup, long lowGb, long targetGb,
                  long horizonHours, long idleArtifactHours, boolean includeArchived) {}

    enum Pressure {
        NORMAL,
        LOW_SPACE,
        PREDICTED
    }

    /** One reclaimable directory or file ({@code StorageReclaimableItem}). */
    record Item(
            String id,
            int tier,
            String category,
            String label,
            String path,
            long bytes,
            long fileCount,
            double idleDays,
            String workspaceId,
            String workspaceTitle,
            String repository,
            String artifactType,
            boolean autoEligible,
            String reason) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", id);
            m.put("tier", (long) tier);
            m.put("category", category);
            m.put("label", label);
            m.put("path", path);
            m.put("bytes", bytes);
            m.put("fileCount", fileCount);
            m.put("idleDays", idleDays);
            m.put("workspaceId", workspaceId);
            m.put("workspaceTitle", workspaceTitle);
            m.put("repository", repository);
            m.put("artifactType", artifactType);
            m.put("autoEligible", autoEligible);
            m.put("reason", reason);
            return m;
        }

        Item withAutoEligible(boolean v) {
            return new Item(
                    id,
                    tier,
                    category,
                    label,
                    path,
                    bytes,
                    fileCount,
                    idleDays,
                    workspaceId,
                    workspaceTitle,
                    repository,
                    artifactType,
                    v,
                    reason);
        }

        Item withContext(String title, String repo) {
            return new Item(
                    id,
                    tier,
                    category,
                    label,
                    path,
                    bytes,
                    fileCount,
                    idleDays,
                    workspaceId,
                    title,
                    repo,
                    artifactType,
                    autoEligible,
                    reason);
        }
    }

    /** {@code StorageVolumeSnapshot}. */
    record Volume(String mountPoint, long available, long total,
                  String sampledAt) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            if (mountPoint != null) {
                m.put("mountPoint", mountPoint);
            }
            m.put("availableBytes", available);
            m.put("totalBytes", total);
            m.put("usedBytes", Math.max(0, total - available));
            m.put("sampledAt", sampledAt);
            return m;
        }
    }

    /**
     * The cached inventory ({@code StorageInventorySnapshot} plus full items
     * and by-id map).
     */
    private static final class Inventory {
        String scannedAt;
        Long scanDurationMs;
        long totalReclaimable;
        long activeWorkspacesBytes;
        long protectedDirty;
        long protectedTracked;
        List<Map<String, Object>> byCategory = List.of();
        List<Item> allItems = List.of();
        List<Item> items = List.of();
        Map<String, Item> byId = Map.of();
    }

    private final Store store;
    private final EventBus events;
    private final SettingsService settings;
    private final WorkspaceService workspaces;
    private final ScriptService scripts;
    private final Path dataDir;

    private final Object lock = new Object();
    private Inventory inventory = new Inventory();
    private long scannedNanos = -1;
    private Volume latestVolume;
    private Pressure lastPressure;
    private final AtomicBoolean scanning = new AtomicBoolean();

    public StorageService(Store store, EventBus events, SettingsService settings,
                          WorkspaceService workspaces, ScriptService scripts, Path dataDir) {
        this.store = store;
        this.events = events;
        this.settings = settings;
        this.workspaces = workspaces;
        this.scripts = scripts;
        this.dataDir = dataDir;
    }

    public void register(Router router) {
        router.register(
                "storage.status",
                (p, c) -> {
                    Object raw = p.raw().get("rangeHours");
                    Long hours = null;
                    if (raw != null) {
                        if (!(raw instanceof Number n)
                                || n.doubleValue() != Math.rint(n.doubleValue())
                                || n.doubleValue() < 0
                                || n.doubleValue() > 0xFFFF_FFFFL) {
                            throw RpcException.invalidParams("rangeHours must be a positive integer");
                        }
                        hours = n.longValue();
                    }
                    Object rawCategory = p.raw().get("category");
                    String category = null;
                    if (rawCategory != null) {
                        if (!(rawCategory instanceof String s)) {
                            throw RpcException.invalidParams("category must be a string");
                        }
                        String trimmed = s.trim();
                        if (!trimmed.isEmpty() && !trimmed.equals("all")) {
                            category = trimmed;
                        }
                    }
                    Object rawLimit = p.raw().get("limit");
                    Long limit = null;
                    if (rawLimit != null) {
                        if (!(rawLimit instanceof Number n)
                                || n.doubleValue() != Math.rint(n.doubleValue())
                                || n.doubleValue() < 0
                                || n.doubleValue() > 0xFFFF_FFFFL) {
                            throw RpcException.invalidParams("limit must be a positive integer");
                        }
                        limit = n.longValue();
                    }
                    return status(hours, category, limit);
                });
        router.register("storage.scan",
                (p, c) -> {
                    Object raw = p.raw().get("force");
                    if (raw != null && !(raw instanceof Boolean)) {
                        throw RpcException.invalidParams("force must be a boolean");
                    }
                    return scanBackground(Boolean.TRUE.equals(raw));
                });
        router.register("storage.delete",
                (p, c) -> {
                    if (!(p.raw().get("itemIds") instanceof List<?> arr)) {
                        throw RpcException.invalidParams("Missing required parameter: itemIds");
                    }
                    var ids = new ArrayList<String>();
                    for (Object o : arr) {
                        if (!(o instanceof String s)) {
                            throw RpcException.invalidParams("itemIds entries must be strings");
                        }
                        ids.add(s);
                    }
                    if (ids.isEmpty() || ids.size() > MAX_DELETE_BATCH) {
                        throw RpcException.invalidParams("itemIds must contain between 1 and " + MAX_DELETE_BATCH + " items");
                    }
                    return deleteItems(ids, "manual", null);
                });
        router.register(
                "storage.runCleanup",
                (p, c) -> {
                    Object dry = p.raw().get("dryRun");
                    if (dry != null && !(dry instanceof Boolean)) {
                        throw RpcException.invalidParams("dryRun must be a boolean");
                    }
                    Object inc = p.raw().get("includeArchivedWorkspaces");
                    if (inc != null && !(inc instanceof Boolean)) {
                        throw RpcException.invalidParams("includeArchivedWorkspaces must be a boolean");
                    }
                    return runCleanup(Boolean.TRUE.equals(dry), (Boolean) inc);
                });
    }

    // ---- policy, roots and volume ---------------------------------------------------------------

    private long longSetting(String path, long dflt) {
        return settings != null && settings.effective(path) instanceof Number n
                ? n.longValue()
                : dflt;
    }

    private boolean boolSetting(String path, boolean dflt) {
        return settings != null && settings.effective(path) instanceof Boolean b
                ? b
                : dflt;
    }

    Policy policy() {
        return new Policy(
                boolSetting("storage.autoCleanupEnabled", false),
                longSetting("storage.lowSpaceThresholdGb", 10),
                longSetting("storage.targetFreeSpaceGb", 20),
                longSetting("storage.predictHorizonHours", 4),
                longSetting("storage.idleArtifactAgeHours", 24),
                boolSetting("storage.autoCleanupIncludeArchivedWorkspaces", false));
    }

    private Path workspacesRoot() {
        try {
            return workspaces.workspacesParent();
        } catch (RuntimeException e) {
            return null;
        }
    }

    static List<Path> tempRoots() {
        var roots = new ArrayList<Path>();
        var seen = new HashSet<Path>();
        String seam = System.getenv(TEMP_ROOTS_ENV);
        var candidates = new ArrayList<Path>();
        if (seam != null && !seam.isEmpty()) {
            for (String s : seam.split(":")) {
                if (!s.isEmpty()) {
                    candidates.add(Path.of(s));
                }
            }
        } else {
            String tmpdir = System.getenv("TMPDIR");
            candidates.add(tmpdir != null && !tmpdir.isEmpty()
                    ? Path.of(tmpdir)
                    : Path.of(System.getProperty("java.io.tmpdir")));
            candidates.add(Path.of("/tmp"));
        }
        for (Path p : candidates) {
            if (!Files.exists(p)) {
                continue;
            }
            Path canon = canon(p);
            if (seen.add(canon)) {
                roots.add(canon);
            }
        }
        return roots;
    }

    private static Path canon(Path p) {
        try {
            return p.toRealPath();
        } catch (IOException e) {
            return p;
        }
    }

    /** {@code sample_volume_for_root}: the volume holding {@code root}. */
    static Volume sampleVolume(Path root) {
        if (root == null) {
            return null;
        }
        Path target = canon(root);
        while (target != null && !Files.exists(target)) {
            target = target.getParent();
        }
        if (target == null) {
            return null;
        }
        try {
            FileStore fs = Files.getFileStore(target);
            String desc = fs.toString();
            int paren = desc.lastIndexOf(" (");
            String mount = paren > 0 ? desc.substring(0, paren) : null;
            return new Volume(mount, fs.getUsableSpace(), fs.getTotalSpace(),
                    Ids.now());
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    private Volume currentVolume() {
        Path root = workspacesRoot();
        return sampleVolume(root != null ? root : dataDir);
    }

    // ---- tree measurement ----------------------------------------------------------------------

    record TreeStats(long bytes, long files) {}

    private static long allocated(long size) {
        return (size + 4095) / 4096 * 4096;
    }

    /**
     * {@code measure_tree_parallel}: allocated bytes and regular files under
     * {@code root}, never following symlinks or crossing a mount, counting a
     * hard-linked file once.
     */
    static TreeStats measureTree(Path root) {
        Map<String, Object> rootAttrs;
        try {
            rootAttrs = Files.readAttributes(root, "unix:dev,isDirectory,isRegularFile,size", LinkOption.NOFOLLOW_LINKS);
        } catch (IOException | RuntimeException e) {
            return new TreeStats(0, 0);
        }
        if (!Boolean.TRUE.equals(rootAttrs.get("isDirectory"))) {
            boolean file = Boolean.TRUE.equals(rootAttrs.get("isRegularFile"));
            return new TreeStats(file ? allocated(((Number) rootAttrs.get("size")).longValue()) : 0,
                    file ? 1 : 0);
        }
        Object rootDev = rootAttrs.get("dev");
        long bytes = 0;
        long files = 0;
        var seen = new HashSet<String>();
        var queue = new ArrayDeque<Path>();
        queue.add(root);
        while (!queue.isEmpty()) {
            Path dir = queue.poll();
            try (var entries = Files.newDirectoryStream(dir)) {
                for (Path entry : entries) {
                    Map<String, Object> a;
                    try {
                        a = Files.readAttributes(entry, "unix:dev,ino,nlink,isDirectory,isRegularFile,isSymbolicLink,size", LinkOption.NOFOLLOW_LINKS);
                    } catch (IOException | RuntimeException e) {
                        continue;
                    }
                    if (!a.get("dev").equals(rootDev)) {
                        continue;
                    }
                    if (Boolean.TRUE.equals(a.get("isDirectory"))) {
                        queue.add(entry);
                        continue;
                    }
                    if (((Number) a.get("nlink")).intValue() > 1 && !seen.add(a.get("dev") + ":" + a.get("ino"))) {
                        continue;
                    }
                    boolean regular = Boolean.TRUE.equals(a.get("isRegularFile"));
                    if (regular) {
                        bytes += allocated(((Number) a.get("size")).longValue());
                        files++;
                    }
                }
            } catch (IOException | RuntimeException e) {
                // unreadable: skipped, as read_dir failing
            }
        }
        return new TreeStats(bytes, files);
    }

    static String stableId(Path path) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(path.toString()
                    .getBytes(StandardCharsets.UTF_8));
            return "st-" + HexFormat.of().formatHex(d, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static double mtimeAge(Path p, double nowSecs) {
        try {
            var t = Files.getLastModifiedTime(p, LinkOption.NOFOLLOW_LINKS).toInstant();
            return Math.max(0, nowSecs - (t.getEpochSecond() + t.getNano() / 1e9));
        } catch (IOException | RuntimeException e) {
            return 0;
        }
    }

    static Double epochSecs(String iso) {
        if (iso == null) {
            return null;
        }
        try {
            var t = OffsetDateTime.parse(iso).toInstant();
            return t.getEpochSecond() + t.getNano() / 1e9;
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    static boolean isIntentTempName(String name) {
        for (String pre : INTENT_TEMP_PREFIXES) {
            if (name.startsWith(pre)) {
                return true;
            }
        }
        return false;
    }

    // ---- git safety ------------------------------------------------------------------------------

    /** {@code find_build_artifact_dirs}. */
    static void findBuildArtifactDirs(Path dir, int depth, int maxDepth,
            List<Path> out) {
        if (depth > maxDepth) {
            return;
        }
        try (var entries = Files.newDirectoryStream(dir)) {
            for (Path child : entries) {
                if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                String name = child.getFileName().toString();
                if (name.equals(".git")) {
                    continue;
                }
                // A Git checkout named e.g. build or target is never disposable: recurse inside it.
                if (BUILD_ARTIFACT_NAMES.contains(name) && !Files.exists(child.resolve(".git"))) {
                    out.add(child);
                    continue;
                }
                findBuildArtifactDirs(child, depth + 1, maxDepth, out);
            }
        } catch (IOException | RuntimeException e) {
            // unreadable: nothing found
        }
    }

    /** {@code contains_nested_git_dir}: fails closed on any unreadable entry. */
    static boolean containsNestedGit(Path dir) {
        var stack = new ArrayDeque<Path>();
        stack.push(dir);
        while (!stack.isEmpty()) {
            Path cur = stack.pop();
            try (var entries = Files.newDirectoryStream(cur)) {
                for (Path e : entries) {
                    if (e.getFileName()
                         .toString()
                         .equals(".git")) {
                        return true;
                    }
                    if (Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                        stack.push(e);
                    }
                }
            } catch (IOException | RuntimeException e) {
                return true;
            }
        }
        return false;
    }

    static Path enclosingGitRoot(Path path, Path stopAt) {
        Path cur = path.getParent();
        while (cur != null) {
            if (Files.exists(cur.resolve(".git"))) {
                return cur;
            }
            if (cur.equals(stopAt)) {
                return null;
            }
            cur = cur.getParent();
        }
        return null;
    }

    private static String[] git(Path cwd, String... args) {
        var argv = new ArrayList<String>(List.of("git", "-C", cwd.toString()));
        argv.addAll(List.of(args));
        try {
            Process p = new ProcessBuilder(argv)
                    .redirectError(Redirect.DISCARD)
                    .start();
            p.getOutputStream().close();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (!p.waitFor(120, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return null;
            }
            return new String[] {String.valueOf(p.exitValue()), out};
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * {@code is_artifact_untracked}: no repository inside and no tracked file
     * in the enclosing one.
     */
    static boolean isArtifactUntracked(Path artifact, Path workspacesRoot) {
        if (Files.exists(artifact.resolve(".git")) || containsNestedGit(artifact)) {
            return false;
        }
        Path gitRoot = enclosingGitRoot(artifact, workspacesRoot);
        if (gitRoot == null) {
            return true;
        }
        if (!artifact.startsWith(gitRoot)) {
            return false;
        }
        var r = git(gitRoot, "ls-files", "--",
                gitRoot.relativize(artifact).toString());
        return r != null && r[0].equals("0") && r[1].isBlank();
    }

    /**
     * {@code git_workspace_is_clean}: every repository in the folder is clean
     * and pushed.
     */
    static boolean gitWorkspaceIsClean(Path wsDir) {
        var gitDirs = new ArrayList<Path>();
        if (Files.exists(wsDir.resolve(".git"))) {
            gitDirs.add(wsDir);
        }
        try (var entries = Files.newDirectoryStream(wsDir)) {
            for (Path p : entries) {
                if (Files.isDirectory(p) && Files.exists(p.resolve(".git"))) {
                    gitDirs.add(p);
                }
            }
        } catch (IOException | RuntimeException e) {
            // as read_dir failing: only the root
        }
        if (gitDirs.isEmpty()) {
            return false;
        }
        for (Path gd : gitDirs) {
            var status = git(gd, "status", "--porcelain", "--untracked-files=normal");
            if (status == null || !status[0].equals("0") || !status[1].isBlank()) {
                return false;
            }
            var ahead = git(gd, "rev-list", "--count", "@{u}..HEAD");
            if (ahead == null) {
                return false;
            }
            if (ahead[0].equals("0")) {
                long count;
                try {
                    count = Long.parseLong(ahead[1].strip());
                } catch (NumberFormatException e) {
                    count = 1;
                }
                if (count > 0) {
                    return false;
                }
            } else {
                var remote = git(gd, "branch", "-r", "--contains", "HEAD");
                if (remote == null || !remote[0].equals("0") || remote[1].isBlank()) {
                    return false;
                }
            }
        }
        return true;
    }

    // ---- active usage ----------------------------------------------------------------------------

    /** {@code agent_tmp_root}: {@code <temp>/intentd-tmp-<fnv1a64(dataDir)>}. */
    static Path agentTmpRoot(Path dataDir) {
        return AgentTmp.rootFor(dataDir);
    }

    static Path agentDirPath(Path root, String agentKey) {
        return AgentTmp.dirPath(root, agentKey);
    }

    private List<Map<String, Object>> workspaceRows() {
        return store.tx(db -> store.rows(db, "SELECT id, title, status, archived, archived_at, retired_at, last_activity, updated_at, " + "repository_owner, repository_name, repository_path, worktree_path, branch FROM workspace"));
    }

    private List<String> activeAgents(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT id FROM agent_session WHERE workspace_id = ? AND retired_at IS NULL AND is_active = 1", ws));
        var out = new ArrayList<String>();
        for (var r : rows) {
            out.add(String.valueOf(r.get("id")));
        }
        return out;
    }

    /**
     * {@code collect_active_usage_guards}: workspaces with live agents or
     * scripts, and live agents' temp folders.
     */
    private Set<String>[] activeUsage() {
        var activeWs = new HashSet<String>();
        var activeTmp = new HashSet<String>();
        Path tmpRoot = agentTmpRoot(dataDir);
        for (var w : workspaceRows()) {
            String id = String.valueOf(w.get("id"));
            if (scripts != null && scripts.workspaceHasLiveScripts(id)) {
                activeWs.add(id);
            }
            for (String agent : activeAgents(id)) {
                activeWs.add(id);
                activeTmp.add(canon(agentDirPath(tmpRoot, agent)).toString());
            }
        }
        @SuppressWarnings("unchecked")
        Set<String>[] out = new Set[] {activeWs, activeTmp};
        return out;
    }

    // ---- the scan --------------------------------------------------------------------------------

    private static Item item(
            Path p,
            int tier,
            String category,
            String label,
            TreeStats stats,
            double idleSecs,
            String wsId,
            String wsTitle,
            String artifact,
            boolean auto,
            String reason) {
        return new Item(
                stableId(p),
                tier,
                category,
                label,
                p.toString(),
                stats.bytes(),
                stats.files(),
                idleSecs / 86_400.0,
                wsId,
                wsTitle,
                null,
                artifact,
                auto,
                reason);
    }

    private static List<Path> list(Path dir) {
        try (var s = Files.list(dir)) {
            return s.toList();
        } catch (IOException | RuntimeException e) {
            return List.of();
        }
    }

    /** {@code collect_repo_cache_slots}. */
    private static void collectRepoCache(Path cacheRoot, double now, List<Item> items) {
        Path trash = cacheRoot.resolve(".trash");
        if (Files.isDirectory(trash, LinkOption.NOFOLLOW_LINKS)) {
            double age = mtimeAge(trash, now);
            if (age >= TRASH_GRACE_SECS) {
                var stats = measureTree(trash);
                if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                    items.add(item(trash, 1, "orphaned_trash", ".repo-cache/.trash", stats, age,
                            null, null, null, true, "Trashed repo cache directory"));
                }
            }
        }
        for (var slot : RepoCacheUpkeep.listSlots(cacheRoot)) {
            double age = mtimeAge(slot.path(), now);
            if (age < TRASH_GRACE_SECS) {
                continue;
            }
            var stats = measureTree(slot.path());
            if (stats.bytes() >= MIN_ARTIFACT_ITEM_BYTES) {
                String repoSlug = slot.owner() + "/" + slot.repo();
                items.add(item(
                                slot.path(),
                                2,
                                "repo_cache",
                                "Repo cache · " + repoSlug,
                                stats,
                                age,
                                null,
                                null,
                                null,
                                true,
                                "Warm repository cache (automatically rebuilt on next checkout)")
                        .withContext(null, repoSlug));
            }
        }
    }

    /** {@code run_blocking_scan}. */
    private Inventory scanNow(Path wsRoot, List<Path> tempRoots, Policy policy,
            Set<String> activeWs, Set<String> activeTmp) {
        long started = System.nanoTime();
        double now = System.currentTimeMillis() / 1000.0;
        var items = new ArrayList<Item>();
        long activeBytes = 0;
        long dirty = 0;
        long tracked = 0;
        String currentTmp = canon(agentTmpRoot(dataDir)).toString();

        // 1. OS temp directories: Tier 1.
        for (Path tempRoot : tempRoots) {
            for (Path p : list(tempRoot)) {
                String name = p.getFileName().toString();
                if (!isIntentTempName(name)) {
                    continue;
                }
                if (name.startsWith("intentd-tmp-") && canon(p)
                        .toString()
                        .equals(currentTmp)) {
                    for (Path sp : list(p)) {
                        if (activeTmp.contains(canon(sp).toString())) {
                            continue;
                        }
                        double age = mtimeAge(sp, now);
                        if (age < OS_TEMP_GRACE_SECS) {
                            continue;
                        }
                        var stats = measureTree(sp);
                        if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                            items.add(
                                    item(
                                            sp,
                                            1,
                                            "agent_tmp",
                                            "Agent temp · " + sp.getFileName(),
                                            stats,
                                            age,
                                            null,
                                            null,
                                            null,
                                            true,
                                            "Stale per-agent temp folder"));
                        }
                    }
                    continue;
                }
                double age = mtimeAge(p, now);
                if (age < OS_TEMP_GRACE_SECS) {
                    continue;
                }
                var stats = measureTree(p);
                if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                    items.add(
                            item(
                                    p,
                                    1,
                                    "os_temp",
                                    "Temp · " + name,
                                    stats,
                                    age,
                                    null,
                                    null,
                                    null,
                                    true,
                                    "Stale Intent temporary artifact in OS temp directory"));
                }
            }
        }

        // 2. The daemon data directory: Tiers 1 and 2.
        if (Files.exists(dataDir)) {
            String today = OffsetDateTime.now(ZoneOffset.UTC)
                    .toLocalDate()
                    .toString();
            for (Path p : list(dataDir)) {
                String name = p.getFileName().toString();
                if (name.equals("pulls") && Files.isDirectory(p)) {
                    double age = mtimeAge(p, now);
                    if (age >= TRASH_GRACE_SECS) {
                        var stats = measureTree(p);
                        if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                            items.add(item(p, 1, "orphaned_trash", "Stale transfer pulls", stats, age,
                                    null, null, null, true, "Stale checkout transfer staging folder"));
                        }
                    }
                } else if (name.equals("script-output") && Files.isDirectory(p)) {
                    for (Path wp : list(p)) {
                        String wsName = wp.getFileName().toString();
                        if (activeWs.contains(wsName)) {
                            continue;
                        }
                        double age = mtimeAge(wp, now);
                        if (age < OS_TEMP_GRACE_SECS) {
                            continue;
                        }
                        var stats = measureTree(wp);
                        if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                            items.add(
                                    item(
                                            wp,
                                            2,
                                            "daemon_script_output",
                                            "Script logs · " + wsName,
                                            stats,
                                            age,
                                            wsName,
                                            null,
                                            null,
                                            true,
                                            "Saved script output logs for inactive workspace"));
                        }
                    }
                } else if (name.equals("agent-logs") && Files.isDirectory(p)) {
                    for (Path ap : list(p)) {
                        double age = mtimeAge(ap, now);
                        if (age < 86_400.0) {
                            continue;
                        }
                        var stats = measureTree(ap);
                        if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                            items.add(
                                    item(
                                            ap,
                                            2,
                                            "daemon_agent_logs",
                                            "Agent logs · " + ap.getFileName(),
                                            stats,
                                            age,
                                            null,
                                            null,
                                            null,
                                            true,
                                            "Agent stderr logs older than 24 hours"));
                        }
                    }
                } else if (name.startsWith("intentd.")
                        && name.toLowerCase().endsWith(".log")
                        && !name.equals("intentd.log")
                        && !name.contains(today)) {
                    var stats = measureTree(p);
                    if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                        items.add(
                                item(
                                        p,
                                        2,
                                        "daemon_old_logs",
                                        "Daemon log · " + name,
                                        stats,
                                        mtimeAge(p, now),
                                        null,
                                        null,
                                        null,
                                        true,
                                        "Rotated daemon log file"));
                    }
                }
            }
        }

        // 3. The workspaces root: Tiers 1 to 5.
        if (wsRoot != null && Files.exists(wsRoot)) {
            var byId = new HashMap<String, Map<String, Object>>();
            for (var w : workspaceRows()) {
                byId.put(String.valueOf(w.get("id")), w);
            }
            double idleCutoff = policy.idleArtifactHours() * 3600.0;
            for (Path p : list(wsRoot)) {
                if (!Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                String name = p.getFileName().toString();
                if (name.contains(".deleting-") || name.equals(".export-staging") || name.equals(".import-staging")) {
                    double age = mtimeAge(p, now);
                    if (age >= TRASH_GRACE_SECS) {
                        var stats = measureTree(p);
                        if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                            items.add(
                                    item(
                                            p,
                                            1,
                                            "orphaned_trash",
                                            "Staging · " + name,
                                            stats,
                                            age,
                                            null,
                                            null,
                                            null,
                                            true,
                                            "Orphaned worktree trash or transfer staging folder"));
                        }
                    }
                    continue;
                }
                if (name.equals(".repo-cache")) {
                    collectRepoCache(p, now, items);
                    continue;
                }
                if (name.equals(".workspace") || name.equals(WorkspaceService.CHIEF_ID) || name.startsWith(".")) {
                    continue;
                }
                var ws = byId.get(name);
                boolean activeAgent = activeWs.contains(name);
                String title = ws == null ? null : (String) ws.get("title");
                String state;
                double idle;
                if (ws == null) {
                    state = "orphaned";
                    idle = mtimeAge(p, now);
                } else if (ws.get("retired_at") != null) {
                    state = "retired_residual";
                    idle = mtimeAge(p, now);
                } else {
                    boolean archived = ws.get("archived") instanceof Number n && n.longValue() != 0 || "archived".equalsIgnoreCase(String.valueOf(ws.get("status")));
                    String stamp = ws.get("last_activity") instanceof String s ? s : (String) ws.get("updated_at");
                    Double ts = epochSecs(stamp);
                    idle = ts == null ? mtimeAge(p, now) : Math.max(0, now - ts);
                    state = archived ? "archived" : "active";
                }
                if (activeAgent || state.equals("active") && idle < idleCutoff) {
                    activeBytes += measureTree(p).bytes();
                    continue;
                }
                String wsId = ws == null ? null : name;
                String label = title != null ? title : name;
                Path toolOutputs = p.resolve("tool-outputs");
                if (Files.isDirectory(toolOutputs)) {
                    var stats = measureTree(toolOutputs);
                    if (stats.bytes() >= MIN_TEMP_ITEM_BYTES) {
                        items.add(
                                item(
                                        toolOutputs,
                                        2,
                                        "tool_outputs",
                                        label + " · tool-outputs",
                                        stats,
                                        idle,
                                        wsId,
                                        title,
                                        "tool-outputs",
                                        true,
                                        "Spilled tool outputs in " + state + " workspace"));
                    }
                }
                if (state.equals("archived") || state.equals("retired_residual") || state.equals("orphaned")) {
                    if (gitWorkspaceIsClean(p)) {
                        var stats = measureTree(p);
                        if (stats.bytes() >= MIN_ARTIFACT_ITEM_BYTES) {
                            items.add(
                                    item(
                                            p,
                                            5,
                                            state.equals("archived") ? "archived_workspace" : "orphaned_workspace",
                                            label,
                                            stats,
                                            idle,
                                            wsId,
                                            title,
                                            null,
                                            policy.includeArchived(),
                                            "Clean " + state + " workspace (all changes pushed; DB history preserved)"));
                            continue;
                        }
                    } else {
                        dirty++;
                    }
                }
                var artifacts = new ArrayList<Path>();
                findBuildArtifactDirs(p, 0, 5, artifacts);
                for (Path art : artifacts) {
                    if (!isArtifactUntracked(art, wsRoot)) {
                        tracked++;
                        continue;
                    }
                    var stats = measureTree(art);
                    if (stats.bytes() < MIN_ARTIFACT_ITEM_BYTES) {
                        continue;
                    }
                    String artName = art.getFileName().toString();
                    boolean active = state.equals("active");
                    items.add(
                            item(
                                    art,
                                    active ? 4 : 3,
                                    "build_artifact",
                                    label + " · " + artName,
                                    stats,
                                    idle,
                                    wsId,
                                    title,
                                    artName,
                                    true,
                                    active ? "Untracked " + artName + " in idle workspace" : "Untracked " + artName + " in " + state + " workspace (source kept)"));
                }
            }
        }

        // Enrich workspace-scoped cleanup items with workspaceTitle and repository (#4168).
        var wsById = new HashMap<String, Map<String, Object>>();
        for (var w : workspaceRows()) {
            if (w.get("id") instanceof String wid) {
                wsById.put(wid, w);
            }
        }
        for (int idx = 0; idx < items.size(); idx++) {
            Item cur = items.get(idx);
            if (cur.workspaceId() != null) {
                Map<String, Object> ws = wsById.get(cur.workspaceId());
                if (ws != null) {
                    String title = cur.workspaceTitle();
                    if ((title == null || title.isBlank())
                            && ws.get("title") instanceof String wt
                            && !wt.isBlank()) {
                        title = wt.strip();
                    }
                    String repo = cur.repository();
                    if (repo == null) {
                        repo = resolveWorkspaceRepository(ws);
                    }
                    if (!Objects.equals(title, cur.workspaceTitle()) || !Objects.equals(repo, cur.repository())) {
                        items.set(idx, cur.withContext(title, repo));
                    }
                }
            }
        }

        sortItems(items);
        var inv = new Inventory();
        inv.scannedAt = Ids.now();
        inv.scanDurationMs = (System.nanoTime() - started) / 1_000_000;
        inv.activeWorkspacesBytes = activeBytes;
        inv.protectedDirty = dirty;
        inv.protectedTracked = tracked;
        var byId = new LinkedHashMap<String, Item>();
        for (Item i : items) {
            byId.put(i.id(), i);
        }
        inv.byId = byId;
        inv.allItems = List.copyOf(items);
        inv.items = selectWireItems(inv.allItems, null, MAX_INVENTORY_ITEMS);
        recount(inv);
        return inv;
    }

    private static final Comparator<Item> ITEM_ORDER = Comparator.comparingInt(Item::tier)
            .thenComparing(Comparator.comparingLong(Item::bytes).reversed())
            .thenComparing(Item::path);

    private static void sortItems(List<Item> items) {
        items.sort(ITEM_ORDER);
    }

    static List<Item> selectWireItems(List<Item> allItems, String category, int limit) {
        if (limit <= 0 || allItems.isEmpty()) {
            return List.of();
        }
        if (category != null) {
            var out = new ArrayList<Item>();
            for (Item item : allItems) {
                if (category.equals(item.category())) {
                    out.add(item);
                    if (out.size() == limit) {
                        break;
                    }
                }
            }
            return List.copyOf(out);
        }
        if (allItems.size() <= limit) {
            return List.copyOf(allItems);
        }
        var byCat = new TreeMap<String, long[]>();
        var catIndices = new TreeMap<String, List<Integer>>();
        for (int idx = 0; idx < allItems.size(); idx++) {
            Item item = allItems.get(idx);
            long[] bytesRef = byCat.computeIfAbsent(item.category(), k -> new long[1]);
            bytesRef[0] = Long.MAX_VALUE - bytesRef[0] < item.bytes() ? Long.MAX_VALUE : bytesRef[0] + item.bytes();
            catIndices.computeIfAbsent(item.category(), k -> new ArrayList<>()).add(idx);
        }
        record Bucket(String category, long bytes, List<Integer> indices) {}
        var buckets = new ArrayList<Bucket>(byCat.size());
        for (var e : byCat.entrySet()) {
            buckets.add(new Bucket(e.getKey(), e.getValue()[0], catIndices.get(e.getKey())));
        }
        buckets.sort(Comparator.comparingLong(Bucket::bytes)
                .reversed()
                .thenComparing(Bucket::category));

        int[] allocations = new int[buckets.size()];
        int remaining = limit;
        var active = new ArrayList<Integer>(buckets.size());
        for (int i = 0; i < buckets.size(); i++) {
            active.add(i);
        }
        while (remaining > 0 && !active.isEmpty()) {
            int share = remaining / active.size();
            if (share == 0) {
                for (int i = 0;
                     i < remaining && i < active.size();
                     i++) {
                    allocations[active.get(i)]++;
                }
                break;
            }
            var nextActive = new ArrayList<Integer>(active.size());
            for (int bucketIdx : active) {
                int cap = buckets.get(bucketIdx)
                                 .indices()
                                 .size();
                int want = Math.max(0, cap - allocations[bucketIdx]);
                int take = Math.min(want, share);
                allocations[bucketIdx] += take;
                remaining -= take;
                if (allocations[bucketIdx] < cap) {
                    nextActive.add(bucketIdx);
                }
            }
            active = nextActive;
        }
        var selected = new ArrayList<Item>(limit);
        for (int bucketIdx = 0; bucketIdx < allocations.length; bucketIdx++) {
            int count = allocations[bucketIdx];
            var indices = buckets.get(bucketIdx).indices();
            for (int i = 0; i < count; i++) {
                selected.add(allItems.get(indices.get(i)));
            }
        }
        sortItems(selected);
        return List.copyOf(selected);
    }

    private static String stripGitSuffix(String name) {
        if (name != null && name.length() >= 4 && name.regionMatches(true, name.length() - 4, ".git", 0, 4)) {
            return name.substring(0, name.length() - 4);
        }
        return name;
    }

    private static String resolveWorkspaceRepository(Map<String, Object> ws) {
        String owner = ws.get("repository_owner") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        String name = ws.get("repository_name") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        if (owner != null && name != null) {
            return owner + "/" + name;
        }
        if (name != null) {
            return name;
        }
        String branch = ws.get("branch") instanceof String s ? s.strip() : "";
        String wt = ws.get("worktree_path") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        String rp = ws.get("repository_path") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        if ((!branch.isEmpty() || wt != null) && rp != null) {
            Path leaf = Path.of(rp).getFileName();
            if (leaf != null) {
                String clean = stripGitSuffix(leaf.toString().strip());
                if (!clean.isEmpty()) {
                    return clean;
                }
            }
        }
        return null;
    }

    /**
     * Totals and {@code byCategory} (bytes desc, then category) from the by-id
     * map.
     */
    private static void recount(Inventory inv) {
        long total = 0;
        var cats = new TreeMap<String, long[]>();
        for (Item i : inv.byId.values()) {
            total += i.bytes();
            var c = cats.computeIfAbsent(i.category(), k -> new long[2]);
            c[0] += i.bytes();
            c[1]++;
        }
        inv.totalReclaimable = total;
        var list = new ArrayList<Map<String, Object>>();
        cats.forEach(
                (k, v) -> {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("category", k);
                    m.put("bytes", v[0]);
                    m.put("count", v[1]);
                    list.add(m);
                });
        list.sort(Comparator.comparingLong((Map<String, Object> m) -> (Long) m.get("bytes"))
                .reversed()
                .thenComparing(m -> (String) m.get("category")));
        inv.byCategory = list;
    }

    private boolean stale() {
        synchronized (lock) {
            return scannedNanos < 0 || System.nanoTime() - scannedNanos >= INVENTORY_STALE_AFTER.toNanos();
        }
    }

    /** {@code spawn_storage_scan_bg}. */
    Map<String, Object> scanBackground(boolean force) {
        var out = new LinkedHashMap<String, Object>();
        if (!force && !stale()) {
            out.put("scanning", scanning.get());
            out.put("started", false);
            return out;
        }
        if (!scanning.compareAndSet(false, true)) {
            out.put("scanning", true);
            out.put("started", false);
            return out;
        }
        Thread.ofVirtual()
                .name("storage-scan")
                .start(() -> {
                    try {
                        runScanNow();
                    } catch (RuntimeException e) {
                        System.getLogger("intentd.storage").log(Level.WARNING, "storage scan failed: " + e);
                    }
                });
        out.put("scanning", true);
        out.put("started", true);
        return out;
    }

    /** {@code run_storage_scan_now}. */
    Inventory runScanNow() {
        scanning.set(true);
        try {
            var usage = activeUsage();
            Path wsRoot = workspacesRoot();
            Volume volume = sampleVolume(wsRoot != null ? wsRoot : dataDir);
            Inventory inv = scanNow(wsRoot, tempRoots(), policy(), usage[0],
                    usage[1]);
            synchronized (lock) {
                inventory = inv;
                scannedNanos = System.nanoTime();
                if (volume != null) {
                    latestVolume = volume;
                }
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("scannedAt", inv.scannedAt);
            data.put("totalReclaimableBytes", inv.totalReclaimable);
            data.put("availableBytes", volume == null ? null : volume.available());
            events.publish("storage:updated", "", data);
            return inv;
        } finally {
            scanning.set(false);
        }
    }

    // ---- rate and history ------------------------------------------------------------------------

    record Sample(String sampledAt, long available, long total,
                  String mountPoint) {}

    /**
     * {@code compute_rate_and_history}: the rate summary and the downsampled
     * history.
     */
    static Object[] rateAndHistory(List<Sample> raw, Volume volume) {
        var parsed = new ArrayList<Object[]>();
        for (Sample s : raw) {
            Double t = epochSecs(s.sampledAt());
            if (t != null) {
                parsed.add(new Object[] {t, s});
            }
        }
        if (parsed.isEmpty()) {
            return new Object[] {rate(0.0, 1.0, 0, null), List.of()};
        }
        int stride = parsed.size() > MAX_HISTORY_POINTS ? (int) Math.ceil(parsed.size() / (double) MAX_HISTORY_POINTS) : 1;
        var reduced = new ArrayList<Object[]>();
        for (int i = 0; i < parsed.size(); i += stride) {
            reduced.add(parsed.get(i));
        }
        var last = parsed.getLast();
        if ((double) reduced.getLast()[0] != (double) last[0]) {
            reduced.add(last);
        }
        var history = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < reduced.size(); i++) {
            double tNow = (double) reduced.get(i)[0];
            Sample row = (Sample) reduced.get(i)[1];
            Double local = null;
            if (i > 0) {
                var prev = reduced.get(Math.max(0, i - 3));
                double dt = tNow - (double) prev[0];
                if (dt > 1.0) {
                    local = (((Sample) prev[1]).available() - (double) row.available()) / dt;
                }
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("sampledAt", row.sampledAt());
            m.put("availableBytes", row.available());
            m.put("totalBytes", row.total());
            m.put("consumptionBytesPerSec", local);
            history.add(m);
        }
        double latest = (double) last[0];
        double window = 3600.0;
        var pts = windowPoints(parsed, latest, window);
        if (pts.size() < 2) {
            window = 6 * 3600.0;
            pts = windowPoints(parsed, latest, window);
        }
        if (pts.size() < 2) {
            pts = windowPoints(parsed, latest, Double.MAX_VALUE);
            if (!pts.isEmpty()) {
                window = Math.max(60.0, pts.getLast()[0] - pts.getFirst()[0]);
            }
        }
        double rate = regression(pts);
        Long avail = volume != null ? Long.valueOf(volume.available()) : Long.valueOf(((Sample) last[1]).available());
        Long ttf = rate > RATE_NOISE_FLOOR && avail != null
                ? (long) Math.max(0, avail / rate)
                : null;
        return new Object[] {rate(rate, Math.max(0.01, window / 3600.0), pts.size(), ttf), history};
    }

    private static List<double[]> windowPoints(List<Object[]> parsed, double latest, double window) {
        var out = new ArrayList<double[]>();
        for (var p : parsed) {
            double t = (double) p[0];
            if (latest - t <= window) {
                out.add(new double[] {t, ((Sample) p[1]).available()});
            }
        }
        return out;
    }

    private static Map<String, Object> rate(double rate, double windowHours, long count,
            Long ttf) {
        var m = new LinkedHashMap<String, Object>();
        m.put("consumptionBytesPerSec", rate);
        m.put("windowHours", windowHours);
        m.put("sampleCount", count);
        m.put("predictedTimeToFullSecs", ttf);
        return m;
    }

    /**
     * {@code linear_regression_consumption_rate}: minus the slope of available
     * bytes over time.
     */
    static double regression(List<double[]> pts) {
        if (pts.size() < 2) {
            return 0.0;
        }
        double t0 = pts.getFirst()[0];
        double n = pts.size();
        double sumX = 0;
        double sumY = 0;
        for (var p : pts) {
            sumX += p[0] - t0;
            sumY += p[1];
        }
        double mx = sumX / n;
        double my = sumY / n;
        double num = 0;
        double den = 0;
        for (var p : pts) {
            double dx = p[0] - t0 - mx;
            num += dx * (p[1] - my);
            den += dx * dx;
        }
        return den <= 1.0 ? 0.0 : -(num / den);
    }

    private List<Sample> samplesSince(String since, int limit) {
        var rows = store.tx(db -> store.rows(db, "SELECT sampled_at, available_bytes, total_bytes, mount_point FROM disk_space_sample WHERE sampled_at >= ? " + "ORDER BY sampled_at ASC LIMIT ?",
                since, limit));
        var out = new ArrayList<Sample>();
        for (var r : rows) {
            out.add(
                    new Sample(
                            (String) r.get("sampled_at"),
                            ((Number) r.get("available_bytes")).longValue(),
                            ((Number) r.get("total_bytes")).longValue(),
                            (String) r.get("mount_point")));
        }
        return out;
    }

    private static String isoAgo(Duration d) {
        return OffsetDateTime.now(ZoneOffset.UTC)
                .minus(d)
                .withNano(0)
                .toString()
                .replace("+00:00", "Z");
    }

    // ---- storage.status --------------------------------------------------------------------------

    Map<String, Object> status(Long rangeHours, String category, Long limit) {
        long hours = rangeHours == null ? 24 : rangeHours;
        if (hours < 1 || hours > 720) {
            throw RpcException.invalidParams("rangeHours must be between 1 and 720 (got " + hours + ")");
        }
        int effectiveLimit;
        if (limit == null) {
            effectiveLimit = MAX_INVENTORY_ITEMS;
        } else if (limit >= 1 && limit <= MAX_INVENTORY_ITEMS) {
            effectiveLimit = limit.intValue();
        } else {
            throw RpcException.invalidParams("limit must be between 1 and " + MAX_INVENTORY_ITEMS + " (got " + limit + ")");
        }
        String normalizedCategory = category == null ? null : category.trim();
        if (normalizedCategory != null && (normalizedCategory.isEmpty() || normalizedCategory.equals("all"))) {
            normalizedCategory = null;
        }
        var samples = samplesSince(isoAgo(Duration.ofHours(hours)), 10_000);
        var cleanups = store.tx(db -> store.rows(db, "SELECT id, deleted_at, path, category, tier, bytes_freed, trigger FROM storage_cleanup_log " + "ORDER BY deleted_at DESC LIMIT ?", MAX_RECENT_CLEANUPS));
        Volume volume;
        Inventory inv;
        List<Item> selectedItems;
        synchronized (lock) {
            volume = latestVolume;
            inv = inventory;
            selectedItems = selectWireItems(inv.allItems, normalizedCategory, effectiveLimit);
        }
        boolean needsScan = stale();
        if (volume == null && !samples.isEmpty()) {
            var last = samples.getLast();
            volume = new Volume(last.mountPoint(), last.available(), last.total(),
                    last.sampledAt());
        }
        boolean nowScanning = needsScan ? (Boolean) scanBackground(false).get("scanning") : scanning.get();
        boolean includeArchived = policy().includeArchived();
        var items = new ArrayList<Map<String, Object>>(selectedItems.size());
        for (Item i : selectedItems) {
            items.add((i.tier() == 5 ? i.withAutoEligible(includeArchived) : i).wire());
        }
        var invWire = new LinkedHashMap<String, Object>();
        invWire.put("scannedAt", inv.scannedAt);
        invWire.put("scanDurationMs", inv.scanDurationMs);
        invWire.put("scanning", nowScanning);
        invWire.put("totalReclaimableBytes", inv.totalReclaimable);
        invWire.put("activeWorkspacesBytes", inv.activeWorkspacesBytes);
        invWire.put("protectedDirtyCount", inv.protectedDirty);
        invWire.put("protectedTrackedCount", inv.protectedTracked);
        invWire.put("byCategory", inv.byCategory);
        invWire.put("items", items);
        var rh = rateAndHistory(samples, volume);
        var recent = new ArrayList<Map<String, Object>>();
        for (var r : cleanups) {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", r.get("id"));
            m.put("deletedAt", r.get("deleted_at"));
            m.put("path", r.get("path"));
            m.put("category", r.get("category"));
            m.put("tier", r.get("tier"));
            m.put("bytesFreed", r.get("bytes_freed"));
            m.put("trigger", r.get("trigger"));
            recent.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("volume", volume == null ? null : volume.wire());
        out.put("rate", rh[0]);
        out.put("history", rh[1]);
        out.put("inventory", invWire);
        out.put("recentCleanups", recent);
        return out;
    }

    // ---- deletion --------------------------------------------------------------------------------

    /** {@code is_path_within_managed_roots}. */
    static boolean withinManagedRoots(Path target, Path wsRoot, Path dataDir,
            List<Path> tempRoots) {
        Path c;
        try {
            c = target.toRealPath();
        } catch (IOException e) {
            return false;
        }
        if (wsRoot != null) {
            try {
                Path w = wsRoot.toRealPath();
                if (c.startsWith(w) && !c.equals(w)) {
                    return true;
                }
            } catch (IOException e) {
                // not there
            }
        }
        try {
            Path d = dataDir.toRealPath();
            if (c.startsWith(d) && !c.equals(d)) {
                return true;
            }
        } catch (IOException e) {
            // not there
        }
        for (Path tr : tempRoots) {
            try {
                Path t = tr.toRealPath();
                if (c.startsWith(t) && !c.equals(t) && isIntentTempName(t.relativize(c)
                        .getName(0)
                        .toString())) {
                    return true;
                }
            } catch (IOException e) {
                // not there
            }
        }
        return false;
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    /**
     * {@code remove_path_safely}: inside the workspaces root a folder is
     * renamed to a {@code .deleting-} sibling first.
     */
    static void removeSafely(Path target, Path wsRoot) throws IOException {
        if (!Files.isDirectory(target, LinkOption.NOFOLLOW_LINKS)) {
            Files.delete(target);
            return;
        }
        if (wsRoot != null && target.startsWith(wsRoot) && target.getParent() != null) {
            Path trash = target.getParent().resolve(".deleting-storage-" + UUID.randomUUID()
                    .toString()
                    .replace("-", ""));
            try {
                Files.move(target, trash);
                deleteTree(trash);
                return;
            } catch (IOException e) {
                // falls back to deleting in place
            }
        }
        deleteTree(target);
    }

    private static Map<String, Object> failure(String id, String path, String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("path", path);
        m.put("error", error);
        return m;
    }

    /** {@code delete_items_with_trigger}. */
    Map<String, Object> deleteItems(List<String> ids, String trigger, Long targetFree) {
        String scannedAt;
        var found = new ArrayList<Item>();
        synchronized (lock) {
            scannedAt = inventory.scannedAt;
            for (String id : ids) {
                found.add(inventory.byId.get(id));
            }
        }
        var usage = activeUsage();
        Set<String> activeWs = usage[0];
        Set<String> activeTmp = usage[1];
        Path wsRoot = workspacesRoot();
        var temps = tempRoots();
        var deleted = new ArrayList<Map<String, Object>>();
        var failed = new ArrayList<Map<String, Object>>();
        var deletedIds = new HashSet<String>();
        long freed = 0;
        for (int k = 0; k < ids.size(); k++) {
            String id = ids.get(k);
            Item item = found.get(k);
            if (targetFree != null) {
                Volume v = currentVolume();
                if (v != null && v.available() >= targetFree) {
                    break;
                }
            }
            if (item == null) {
                failed.add(failure(id, "", "item not found in current inventory; re-scan first"));
                continue;
            }
            Path target = Path.of(item.path());
            if (!Files.exists(target)) {
                deletedIds.add(id);
                continue;
            }
            if (!withinManagedRoots(target, wsRoot, dataDir, temps)) {
                failed.add(failure(id, item.path(), "refused: path is outside Intent-managed directories"));
                continue;
            }
            if (item.workspaceId() != null && activeWs.contains(item.workspaceId())) {
                failed.add(failure(id, item.path(), "refused: workspace currently has active agents or running scripts"));
                continue;
            }
            if (activeTmp.contains(canon(target).toString())) {
                failed.add(failure(id, item.path(), "refused: temp directory belongs to an active agent"));
                continue;
            }
            AutoCloseable guard = null;
            try {
                if (item.workspaceId() != null) {
                    guard = scripts == null ? () -> {} : scripts.tryGuardNoRunningScripts(item.workspaceId());
                    if (guard == null) {
                        failed.add(failure(id, item.path(), "refused: workspace currently has running scripts"));
                        continue;
                    }
                    if (!activeAgents(item.workspaceId()).isEmpty()) {
                        failed.add(failure(id, item.path(), "refused: workspace currently has active agents"));
                        continue;
                    }
                }
                if (item.category().equals("build_artifact")) {
                    if (wsRoot != null && !isArtifactUntracked(target, wsRoot)) {
                        failed.add(failure(id, item.path(), "refused: directory contains git-tracked files or a git repository"));
                        continue;
                    }
                } else if (item.category().equals("archived_workspace") || item.category().equals("orphaned_workspace")) {
                    if (!gitWorkspaceIsClean(target)) {
                        failed.add(failure(id, item.path(), "refused: workspace now has uncommitted or unpushed work"));
                        continue;
                    }
                }
                String error = remove(item, target, wsRoot, scannedAt);
                if (error != null) {
                    failed.add(failure(id, item.path(), error));
                    continue;
                }
            } finally {
                if (guard != null) {
                    try {
                        guard.close();
                    } catch (Exception ignored) {
                        // releasing a counter
                    }
                }
            }
            freed += item.bytes();
            deletedIds.add(id);
            String logId = "cln-" + UUID.randomUUID()
                    .toString()
                    .replace("-", "");
            String now = Ids.now();
            store.tx(
                    db -> store.exec(
                            db,
                            "INSERT INTO storage_cleanup_log (id, deleted_at, path, category, tier, bytes_freed, trigger) " + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                            logId,
                            now,
                            item.path(),
                            item.category(),
                            (long) item.tier(),
                            item.bytes(),
                            trigger));
            var d = new LinkedHashMap<String, Object>();
            d.put("id", id);
            d.put("path", item.path());
            d.put("bytesFreed", item.bytes());
            deleted.add(d);
        }
        Volume volume = currentVolume();
        if (!deletedIds.isEmpty()) {
            long total;
            synchronized (lock) {
                var inv = inventory;
                var byId = new LinkedHashMap<>(inv.byId);
                deletedIds.forEach(byId::remove);
                inv.byId = byId;
                inv.allItems = inv.allItems.stream()
                                  .filter(i -> !deletedIds.contains(i.id()))
                                  .toList();
                inv.items = selectWireItems(inv.allItems, null, MAX_INVENTORY_ITEMS);
                recount(inv);
                if (volume != null) {
                    latestVolume = volume;
                }
                total = inv.totalReclaimable;
            }
            if (!deleted.isEmpty()) {
                var data = new LinkedHashMap<String, Object>();
                data.put("trigger", trigger);
                data.put("itemsDeleted", (long) deleted.size());
                data.put("totalBytesFreed", freed);
                data.put("availableBytes", volume == null ? null : volume.available());
                events.publish("storage:cleanup-completed", "", data);
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("totalReclaimableBytes", total);
            data.put("availableBytes", volume == null ? null : volume.available());
            events.publish("storage:updated", "", data);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("deleted", deleted);
        out.put("failed", failed);
        out.put("totalBytesFreed", freed);
        return out;
    }

    /** Removes one checked item; null on success, else the failure. */
    private String remove(Item item, Path target, Path wsRoot,
                          String scannedAt) {
        if (item.category().equals("archived_workspace") && item.workspaceId() != null) {
            Double cutoff = epochSecs(scannedAt);
            if (cutoff == null) {
                return "refused: inventory scan timestamp unavailable; re-scan first";
            }
            // The automatic-retire rule: still archived, not retired, archived before the scan.
            var row = store.tx(db -> store.rows(db, "SELECT archived, archived_at, retired_at, status FROM workspace WHERE id = ?",
                    item.workspaceId()));
            if (row.isEmpty()) {
                return "refused: workspace is no longer archived or has new work";
            }
            var w = row.getFirst();
            Double at = epochSecs((String) w.get("archived_at"));
            boolean due = w.get("archived") instanceof Number n
                    && n.longValue() != 0
                    && w.get("retired_at") == null
                    && !"Retired".equals(w.get("status"))
                    && at != null
                    && at < cutoff;
            if (!due) {
                return "refused: workspace is no longer archived or has new work";
            }
            try {
                workspaces.retire(item.workspaceId());
                return null;
            } catch (RpcException e) {
                return e.getMessage();
            }
        }
        if (item.category().equals("repo_cache")) {
            if (wsRoot == null) {
                return "refused: workspaces root unavailable for repo cache eviction";
            }
            Path cacheRoot = RepoCache.cacheRoot(wsRoot);
            if (!target.startsWith(cacheRoot) || cacheRoot.relativize(target).getNameCount() != 2) {
                return "refused: invalid repo cache slot path";
            }
            Path rel = cacheRoot.relativize(target);
            var slot = new Slot(rel.getName(0).toString(),
                    rel.getName(1).toString(), target);
            return switch (RepoCacheUpkeep.evict(cacheRoot, slot, Duration.ofSeconds(60))) {
                case EVICTED -> null;
                case BUSY -> "refused: repo cache slot is currently in use";
                case RECENTLY_USED -> "refused: repo cache slot was recently used";
            };
        }
        try {
            removeSafely(target, wsRoot);
            return null;
        } catch (IOException | RuntimeException e) {
            return "failed to remove path: " + e.getMessage();
        }
    }

    // ---- storage.runCleanup ----------------------------------------------------------------------

    Map<String, Object> runCleanup(boolean dryRun, Boolean includeArchivedParam) {
        Policy policy = policy();
        boolean includeArchived = includeArchivedParam != null ? includeArchivedParam : policy.includeArchived();
        if (stale()) {
            runScanNow();
        }
        List<Item> candidates;
        synchronized (lock) {
            candidates = inventory.allItems.stream()
                                  .filter(i -> i.tier() < 5 || includeArchived)
                                  .toList();
        }
        Volume volume = currentVolume();
        long target = Math.max(policy.targetGb(), policy.lowGb()) * GIB;
        var out = new LinkedHashMap<String, Object>();
        out.put("dryRun", dryRun);
        if (volume == null || volume.available() >= target) {
            out.put("deleted", List.of());
            out.put("totalBytesFreed", 0L);
            out.put("remainingAvailableBytes", volume == null ? null : volume.available());
            return out;
        }
        long avail = volume.available();
        long needed = target - avail;
        if (dryRun) {
            var planned = new ArrayList<Map<String, Object>>();
            long bytes = 0;
            for (Item i : candidates.subList(0, Math.min(candidates.size(), MAX_DELETE_BATCH))) {
                var d = new LinkedHashMap<String, Object>();
                d.put("id", i.id());
                d.put("path", i.path());
                d.put("bytesFreed", i.bytes());
                planned.add(d);
                bytes += i.bytes();
                if (bytes >= needed) {
                    break;
                }
            }
            out.put("deleted", planned);
            out.put("totalBytesFreed", bytes);
            out.put("remainingAvailableBytes", avail + bytes);
            return out;
        }
        var ids = candidates.stream()
                            .limit(MAX_DELETE_BATCH)
                            .map(Item::id)
                            .toList();
        if (ids.isEmpty()) {
            out.put("deleted", List.of());
            out.put("totalBytesFreed", 0L);
            out.put("remainingAvailableBytes", avail);
            return out;
        }
        var res = deleteItems(ids, "manual", target);
        Volume post = currentVolume();
        out.put("deleted", res.get("deleted"));
        out.put("totalBytesFreed", res.get("totalBytesFreed"));
        out.put("remainingAvailableBytes", post == null ? null : post.available());
        return out;
    }

    // ---- the monitor -----------------------------------------------------------------------------

    /**
     * {@code run_storage_monitor_tick}: one sample, retention, pressure event
     * and proactive cleanup.
     */
    void monitorTick() {
        Volume volume = currentVolume();
        if (volume == null) {
            return;
        }
        store.tx(
                db -> store.exec(db, "INSERT INTO disk_space_sample (sampled_at, available_bytes, total_bytes, mount_point) VALUES (?, ?, ?, ?) " + "ON CONFLICT(sampled_at) DO UPDATE SET available_bytes = excluded.available_bytes, " + "total_bytes = excluded.total_bytes, mount_point = excluded.mount_point",
                        volume.sampledAt(), volume.available(), volume.total(), volume.mountPoint()));
        String sampleCutoff = isoAgo(Duration.ofDays(SAMPLE_RETENTION_DAYS));
        String logCutoff = isoAgo(Duration.ofDays(CLEANUP_LOG_RETENTION_DAYS));
        store.tx(db -> store.exec(db, "DELETE FROM disk_space_sample WHERE sampled_at <= ?", sampleCutoff));
        store.tx(db -> store.exec(db, "DELETE FROM storage_cleanup_log WHERE deleted_at <= ?", logCutoff));
        Policy policy = policy();
        long low = policy.lowGb() * GIB;
        long target = Math.max(policy.targetGb(), policy.lowGb()) * GIB;
        long horizon = policy.horizonHours() * 3600;
        var recent = samplesSince(isoAgo(Duration.ofHours(6)), 256);
        @SuppressWarnings("unchecked")
        var rate = (Map<String, Object>) rateAndHistory(recent, volume)[0];
        Pressure pressure = volume.available() < low
                ? Pressure.LOW_SPACE
                : rate.get("predictedTimeToFullSecs") instanceof Long ttf && ttf <= horizon
                        ? Pressure.PREDICTED
                        : Pressure.NORMAL;
        boolean changed;
        long total;
        synchronized (lock) {
            latestVolume = volume;
            changed = lastPressure != pressure;
            lastPressure = pressure;
            total = inventory.totalReclaimable;
        }
        if (changed) {
            var data = new LinkedHashMap<String, Object>();
            data.put("totalReclaimableBytes", total);
            data.put("availableBytes", volume.available());
            data.put("consumptionBytesPerSec", rate.get("consumptionBytesPerSec"));
            events.publish("storage:updated", "", data);
        }
        if (!policy.autoCleanup() || pressure == Pressure.NORMAL) {
            return;
        }
        String trigger = pressure == Pressure.LOW_SPACE ? "auto_low_space" : "auto_predicted";
        System.getLogger("intentd.storage").log(Level.INFO, "storage guard: proactive cleanup triggered (" + trigger + ", available " + volume.available() + ")");
        runScanNow();
        List<String> candidates;
        synchronized (lock) {
            candidates = inventory.allItems.stream()
                                  .filter(i -> i.tier() < 5 || policy.includeArchived())
                                  .limit(MAX_DELETE_BATCH)
                                  .map(Item::id)
                                  .toList();
        }
        long effective = trigger.equals("auto_predicted") && volume.available() >= target
                ? volume.available() + Math.max(target - low, 5 * GIB)
                : target;
        if (!candidates.isEmpty()) {
            deleteItems(candidates, trigger, effective);
        }
    }

    /**
     * {@code spawn_storage_monitor_loop}: one tick shortly after boot, then
     * every five minutes.
     */
    public void startMonitor() {
        Thread.ofVirtual()
                .name("storage-monitor")
                .start(() -> {
                    while (true) {
                        try {
                            monitorTick();
                        } catch (RuntimeException e) {
                            System.getLogger("intentd.storage").log(Level.WARNING, "storage monitor tick failed: " + e);
                        }
                        try {
                            Thread.sleep(SAMPLE_INTERVAL);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                });
    }
}
