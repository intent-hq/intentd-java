package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.logging.Logger;
import java.util.stream.Stream;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.service.FileSearch.Rules;
import dev.intentapp.intentd.store.Store;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;
import static java.nio.file.StandardWatchEventKinds.OVERFLOW;

/**
 * intentd's workspace file watcher and its registry ({@code events/watcher.rs},
 * {@code events/registry.rs}): raw changes under a workspace's checkout become
 * {@code file:created} / {@code file:deleted} / {@code file:changed} events
 * ({@code data.{path, relativePath, action}}, the system actor), debounced per
 * path (300 ms, the strongest action wins), with git-ignored paths and noise
 * directories dropped before the debounce, and a churn of more than 100 pending
 * paths collapsed into one {@code file:changed} per directory ({@code burst:
 * true}, {@code affectedCount}, and the counts).
 *
 * <p>The registry seeds a watch for every active, unarchived workspace at
 * start; {@code workspace:created} waits for {@code workspace:setup:completed}
 * (60 s backstop) so setup churn is never published; {@code workspace:deleted}
 * and an archive stop the watch; an unarchive starts it again.
 *
 * <p>On Linux the watcher reads inotify directly ({@link InotifyWatchService}),
 * so a move reports {@code action: "rename"} for the old and the new path, as
 * intentd's {@code notify} backend does; elsewhere the JDK watch service
 * reports a move as a delete and a create. Each directory is watched on its
 * own (new and moved-in directories are added as they appear).
 */
public final class FileWatchers {
    private static final Logger LOG = Logger.getLogger(FileWatchers.class.getName());

    static final long DEBOUNCE_MS = 300;
    static final int BURST_THRESHOLD = 100;
    static final long BURST_COOLDOWN_MS = 1000;
    static final long SETUP_BACKSTOP_MS = 60_000;

    static final Set<String> NOISE_DIRS = Set.of(
            "node_modules",
            "target",
            "dist",
            "build",
            "out",
            ".next",
            ".nuxt",
            ".cache",
            ".parcel-cache",
            ".vscode",
            ".idea",
            "coverage",
            ".nyc_output",
            ".pytest_cache",
            "__pycache__",
            "venv",
            "vendor",
            ".svn",
            ".hg",
            "CVS",
            ".sass-cache",
            "tmp",
            "temp",
            ".tmp",
            ".temp");
    static final Set<String> SUBSCRIBER_OWNED_DIRS = Set.of(".git", ".augment", ".intent", ".workspace-notes", ".workspace-notes.backup", ".workspace");
    static final String DEFAULT_IGNORE = String.join(
            "\n",
            "node_modules",
            ".git",
            ".DS_Store",
            "Thumbs.db",
            "dist",
            "build",
            ".next",
            ".svelte-kit",
            "coverage",
            ".cache",
            "*.log",
            ".env",
            ".env.local",
            ".augment/*");

    /**
     * The git status refresher's trigger for a workspace whose .git metadata
     * changed.
     */
    static volatile Consumer<String> onGitMetadata = ws -> {};

    private final Store store;
    private final EventBus events;

    /**
     * One watch service for every workspace (one inotify instance; Linux allows
     * 128 per user by default), as intentd's shared watch hub; each key's
     * directory and the watches that registered it.
     */
    private WatchService shared;

    private final Map<WatchKey, Set<Watch>> owners = new ConcurrentHashMap<>();
    private final Map<WatchKey, Path> keyDirs = new ConcurrentHashMap<>();

    private synchronized WatchService shared() throws IOException {
        if (shared == null) {
            // inotify keeps moves apart (action "rename"); the JDK service is the fallback.
            WatchService inotify = InotifyWatchService.open();
            shared = inotify != null ? inotify : FileSystems.getDefault().newWatchService();
            // A platform thread: the inotify poll is a native call that would pin a carrier.
            Thread.ofPlatform()
                    .daemon()
                    .name("file-watch")
                    .start(this::dispatch);
        }
        return shared;
    }

    /**
     * Drop {@code w}'s use of {@code key}; the key is cancelled when no watch
     * uses it.
     */
    private void release(WatchKey key, Watch w) {
        var set = owners.get(key);
        if (set != null) {
            set.remove(w);
            if (set.isEmpty()) {
                owners.remove(key);
                keyDirs.remove(key);
                key.cancel();
            }
        }
    }

    /** The dispatcher: raw events to their watches, then each watch's due flush. */
    private void dispatch() {
        while (true) {
            long next = Long.MAX_VALUE;
            for (Watch w : watches.values()) {
                next = Math.min(next, w.nextDeadline());
            }
            long wait = next == Long.MAX_VALUE ? 1000 : Math.max(1, next - System.currentTimeMillis());
            WatchKey key;
            try {
                key = shared.poll(wait, TimeUnit.MILLISECONDS);
            } catch (InterruptedException | ClosedWatchServiceException e) {
                return;
            }
            while (key != null) {
                var events = key.pollEvents();
                Path dir = keyDirs.get(key);
                var set = owners.get(key);
                if (set != null && dir != null) {
                    for (Watch w : set) {
                        try {
                            w.ingest(dir, events);
                        } catch (RuntimeException e) {
                            LOG.warning("file watcher: an event could not be handled: " + e.getMessage());
                        }
                    }
                }
                if (!key.reset()) {
                    var gone = owners.remove(key);
                    keyDirs.remove(key);
                    if (gone != null) {
                        for (Watch w : gone) {
                            w.keys.remove(key);
                        }
                    }
                }
                key = shared.poll();
            }
            for (Watch w : watches.values()) {
                try {
                    w.afterBatch();
                } catch (RuntimeException e) {
                    LOG.warning("file watcher: a flush failed: " + e.getMessage());
                }
            }
        }
    }

    private final Map<String, Watch> watches = new ConcurrentHashMap<>();

    /**
     * Created workspaces waiting for their setup to finish: id to the backstop
     * deadline.
     */
    private final Map<String, Long> deferred = new ConcurrentHashMap<>();

    public FileWatchers(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    static boolean disabled() {
        return "0".equals(System.getenv("INTENTD_FILE_WATCH"));
    }

    /** Seed the active workspaces and follow the lifecycle events. */
    public void start() {
        if (disabled()) {
            return;
        }
        events.listen(this::onEvent);
        Thread.ofVirtual()
                .name("file-watch-seed")
                .start(() -> {
                    for (var r : store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND lower(status) NOT IN ('deleted', 'archived')"))) {
                        startWatch((String) r.get("id"));
                    }
                });
        Thread.ofVirtual()
                .name("file-watch-backstop")
                .start(this::backstop);
    }

    private void backstop() {
        while (true) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                return;
            }
            long now = System.currentTimeMillis();
            for (var e : deferred.entrySet()) {
                if (e.getValue() <= now && deferred.remove(e.getKey(), e.getValue())) {
                    LOG.warning("file watcher: no setup completion for a new workspace within 60 s; watching it anyway");
                    startWatch(e.getKey());
                }
            }
        }
    }

    private void onEvent(Map<String, Object> event) {
        if (!(event.get("type") instanceof String type) || !(event.get("workspaceId") instanceof String ws) || ws.isEmpty()) {
            return;
        }
        switch (type) {
            case "workspace:created" -> deferred.put(ws, System.currentTimeMillis() + SETUP_BACKSTOP_MS);
            case "workspace:setup:completed" -> {
                if (deferred.remove(ws) != null) {
                    Thread.ofVirtual().start(() -> startWatch(ws));
                }
            }
            case "workspace:opened" -> {
                deferred.remove(ws);
                Thread.ofVirtual().start(() -> startWatch(ws));
            }
            case "workspace:deleted", "workspace:closed" -> {
                deferred.remove(ws);
                stopWatch(ws);
            }
            case "workspace:updated" -> {
                if (event.get("data") instanceof Map<?, ?> d && d.get("changes") instanceof Map<?, ?> ch && ch.get("archived") instanceof Boolean archived) {
                    if (archived) {
                        stopWatch(ws);
                    } else {
                        Thread.ofVirtual().start(() -> startWatch(ws));
                    }
                }
            }
            default -> {}
        }
    }

    private Path root(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT worktree_path, repository_path, archived, status FROM workspace WHERE id = ?", ws));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        if (r.get("archived") instanceof Number n && n.longValue() != 0 || "deleted".equalsIgnoreCase(String.valueOf(r.get("status")))) {
            return null;
        }
        String wt = r.get("worktree_path") instanceof String s && !s.isEmpty()
                ? s
                : r.get("repository_path") instanceof String s ? s : null;
        if (wt == null || wt.isEmpty()) {
            return null;
        }
        Path p = Path.of(wt);
        return Files.isDirectory(p) ? p : null;
    }

    void startWatch(String ws) {
        Path root = root(ws);
        if (root == null) {
            return;
        }
        synchronized (watches) {
            var old = watches.get(ws);
            if (old != null && old.root.equals(root)) {
                return;
            }
            if (old != null) {
                old.close();
            }
            var w = new Watch(ws, root);
            watches.put(ws, w);
            w.begin();
        }
    }

    void stopWatch(String ws) {
        synchronized (watches) {
            var w = watches.remove(ws);
            if (w != null) {
                w.close();
            }
        }
    }

    // ---- the ignore rules -------------------------------------------------------------------------

    /**
     * {@code GitignoreMatcher}: defaults, global excludes, info/exclude, then
     * .gitignore files deepest last.
     */
    static final class Matcher {
        private final Path root;
        private List<Rules> stack = List.of();
        private Path exclude;
        volatile boolean dirty;

        Matcher(Path root) {
            this.root = root;
            rebuild();
        }

        static Path gitDir(Path root) {
            Path dotGit = root.resolve(".git");
            if (Files.isDirectory(dotGit)) {
                return dotGit;
            }
            try {
                String text = Files.readString(dotGit).strip();
                if (text.startsWith("gitdir:")) {
                    Path target = Path.of(text.substring(7).strip());
                    return target.isAbsolute() ? target : root.resolve(target);
                }
            } catch (IOException | RuntimeException ignored) {
                // Not a git checkout.
            }
            return null;
        }

        static Path excludeFile(Path gitDir) {
            Path base = gitDir;
            try {
                Path common = Path.of(Files.readString(gitDir.resolve("commondir")).strip());
                base = common.isAbsolute() ? common : gitDir.resolve(common);
            } catch (IOException | RuntimeException ignored) {
                // A primary checkout.
            }
            return base.resolve("info").resolve("exclude");
        }

        void rebuild() {
            dirty = false;
            var next = new ArrayList<Rules>();
            next.add(FileSearch.parseIgnore("", DEFAULT_IGNORE));
            next.add(FileSearch.globalRules(root));
            Path gitDir = gitDir(root);
            exclude = gitDir == null ? null : excludeFile(gitDir).normalize();
            if (exclude != null) {
                add(next, "", exclude);
            }
            var found = new ArrayList<String>();
            collect(root, "", found);
            for (String base : found) {
                add(next, base,
                        base.isEmpty() ? root.resolve(".gitignore") : root.resolve(base).resolve(".gitignore"));
            }
            stack = next;
        }

        private static void add(List<Rules> stack, String base, Path file) {
            try {
                if (Files.isRegularFile(file)) {
                    stack.add(FileSearch.parseIgnore(base, Files.readString(file)));
                }
            } catch (IOException | RuntimeException ignored) {
                // A source that fails to load drops out of the chain.
            }
        }

        /**
         * The directories holding a .gitignore, shallowest first, outside
         * ignored directories.
         */
        private static void collect(Path dir, String rel, List<String> out) {
            if (Files.isRegularFile(dir.resolve(".gitignore"))) {
                out.add(rel);
            }
            try (Stream<Path> s = Files.list(dir)) {
                for (Path child : s.sorted().toList()) {
                    String name = child.getFileName().toString();
                    if (Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS) && !NOISE_DIRS.contains(name) && !SUBSCRIBER_OWNED_DIRS.contains(name)) {
                        collect(child, rel.isEmpty() ? name : rel + "/" + name,
                                out);
                    }
                }
            } catch (IOException | RuntimeException ignored) {
                // An unreadable directory has no rules.
            }
        }

        boolean ruleFile(Path abs, String rel) {
            if (exclude != null && abs.normalize().equals(exclude)) {
                return true;
            }
            return abs.getFileName() != null
                    && abs.getFileName()
                          .toString()
                          .equals(".gitignore")
                    && rel != null
                    && !prefiltered(rel);
        }

        /**
         * TRUE ignored, FALSE whitelisted, null no match; a path's ancestors
         * are checked as directories.
         */
        Boolean verdict(String rel, boolean dir) {
            if (dirty) {
                rebuild();
            }
            Boolean v = FileSearch.verdict(stack, rel, dir);
            if (v != null) {
                return v;
            }
            String parent = rel;
            while (parent.contains("/")) {
                parent = parent.substring(0, parent.lastIndexOf('/'));
                v = FileSearch.verdict(stack, parent, true);
                if (v != null) {
                    return v;
                }
            }
            return null;
        }
    }

    static boolean prefiltered(String rel) {
        for (String part : rel.split("/")) {
            if (NOISE_DIRS.contains(part) || SUBSCRIBER_OWNED_DIRS.contains(part)) {
                return true;
            }
        }
        return false;
    }

    // ---- one workspace's watch --------------------------------------------------------------------

    private record Pending(String action, long deadline) {}

    private static int rank(String action) {
        return switch (action) {
            case "rename" -> 1;
            case "create" -> 2;
            case "delete" -> 3;
            default -> 0;
        };
    }

    private final class Watch {
        final String ws;
        final Path root;
        final List<WatchKey> keys = new CopyOnWriteArrayList<>();
        final Map<String, Pending> pending = new HashMap<>();
        final Matcher matcher;
        long burstUntil;
        volatile boolean closed;
        Path gitDir;
        Path commonDir;
        private boolean gitTouched;

        private void registerRefs(Path dir) {
            if (closed || !Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                return;
            }
            register(dir);
            try (Stream<Path> s = Files.list(dir)) {
                for (Path child : s.toList()) {
                    if (Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                        registerRefs(child);
                    }
                }
            } catch (IOException | RuntimeException ignored) {
                // Gone meanwhile.
            }
        }

        /**
         * Whether {@code abs} is metadata a git command changes; new ref
         * folders are watched.
         */
        private boolean gitMetadata(Path dir, Path abs, boolean created) {
            if (gitDir == null) {
                return false;
            }
            String name = abs.getFileName() == null ? "" : abs.getFileName().toString();
            if (dir.equals(gitDir) && (name.equals("HEAD") || name.equals("index"))) {
                return true;
            }
            if (dir.equals(commonDir) && name.equals("packed-refs")) {
                return true;
            }
            if (dir.startsWith(commonDir.resolve("refs"))) {
                if (created && Files.isDirectory(abs, LinkOption.NOFOLLOW_LINKS)) {
                    registerRefs(abs);
                }
                return true;
            }
            return false;
        }

        Watch(String ws, Path root) {
            this.ws = ws;
            this.root = root;
            this.matcher = new Matcher(root);
        }

        void begin() {
            Thread.ofVirtual()
                    .name("file-watch-" + ws)
                    .start(() -> {
                        registerTree(root);
                        Path gitDir = Matcher.gitDir(root);
                        if (gitDir != null) {
                            // info/exclude edits rebuild the rules; nothing under it is a workspace path.
                            register(Matcher.excludeFile(gitDir).getParent());
                            // git_metadata_watcher: HEAD and index of this checkout's git dir, and the refs and
                            // packed-refs of the repository's common dir, trigger a git status refresh.
                            this.gitDir = gitDir.normalize();
                            this.commonDir = Matcher.excludeFile(gitDir)
                                    .getParent()
                                    .getParent()
                                    .normalize();
                            register(this.gitDir);
                            register(this.commonDir);
                            registerRefs(this.commonDir.resolve("refs"));
                        }
                    });
        }

        void close() {
            closed = true;
            for (WatchKey key : keys) {
                release(key, this);
            }
            keys.clear();
        }

        private void register(Path dir) {
            if (closed || dir == null || !Files.isDirectory(dir)) {
                return;
            }
            try {
                WatchService service = shared();
                WatchKey key = service instanceof InotifyWatchService ino ? ino.register(dir) : dir.register(service, ENTRY_CREATE, ENTRY_DELETE, ENTRY_MODIFY);
                keyDirs.put(key, dir);
                owners.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(this);
                keys.add(key);
            } catch (IOException | ClosedWatchServiceException e) {
                // A directory that cannot be watched (gone, or the inotify watch limit) is skipped.
            }
        }

        /**
         * Watch {@code dir} and every directory below it the file stream does
         * not drop.
         */
        private void registerTree(Path dir) {
            if (closed) {
                return;
            }
            register(dir);
            try (Stream<Path> s = Files.list(dir)) {
                for (Path child : s.toList()) {
                    if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                        continue;
                    }
                    String rel = rel(child);
                    if (rel == null || prefiltered(rel) || Boolean.TRUE.equals(matcher.verdict(rel, true))) {
                        continue;
                    }
                    registerTree(child);
                }
            } catch (IOException | RuntimeException ignored) {
                // Gone meanwhile.
            }
        }

        private String rel(Path abs) {
            if (!abs.startsWith(root)) {
                return null;
            }
            var parts = new ArrayList<String>();
            for (Path p : root.relativize(abs)) {
                parts.add(p.toString());
            }
            return String.join("/", parts);
        }

        /** The earliest pending debounce deadline, or Long.MAX_VALUE. */
        long nextDeadline() {
            synchronized (pending) {
                return pending.values()
                              .stream()
                              .mapToLong(Pending::deadline)
                              .min()
                              .orElse(Long.MAX_VALUE);
            }
        }

        /** After a batch of raw events: the git trigger, then the due paths. */
        void afterBatch() {
            if (gitTouched) {
                gitTouched = false;
                onGitMetadata.accept(ws);
            }
            flushDue();
        }

        void ingest(Path dir, List<WatchEvent<?>> events) {
            if (closed) {
                return;
            }
            for (var e : events) {
                if (e.kind() == OVERFLOW || dir == null) {
                    continue;
                }
                Path abs = dir.resolve((Path) e.context());
                if ((!abs.startsWith(root) || abs.startsWith(root.resolve(".git"))) && gitMetadata(dir, abs, e.kind() == ENTRY_CREATE || e.kind() == InotifyWatchService.ENTRY_RENAME)) {
                    gitTouched = true;
                    continue;
                }
                String action = e.kind() == ENTRY_CREATE
                        ? "create"
                        : e.kind() == ENTRY_DELETE
                                ? "delete"
                                : e.kind() == InotifyWatchService.ENTRY_RENAME ? "rename" : "modify";
                String rel = rel(abs);
                if (matcher.ruleFile(abs, rel)) {
                    matcher.dirty = true;
                }
                if (rel == null || rel.isEmpty()) {
                    continue;
                }
                boolean isDir = Files.isDirectory(abs, LinkOption.NOFOLLOW_LINKS);
                Boolean v = matcher.verdict(rel, isDir);
                if (Boolean.TRUE.equals(v) || v == null && prefiltered(rel)) {
                    continue;
                }
                if ((action.equals("create") || action.equals("rename")) && isDir) {
                    registerTree(abs);
                }
                long deadline = System.currentTimeMillis() + DEBOUNCE_MS;
                synchronized (pending) {
                    var existing = pending.get(rel);
                    String merged = existing != null && rank(existing.action()) >= rank(action)
                            ? existing.action()
                            : action;
                    pending.put(rel, new Pending(merged, deadline));
                }
            }
        }

        private void flushDue() {
            long now = System.currentTimeMillis();
            var due = new ArrayList<Entry<String, String>>();
            boolean burst;
            synchronized (pending) {
                for (var e : pending.entrySet()) {
                    if (e.getValue().deadline() <= now) {
                        due.add(Map.entry(e.getKey(),
                                e.getValue().action()));
                    }
                }
                if (due.isEmpty()) {
                    return;
                }
                boolean over = pending.size() > BURST_THRESHOLD;
                burst = over || now < burstUntil;
                if (over) {
                    burstUntil = now + BURST_COOLDOWN_MS;
                }
                for (var e : due) {
                    pending.remove(e.getKey());
                }
            }
            if (!burst) {
                for (var e : due) {
                    publish(e.getKey(), e.getValue());
                }
                return;
            }
            var byDir = new LinkedHashMap<String, List<String>>();
            for (var e : due) {
                String path = e.getKey();
                String parent = path.contains("/") ? path.substring(0, path.lastIndexOf('/')) : "";
                byDir.computeIfAbsent(parent, k -> new ArrayList<>()).add(e.getValue());
            }
            for (var e : byDir.entrySet()) {
                publishBurst(e.getKey(), e.getValue());
            }
        }

        private void publish(String rel, String action) {
            if (closed) {
                return;
            }
            String type = switch (action) {
                case "create" -> "file:created";
                case "delete" -> "file:deleted";
                default -> "file:changed";
            };
            var data = new LinkedHashMap<String, Object>();
            data.put("path", rel);
            data.put("relativePath", rel);
            data.put("action", action);
            events.publish(type, ws, data);
        }

        private void publishBurst(String dir, List<String> actions) {
            if (closed) {
                return;
            }
            String shown = dir.isEmpty() ? "." : dir;
            var data = new LinkedHashMap<String, Object>();
            data.put("path", shown);
            data.put("relativePath", shown);
            data.put("action", "modify");
            data.put("burst", true);
            data.put("affectedCount", (long) actions.size());
            data.put("creates",
                    actions.stream()
                           .filter("create"::equals)
                           .count());
            data.put("deletes",
                    actions.stream()
                           .filter("delete"::equals)
                           .count());
            data.put("modifies",
                    actions.stream()
                           .filter(a -> a.equals("modify") || a.equals("rename"))
                           .count());
            events.publish("file:changed", ws, data);
        }
    }
}
