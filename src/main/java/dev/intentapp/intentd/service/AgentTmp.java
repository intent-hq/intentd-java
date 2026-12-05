package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.store.Store;

/**
 * Private temporary folders for agent processes ({@code agent_tmp.rs}).
 * Every local provider launch gets {@code TMPDIR}, {@code TMP} and
 * {@code TEMP} pointed at a folder no other agent shares, so two agents
 * writing the same fixed temp name never overwrite each other's work. The
 * folder is keyed by the agent, outlives each process (a relaunch finds its
 * files), goes when the agent is deleted or retired or its workspace
 * archived (deferred to the last live holder), and is reclaimed by the sweep
 * once unused for {@link #MAX_IDLE}. The folders live under a per-daemon root
 * in the OS temp dir whose name hashes the data dir.
 */
public final class AgentTmp {
    static final String ROOT_PREFIX = "intentd-tmp-";
    static final String DIR_PREFIX = "a-";
    static final String RECLAIM_PREFIX = ".reclaim-";
    static final Duration MAX_IDLE = Duration.ofDays(7);
    static final List<String> ENV_KEYS = List.of("TMPDIR", "TMP", "TEMP");

    /**
     * Why a folder is removed; a deferred removal is cancelled only for its own
     * reason.
     */
    enum Removal {
        DELETED(1),
        RETIRED(2),
        ARCHIVED(4);

        final int bit;

        Removal(int bit) {
            this.bit = bit;
        }
    }

    /** Live holders of one folder and the removals requested while held. */
    private static final class Holders {
        int count;
        int removeOnRelease;
    }

    private static final Map<Path, Holders> IN_USE = new TreeMap<>();

    /**
     * The usable root, or null when it could not be prepared (agents then
     * inherit the daemon's temp dir).
     */
    private static volatile Path root;

    private AgentTmp() {}

    static long fnv1a64(byte[] bytes) {
        long h = 0xcbf29ce484222325L;
        for (byte b : bytes) {
            h ^= b & 0xff;
            h *= 0x100000001b3L;
        }
        return h;
    }

    /** {@code agent_tmp_root}: {@code <temp>/intentd-tmp-<fnv1a64(dataDir)>}. */
    static Path rootFor(Path dataDir) {
        return tempBase().resolve(ROOT_PREFIX + String.format("%016x", fnv1a64(dataDir.toString().getBytes(StandardCharsets.UTF_8))));
    }

    /**
     * {@code std::env::temp_dir()}: {@code TMPDIR}, else the JVM temp dir.
     * Java-only test seam: {@code INTENTD_TEST_AGENT_TMP_BASE} replaces it,
     * so e2e daemons keep their roots inside the run's scratch folder.
     */
    static Path tempBase() {
        for (String k : List.of(TEST_BASE_ENV, "TMPDIR")) {
            String v = System.getenv(k);
            if (v != null && !v.isEmpty()) {
                return Path.of(v);
            }
        }
        return Path.of(System.getProperty("java.io.tmpdir"));
    }

    static final String TEST_BASE_ENV = "INTENTD_TEST_AGENT_TMP_BASE";

    static Path dirPath(Path root, String agentKey) {
        long h = fnv1a64(agentKey.getBytes(StandardCharsets.UTF_8)) & 0xffff_ffff_ffffL;
        return root.resolve(DIR_PREFIX + String.format("%012x", h));
    }

    /** The configured root, or null. */
    static Path root() {
        return root;
    }

    /**
     * Startup: prepare and sweep this daemon's root, then use it; an
     * unusable root leaves agents on the daemon's temp dir.
     */
    public static void init(Path dataDir) {
        Path r = rootFor(dataDir);
        try {
            sweep(r, MAX_IDLE);
            prepareRoot(r);
            root = r;
        } catch (IOException | RuntimeException e) {
            log("agent temp root unusable; agents inherit the daemon's temp dir: " + r + ": " + e.getMessage());
            root = null;
        }
        Thread.ofVirtual()
                .name("agent-tmp-sweep")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(Duration.ofHours(1));
                        } catch (InterruptedException e) {
                            return;
                        }
                        Path cur = root;
                        if (cur != null) {
                            try {
                                sweep(cur, MAX_IDLE);
                            } catch (IOException | RuntimeException e) {
                                log("agent temp sweep failed: " + e.getMessage());
                            }
                        }
                    }
                });
    }

    private static void log(String msg) {
        System.getLogger("intentd.agent-tmp").log(Level.WARNING, msg);
    }

    private static void createPrivateDir(Path path) throws IOException {
        Files.createDirectory(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
    }

    /**
     * {@code prepare_agent_tmp_root}: create owner-only, or accept an existing
     * real directory owned by this user (tightened to owner-only). A symlink,
     * a file or another user's folder is refused.
     */
    static void prepareRoot(Path r) throws IOException {
        try {
            createPrivateDir(r);
            return;
        } catch (FileAlreadyExistsException e) {
            // checked below
        }
        if (!Files.isDirectory(r, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException(r + " exists and is not a directory");
        }
        var owner = Files.getOwner(r, LinkOption.NOFOLLOW_LINKS).getName();
        if (!owner.equals(System.getProperty("user.name"))) {
            throw new IOException(r + " is owned by another user");
        }
        Files.setPosixFilePermissions(r, PosixFilePermissions.fromString("rwx------"));
    }

    /**
     * {@code sweep_agent_tmp_root}: reclaim unheld folders unmodified for
     * {@code maxIdle} (a held one is re-stamped); leftovers of an interrupted
     * removal go regardless of age. A missing root is a no-op.
     */
    static void sweep(Path r, Duration maxIdle) throws IOException {
        if (!Files.exists(r, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        prepareRoot(r);
        List<Path> entries;
        try (var s = Files.list(r)) {
            entries = s.toList();
        }
        for (Path path : entries) {
            Path target = path.getFileName()
                              .toString()
                              .startsWith(RECLAIM_PREFIX)
                    ? path : claimIdle(r, path, maxIdle);
            if (target != null) {
                removeEntry(target);
            }
        }
    }

    private static Path claimIdle(Path r, Path path, Duration maxIdle) {
        synchronized (IN_USE) {
            if (IN_USE.containsKey(path)) {
                touch(path);
                return null;
            }
            try {
                var modified = Files.getLastModifiedTime(path, LinkOption.NOFOLLOW_LINKS).toInstant();
                if (Duration.between(modified, Instant.now()).compareTo(maxIdle) < 0) {
                    return null;
                }
            } catch (IOException e) {
                return null;
            }
            return moveAside(r, path);
        }
    }

    /**
     * Renames {@code path} to a reclaim name (call holding {@link #IN_USE});
     * null when gone or unmovable.
     */
    private static Path moveAside(Path r, Path path) {
        Path aside = r.resolve(RECLAIM_PREFIX + UUID.randomUUID()
                .toString()
                .replace("-", "")
                .substring(0, 12));
        try {
            Files.move(path, aside);
            return aside;
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            log("agent temp sweep: entry not moved aside: " + path + ": " + e.getMessage());
            return null;
        }
    }

    private static void removeEntry(Path path) {
        try (var walk = Files.walk(path)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (NoSuchFileException e) {
            // already gone
        } catch (IOException | RuntimeException e) {
            log("agent temp folder not removed: " + path + ": " + e.getMessage());
        }
    }

    private static void touch(Path path) {
        try {
            Files.setLastModifiedTime(path, FileTime.from(Instant.now()));
        } catch (IOException e) {
            // best effort
        }
    }

    /**
     * {@code remove_agent_tmp_dir}: now, or when the last live holder releases
     * it.
     */
    static void remove(String agentKey, Removal reason) {
        Path r = root;
        if (r == null) {
            return;
        }
        Path aside;
        synchronized (IN_USE) {
            Holders h = IN_USE.get(dirPath(r, agentKey));
            if (h != null) {
                h.removeOnRelease |= reason.bit;
                return;
            }
            aside = moveAside(r, dirPath(r, agentKey));
        }
        if (aside != null) {
            removeEntry(aside);
        }
    }

    /** {@code keep_agent_tmp_dir}: cancel the deferred {@code reason} removal. */
    static void keep(String agentKey, Removal reason) {
        Path r = root;
        if (r == null) {
            return;
        }
        synchronized (IN_USE) {
            Holders h = IN_USE.get(dirPath(r, agentKey));
            if (h != null) {
                h.removeOnRelease &= ~reason.bit;
            }
        }
    }

    /** A launch's hold on its agent's folder; closing it releases the hold once. */
    static final class Held implements AutoCloseable {
        final Path path;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Held(Path path) {
            this.path = path;
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            Path aside = null;
            synchronized (IN_USE) {
                Holders h = IN_USE.get(path);
                if (h == null) {
                    return;
                }
                h.count--;
                touch(path);
                if (h.count > 0) {
                    return;
                }
                IN_USE.remove(path);
                if (h.removeOnRelease != 0) {
                    aside = moveAside(path.getParent(), path);
                }
            }
            if (aside != null) {
                removeEntry(aside);
            }
        }
    }

    /**
     * {@code AgentTempDir::for_agent}: the agent's folder, created owner-only
     * on first use and held until closed; null (inherit the daemon's temp
     * dir) when there is no root or the folder cannot be made.
     */
    static Held hold(String agentKey) {
        Path r = root;
        if (r == null) {
            return null;
        }
        Path path = dirPath(r, agentKey);
        synchronized (IN_USE) {
            try {
                createPrivateDir(path);
            } catch (FileAlreadyExistsException e) {
                if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
                    log("cannot create agent temp dir; the agent inherits the daemon's temp dir: " + path + " exists and is not a directory");
                    return null;
                }
            } catch (IOException e) {
                log("cannot create agent temp dir; the agent inherits the daemon's temp dir: " + path + ": " + e.getMessage());
                return null;
            }
            touch(path);
            IN_USE.computeIfAbsent(path, k -> new Holders()).count++;
        }
        return new Held(path);
    }

    /** Points the temp variables of a child environment at {@code held}'s folder. */
    static void apply(Map<String, String> env, Held held) {
        if (held != null) {
            for (String k : ENV_KEYS) {
                env.put(k, held.path.toString());
            }
        }
    }

    /** The ids of every agent row of {@code ws} (retired ones included). */
    static List<String> workspaceAgents(Store store, String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT id FROM agent_session WHERE workspace_id = ?", ws));
        return rows.stream()
                   .map(r -> String.valueOf(r.get("id")))
                   .toList();
    }

    /**
     * Archive: every agent's folder goes now, or when its process ends unless
     * unarchive keeps it.
     */
    public static void archiveWorkspace(Store store, String ws) {
        workspaceAgents(store, ws).forEach(a -> remove(a, Removal.ARCHIVED));
    }

    /**
     * Unarchive: cancel the archive's deferred removals; a retire's removal
     * stands.
     */
    public static void unarchiveWorkspace(Store store, String ws) {
        workspaceAgents(store, ws).forEach(a -> keep(a, Removal.ARCHIVED));
    }
}
