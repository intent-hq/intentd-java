package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;
import dev.intentapp.intentd.service.RepoConfigFile.SchemaException;
import dev.intentapp.intentd.service.Workloads.Kind;

/**
 * Repository cache upkeep, ported from intentd's {@code repo_cache_upkeep.rs}
 * and {@code intent_git::repo_cache::upkeep}: an hourly pass (first after five
 * minutes) deletes cache slots no live workspace uses (unless used within the
 * last hour), recording each one's origin so a revive can clone it again, and
 * refreshes used slots whose default branch has a {@code cacheWarmScript}
 * every {@code workspace.repoCacheRefreshHours} hours: a fresh clone is staged,
 * the script runs in it, and the result replaces the slot. Warm state is
 * {@code <root>/.warm-state/<owner>/<repo>}: "&lt;unix secs&gt; warm|cold".
 */
final class RepoCacheUpkeep {
    private static final Logger LOG = Logger.getLogger(RepoCacheUpkeep.class.getName());

    static final Duration TICK = Duration.ofHours(1);
    static final Duration START_DELAY = Duration.ofMinutes(5);
    static final Duration WARM_SCRIPT_TIMEOUT = Duration.ofHours(1);
    static final Duration EVICT_GRACE = Duration.ofHours(1);
    static final String STAGING = ".staging";
    static final String TRASH = ".trash";
    static final String WARM_STATE = ".warm-state";
    static final String EVICTED = ".evicted";
    static final String QUALIFIED = "qualified";
    static final String REPO_CONFIG_PATH = ".intent/config.json";
    static final String WARM_ENV = "INTENT_REPO_CACHE_WARM";
    static final int OUTPUT_TAIL_BYTES = 4096;

    private static final AtomicLong COUNTER = new AtomicLong();

    private RepoCacheUpkeep() {}

    record Slot(String owner, String repo, Path path) {
        /** The case-folded identity ({@code RepoRef} equality ignores ASCII case). */
        RepoRef identity() {
            return new RepoRef(RepoCache.asciiLower(owner), RepoCache.asciiLower(repo));
        }

        /** The folded slot path the cache locks are keyed by. */
        Path lockKey() {
            Path root = path.getParent() == null ? null : path.getParent().getParent();
            return root == null ? path : RepoCache.cachePath(root, owner, repo);
        }
    }

    record Report(List<String> warmed, List<String> warmFailed, List<String> evicted) {}

    private static boolean validSegment(String s) {
        try {
            RepoCache.validateSegment("x", s);
            return true;
        } catch (RpcException e) {
            return false;
        }
    }

    /**
     * {@code list_cache_slots}: real {@code <owner>/<repo>} folders, sorted by
     * path.
     */
    static List<Slot> listSlots(Path root) {
        var slots = new ArrayList<Slot>();
        try (DirectoryStream<Path> owners = Files.newDirectoryStream(root)) {
            for (Path o : owners) {
                String owner = o.getFileName().toString();
                if (owner.startsWith(".")
                        || owner.equals(QUALIFIED)
                        || !Files.isDirectory(o, LinkOption.NOFOLLOW_LINKS)
                        || !validSegment(owner)) {
                    continue;
                }
                try (DirectoryStream<Path> repos = Files.newDirectoryStream(o)) {
                    for (Path r : repos) {
                        String repo = r.getFileName().toString();
                        if (Files.isDirectory(r, LinkOption.NOFOLLOW_LINKS) && validSegment(repo)) {
                            slots.add(new Slot(owner, repo, r));
                        }
                    }
                } catch (IOException e) {
                    // unreadable owner folder
                }
            }
        } catch (IOException e) {
            return slots;
        }
        slots.sort(Comparator.comparing(s -> s.path().toString()));
        return slots;
    }

    // ---- state files --------------------------------------------------------------------------

    private static Path statePath(Path root, String dir, String owner,
            String repo) {
        if (!validSegment(owner) || !validSegment(repo)) {
            return null;
        }
        return root.resolve(dir)
                   .resolve(RepoCache.asciiLower(owner))
                   .resolve(RepoCache.asciiLower(repo));
    }

    record WarmState(long atUnixSecs, boolean holdsOutput) {
        boolean olderThan(Duration interval, long nowSecs) {
            return Math.max(0, nowSecs - atUnixSecs) >= interval.toSeconds();
        }
    }

    static WarmState readWarmState(Path root, String owner, String repo) {
        Path p = statePath(root, WARM_STATE, owner, repo);
        if (p == null) {
            return null;
        }
        try {
            String[] parts = Files.readString(p)
                    .trim()
                    .split("\\s+");
            if (parts.length < 2) {
                return null;
            }
            long at = Long.parseUnsignedLong(parts[0]);
            return switch (parts[1]) {
                case "warm" -> new WarmState(at, true);
                case "cold" -> new WarmState(at, false);
                default -> null;
            };
        } catch (IOException | NumberFormatException e) {
            return null;
        }
    }

    static void writeWarmState(Path root, String owner, String repo,
            boolean holdsOutput) {
        Path p = statePath(root, WARM_STATE, owner, repo);
        if (p == null) {
            return;
        }
        try {
            Files.createDirectories(p.getParent());
            Files.writeString(p, System.currentTimeMillis() / 1000
                    + " "
                    + (holdsOutput ? "warm" : "cold")
                    + "\n");
        } catch (IOException e) {
            LOG.warning("repo cache upkeep: warm state not written: " + p + ": " + e);
        }
    }

    static void clearWarmState(Path root, String owner, String repo) {
        Path p = statePath(root, WARM_STATE, owner, repo);
        if (p != null) {
            try {
                Files.deleteIfExists(p);
            } catch (IOException e) {
                // best effort
            }
        }
    }

    /** {@code evicted_origin_url}: the clone URL an eviction recorded. */
    static String evictedOriginUrl(Path root, String owner, String repo) {
        Path p = statePath(root, EVICTED, owner, repo);
        if (p == null) {
            return null;
        }
        try {
            String url = Files.readString(p).trim();
            return url.isEmpty() ? null : url;
        } catch (IOException e) {
            return null;
        }
    }

    private static void recordEvictedOrigin(Path root, String owner, String repo,
            String url) {
        Path p = statePath(root, EVICTED, owner, repo);
        if (p == null) {
            return;
        }
        try {
            Files.createDirectories(p.getParent());
            Files.writeString(p, url + "\n");
        } catch (IOException e) {
            LOG.warning("repo cache upkeep: evicted origin not recorded: " + e);
        }
    }

    private static Path[] slotParts(Path cachePath) {
        Path ownerDir = cachePath.getParent();
        if (ownerDir == null || ownerDir.getParent() == null || cachePath.getFileName() == null) {
            return null;
        }
        return new Path[] {ownerDir.getParent(), ownerDir.getFileName(), cachePath.getFileName()};
    }

    /** {@code slot_is_warmed}: the slot holds a warm script's output. */
    static boolean slotIsWarmed(Path cachePath) {
        Path[] p = slotParts(cachePath);
        if (p == null) {
            return false;
        }
        WarmState s = readWarmState(p[0], p[1].toString(), p[2].toString());
        return s != null && s.holdsOutput();
    }

    static void clearSlotWarmState(Path cachePath) {
        Path[] p = slotParts(cachePath);
        if (p != null) {
            clearWarmState(p[0], p[1].toString(), p[2].toString());
        }
    }

    private static String uniqueSuffix() {
        return ProcessHandle.current().pid()
                + "-"
                + System.nanoTime()
                + "-"
                + COUNTER.getAndIncrement();
    }

    private static Path moveToTrash(Path root, Path path) {
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        Path trash = root.resolve(TRASH);
        try {
            Files.createDirectories(trash);
        } catch (IOException e) {
            throw RpcException.internal("cannot create repo cache trash dir: " + FileService.ioText(e));
        }
        Path target = trash.resolve(uniqueSuffix());
        try {
            Files.move(path, target);
        } catch (IOException e) {
            throw RpcException.internal("cannot move a repo cache slot away: " + FileService.ioText(e));
        }
        return target;
    }

    /** {@code remove_upkeep_leftovers}: a crash's staging and trash folders. */
    static void removeLeftovers(Path root) {
        for (String name : List.of(STAGING, TRASH)) {
            Path dir = root.resolve(name);
            if (Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
                try {
                    RepoCache.removeTree(dir);
                } catch (RpcException e) {
                    LOG.warning("repo cache upkeep: leftover folder not removed: " + dir);
                }
            }
        }
    }

    // ---- eviction -----------------------------------------------------------------------------

    enum Evict {
        EVICTED,
        BUSY,
        RECENTLY_USED
    }

    /** {@code evict_cached_repo}. */
    static Evict evict(Path root, Slot slot, Duration grace) {
        Path key = slot.lockKey();
        ReentrantLock lock = RepoCache.lockFor(key);
        if (!lock.tryLock()) {
            return Evict.BUSY;
        }
        Path trashed;
        try {
            if (RepoCache.isFresh(key, grace)) {
                return Evict.RECENTLY_USED;
            }
            String url = originUrl(slot.path());
            if (url != null) {
                recordEvictedOrigin(root, slot.owner(), slot.repo(), url);
            }
            trashed = moveToTrash(root, slot.path());
            clearWarmState(root, slot.owner(), slot.repo());
            try {
                Files.deleteIfExists(slot.path().getParent());
            } catch (IOException e) {
                // other repos remain
            }
        } finally {
            lock.unlock();
        }
        if (trashed != null) {
            RepoCache.removeTree(trashed);
        }
        return Evict.EVICTED;
    }

    static String originUrl(Path repo) {
        var r = GitCli.run(repo, "config", "--get", "remote.origin.url");
        String url = r.ok() ? r.out().strip() : "";
        return url.isEmpty() ? null : url;
    }

    // ---- warming ------------------------------------------------------------------------------

    /**
     * {@code read_default_branch_file}: fetch, then the file on origin's
     * default branch.
     */
    static String readDefaultBranchFile(Slot slot, String rel) {
        return RepoCache.withLock(
                slot.lockKey(),
                () -> {
                    RepoCache.runGit(slot.path(), RepoCache.fetchTimeout(), null, "fetch",
                            "--prune", "origin");
                    RepoCache.runGit(slot.path(), RepoCache.fetchTimeout(), null, "remote",
                            "set-head", "origin", "--auto");
                    var head = GitCli.run(slot.path(), "symbolic-ref", "refs/remotes/origin/HEAD");
                    String target = head.ok() ? head.out().strip() : "";
                    if (!target.startsWith("refs/remotes/origin/")) {
                        throw RpcException.internal(head.ok() ? "unexpected origin/HEAD target: " + target : "origin/HEAD is not a symbolic ref");
                    }
                    String branch = target.substring("refs/remotes/origin/".length());
                    var show = GitCli.run(slot.path(), "cat-file", "blob", "refs/remotes/origin/" + branch + ":" + rel);
                    if (!show.ok()) {
                        return null;
                    }
                    byte[] bytes = show.out().getBytes(StandardCharsets.UTF_8);
                    return new String(bytes, StandardCharsets.UTF_8);
                });
    }

    /** {@code warm_script_in}: a non-blank cacheWarmScript of a config text. */
    static String warmScriptIn(String config) {
        try {
            if (Json.parse(config) instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                var map = RepoConfigFile.normalize((Map<String, Object>) m);
                if (map.get("cacheWarmScript") instanceof String s && !SetContentRules.trimUnicode(s).isEmpty()) {
                    return s;
                }
            }
        } catch (ParseException | SchemaException e) {
            return null;
        }
        return null;
    }

    enum Warm {
        SKIPPED,
        WARMED,
        FAILED
    }

    /** {@code warm_slot}. */
    static Warm warm(Path root, Slot slot, Duration interval,
                     long nowSecs) {
        WarmState previous = readWarmState(root, slot.owner(), slot.repo());
        if (previous != null && !previous.olderThan(interval, nowSecs)) {
            return Warm.SKIPPED;
        }
        boolean keepOutput = previous != null && previous.holdsOutput();
        String name = slot.owner() + "/" + slot.repo();
        String url = originUrl(slot.path());
        if (url == null) {
            return fail(root, slot, keepOutput, name, "the cached copy has no origin remote");
        }
        String config;
        try {
            config = readDefaultBranchFile(slot, REPO_CONFIG_PATH);
        } catch (RpcException e) {
            LOG.warning("repo cache warm: fetch failed: " + name + ": " + e.detail());
            return fail(root, slot, keepOutput, name, "fetch failed");
        }
        if (config == null || warmScriptIn(config) == null) {
            writeWarmState(root, slot.owner(), slot.repo(), false);
            return Warm.SKIPPED;
        }
        String owner = RepoCache.asciiLower(slot.owner());
        String repo = RepoCache.asciiLower(slot.repo());
        Path staged = root.resolve(STAGING)
                          .resolve(owner)
                          .resolve(repo + "-" + uniqueSuffix());
        try {
            try {
                RepoCache.clone(url, staged, null);
            } catch (RpcException e) {
                LOG.warning("repo cache warm: fresh clone failed: " + name + ": " + e.detail());
                return fail(root, slot, keepOutput, name, "fresh clone failed");
            }
            String script = RepoConfigFile.read(staged).get("cacheWarmScript") instanceof String s && !SetContentRules.trimUnicode(s).isEmpty()
                    ? s
                    : null;
            if (script == null) {
                writeWarmState(root, slot.owner(), slot.repo(), false);
                return Warm.SKIPPED;
            }
            LOG.info("executing repo cache warm script: " + name);
            if (!runWarmScript(name, staged, script)) {
                return fail(root, slot, keepOutput, name, "warm script failed");
            }
            try {
                publish(root, owner, repo, staged);
                staged = null;
                LOG.info("repo cache warmed: " + name);
                return Warm.WARMED;
            } catch (RpcException e) {
                LOG.warning("repo cache warm: swap failed: " + name + ": " + e.detail());
                return fail(root, slot, keepOutput, name, "swap failed");
            }
        } finally {
            if (staged != null) {
                try {
                    RepoCache.removeTree(staged);
                } catch (RpcException e) {
                    // best effort
                }
            }
        }
    }

    private static Warm fail(Path root, Slot slot, boolean keepOutput,
            String name, String reason) {
        LOG.warning("repo cache warm failed; the cached copy is unchanged: " + name + ": " + reason);
        writeWarmState(root, slot.owner(), slot.repo(), keepOutput);
        return Warm.FAILED;
    }

    /** {@code publish_staged_clone}: swap the warmed clone into the slot. */
    private static void publish(Path root, String owner, String repo,
            Path staged) {
        Path slot = RepoCache.cachePath(root, owner, repo);
        Path trashed = RepoCache.withLock(
                slot,
                () -> {
                    try {
                        Files.createDirectories(slot.getParent());
                    } catch (IOException e) {
                        throw RpcException.internal("cannot create repo cache owner dir: " + FileService.ioText(e));
                    }
                    Path old = moveToTrash(root, slot);
                    try {
                        Files.move(staged, slot);
                    } catch (IOException e) {
                        if (old != null) {
                            try {
                                Files.move(old, slot);
                            } catch (IOException ignored) {
                                // keep the trash copy
                            }
                        }
                        throw RpcException.internal("cannot move the warmed clone into the repo cache: " + FileService.ioText(e));
                    }
                    writeWarmState(root, owner, repo, true);
                    RepoCache.markFresh(slot);
                    return old;
                });
        if (trashed != null) {
            try {
                RepoCache.removeTree(trashed);
            } catch (RpcException e) {
                LOG.warning("repo cache upkeep: old slot not deleted after the swap: " + e.detail());
            }
        }
    }

    /** {@code run_warm_script}: /bin/sh in the staged clone, 1 h timeout. */
    static boolean runWarmScript(String name, Path dir, String script) {
        Path scratch;
        try {
            scratch = Files.createTempDirectory("intent-cache-warm-");
        } catch (IOException e) {
            LOG.warning("repo cache warm script: no scratch folder: " + name);
            return false;
        }
        Path file = scratch.resolve("warm.sh");
        Path log = scratch.resolve("warm.log");
        try {
            Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            Files.writeString(file, script);
            var pb = new ProcessBuilder(Workloads.wrap(Kind.CACHE_WARM, List.of("setsid", "/bin/sh", file.toString())));
            pb.directory(dir.toFile());
            pb.environment().put(WARM_ENV, "1");
            String path = ScriptRuns.enhancedShellPath();
            if (path != null) {
                pb.environment().put("PATH", path);
            }
            pb.redirectInput(Redirect.from(new File("/dev/null")));
            pb.redirectOutput(log.toFile());
            pb.redirectErrorStream(true);
            Process p = pb.start();
            boolean ok;
            Integer code = null;
            try {
                if (p.waitFor(WARM_SCRIPT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                    code = p.exitValue();
                    ok = code == 0;
                } else {
                    LOG.warning("repo cache warm script timed out: " + name);
                    ok = false;
                }
            } finally {
                killGroup(p);
            }
            if (!ok) {
                byte[] bytes = Files.readAllBytes(log);
                int start = Math.max(0, bytes.length - OUTPUT_TAIL_BYTES);
                LOG.warning("repo cache warm script failed: "
                        + name
                        + " exit="
                        + code
                        + " output="
                        + SetContentRules.trimUnicode(new String(Arrays.copyOfRange(bytes, start, bytes.length), StandardCharsets.UTF_8)));
            }
            return ok;
        } catch (IOException e) {
            LOG.warning("repo cache warm script: " + name + ": " + e);
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            try {
                RepoCache.removeTree(scratch);
            } catch (RpcException e) {
                // best effort
            }
        }
    }

    /** The group of the setsid'd script (its pid is the group id). */
    private static void killGroup(Process p) {
        RepoCache.killGroup(p);
    }

    // ---- the pass -----------------------------------------------------------------------------

    /**
     * {@code run_repo_cache_upkeep}: evict unused slots, warm used ones when
     * {@code refreshHours} is not 0.
     */
    static Report run(Path root, Set<RepoRef> live, long refreshHours,
                      long nowSecs) {
        var report = new Report(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        Duration interval = refreshHours > 0 ? Duration.ofHours(refreshHours) : null;
        for (Slot slot : listSlots(root)) {
            String name = slot.owner() + "/" + slot.repo();
            if (!live.contains(slot.identity())) {
                try {
                    if (evict(root, slot, EVICT_GRACE) == Evict.EVICTED) {
                        report.evicted().add(name);
                    }
                } catch (RpcException e) {
                    LOG.warning("repo cache upkeep: unused slot not deleted: " + name + ": " + e.detail());
                }
                continue;
            }
            if (interval == null) {
                continue;
            }
            switch (warm(root, slot, interval, nowSecs)) {
                case WARMED -> report.warmed().add(name);
                case FAILED -> report.warmFailed().add(name);
                default -> {}
            }
        }
        return report;
    }
}
