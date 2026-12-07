package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;

/**
 * The daemon's repository cache (intentd's {@code intent_git::repo_cache}):
 * one clone per GitHub repository at {@code <root>/.repo-cache/<owner>/<repo>}
 * (ASCII-lowercased), refreshed by fetch when older than the fresh TTL,
 * re-cloned when the refresh fails or the origin differs, and the source a
 * {@code githubUrl} workspace is hydrated from: a CoW copy when the volume
 * supports reflinks, else a plain local clone. GitHub tokens come with the
 * source-control integrations.
 */
final class RepoCache {
    private RepoCache() {}

    static final String DIR_NAME = ".repo-cache";

    private static volatile Supplier<String> githubToken;

    static void useGithubToken(Supplier<String> supplier) {
        githubToken = supplier;
    }

    /** A cache ensure event: a step, or a chunk of clone / submodule output. */
    record Event(String kind, String text) {
        static Event step(String step) {
            return new Event("step", step);
        }
    }

    // ---- paths and settings ------------------------------------------------------------------

    static Path cacheRoot(Path workspacesRoot) {
        return workspacesRoot.resolve(DIR_NAME);
    }

    /** Rust's {@code to_ascii_lowercase}. */
    static String asciiLower(String s) {
        var b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            b.append(c >= 'A' && c <= 'Z'
                    ? (char) (c + 32)
                    : c);
        }
        return b.toString();
    }

    static Path cachePath(Path cacheRoot, String owner, String repo) {
        return cacheRoot.resolve(asciiLower(owner)).resolve(asciiLower(repo));
    }

    /** {@code validate_segment}. */
    static void validateSegment(String what, String value) {
        if (value.isEmpty()
                || value.equals(".")
                || value.equals("..")
                || value.startsWith("-")
                || value.contains("/")
                || value.contains("\\")
                || value.contains("\0")) {
            throw RpcException.invalidParams("invalid params: invalid repo cache " + what + " segment: " + Toml.rustDebug(value));
        }
    }

    private static Duration envSeconds(String name, Duration fallback, boolean zeroIsDefault) {
        String raw = System.getenv(name);
        if (raw != null) {
            try {
                long secs = Long.parseUnsignedLong(SetContentRules.trimUnicode(raw));
                if (secs != 0 || !zeroIsDefault) {
                    return Duration.ofSeconds(secs);
                }
            } catch (NumberFormatException e) {
                // The default.
            }
        }
        return fallback;
    }

    static Duration cloneTimeout() {
        return envSeconds("INTENTD_CACHE_CLONE_TIMEOUT_SECS", Duration.ofSeconds(300), true);
    }

    static Duration fetchTimeout() {
        return envSeconds("INTENTD_CACHE_FETCH_TIMEOUT_SECS", Duration.ofSeconds(100), true);
    }

    static Duration freshTtl() {
        return envSeconds("INTENTD_CACHE_FRESH_TTL_SECS", Duration.ofSeconds(60), false);
    }

    private static final Map<Path, ReentrantLock> LOCKS = new ConcurrentHashMap<>();
    private static final Map<Path, Long> FRESH = new ConcurrentHashMap<>();

    /** {@code with_cache_lock_blocking}: one holder per slot. */
    static <T> T withLock(Path cachePath, Supplier<T> work) {
        ReentrantLock lock = lockFor(cachePath);
        lock.lock();
        try {
            return work.get();
        } finally {
            lock.unlock();
        }
    }

    static ReentrantLock lockFor(Path cachePath) {
        return LOCKS.computeIfAbsent(cachePath, k -> new ReentrantLock());
    }

    static void markFresh(Path p) {
        FRESH.put(p, System.nanoTime());
    }

    static boolean isFresh(Path p, Duration ttl) {
        Long at = FRESH.get(p);
        return !ttl.isZero() && at != null && System.nanoTime() - at < ttl.toNanos();
    }

    // ---- git ---------------------------------------------------------------------------------

    private static String subcommand(String[] args) {
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("-c")) {
                i++;
            } else {
                return args[i];
            }
        }
        return "";
    }

    /**
     * Split output into chunks at {@code \r} / {@code \n}, as {@code
     * drain_chunks}.
     */
    private static String drain(InputStream in, Consumer<String> onChunk) throws IOException {
        var full = new ByteArrayOutputStream();
        var pending = new ByteArrayOutputStream();
        int c;
        while ((c = in.read()) != -1) {
            full.write(c);
            if (c == '\r' || c == '\n') {
                String chunk = Utf8.lossy(pending.toByteArray());
                pending.reset();
                if (onChunk != null && !SetContentRules.trimUnicode(chunk).isEmpty()) {
                    onChunk.accept(chunk);
                }
            } else {
                pending.write(c);
            }
        }
        String rest = Utf8.lossy(pending.toByteArray());
        if (onChunk != null && !SetContentRules.trimUnicode(rest).isEmpty()) {
            onChunk.accept(rest);
        }
        return Utf8.lossy(full.toByteArray());
    }

    /**
     * {@code run_git_os_streamed}: {@code git -C dir args} in its own process
     * group, with a timeout; failures are internal errors naming the
     * subcommand.
     */
    static void runGit(Path dir, Duration timeout, Consumer<String> onChunk,
                       String... args) {
        String token = githubToken == null ? null : githubToken.get();
        var cmd = new ArrayList<String>();
        cmd.add("setsid");
        cmd.add("git");
        if (token != null && !token.isEmpty()) {
            cmd.add("-c");
            cmd.add("credential.https://github.com.helper=");
            cmd.add("-c");
            cmd.add(GitHub.TOKEN_HELPER_CONFIG);
        }
        cmd.add("-C");
        cmd.add(dir.toString());
        cmd.addAll(List.of(args));
        var pb = new ProcessBuilder(cmd);
        pb.environment().put("LC_ALL", "C");
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        if (token != null && !token.isEmpty()) {
            pb.environment().put(GitHub.TOKEN_ENV, token);
        }
        Process p;
        try {
            p = pb.start();
            p.getOutputStream().close();
        } catch (IOException e) {
            throw RpcException.internal("failed to spawn git: " + e.getMessage());
        }
        String[] err = {""};
        Thread out = Thread.ofVirtual().start(() -> {
            try (InputStream in = p.getInputStream()) {
                drain(in, onChunk);
            } catch (IOException ignored) {
                // Closed.
            }
        });
        Thread errReader = Thread.ofVirtual().start(() -> {
            try (InputStream in = p.getErrorStream()) {
                err[0] = drain(in, onChunk);
            } catch (IOException ignored) {
                // Closed.
            }
        });
        boolean finished;
        try {
            finished = p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            finished = false;
        }
        killGroup(p);
        try {
            out.join();
            errReader.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!finished) {
            throw RpcException.internal("git "
                    + subcommand(args)
                    + " timed out after "
                    + timeout.toSeconds()
                    + "s");
        }
        if (p.exitValue() != 0) {
            throw RpcException.internal("git " + subcommand(args) + " failed: " + GitCli.redactCredentials(err[0]).strip());
        }
    }

    static void killGroup(Process p) {
        try {
            new ProcessBuilder("kill", "-KILL", "--", "-" + p.pid())
                    .redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD)
                    .start()
                    .waitFor();
        } catch (IOException e) {
            // Gone.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        p.destroyForcibly();
    }

    // ---- ensure ------------------------------------------------------------------------------

    private static void emit(Consumer<Event> progress, Event e) {
        if (progress != null) {
            progress.accept(e);
        }
    }

    private static Consumer<String> chunks(Consumer<Event> progress, String kind) {
        return progress == null ? null : text -> progress.accept(new Event(kind, text));
    }

    /**
     * {@code ensure_cached_repo_with_progress}: the slot, up to date, under its
     * lock.
     */
    static Path ensure(Path cacheRoot, String url, String owner,
                       String repo, Consumer<Event> progress) {
        validateSegment("owner", owner);
        validateSegment("repo", repo);
        Path cachePath = cachePath(cacheRoot, owner, repo);
        return withLock(cachePath,
                () -> {
                    adoptCaseVariant(cacheRoot, owner, repo, cachePath);
                    ensureLocked(cachePath, url, progress, freshTtl());
                    return cachePath;
                });
    }

    private static void ensureLocked(Path cachePath, String url, Consumer<Event> progress,
            Duration ttl) {
        if (Files.exists(cachePath)) {
            if (originMatches(cachePath, url)) {
                if (isFresh(cachePath, ttl)) {
                    emit(progress, Event.step("fresh"));
                    return;
                }
                try {
                    refresh(cachePath, progress);
                    markFresh(cachePath);
                    return;
                } catch (RpcException e) {
                    System.err.println("repo cache refresh failed; deleting cache and re-cloning: " + e.detail());
                }
            }
            emit(progress, Event.step("re-clone"));
        }
        FRESH.remove(cachePath);
        RepoCacheUpkeep.clearSlotWarmState(cachePath);
        removeTree(cachePath);
        clone(url, cachePath, progress);
        markFresh(cachePath);
    }

    /**
     * {@code adopt_case_variant_cache}: move a differently-cased slot to the
     * folded path.
     */
    private static void adoptCaseVariant(Path cacheRoot, String owner, String repo,
            Path cachePath) {
        if (Files.exists(cachePath)) {
            return;
        }
        try (DirectoryStream<Path> owners = Files.newDirectoryStream(cacheRoot)) {
            for (Path ownerDir : owners) {
                String ownerName = ownerDir.getFileName().toString();
                if (!Files.isDirectory(ownerDir, LinkOption.NOFOLLOW_LINKS) || !asciiLower(ownerName).equals(asciiLower(owner))) {
                    continue;
                }
                try (DirectoryStream<Path> repos = Files.newDirectoryStream(ownerDir)) {
                    for (Path candidate : repos) {
                        String repoName = candidate.getFileName().toString();
                        if (candidate.equals(cachePath) || !Files.isDirectory(candidate, LinkOption.NOFOLLOW_LINKS) || !asciiLower(repoName).equals(asciiLower(repo))) {
                            continue;
                        }
                        try {
                            Files.createDirectories(cachePath.getParent());
                            if (Files.exists(cachePath, LinkOption.NOFOLLOW_LINKS)) {
                                return;
                            }
                            Files.move(candidate, cachePath);
                            try {
                                Files.delete(ownerDir);
                            } catch (IOException ignored) {
                                // Not empty.
                            }
                        } catch (IOException e) {
                            System.err.println("repo cache case-variant slot could not be adopted; cloning fresh: " + e.getMessage());
                        }
                        return;
                    }
                }
            }
        } catch (IOException e) {
            // No cache root yet.
        }
    }

    /**
     * {@code origin_url_matches}: equal, or the same GitHub repository
     * (case-insensitive).
     */
    static boolean originUrlMatches(String origin, String requested) {
        if (origin.equals(requested)) {
            return true;
        }
        RepoRef a = GitRemoteUrl.github(origin);
        RepoRef b = GitRemoteUrl.github(requested);
        return a != null
                && b != null
                && asciiLower(a.owner()).equals(asciiLower(b.owner()))
                && asciiLower(a.name()).equals(asciiLower(b.name()));
    }

    private static boolean originMatches(Path cachePath, String url) {
        Result r = GitCli.run(cachePath, "config", "--get", "remote.origin.url");
        return r.ok() && originUrlMatches(r.out().strip(), url);
    }

    /**
     * {@code refresh}: fetch, reset the default branch to origin, update
     * submodules, clean.
     */
    private static void refresh(Path cachePath, Consumer<Event> progress) {
        emit(progress, Event.step("fetch"));
        if (progress != null) {
            runGit(cachePath, fetchTimeout(), chunks(progress, "clone"), "fetch",
                    "--prune", "--progress", "origin");
        } else {
            runGit(cachePath, fetchTimeout(), null, "fetch", "--prune",
                    "origin");
        }
        runGit(cachePath, fetchTimeout(), null, "remote", "set-head",
                "origin", "--auto");
        Result head = GitCli.run(cachePath, "symbolic-ref", "-q", "refs/remotes/origin/HEAD");
        if (!head.ok()) {
            throw RpcException.internal("origin/HEAD is not a symbolic ref");
        }
        String target = head.out().strip();
        if (!target.startsWith("refs/remotes/origin/")) {
            throw RpcException.internal("unexpected origin/HEAD target: " + target);
        }
        String branch = target.substring("refs/remotes/origin/".length());
        String sha = GitCli.commitOf(cachePath, target);
        if (sha == null) {
            throw RpcException.internal("origin/" + branch + " has no target");
        }
        GitCli.run(cachePath, "update-ref", "-m", "repo-cache refresh", "refs/heads/" + branch,
                sha);
        GitCli.run(cachePath, "symbolic-ref", "HEAD", "refs/heads/" + branch);
        emit(progress, Event.step("reset"));
        runGit(cachePath, fetchTimeout(), null, "reset", "--hard",
                "-q", "HEAD");
        boolean submodules = Files.exists(cachePath.resolve(".gitmodules"));
        if (submodules) {
            emit(progress, Event.step("submodule-sync"));
            runGit(cachePath, fetchTimeout(), null, "submodule", "sync",
                    "--recursive");
            emit(progress, Event.step("submodule-update"));
            if (progress != null) {
                runGit(cachePath, fetchTimeout(), chunks(progress, "submodule"), "submodule",
                        "update", "--init", "--recursive", "--force", "--progress");
            } else {
                runGit(cachePath, fetchTimeout(), null, "submodule", "update",
                        "--init", "--recursive", "--force");
            }
        }
        emit(progress, Event.step("clean"));
        // A warmed slot keeps its git-ignored files: the warm script's output.
        boolean keepIgnored = RepoCacheUpkeep.slotIsWarmed(cachePath);
        runGit(cachePath, fetchTimeout(), null, "clean",
                keepIgnored ? "-ffd" : "-ffdx");
        if (submodules) {
            runGit(
                    cachePath,
                    fetchTimeout(),
                    null,
                    "submodule",
                    "foreach",
                    "--recursive",
                    "git",
                    "clean",
                    keepIgnored ? "-fd" : "-fdx");
        }
        pruneStaleModules(cachePath);
    }

    /**
     * {@code clone}: {@code git clone --recurse-submodules} into the slot; a
     * failure removes it.
     */
    static void clone(String url, Path cachePath, Consumer<Event> progress) {
        try {
            Files.createDirectories(cachePath.getParent());
        } catch (IOException e) {
            throw RpcException.internal("failed to create cache dir: " + FileService.ioText(e));
        }
        var args = new ArrayList<>(List.of("clone", "--recurse-submodules"));
        if (progress != null) {
            args.add("--progress");
        }
        args.addAll(List.of("--", url,
                cachePath.getFileName().toString()));
        try {
            runGit(cachePath.getParent(), cloneTimeout(), chunks(progress, "clone"),
                    args.toArray(String[]::new));
        } catch (RpcException e) {
            removeTree(cachePath);
            throw e;
        }
    }

    static void removeTree(Path dir) {
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException e) {
            throw RpcException.internal("failed to remove repo cache dir: " + FileService.ioText(e));
        }
    }

    // ---- submodule module dirs ---------------------------------------------------------------

    /** {@code safe_rel_path}: only normal components; null otherwise. */
    static Path safeRelPath(String s) {
        if (s.isEmpty() || s.startsWith("/")) {
            return null;
        }
        var parts = new ArrayList<String>();
        for (String part : s.split("/")) {
            if (part.isEmpty() || part.equals(".")) {
                continue;
            }
            if (part.equals("..")) {
                return null;
            }
            parts.add(part);
        }
        return parts.isEmpty() ? null : Path.of(parts.getFirst(),
                parts.subList(1, parts.size()).toArray(String[]::new));
    }

    /**
     * Module name → nested liveness (null: not walked); the whole result null
     * when unreadable.
     */
    record Liveness(Map<Path, Liveness> modules) {}

    static Liveness moduleLiveness(Path root, boolean recurseNested) {
        Path gitmodules = root.resolve(".gitmodules");
        if (!Files.exists(gitmodules)) {
            return new Liveness(new TreeMap<>());
        }
        Result r = GitCli.run(root, "config", "-z", "-f", ".gitmodules", "--get-regexp",
                "^submodule\\..*\\.path$");
        if (!r.ok() && r.exit() != 1) {
            throw RpcException.internal(r.err().strip());
        }
        var modules = new TreeMap<Path, Liveness>();
        for (String rec : r.out().split("\0")) {
            int nl = rec.indexOf('\n');
            if (nl < 0) {
                continue;
            }
            String key = rec.substring(0, nl);
            String module = key.substring("submodule.".length(), key.length() - ".path".length());
            Path moduleDir = safeRelPath(module);
            Path worktreeRel = safeRelPath(rec.substring(nl + 1));
            if (moduleDir == null || worktreeRel == null) {
                return null;
            }
            Path worktree = root.resolve(worktreeRel);
            Liveness nested = recurseNested && Files.isDirectory(worktree)
                    ? moduleLiveness(worktree, true)
                    : null;
            modules.put(moduleDir, nested);
        }
        return new Liveness(modules);
    }

    /**
     * {@code prune_stale_modules}: drop {@code .git/modules} dirs no live
     * submodule owns.
     */
    static void pruneStaleModules(Path repo) {
        Path modulesDir = repo.resolve(".git").resolve("modules");
        if (!Files.isDirectory(modulesDir)) {
            return;
        }
        Liveness live = moduleLiveness(repo, true);
        if (live != null) {
            try {
                pruneModulesSubdir(modulesDir, Path.of(""), live);
            } catch (IOException e) {
                throw RpcException.internal("cannot prune stale module dirs: " + FileService.ioText(e));
            }
        }
    }

    private static boolean anyUnder(Liveness live, Path rel) {
        return live.modules()
                   .keySet()
                   .stream()
                   .anyMatch(m -> m.startsWith(rel));
    }

    private static void pruneModulesSubdir(Path fsDir, Path rel, Liveness live) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(fsDir)) {
            for (Path entry : entries) {
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                Path childRel = rel.resolve(entry.getFileName().toString());
                if (live.modules().containsKey(childRel)) {
                    Liveness nested = live.modules().get(childRel);
                    if (nested != null && Files.isDirectory(entry.resolve("modules"))) {
                        pruneModulesSubdir(entry.resolve("modules"), Path.of(""), nested);
                    }
                } else if (anyUnder(live, childRel)) {
                    pruneModulesSubdir(entry, childRel, live);
                } else {
                    removeTree(entry);
                }
            }
        }
    }

    private static void copyEntry(Path from, Path to) throws IOException {
        if (Files.isSymbolicLink(from)) {
            Files.createSymbolicLink(to, Files.readSymbolicLink(from));
        } else {
            Files.copy(from, to, StandardCopyOption.COPY_ATTRIBUTES);
        }
    }

    private static void copyDirRecursive(Path src, Path dst) throws IOException {
        Files.createDirectories(dst);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(src)) {
            for (Path e : entries) {
                Path to = dst.resolve(e.getFileName().toString());
                if (Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                    copyDirRecursive(e, to);
                } else {
                    copyEntry(e, to);
                }
            }
        }
    }

    private static void copyModulesSubdir(Path src, Path dst, Path rel,
            Liveness live)
            throws IOException {
        Files.createDirectories(dst);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(src)) {
            for (Path e : entries) {
                Path to = dst.resolve(e.getFileName().toString());
                if (!Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                    copyEntry(e, to);
                    continue;
                }
                Path childRel = rel.resolve(e.getFileName().toString());
                if (live.modules().containsKey(childRel)) {
                    Liveness nested = live.modules().get(childRel);
                    if (nested != null) {
                        copyModuleDir(e, to, nested);
                    } else {
                        copyDirRecursive(e, to);
                    }
                } else if (anyUnder(live, childRel)) {
                    copyModulesSubdir(e, to, childRel, live);
                }
            }
        }
    }

    private static void copyModuleDir(Path src, Path dst, Liveness nested) throws IOException {
        Files.createDirectories(dst);
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(src)) {
            for (Path e : entries) {
                Path to = dst.resolve(e.getFileName().toString());
                boolean dir = Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS);
                if (dir && e.getFileName()
                            .toString()
                            .equals("modules")) {
                    copyModulesSubdir(e, to, Path.of(""), nested);
                } else if (dir) {
                    copyDirRecursive(e, to);
                } else {
                    copyEntry(e, to);
                }
            }
        }
    }

    /**
     * {@code update_checkout_submodules_streamed}: from the copied module dirs,
     * no network.
     */
    static void updateCheckoutSubmodules(Path checkout, Consumer<String> onChunk) {
        if (onChunk != null) {
            runGit(
                    checkout,
                    fetchTimeout(),
                    onChunk,
                    "-c",
                    "protocol.allow=never",
                    "submodule",
                    "update",
                    "--init",
                    "--recursive",
                    "--force",
                    "--no-fetch",
                    "--progress");
        } else {
            runGit(
                    checkout,
                    fetchTimeout(),
                    null,
                    "-c",
                    "protocol.allow=never",
                    "submodule",
                    "update",
                    "--init",
                    "--recursive",
                    "--force",
                    "--no-fetch");
        }
    }

    static void syncSubmoduleUrls(Path checkout) {
        runGit(checkout, fetchTimeout(), null, "submodule", "sync",
                "--recursive");
    }

    /** {@code hydrate_submodules_from_cache}. */
    private static void hydrateSubmodules(Path cache, Path checkout, Consumer<String> onChunk) {
        if (!Files.exists(checkout.resolve(".gitmodules"))) {
            return;
        }
        Path src = cache.resolve(".git").resolve("modules");
        Path dst = checkout.resolve(".git").resolve("modules");
        if (Files.isDirectory(src) && !Files.exists(dst)) {
            try {
                Liveness live = moduleLiveness(checkout, false);
                if (live != null) {
                    copyModulesSubdir(src, dst, Path.of(""), live);
                } else {
                    copyDirRecursive(src, dst);
                }
            } catch (IOException e) {
                throw RpcException.internal("cannot copy submodule git dirs from the cache: " + FileService.ioText(e));
            }
        }
        updateCheckoutSubmodules(checkout, onChunk);
        pruneStaleModules(checkout);
        syncSubmoduleUrls(checkout);
    }

    // ---- hydration ---------------------------------------------------------------------------

    /**
     * {@code checkout_in_clone}: the branch (existing, else from the remote
     * tip, else at the base) checked out with a hard reset; returns its tip.
     */
    static String checkoutInClone(Path checkout, String branch, String baseRef,
            String remote, boolean fastStat) {
        String base;
        if (baseRef != null && !baseRef.isEmpty()) {
            base = null;
            for (String spec : List.of("refs/remotes/" + remote + "/" + baseRef, "refs/heads/" + baseRef, baseRef)) {
                base = GitCli.commitOf(checkout, spec);
                if (base != null) {
                    break;
                }
            }
            if (base == null) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: cannot resolve base ref '" + baseRef + "'",
                        GitCli.ordered("code", "base-ref-unresolvable", "baseRef", baseRef));
            }
        } else {
            base = GitCli.commitOf(checkout, "HEAD");
            if (base == null) {
                throw RpcException.internal("reference 'HEAD' not found");
            }
        }
        if (GitCli.commitOf(checkout, "refs/heads/" + branch) == null) {
            String remoteTip = GitCli.commitOf(checkout, "refs/remotes/" + remote + "/" + branch);
            Result made = GitCli.run(checkout, "branch", "--no-track", branch,
                    remoteTip != null ? remoteTip : base);
            if (!made.ok()) {
                throw RpcException.internal(made.err().strip());
            }
            if (remoteTip != null) {
                GitCli.run(checkout, "branch", "--set-upstream-to=" + remote + "/" + branch, branch);
            }
        }
        String sha = GitCli.commitOf(checkout, "refs/heads/" + branch);
        GitCli.run(checkout, "symbolic-ref", "HEAD", "refs/heads/" + branch);
        Result reset = fastStat ? GitCli.run(
                checkout,
                "-c",
                "core.checkstat=minimal",
                "-c",
                "core.trustctime=false",
                "-c",
                "submodule.recurse=false",
                "reset",
                "--hard",
                "--quiet",
                sha)
                : GitCli.run(checkout, "reset", "--hard", "--quiet", sha);
        if (!reset.ok() && fastStat) {
            reset = GitCli.run(checkout, "reset", "--hard", "--quiet", sha);
        }
        if (!reset.ok()) {
            throw RpcException.internal("git reset --hard failed: " + reset.err().strip());
        }
        return sha;
    }

    /**
     * {@code provision_direct_checkout_with_progress}: a local clone of the
     * cache, the branch checked out, origin pointed at {@code originUrl}, then
     * submodules from the cache (a submodule failure leaves them unpopulated).
     */
    static String provisionDirect(Path cache, Path checkout, String originUrl,
            String branch, String baseRef, Consumer<String> onSubmoduleChunk) {
        try {
            Files.createDirectories(checkout.getParent());
        } catch (IOException e) {
            throw RpcException.internal("cannot create checkout parent dir: " + FileService.ioText(e));
        }
        runGit(
                checkout.getParent(),
                cloneTimeout(),
                null,
                "clone",
                "--",
                cache.toString(),
                checkout.getFileName().toString());
        String sha;
        try {
            runGit(checkout, fetchTimeout(), null, "fetch", "--no-prune",
                    "origin", "+refs/remotes/origin/*:refs/remotes/origin/*");
            String sourceTip = GitCli.commitOf(cache, "refs/heads/" + branch);
            if (sourceTip != null && GitCli.commitOf(checkout, "refs/heads/" + branch) == null) {
                GitCli.run(checkout, "branch", "--no-track", branch, sourceTip);
                GitCli.run(checkout, "branch", "--set-upstream-to=origin/" + branch, branch);
            }
            sha = checkoutInClone(checkout, branch, baseRef, "origin", false);
            Result set = GitCli.run(checkout, "remote", "set-url", "origin", originUrl);
            if (!set.ok()) {
                throw RpcException.internal(set.err().strip());
            }
        } catch (RpcException e) {
            removeTree(checkout);
            throw e;
        }
        try {
            hydrateSubmodules(cache, checkout, onSubmoduleChunk);
        } catch (RpcException e) {
            System.err.println("provision_direct_checkout: submodule population failed: " + e.detail());
        }
        return sha;
    }

    /** {@code cow_probe}: can {@code src}'s volume reflink into {@code dst}'s? */
    static boolean cowSupported(Path srcDir, Path dstDir) {
        Path a = srcDir.resolve(".cow_probe_temp");
        Path b = dstDir.resolve(".cow_probe_temp");
        try {
            Files.deleteIfExists(a);
            Files.deleteIfExists(b);
            Files.writeString(a, "probe");
            return new ProcessBuilder("cp", "--reflink=always", a.toString(), b.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD)
                    .start()
                    .waitFor()
                    == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            try {
                Files.deleteIfExists(a);
                Files.deleteIfExists(b);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    /**
     * {@code provision_cow_checkout}: a reflink copy of the cache (modes kept;
     * intentd's Linux clone creates files without their permission bits), its
     * worktree registrations dropped, the branch checked out with a
     * stat-trusting reset, submodules updated. Returns null when the copy is
     * unsupported (the caller provisions a direct clone instead).
     */
    static String provisionCow(Path cache, Path checkout, String branch,
            String baseRef) {
        Path source;
        try {
            source = cache.toRealPath();
        } catch (IOException e) {
            throw RpcException.invalidParams("invalid input: cannot canonicalize repository path " + cache + ": " + FileService.ioText(e));
        }
        if (Files.isRegularFile(source.resolve(".git"))) {
            return null;
        }
        try {
            Files.createDirectories(checkout.getParent());
            Process cp = new ProcessBuilder("cp", "-a", "--reflink=always", source.toString(), checkout.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(Redirect.DISCARD)
                    .start();
            if (cp.waitFor() != 0) {
                removeTree(checkout);
                return null;
            }
        } catch (IOException e) {
            removeTree(checkout);
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            removeTree(checkout);
            return null;
        }
        try {
            removeTree(checkout.resolve(".git").resolve("worktrees"));
            String sha = checkoutInClone(checkout, branch, baseRef, "origin", true);
            if (Files.exists(checkout.resolve(".gitmodules"))) {
                try {
                    updateCheckoutSubmodules(checkout, null);
                    pruneStaleModules(checkout);
                    syncSubmoduleUrls(checkout);
                } catch (RpcException e) {
                    System.err.println("provision_cow_checkout: submodule sync failed: " + e.detail());
                }
            }
            return sha;
        } catch (RpcException e) {
            removeTree(checkout);
            throw e;
        }
    }
}
