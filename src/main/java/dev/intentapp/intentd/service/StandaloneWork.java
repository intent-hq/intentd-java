package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Work that exists only inside a standalone ({@code cow} / {@code direct})
 * checkout's folder, ported from intentd's {@code intent_git::standalone_work}
 * (with git commands for libgit2): every repository under the folder — the
 * checkout, populated submodules, nested clones, linked worktrees and bare
 * repositories, plus {@code .git/modules/*} — blocks a purge on uncommitted or
 * untracked changes, a commit no {@code refs/remotes/*} ref reaches (a merged
 * PR head covering HEAD lifts HEAD's commits), a stash, or a linked worktree
 * outside the folder. The walk skips symlinks, {@code .git}, {@code
 * node_modules} and {@code CACHEDIR.TAG} folders; anything unreadable is an
 * error (the caller blocks).
 */
final class StandaloneWork {
    private StandaloneWork() {}

    static final int MAX_SCAN_ENTRIES = 5_000_000;

    enum Kind {
        UNCOMMITTED("uncommitted changes"),
        UNPUSHED("unpushed commits"),
        STASH("a stash"),
        EXTERNAL_WORKTREE("a linked worktree outside the folder");

        final String text;

        Kind(String text) {
            this.text = text;
        }
    }

    record Work(Kind kind, Path repo) {}

    private static RpcException error(String message) {
        return RpcException.internal(message);
    }

    private static Result git(Path dir, String... args) {
        return GitCli.run(dir, args);
    }

    /** {@code standalone_work}: null when nothing would be lost. */
    static Work scan(Path scanRoot, List<String> mergedHeads) {
        if (!Files.exists(scanRoot, LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        Path root;
        try {
            root = scanRoot.toRealPath();
        } catch (IOException e) {
            throw error("cannot read " + scanRoot + ": " + e.getMessage());
        }
        var stack = new ArrayDeque<Path>();
        stack.push(root);
        long visited = 0;
        while (!stack.isEmpty()) {
            Path dir = stack.pop();
            var subdirs = new ArrayList<Path>();
            boolean hasGit = false;
            boolean cacheTag = false;
            boolean headFile = false;
            boolean objectsDir = false;
            boolean refsDir = false;
            try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
                for (Path entry : entries) {
                    if (++visited > MAX_SCAN_ENTRIES) {
                        throw error(root + " holds more than " + MAX_SCAN_ENTRIES + " entries");
                    }
                    String name = entry.getFileName().toString();
                    boolean isDir = Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS);
                    boolean isFile = Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS);
                    switch (name) {
                        case ".git" -> {
                            hasGit = true;
                            continue;
                        }
                        case "node_modules" -> {
                            continue;
                        }
                        case "CACHEDIR.TAG" -> cacheTag |= isFile;
                        case "HEAD" -> headFile |= isFile;
                        case "objects" -> objectsDir |= isDir;
                        case "refs" -> refsDir |= isDir;
                        default -> {}
                    }
                    if (isDir) {
                        subdirs.add(entry);
                    }
                }
            } catch (IOException e) {
                throw error("cannot read " + dir + ": " + e.getMessage());
            }
            if (cacheTag) {
                continue;
            }
            if (hasGit) {
                Work w = evaluateRepo(dir, root, mergedHeads, false);
                if (w != null) {
                    return w;
                }
            } else if (headFile && objectsDir && refsDir) {
                Work w = evaluateRepo(dir, root, mergedHeads, true);
                if (w != null) {
                    return w;
                }
                continue;
            }
            for (Path s : subdirs) {
                stack.push(s);
            }
        }
        return null;
    }

    private static void open(Path dir) {
        var r = git(dir, "rev-parse", "--git-dir");
        if (!r.ok()) {
            throw error(dir + ": " + r.err().strip());
        }
    }

    private static boolean isBareRepo(Path dir) {
        var r = git(dir, "rev-parse", "--is-bare-repository");
        return r.ok() && r.out()
                          .strip()
                          .equals("true");
    }

    private static Work evaluateRepo(Path dir, Path root, List<String> mergedHeads,
            boolean bare) {
        open(dir);
        boolean repoBare = bare || isBareRepo(dir);
        if (!repoBare && hasUncommitted(dir)) {
            return new Work(Kind.UNCOMMITTED, dir);
        }
        if (hasStash(dir)) {
            return new Work(Kind.STASH, dir);
        }
        if (hasUnpushed(dir, mergedHeads, repoBare)) {
            return new Work(Kind.UNPUSHED, dir);
        }
        if (hasExternalWorktree(dir, root)) {
            return new Work(Kind.EXTERNAL_WORKTREE, dir);
        }
        if (!bare) {
            var common = git(dir, "rev-parse", "--path-format=absolute", "--git-common-dir");
            if (common.ok()) {
                Path modules = Path.of(common.out().strip()).resolve("modules");
                try {
                    if (Files.isDirectory(modules) && modules.toRealPath().startsWith(root)) {
                        return evaluateModuleGitdirs(modules, root, mergedHeads);
                    }
                } catch (IOException e) {
                    // not canonicalizable: skipped, as intentd
                }
            }
        }
        return null;
    }

    private static Work evaluateModuleGitdirs(Path dir, Path root, List<String> mergedHeads) {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path path : entries) {
                if (!Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                boolean gitdir = Files.isRegularFile(path.resolve("HEAD")) && Files.isDirectory(path.resolve("objects")) && Files.isDirectory(path.resolve("refs"));
                if (!gitdir) {
                    Work w = evaluateModuleGitdirs(path, root, mergedHeads);
                    if (w != null) {
                        return w;
                    }
                    continue;
                }
                open(path);
                Kind kind = hasStash(path)
                        ? Kind.STASH
                        : hasUnpushed(path, mergedHeads, true)
                                ? Kind.UNPUSHED
                                : hasExternalWorktree(path, root) ? Kind.EXTERNAL_WORKTREE : null;
                if (kind != null) {
                    return new Work(kind, path);
                }
                Path nested = path.resolve("modules");
                if (Files.isDirectory(nested)) {
                    Work w = evaluateModuleGitdirs(nested, root, mergedHeads);
                    if (w != null) {
                        return w;
                    }
                }
            }
        } catch (IOException e) {
            throw error("cannot read " + dir + ": " + e.getMessage());
        }
        return null;
    }

    private static boolean hasStash(Path dir) {
        return git(dir, "rev-parse", "--verify", "-q", "refs/stash").ok();
    }

    /** Submodule paths: .gitmodules entries and index gitlinks. */
    private static Set<String> submodules(Path dir) {
        var out = new HashSet<String>();
        var cfg = git(dir, "config", "-f", ".gitmodules", "--get-regexp", "^submodule\\..*\\.path$");
        if (cfg.ok()) {
            for (String line : cfg.out().split("\n")) {
                int sp = line.indexOf(' ');
                if (sp > 0) {
                    out.add(line.substring(sp + 1));
                }
            }
        }
        var ls = git(dir, "ls-files", "-s", "-z");
        if (ls.ok()) {
            for (String e : ls.out().split("\0")) {
                if (e.startsWith("160000 ")) {
                    int tab = e.indexOf('\t');
                    if (tab > 0) {
                        out.add(e.substring(tab + 1));
                    }
                }
            }
        }
        return out;
    }

    /** {@code has_uncommitted}: status entries other than safe gitlink moves. */
    private static boolean hasUncommitted(Path dir) {
        var st = git(dir, "status", "--porcelain=v1", "-z", "--untracked-files=normal", "--ignore-submodules=none");
        if (!st.ok()) {
            throw error(dir + ": " + st.err().strip());
        }
        if (st.out().isEmpty()) {
            return false;
        }
        Set<String> subs = submodules(dir);
        String[] parts = st.out().split("\0");
        for (int i = 0; i < parts.length; i++) {
            String e = parts[i];
            if (e.length() < 4) {
                continue;
            }
            char x = e.charAt(0);
            String path = e.substring(3);
            if (x == 'R' || x == 'C') {
                i++;
            }
            path = path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
            if (subs.contains(path) && gitlinkIsSafe(dir, path)) {
                continue;
            }
            return true;
        }
        return false;
    }

    private static String rev(Path dir, String spec) {
        var r = git(dir, "rev-parse", "--verify", "-q", spec);
        return r.ok() ? r.out().strip() : null;
    }

    /** {@code gitlink_is_safe}. */
    private static boolean gitlinkIsSafe(Path dir, String path) {
        Path sub = dir.resolve(path);
        if (!Files.exists(sub.resolve(".git"))) {
            return false;
        }
        if (!git(sub, "rev-parse", "--git-dir").ok()) {
            return false;
        }
        var ls = git(dir, "ls-files", "-s", "--", path);
        String staged = null;
        if (ls.ok()) {
            for (String line : ls.out().split("\n")) {
                String[] f = line.split("\\s+");
                if (f.length >= 3 && f[2].equals("0")) {
                    staged = f[1];
                }
            }
        }
        String committed = rev(dir, "HEAD:" + path);
        if (staged != null && !staged.equals(committed)) {
            if (!git(sub, "cat-file", "-e", staged + "^{commit}").ok()) {
                return false;
            }
            return countUnreached(sub, List.of(staged), List.of()) == 0;
        }
        return true;
    }

    /** Remote-tracking commits (dangling refs skipped). */
    private static List<String> remoteCommits(Path dir) {
        var out = new ArrayList<String>();
        var r = git(dir, "for-each-ref", "--format=%(refname)", "refs/remotes/");
        if (!r.ok()) {
            throw error(dir + ": " + r.err().strip());
        }
        for (String name : r.out().split("\n")) {
            if (name.isBlank()) {
                continue;
            }
            String c = rev(dir, name + "^{commit}");
            if (c != null) {
                out.add(c);
            }
        }
        return out;
    }

    /**
     * {@code count_unreached}: 1 when a commit of tips is hidden by no remote
     * ref.
     */
    private static int countUnreached(Path dir, List<String> tips, List<String> alsoHide) {
        if (tips.isEmpty()) {
            return 0;
        }
        var args = new ArrayList<String>(List.of("rev-list", "-n", "1"));
        args.addAll(tips);
        args.add("--not");
        args.addAll(remoteCommits(dir));
        args.addAll(alsoHide);
        args.add("--");
        var r = git(dir, args.toArray(String[]::new));
        if (!r.ok()) {
            throw error(dir + ": " + r.err().strip());
        }
        return r.out().isBlank() ? 0 : 1;
    }

    /** {@code has_unpushed}. */
    private static boolean hasUnpushed(Path dir, List<String> mergedHeads, boolean bare) {
        String head = rev(dir, "HEAD^{commit}");
        var tips = new ArrayList<String>();
        if (head != null) {
            tips.add(head);
        }
        var refs = git(dir, "for-each-ref", "--format=%(refname)");
        if (!refs.ok()) {
            throw error(dir + ": " + refs.err().strip());
        }
        for (String name : refs.out().split("\n")) {
            if (name.isBlank() || name.startsWith("refs/remotes/") || name.equals("refs/stash")) {
                continue;
            }
            String c = rev(dir, name + "^{commit}");
            if (c != null) {
                tips.add(c);
            } else if (name.startsWith("refs/heads/")) {
                throw error(dir + ": the branch " + name + " does not resolve to a commit");
            }
        }
        if (countUnreached(dir, tips, List.of()) == 0) {
            return false;
        }
        if (!bare
                && head != null
                && !mergedHeads.isEmpty()
                && headReachedBy(dir, head, mergedHeads)) {
            return countUnreached(dir, tips, List.of(head)) > 0;
        }
        return true;
    }

    /**
     * {@code head_reached_by}: a full-length merged head that is HEAD or
     * descends from it.
     */
    static boolean headReachedBy(Path dir, String head, List<String> heads) {
        for (String raw : heads) {
            String c = raw.strip();
            if (!(c.length() == 40 || c.length() == 64) || !c.chars().allMatch(ch -> Character.digit(ch, 16) >= 0)) {
                continue;
            }
            if (!git(dir, "cat-file", "-e", c + "^{commit}").ok()) {
                continue;
            }
            if (c.equalsIgnoreCase(head) || git(dir, "merge-base", "--is-ancestor", head, c).ok()) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code has_external_worktree}: a linked worktree whose existing folder is
     * outside root.
     */
    private static boolean hasExternalWorktree(Path dir, Path root) {
        var r = git(dir, "worktree", "list", "--porcelain");
        if (!r.ok()) {
            return false;
        }
        boolean first = true;
        for (String block : r.out().split("\n\n")) {
            for (String line : block.split("\n")) {
                if (!line.startsWith("worktree ")) {
                    continue;
                }
                if (first) {
                    first = false;
                    continue;
                }
                try {
                    Path p = Path.of(line.substring("worktree ".length())).toRealPath();
                    if (!p.startsWith(root)) {
                        return true;
                    }
                } catch (IOException e) {
                    // missing worktree folder: nothing to orphan
                }
            }
        }
        return false;
    }
}
