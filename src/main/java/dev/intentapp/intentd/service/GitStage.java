package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * {@code git.stage} / {@code git.unstage} / {@code git.discard}, ported from
 * intentd's {@code intent_git::stage} on the git command line. Every batch is
 * validated before the index changes, and a stage writes the index once.
 */
final class GitStage {
    private GitStage() {}

    static final String STAGE_ALL_MSG = "Staging all files is not allowed. Please specify individual file paths to stage. Use git_status to see which files you have modified, then stage only those specific files.";
    static final String NO_PATHS_MSG = "No file paths provided. Please specify at least one file path to stage.";
    static final String DISCARD_ALL_MSG = "Discarding all files is not allowed. Please specify individual file paths to discard.";
    static final String NO_DISCARD_PATHS_MSG = "No file paths provided. Please specify at least one file path to discard.";

    // ---- params ------------------------------------------------------------------------------

    private static boolean isAll(String s) {
        return s.equals(".") || s.equals("*") || s.contains("--all");
    }

    /**
     * {@code parse_stage_paths} / {@code parse_discard_paths}: CSV string or
     * array, trimmed, non-empty.
     */
    static List<String> parsePaths(Object paths, String allMsg, String noneMsg) {
        if (paths instanceof String s && isAll(s)) {
            throw RpcException.internal(allMsg);
        }
        var list = new ArrayList<String>();
        if (paths instanceof List<?> items) {
            for (Object item : items) {
                if (item instanceof String s && !s.strip().isEmpty()) {
                    list.add(s.strip());
                }
            }
        } else if (paths instanceof String s) {
            for (String part : s.split(",", -1)) {
                if (!part.strip().isEmpty()) {
                    list.add(part.strip());
                }
            }
        }
        for (String p : list) {
            if (isAll(p)) {
                throw RpcException.internal(allMsg);
            }
        }
        if (list.isEmpty()) {
            throw RpcException.internal(noneMsg);
        }
        return list;
    }

    // ---- paths -------------------------------------------------------------------------------

    /** {@code Path::components} without {@code .}, joined. */
    static String dropCurdir(String p) {
        var out = new ArrayList<String>();
        boolean abs = p.startsWith("/");
        for (String part : p.split("/", -1)) {
            if (part.isEmpty() || part.equals(".")) {
                continue;
            }
            out.add(part);
        }
        return (abs ? "/" : "") + String.join("/", out);
    }

    /**
     * Component-wise {@code strip_prefix} (no {@code ..} resolution, unlike
     * {@code relativize}), or null.
     */
    static String stripPrefix(String path, Path prefix) {
        List<String> rest = stripComponents(path, prefix.toString(), false);
        return rest == null ? null : String.join("/", rest);
    }

    static String normalizeRel(Path workdir, String raw) {
        if (raw.startsWith("/")) {
            String rel = stripPrefix(raw, workdir);
            return rel != null ? rel : dropCurdir(raw);
        }
        return dropCurdir(raw);
    }

    static String normalizeStageRel(Path workdir, Path requested, String raw) {
        if (raw.startsWith("/")) {
            String rel = stripPrefix(raw, workdir);
            if (rel == null) {
                rel = stripPrefix(raw, requested);
            }
            if (rel == null) {
                try {
                    rel = stripPrefix(Path.of(raw)
                            .toRealPath()
                            .toString(),
                            workdir.toRealPath());
                } catch (IOException e) {
                    rel = null;
                }
            }
            if (rel != null) {
                return rel;
            }
        }
        return normalizeRel(workdir, raw);
    }

    /** {@code is_safe_rel}. */
    static boolean isSafeRel(Path workdir, String rel) {
        if (rel.isEmpty() || rel.equals(".") || rel.startsWith("/")) {
            return false;
        }
        for (String part : rel.split("/", -1)) {
            if (part.equals("..")) {
                return false;
            }
        }
        Path full = workdir.resolve(rel).normalize();
        return full.startsWith(workdir) && !full.equals(workdir);
    }

    // ---- index -------------------------------------------------------------------------------

    /** Stage-0 index entries: path → mode. */
    static Map<String, String> index(Path repo) {
        Result r = GitCli.run(repo, "ls-files", "-s", "-z");
        var m = new HashMap<String, String>();
        for (String rec : r.out().split("\0")) {
            if (rec.isEmpty()) {
                continue;
            }
            int tab = rec.indexOf('\t');
            String[] meta = rec.substring(0, tab).split(" ");
            if (meta[2].equals("0")) {
                m.put(rec.substring(tab + 1), meta[0]);
            }
        }
        return m;
    }

    /**
     * {@code submodule_paths}: gitlinks in HEAD and the index, plus {@code
     * .gitmodules} paths.
     */
    static TreeSet<String> submodulePaths(Path repo, Map<String, String> index) {
        var paths = new TreeSet<String>();
        Result head = GitCli.run(repo, "ls-tree", "-r", "-z", "HEAD");
        if (head.ok()) {
            for (String rec : head.out().split("\0")) {
                if (rec.startsWith("160000 ")) {
                    paths.add(rec.substring(rec.indexOf('\t') + 1));
                }
            }
        }
        index.forEach((path, mode) -> {
            if (mode.equals("160000")) {
                paths.add(path);
            }
        });
        if (Files.isRegularFile(repo.resolve(".gitmodules"))) {
            Result mods = GitCli.run(repo, "config", "-f", ".gitmodules", "-z", "--get-regexp",
                    "^submodule\\..*\\.path$");
            for (String rec : mods.out().split("\0")) {
                int nl = rec.indexOf('\n');
                if (nl > 0) {
                    paths.add(rec.substring(nl + 1));
                }
            }
        }
        return paths;
    }

    static boolean ignoresCase(Path repo) {
        Result r = GitCli.run(repo, "config", "--bool", "core.ignorecase");
        return r.ok() && r.out()
                          .strip()
                          .equals("true");
    }

    private static List<String> components(String p) {
        var out = new ArrayList<String>();
        for (String part : p.split("/", -1)) {
            if (!part.isEmpty() && !part.equals(".")) {
                out.add(part);
            }
        }
        return out;
    }

    /** {@code strip_prefix_components}: the rest after {@code prefix}, or null. */
    private static List<String> stripComponents(String target, String prefix, boolean ignoreCase) {
        List<String> t = components(target);
        List<String> w = components(prefix);
        if (w.size() > t.size()) {
            return null;
        }
        for (int i = 0; i < w.size(); i++) {
            boolean eq = ignoreCase ? SearchService.lower(w.get(i)).equals(SearchService.lower(t.get(i))) : w.get(i).equals(t.get(i));
            if (!eq) {
                return null;
            }
        }
        return t.subList(w.size(), t.size());
    }

    static String submoduleContaining(TreeSet<String> submodules, String rel, boolean ignoreCase) {
        for (String sm : submodules) {
            List<String> rest = stripComponents(rel, sm, ignoreCase);
            if (rest != null && !rest.isEmpty()) {
                return sm;
            }
        }
        return null;
    }

    static boolean isSubmodulePath(TreeSet<String> submodules, String rel, boolean ignoreCase) {
        return submodules.stream().anyMatch(sm -> {
            List<String> rest = stripComponents(rel, sm, ignoreCase);
            return rest != null && rest.isEmpty();
        });
    }

    /** {@code to_repo_relative}. */
    static String toRepoRelative(Path workdir, String raw, boolean ignoreCase) {
        if (!raw.startsWith("/")) {
            return raw;
        }
        List<String> rest = stripComponents(raw, workdir.toString(), ignoreCase);
        if (rest != null) {
            return String.join("/", rest);
        }
        try {
            Path w = workdir.toRealPath();
            Path p = Path.of(raw);
            Path full;
            try {
                full = p.toRealPath();
            } catch (IOException e) {
                full = p.getParent() == null || p.getFileName() == null
                        ? null
                        : p.getParent()
                           .toRealPath()
                           .resolve(p.getFileName());
            }
            if (full != null) {
                rest = stripComponents(full.toString(), w.toString(), ignoreCase);
                if (rest != null) {
                    return String.join("/", rest);
                }
            }
        } catch (IOException ignored) {
            // Fall through.
        }
        return raw;
    }

    static String submoduleExact(TreeSet<String> submodules, String relPath, boolean ignoreCase) {
        for (String sm : submodules) {
            List<String> rest = stripComponents(relPath, sm, ignoreCase);
            if (rest != null && rest.isEmpty()) {
                return sm;
            }
        }
        return null;
    }

    static String nestedRepositoryContaining(Path workdir, String rel) {
        if (rel == null
                || rel.isEmpty()
                || rel.startsWith("/")
                || rel.startsWith("\\")) {
            return null;
        }
        String[] rawParts = rel.replace('\\', '/').split("/");
        var parts = new ArrayList<String>(rawParts.length);
        for (String part : rawParts) {
            if (part.isEmpty() || ".".equals(part)) {
                continue;
            }
            if ("..".equals(part)) {
                return null;
            }
            parts.add(part);
        }
        if (parts.size() < 2) {
            return null;
        }
        String owner = null;
        var prefix = new StringBuilder();
        Path cur = workdir;
        for (int i = 0; i < parts.size() - 1; i++) {
            String part = parts.get(i);
            cur = cur.resolve(part);
            if (prefix.length() > 0) {
                prefix.append('/');
            }
            prefix.append(part);
            if (Files.exists(cur.resolve(".git"), LinkOption.NOFOLLOW_LINKS)) {
                owner = prefix.toString();
            }
        }
        return owner;
    }

    static void rejectSubmoduleInternal(Path workdir, TreeSet<String> submodules, boolean ignoreCase,
            List<String> paths) {
        for (String raw : paths) {
            String rel = toRepoRelative(workdir, raw, ignoreCase);
            if (!submodules.isEmpty()) {
                String sm = submoduleContaining(submodules, rel, ignoreCase);
                if (sm != null) {
                    throw RpcException.internal("fatal: Pathspec '" + raw + "' is in submodule '" + sm + "'");
                }
            }
            String nested = nestedRepositoryContaining(workdir, rel);
            if (nested != null) {
                throw RpcException.internal("fatal: Pathspec '" + raw + "' belongs to another git repository at '" + nested + "'");
            }
        }
    }

    /**
     * Refuse explicit {@code git.agentCommit} files that name a registered git
     * root, an unregistered submodule gitlink, a path inside a submodule (#4125),
     * or a path inside an unregistered nested repository (#4633).
     */
    static void rejectAgentCommitPaths(Path workdir, TreeSet<String> submodules, boolean ignoreCase,
            List<String> paths, List<Map<String, Object>> otherRoots) {
        var unregisteredRepos = new ArrayList<String[]>();
        for (String raw : paths) {
            String rel = toRepoRelative(workdir, raw, ignoreCase);
            Path candidate = Path.of(raw).isAbsolute() ? Path.of(raw).normalize() : workdir.resolve(raw).normalize();
            if (otherRoots != null) {
                for (var root : otherRoots) {
                    if (!(root.get("path") instanceof String rp)) {
                        continue;
                    }
                    Path rootPath = Path.of(rp)
                            .toAbsolutePath()
                            .normalize();
                    if (candidate.equals(rootPath)) {
                        String rid = String.valueOf(root.get("id"));
                        throw RpcException.internal("Cannot commit registered git root '"
                                + raw
                                + "' (gitRootId '"
                                + rid
                                + "') from this repository. Commit inside that git root using gitRootId: \""
                                + rid
                                + "\" instead.");
                    }
                }
            }
            if (!submodules.isEmpty()) {
                String exact = submoduleExact(submodules, rel, ignoreCase);
                if (exact != null) {
                    throw RpcException.internal("Cannot commit submodule path '" + raw + "' (submodule '" + exact + "') from the superproject via explicit files. Commit inside the submodule repository instead.");
                }
                String inside = submoduleContaining(submodules, rel, ignoreCase);
                if (inside != null) {
                    throw RpcException.internal("Cannot commit path(s) inside a submodule from the superproject: " + raw + " (submodule '" + inside + "'). Commit these changes from within the submodule repo instead.");
                }
            }
            String nested = nestedRepositoryContaining(workdir, rel);
            if (nested != null) {
                unregisteredRepos.add(new String[] {raw, nested});
            }
        }
        if (!unregisteredRepos.isEmpty()) {
            var detail = new StringBuilder();
            for (int i = 0; i < unregisteredRepos.size(); i++) {
                if (i > 0) {
                    detail.append("; ");
                }
                String[] pair = unregisteredRepos.get(i);
                detail.append('\'')
                      .append(pair[0])
                      .append("' (repository: '")
                      .append(workdir.resolve(pair[1]))
                      .append("')");
            }
            String registerHint = unregisteredRepos.size() == 1 ? "`ws.git.registerRoot(\"" + unregisteredRepos.getFirst()[1] + "\")`" : "`ws.git.registerRoot(<path>)`";
            throw RpcException.internal("Cannot commit path(s) that belong to another git repository: " + detail + ". Committing them here would copy that repository's files into this branch. " + "Register the repository with " + registerHint + " and call `ws.git.commit` with its `gitRootId` and `files` paths relative to that root.");
        }
    }

    static Path workdir(Path worktree) {
        if (!Files.exists(worktree.resolve(".git"))) {
            throw RpcException.internal("Repository has no working directory");
        }
        return worktree.toAbsolutePath().normalize();
    }

    // ---- operations --------------------------------------------------------------------------

    /** {@code stage}. */
    static void stage(Path worktree, List<String> paths) {
        Path workdir = workdir(worktree);
        var normalized = new ArrayList<String[]>();
        for (String raw : paths) {
            if (isAll(raw.strip())) {
                throw RpcException.internal(STAGE_ALL_MSG);
            }
            String rel = normalizeStageRel(workdir, worktree, raw);
            if (!isSafeRel(workdir, rel)) {
                throw RpcException.invalidParams("invalid params: Path escapes the worktree: " + rel);
            }
            normalized.add(new String[] {raw, rel});
        }
        Map<String, String> index = index(worktree);
        TreeSet<String> submodules = submodulePaths(worktree, index);
        boolean ignoreCase = ignoresCase(worktree);
        rejectSubmoduleInternal(workdir, submodules, ignoreCase, paths);
        var updates = new ArrayList<String>();
        boolean matchedAny = false;
        String firstUnmatched = null;
        for (String[] pr : normalized) {
            String raw = pr[0];
            String rel = pr[1];
            boolean tracked = index.containsKey(rel);
            Path full = workdir.resolve(rel);
            if (Files.exists(full, LinkOption.NOFOLLOW_LINKS)) {
                if (!tracked && GitCli.run(worktree, "check-ignore", "-q", "--no-index", "--", rel).ok()) {
                    if (firstUnmatched == null) {
                        firstUnmatched = raw;
                    }
                    continue;
                }
                if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS) && Files.exists(full.resolve(".git")) && GitCli.commitOf(full, "HEAD") == null) {
                    // libgit2 adds a nested repository as a gitlink at its HEAD, which an unborn one lacks.
                    Result head = GitCli.run(full, "symbolic-ref", "-q", "HEAD");
                    throw RpcException.internal("reference '"
                            + (head.ok() ? head.out().strip() : "HEAD")
                            + "' not found");
                }
                if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS) && !Files.exists(full.resolve(".git")) && isSubmodulePath(submodules, rel, ignoreCase)) {
                    throw RpcException.internal("failed to resolve path '" + workdir + "/" + rel + "/.git': No such file or directory");
                }
                if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS) && !Files.exists(full.resolve(".git"))) {
                    // libgit2's add_path refuses a plain directory.
                    throw RpcException.internal("cannot create blob from '" + workdir + "/" + rel + "': it is a directory");
                }
                updates.add(rel);
                matchedAny = true;
            } else if (tracked) {
                updates.add(rel);
                matchedAny = true;
            } else if (firstUnmatched == null) {
                firstUnmatched = raw;
            }
        }
        if (!matchedAny && firstUnmatched != null) {
            throw RpcException.internal("fatal: pathspec '" + firstUnmatched + "' did not match any files");
        }
        if (updates.isEmpty()) {
            return;
        }
        // One index write: adds what exists, removes what is gone.
        var cmd = new ArrayList<>(List.of("update-index", "--add", "--remove", "-z", "--stdin"));
        Result r = GitCli.runInput(worktree, String.join("\0", updates) + "\0", cmd.toArray(String[]::new));
        if (!r.ok()) {
            throw RpcException.internal(r.err().strip());
        }
    }

    /**
     * {@code unstage}: reset the paths' index entries to HEAD (unborn: drop
     * them).
     */
    static void unstage(Path worktree, List<String> paths) {
        Path workdir = workdir(worktree);
        var specs = new ArrayList<String>();
        for (String raw : paths) {
            String spec = normalizeRel(workdir, raw);
            // libgit2 matches pathspecs against index entries without resolving them, so an
            // absolute path outside the repository or a ".." spec matches nothing (git refuses it).
            if (spec.startsWith("/") || components(spec).contains("..")) {
                continue;
            }
            // An empty spec (the worktree root given as an absolute path) matches every entry.
            specs.add(spec.isEmpty() ? "." : spec);
        }
        if (specs.isEmpty()) {
            return;
        }
        Result r;
        if (GitCli.commitOf(worktree, "HEAD") != null) {
            var cmd = new ArrayList<>(List.of("reset", "-q", "HEAD", "--"));
            cmd.addAll(specs);
            r = GitCli.run(worktree, cmd.toArray(String[]::new));
        } else {
            var cmd = new ArrayList<>(List.of("rm", "-q", "-r", "--cached", "--ignore-unmatch", "--"));
            cmd.addAll(specs);
            r = GitCli.run(worktree, cmd.toArray(String[]::new));
        }
        if (!r.ok()) {
            throw RpcException.internal(r.err().strip());
        }
    }

    /**
     * {@code discard}: restore tracked paths from the index, delete untracked
     * ones.
     */
    static void discard(Path worktree, List<String> paths) {
        Map<String, String> index = index(worktree);
        TreeSet<String> submodules = submodulePaths(worktree, index);
        boolean ignoreCase = ignoresCase(worktree);
        Path workdir = workdir(worktree);
        rejectSubmoduleInternal(workdir, submodules, ignoreCase, paths);
        var tracked = new ArrayList<String>();
        var untracked = new ArrayList<String>();
        for (String raw : paths) {
            String rel = normalizeRel(workdir, raw);
            if (!isSafeRel(workdir, rel)) {
                throw RpcException.invalidParams("invalid params: Path escapes the worktree: " + rel);
            }
            if (!index.containsKey(rel) && isSubmodulePath(submodules, rel, ignoreCase)) {
                throw RpcException.internal("fatal: pathspec '" + raw + "' did not match any files");
            }
            String prefix = rel.replaceAll("/+$", "") + "/";
            if (index.containsKey(rel) || index.keySet()
                    .stream()
                    .anyMatch(k -> k.startsWith(prefix))) {
                tracked.add(rel);
            } else {
                untracked.add(rel);
            }
        }
        if (!tracked.isEmpty()) {
            var cmd = new ArrayList<>(List.of("checkout", "-q", "--"));
            cmd.addAll(tracked);
            Result r = GitCli.run(worktree, cmd.toArray(String[]::new));
            if (!r.ok()) {
                throw RpcException.internal(r.err().strip());
            }
        }
        for (String rel : untracked) {
            Path full = workdir.resolve(rel);
            try {
                if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS)) {
                    try (var walk = Files.walk(full)) {
                        for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                            Files.deleteIfExists(p);
                        }
                    }
                } else {
                    Files.deleteIfExists(full);
                }
            } catch (IOException | UncheckedIOException ignored) {
                // Best effort, as intentd.
            }
        }
    }
}
