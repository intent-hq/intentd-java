package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitStatus.FileStatus;

/**
 * Commit creation for {@code git.agentCommit}, ported from intentd's {@code
 * intent_git::commit} on git plumbing ({@code write-tree}, {@code
 * commit-tree}, {@code update-ref}), which, like libgit2, runs no hooks and
 * stores the message as given. The author and committer are the repository's
 * configured {@code user.name} / {@code user.email} (libgit2's {@code
 * repo.signature()}).
 */
final class GitCommit {
    private GitCommit() {}

    static final String CLEAN_TREE_ERROR = "nothing to commit, working tree clean";
    static final String PARTIAL_MERGE_COMMIT_ERROR = "cannot do a partial commit during a merge: run a user-requested commit without an explicit `files` list (staged-only checkpoint) to complete the merge with all staged changes, or abort it with `git merge --abort`";

    record Outcome(String hash, List<String> files) {}

    /**
     * {@code build_commit_message}: trimmed, runs of 3+ newlines collapsed,
     * trailers appended.
     */
    static String buildMessage(String message, String agentId, String linkedNoteId) {
        String trimmed = message.strip();
        var clean = new StringBuilder();
        int run = 0;
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (ch == '\n') {
                if (++run <= 2) {
                    clean.append('\n');
                }
            } else {
                run = 0;
                clean.append(ch);
            }
        }
        var trailers = new ArrayList<String>();
        if (agentId != null) {
            trailers.add("Agent-Id: " + agentId);
        }
        if (linkedNoteId != null) {
            trailers.add("Linked-Note-Id: " + linkedNoteId);
        }
        return trailers.isEmpty() ? clean.toString() : clean + "\n\n" + String.join("\n", trailers);
    }

    /** {@code MERGE_HEAD} commits of a pending merge (empty when none). */
    static List<String> mergeHeads(Path repo) {
        Result path = GitCli.run(repo, "rev-parse", "--git-path", "MERGE_HEAD");
        if (!path.ok()) {
            return List.of();
        }
        Path file = repo.resolve(path.out().strip());
        try {
            if (!Files.exists(file)) {
                return List.of();
            }
            return Files.readAllLines(file)
                    .stream()
                    .map(String::strip)
                    .filter(s -> !s.isEmpty())
                    .toList();
        } catch (IOException e) {
            throw RpcException.internal("could not read MERGE_HEAD: " + e.getMessage());
        }
    }

    static boolean hasPendingMerge(Path repo) {
        return !mergeHeads(repo).isEmpty();
    }

    /** {@code staged_paths}: index changes, renames as their D + A pair. */
    static List<String> stagedPaths(Path repo) {
        var out = new LinkedHashSet<String>();
        for (FileStatus f : GitStatus.files(repo, false)) {
            if (f.staged()) {
                out.add(f.path());
            }
        }
        return new ArrayList<>(out);
    }

    /**
     * libgit2's {@code repo.signature()}: the configured identity, else its
     * "not found" error.
     */
    /**
     * The commit identity of a remote agent or a home call (node-link.md
     * "Commit identity"): the backend's, used in memory and never written to
     * git config.
     */
    static final ScopedValue<String[]> IDENTITY = ScopedValue.newInstance();

    static String[] signature(Path repo) {
        if (IDENTITY.isBound() && IDENTITY.get() != null) {
            return IDENTITY.get();
        }
        Result name = GitCli.run(repo, "config", "--get", "user.name");
        Result email = GitCli.run(repo, "config", "--get", "user.email");
        if (!name.ok()) {
            throw RpcException.internal("config value 'user.name' was not found");
        }
        if (!email.ok()) {
            throw RpcException.internal("config value 'user.email' was not found");
        }
        return new String[] {name.out().strip(), email.out().strip()};
    }

    static Map<String, String> identityEnv(String[] sig) {
        return Map.of("GIT_AUTHOR_NAME", sig[0], "GIT_AUTHOR_EMAIL", sig[1], "GIT_COMMITTER_NAME", sig[0],
                "GIT_COMMITTER_EMAIL", sig[1]);
    }

    /**
     * The files changed between the parent's tree and {@code tree} (libgit2
     * tree diff, no renames).
     */
    private static List<String> changedFiles(Path repo, String parent, String tree) {
        Result r = parent == null ? GitCli.run(repo, "diff-tree", "-r", "-z", "--name-only", "--no-renames",
                "--root", tree)
                : GitCli.run(repo, "diff-tree", "-r", "-z", "--name-only", "--no-renames",
                parent + "^{tree}", tree);
        var out = new LinkedHashSet<String>();
        String[] recs = r.out().split("\0");
        // "diff-tree --root <tree>" has no commit line; plain two-tree diffs neither.
        for (String p : recs) {
            if (!p.isEmpty()) {
                out.add(p);
            }
        }
        return new ArrayList<>(out);
    }

    /** Write the commit object and move HEAD to it. */
    private static String writeCommit(Path repo, String tree, List<String> parents,
            String body, String[] sig, String oldHead) {
        var args = new ArrayList<>(List.of("commit-tree", tree));
        for (String p : parents) {
            args.add("-p");
            args.add(p);
        }
        args.add("-F");
        args.add("-");
        Result c = GitCli.runEnv(repo, identityEnv(sig), body, args.toArray(String[]::new));
        if (!c.ok()) {
            throw RpcException.internal(c.err().strip());
        }
        String oid = c.out().strip();
        String summary = GitHistory.summary(body);
        var upd = new ArrayList<>(List.of("update-ref", "-m", "commit: " + summary, "HEAD", oid));
        upd.add(oldHead == null ? "" : oldHead);
        Result u = GitCli.run(repo, upd.toArray(String[]::new));
        if (!u.ok()) {
            throw RpcException.internal(u.err().strip());
        }
        return oid;
    }

    /** {@code commit}: the staged index, completing a pending merge. */
    static Outcome commitIndex(Path repo, String body) {
        List<String> merge = mergeHeads(repo);
        Result w = GitCli.run(repo, "write-tree");
        if (!w.ok()) {
            throw RpcException.internal(w.err().contains("unmerged") ? "cannot create a tree from a not fully merged index" : w.err().strip());
        }
        String tree = w.out().strip();
        String parent = GitCli.commitOf(repo, "HEAD");
        if (merge.isEmpty() && parent != null && tree.equals(GitCli.run(repo, "rev-parse", parent + "^{tree}")
                .out()
                .strip())) {
            throw RpcException.internal(CLEAN_TREE_ERROR);
        }
        List<String> files = changedFiles(repo, parent, tree);
        String[] sig = signature(repo);
        var parents = new ArrayList<String>();
        if (parent != null) {
            parents.add(parent);
        }
        parents.addAll(merge);
        String oid = writeCommit(repo, tree, parents, body, sig, parent);
        if (!merge.isEmpty()) {
            // repo.cleanup_state(): leave the merging state like `git commit`.
            for (String f : List.of("MERGE_HEAD", "MERGE_MSG", "MERGE_MODE", "MERGE_RR")) {
                Result p = GitCli.run(repo, "rev-parse", "--git-path", f);
                try {
                    Files.deleteIfExists(repo.resolve(p.out().strip()));
                } catch (IOException ignored) {
                    // A cleanup failure must not fail the finished commit.
                }
            }
        }
        return new Outcome(oid, files);
    }

    /**
     * {@code commit_paths_with_trailers}: the parent tree plus only {@code
     * paths} from the work tree ({@code git commit -- <paths>}); the real
     * index is then refreshed for those paths only.
     */
    static Outcome commitPaths(Path repo, String body, List<String> paths) {
        if (hasPendingMerge(repo)) {
            throw RpcException.internal(PARTIAL_MERGE_COMMIT_ERROR);
        }
        Path workdir = GitStage.workdir(repo);
        Map<String, String> realIndex = GitStage.index(repo);
        GitStage.rejectSubmoduleInternal(workdir, GitStage.submodulePaths(repo, realIndex),
                GitStage.ignoresCase(repo), paths);
        String parent = GitCli.commitOf(repo, "HEAD");
        Path tmpIndex;
        try {
            Result gitDir = GitCli.run(repo, "rev-parse", "--absolute-git-dir");
            tmpIndex = Files.createTempFile(Path.of(gitDir.out().strip()), "intentd-commit-",
                    ".index");
            Files.delete(tmpIndex);
        } catch (IOException e) {
            throw RpcException.internal("cannot create a temporary index: " + e.getMessage());
        }
        try {
            Map<String, String> env = Map.of("GIT_INDEX_FILE", tmpIndex.toString());
            Result seed = parent == null ? GitCli.runEnv(repo, env, null, "read-tree", "--empty") : GitCli.runEnv(repo, env, null, "read-tree", parent);
            if (!seed.ok()) {
                throw RpcException.internal(seed.err().strip());
            }
            Map<String, String> treeIndex = new HashMap<>();
            for (String rec : GitCli.runEnv(repo, env, null, "ls-files", "-s", "-z")
                    .out()
                    .split("\0")) {
                int tab = rec.indexOf('\t');
                if (tab > 0) {
                    treeIndex.put(rec.substring(tab + 1), rec.substring(0, tab));
                }
            }
            var adds = new ArrayList<String>();
            var removes = new ArrayList<String>();
            for (String raw : paths) {
                String rel = raw;
                if (Files.exists(workdir.resolve(rel))) {
                    adds.add(rel);
                } else if (treeIndex.containsKey(rel)) {
                    removes.add(rel);
                } else {
                    throw RpcException.internal("fatal: pathspec '" + raw + "' did not match any files");
                }
            }
            update(repo, env, adds, removes);
            Result w = GitCli.runEnv(repo, env, null, "write-tree");
            if (!w.ok()) {
                throw RpcException.internal(w.err().strip());
            }
            String tree = w.out().strip();
            if (parent != null && tree.equals(GitCli.run(repo, "rev-parse", parent + "^{tree}")
                    .out()
                    .strip())) {
                throw RpcException.internal(CLEAN_TREE_ERROR);
            }
            List<String> files = changedFiles(repo, parent, tree);
            String[] sig = signature(repo);
            String oid = writeCommit(
                    repo,
                    tree,
                    parent == null ? List.of() : List.of(parent),
                    body,
                    sig,
                    parent);
            // Refresh the real index for the committed paths only; other staged entries stay.
            try {
                update(repo, Map.of(), adds, removes);
            } catch (RpcException e) {
                System.getLogger("intentd.git").log(Level.WARNING, "agentCommit: commit created but index refresh failed: " + e.detail());
            }
            return new Outcome(oid, files);
        } finally {
            try {
                Files.deleteIfExists(tmpIndex);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    private static void update(Path repo, Map<String, String> env, List<String> adds,
            List<String> removes) {
        if (!adds.isEmpty()) {
            Result r = GitCli.runEnv(repo, env, String.join("\0", adds) + "\0", "update-index", "--add",
                    "-z", "--stdin");
            if (!r.ok()) {
                throw RpcException.internal(r.err().strip());
            }
        }
        if (!removes.isEmpty()) {
            Result r = GitCli.runEnv(repo, env, String.join("\0", removes) + "\0", "update-index", "--force-remove",
                    "-z", "--stdin");
            if (!r.ok()) {
                throw RpcException.internal(r.err().strip());
            }
        }
    }
}
