package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.TransferRemotes.Captured;
import dev.intentapp.intentd.service.TransferSubmodules.Unpublished;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * Source-side git packaging for workspace transfer ({@code transfer_git.rs}
 * with {@code checkpoint::write_wip}) on the git CLI: the dirty worktree is
 * snapshotted as a sentinel-marked WIP commit (the pre-snapshot index tree
 * in a trailer and an anchor second parent), then one {@code git bundle}
 * carries the workspace branch, the base anchor and the remote-tracking
 * snapshots; every unpublished submodule gets its own bundle. {@link
 * #unwindWip} restores the exact staged / unstaged / untracked split.
 */
final class TransferGit {
    static final String WIP_SENTINEL = "intent-transfer: WIP snapshot";
    static final String INDEX_TREE_TRAILER = "Intent-Index-Tree:";
    static final String TRANSFER_REF_NS = "refs/intent/transfer";

    private TransferGit() {}

    static String baseBundleRef(String workspaceId) {
        return TRANSFER_REF_NS + "/" + workspaceId + "/base";
    }

    static String submoduleBundleRef(String workspaceId, int index) {
        return TRANSFER_REF_NS + "/" + workspaceId + "/submodule/" + index;
    }

    static String submoduleBundleEntry(int index) {
        return "git/submodules/" + index + ".bundle";
    }

    record Bundle(Path bundlePath, List<String[]> submoduleBundles, Map<String, Object> refs) {}

    private static Result git(Path dir, String... args) {
        return GitCli.run(dir, args);
    }

    private static String out(Path dir, String what, String... args) {
        Result r = git(dir, args);
        if (!r.ok()) {
            throw RpcException.internal(what + " failed: " + r.err().strip());
        }
        return r.out().strip();
    }

    /**
     * Whether the worktree has changes beyond untracked nested repos ({@code
     * is_dirty}).
     */
    static boolean isDirty(Path repo) {
        Result r = git(repo, "-c", "core.quotePath=false", "status", "--porcelain=v1", "-z",
                "--untracked-files=all", "--ignored=no");
        if (!r.ok()) {
            throw RpcException.internal("git status failed: " + r.err().strip());
        }
        for (String e : r.out().split("\0")) {
            if (e.isEmpty()) {
                continue;
            }
            if (e.startsWith("?? ")) {
                String p = e.substring(3);
                if (p.endsWith("/")) {
                    p = p.substring(0, p.length() - 1);
                }
                Path full = repo.resolve(p);
                if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS) && Files.exists(full.resolve(".git"))) {
                    continue;
                }
            }
            return true;
        }
        return false;
    }

    private static String[] identity(Path repo) {
        boolean named = git(repo, "config", "user.name").ok() && git(repo, "config", "user.email").ok();
        return named ? new String[0] : new String[] {"-c", "user.name=Intent", "-c", "user.email=intent@localhost"};
    }

    private static String[] concat(String[] a, String... b) {
        var out = new String[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    /**
     * {@code snapshot_wip}: the WIP commit sha, or null when the worktree is
     * clean.
     */
    static String snapshotWip(Path repo) {
        if (!isDirty(repo)) {
            return null;
        }
        String head = GitCli.commitOf(repo, "HEAD");
        if (head == null) {
            throw RpcException.internal("cannot snapshot dirty state: repository HEAD is unborn");
        }
        String origIndexTree = out(repo, "write pre-snapshot index tree", "write-tree");
        var add = new ArrayList<String>(List.of("add", "-A", "--", "."));
        for (String n : WorkspaceTransfer.nestedRepoDirs(repo)) {
            add.add(":(exclude,literal)" + n);
        }
        Result added = git(repo, add.toArray(String[]::new));
        if (!added.ok()) {
            throw RpcException.internal("stage all files failed: " + added.err().strip());
        }
        try {
            String tree = out(repo, "write tree", "write-tree");
            String[] id = identity(repo);
            String anchor = out(
                    repo,
                    "write index anchor",
                    concat(id, "commit-tree", origIndexTree, "-p", head, "-m",
                            "intent-transfer: index state anchor"));
            String message = WIP_SENTINEL + "\n\n" + INDEX_TREE_TRAILER + " " + origIndexTree;
            String wip = out(
                    repo,
                    "write WIP commit",
                    concat(id, "commit-tree", tree, "-p", head, "-p",
                            anchor, "-m", message));
            String ref = out(repo, "resolve HEAD", "symbolic-ref", "-q", "HEAD");
            out(repo, "attach WIP snapshot", "update-ref", "-m", "commit: intent-transfer: WIP snapshot", ref,
                    wip, head);
            return wip;
        } catch (RuntimeException e) {
            git(repo, "read-tree", origIndexTree);
            throw e;
        }
    }

    /**
     * {@code unwind_wip}: pop a HEAD WIP snapshot and restore the pre-snapshot
     * index.
     */
    static boolean unwindWip(Path repo) {
        String head = GitCli.commitOf(repo, "HEAD");
        if (head == null) {
            return false;
        }
        Result msg = git(repo, "log", "-1", "--format=%B", head);
        if (!msg.ok() || !msg.out().startsWith(WIP_SENTINEL)) {
            return false;
        }
        String parent = GitCli.commitOf(repo, head + "^1");
        if (parent == null) {
            throw RpcException.internal("transfer WIP snapshot commit has no parent");
        }
        out(repo, "soft reset of WIP snapshot", "reset", "--soft", parent);
        for (String line : msg.out().split("\n")) {
            if (line.startsWith(INDEX_TREE_TRAILER)) {
                String tree = line.substring(INDEX_TREE_TRAILER.length()).strip();
                if (git(repo, "cat-file", "-e", tree + "^{tree}").ok()) {
                    out(repo, "restore pre-snapshot index", "read-tree", tree);
                }
                break;
            }
        }
        return true;
    }

    /**
     * {@code resolve_base_commit}: origin's tracking ref, the local branch,
     * then the recorded sha.
     */
    static String resolveBaseCommit(Path repo, WorkspaceRow ws) {
        String base = ws.str("base_ref");
        if (base != null && !base.isEmpty()) {
            for (String c : List.of("refs/remotes/origin/" + base, "refs/heads/" + base)) {
                String sha = GitCli.commitOf(repo, c);
                if (sha != null) {
                    return sha;
                }
            }
        }
        String sha = ws.str("base_commit_sha");
        if (sha != null && !sha.isEmpty() && git(repo, "cat-file", "-e", sha + "^{commit}").ok()) {
            return GitCli.commitOf(repo, sha);
        }
        return null;
    }

    /** {@code create_transfer_bundle}. */
    static Bundle createBundle(WorkspaceRow ws, Path worktree, Path staging) {
        try {
            Files.createDirectories(staging);
        } catch (IOException e) {
            throw RpcException.internal("create staging dir failed: " + FileService.ioText(e));
        }
        String id = ws.str("id");
        Path bundlePath = staging.resolve(id + ".bundle");
        Path submodulesDir = staging.resolve("submodules");
        var snapshotted = new ArrayList<Path>();
        var tempRefs = new ArrayList<String>();
        var submoduleBundles = new ArrayList<String[]>();
        try {
            Map<String, Object> refs = build(ws, worktree, bundlePath, submodulesDir, snapshotted, tempRefs,
                    submoduleBundles);
            cleanupTempRefs(worktree, tempRefs);
            return new Bundle(bundlePath, submoduleBundles, refs);
        } catch (RuntimeException e) {
            cleanupTempRefs(worktree, tempRefs);
            for (int i = snapshotted.size() - 1; i >= 0; i--) {
                try {
                    unwindWip(snapshotted.get(i));
                } catch (RuntimeException ignored) {
                    // Logged by intentd; best effort here.
                }
            }
            try {
                Files.deleteIfExists(bundlePath);
                for (String[] b : submoduleBundles) {
                    Files.deleteIfExists(Path.of(b[0]));
                }
                if (Files.isDirectory(submodulesDir)) {
                    Files.deleteIfExists(submodulesDir);
                }
            } catch (IOException ignored) {
                // Best effort.
            }
            throw e;
        }
    }

    private static Map<String, Object> build(
            WorkspaceRow ws,
            Path worktree,
            Path bundlePath,
            Path submodulesDir,
            List<Path> snapshotted,
            List<String> tempRefs,
            List<String[]> submoduleBundles) {
        String id = ws.str("id");
        String wip = snapshotWip(worktree);
        if (wip != null) {
            snapshotted.add(worktree);
        }
        Result sym = git(worktree, "symbolic-ref", "-q", "HEAD");
        if (!sym.ok() || !sym.out()
                             .strip()
                             .startsWith("refs/heads/")) {
            throw RpcException.internal("workspace HEAD is detached; cannot bundle a branch");
        }
        String branch = sym.out()
                           .strip()
                           .substring("refs/heads/".length());
        String bundleRef = "refs/heads/" + branch;
        String headSha = GitCli.commitOf(worktree, "HEAD");
        if (headSha == null) {
            throw RpcException.internal("workspace branch has no target");
        }
        String base = resolveBaseCommit(worktree, ws);
        String baseRefName = null;
        if (base != null) {
            baseRefName = baseBundleRef(id);
            out(worktree, "create base transfer ref", "update-ref", baseRefName, base);
            tempRefs.add(baseRefName);
        }
        Captured captured = TransferRemotes.capture(worktree, branch);
        String snapshotId = UUID.randomUUID().toString();
        int index = 0;
        for (var remote : captured.remotes()) {
            @SuppressWarnings("unchecked")
            var tracking = (List<Map<String, Object>>) remote.get("trackingRefs");
            for (var t : tracking) {
                String anchor = TRANSFER_REF_NS
                        + "/"
                        + id
                        + "/remotes/"
                        + snapshotId
                        + "/"
                        + index++;
                Result r = git(worktree, "update-ref", anchor, (String) t.get("sha"),
                        "0000000000000000000000000000000000000000");
                if (!r.ok()) {
                    throw RpcException.internal("could not anchor remote snapshot");
                }
                tempRefs.add(anchor);
                t.put("bundleRef", anchor);
            }
        }
        var args = new ArrayList<String>(List.of("bundle", "create", bundlePath.toString(), bundleRef));
        if (baseRefName != null) {
            args.add(baseRefName);
        }
        for (var remote : captured.remotes()) {
            @SuppressWarnings("unchecked")
            var tracking = (List<Map<String, Object>>) remote.get("trackingRefs");
            for (var t : tracking) {
                args.add((String) t.get("bundleRef"));
            }
        }
        Result created = git(worktree, args.toArray(String[]::new));
        if (!created.ok()) {
            throw RpcException.internal("git bundle create failed: " + created.err().strip());
        }
        Result verified = git(worktree, "bundle", "verify", bundlePath.toString());
        if (!verified.ok()) {
            throw RpcException.internal("git bundle verify failed: " + verified.err().strip());
        }
        var submoduleRefs = new ArrayList<Map<String, Object>>();
        var unpublished = TransferSubmodules.find(worktree);
        for (int i = 0; i < unpublished.size(); i++) {
            var sub = unpublished.get(i);
            if (i == 0) {
                try {
                    Files.createDirectories(submodulesDir);
                } catch (IOException e) {
                    throw RpcException.internal("create submodule bundle staging dir failed: " + FileService.ioText(e));
                }
            }
            Path outPath = submodulesDir.resolve(i + ".bundle");
            String entry = submoduleBundleEntry(i);
            submoduleBundles.add(new String[] {outPath.toString(), entry});
            String ref = submoduleBundleRef(id, i);
            bundleSubmodule(sub, ref, outPath);
            var m = new LinkedHashMap<String, Object>();
            m.put("name", sub.name());
            m.put("path", sub.path());
            m.put("commitSha", sub.commitSha());
            if (sub.branch() != null) {
                m.put("branch", sub.branch());
            }
            if (sub.originUrl() != null) {
                m.put("originUrl", sub.originUrl());
            }
            m.put("bundleEntry", entry);
            m.put("bundleRef", ref);
            m.put("published", sub.published());
            submoduleRefs.add(m);
        }
        var refs = new LinkedHashMap<String, Object>();
        refs.put("workspaceBranch", branch);
        refs.put("workspaceBundleRef", bundleRef);
        refs.put("workspaceHeadSha", headSha);
        if (wip != null) {
            refs.put("workspaceWipCommitSha", wip);
        }
        String baseRef = ws.str("base_ref");
        if (baseRef != null) {
            refs.put("baseRef", baseRef);
        }
        if (baseRefName != null) {
            refs.put("baseBundleRef", baseRefName);
            refs.put("baseSha", base);
        }
        refs.put("sandboxes", List.of());
        refs.put("submodules", submoduleRefs);
        refs.put("remotes", captured.remotes());
        if (captured.upstream() != null) {
            refs.put("workspaceUpstream", captured.upstream());
        }
        if (captured.pushRemote() != null) {
            refs.put("workspacePushRemote", captured.pushRemote());
        }
        if (captured.remotePushDefault() != null) {
            refs.put("remotePushDefault", captured.remotePushDefault());
        }
        if (captured.pushDefault() != null) {
            refs.put("pushDefault", captured.pushDefault());
        }
        return refs;
    }

    private static void bundleSubmodule(Unpublished sub, String ref, Path out) {
        Path dir = sub.repoDir();
        Result r = git(dir, "update-ref", ref, sub.commitSha());
        if (!r.ok()) {
            throw RpcException.internal("create submodule transfer ref for " + sub.path() + " failed: " + r.err().strip());
        }
        try {
            Result c = git(dir, "bundle", "create", out.toString(), ref,
                    "HEAD");
            if (!c.ok()) {
                throw RpcException.internal("git bundle create for submodule " + sub.path() + " failed: " + c.err().strip());
            }
            Result v = git(dir, "bundle", "verify", out.toString());
            if (!v.ok()) {
                throw RpcException.internal("git bundle verify for submodule " + sub.path() + " failed: " + v.err().strip());
            }
        } finally {
            git(dir, "update-ref", "-d", ref);
        }
    }

    static void cleanupTempRefs(Path worktree, List<String> refs) {
        for (String r : refs) {
            git(worktree, "update-ref", "-d", r);
        }
    }
}
