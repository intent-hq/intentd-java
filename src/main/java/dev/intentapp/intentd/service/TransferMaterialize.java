package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Target-side git materialization ({@code transfer_materialize.rs}): clone
 * the bundle at the workspace branch into {@code
 * <workspaces_root>/<wsId>/<repo-slug>}, hydrate the bundled submodules
 * offline, fetch the base ref, unwind the WIP snapshot and restore the
 * portable remotes. All-or-nothing: a failure removes what it created.
 */
final class TransferMaterialize {
    private TransferMaterialize() {}

    record Materialized(Path checkoutDir, String workspaceBranch, String baseSha) {}

    private static String git(Path dir, String what, Map<String, String> env,
            String... args) {
        Result r = env == null ? GitCli.run(dir, args) : GitCli.runEnv(dir, env, null, args);
        if (!r.ok()) {
            throw new IllegalStateException(what + ": " + r.err().strip());
        }
        return r.out().strip();
    }

    static Materialized materialize(Path bundlePath, Map<String, Object> refs, String workspaceId,
            String repositoryName, String repositoryPath, Path workspacesRoot) {
        Path wsDir = workspacesRoot.resolve(workspaceId);
        Path checkout = null;
        try {
            if (!Files.isRegularFile(bundlePath)) {
                throw RpcException.internal("transfer bundle missing: " + bundlePath);
            }
            String repoName = WorkspaceService.knownRepoName(repositoryName, repositoryPath == null ? "" : repositoryPath);
            checkout = wsDir.resolve(GitCli.folderSlug(repoName));
            if (Files.exists(checkout)) {
                Path existing = checkout;
                checkout = null;
                throw RpcException.internal("materialize target already exists: " + existing);
            }
            try {
                Files.createDirectories(wsDir);
            } catch (IOException e) {
                throw RpcException.internal("create workspace dir failed: " + FileService.ioText(e));
            }
            String branch = (String) refs.get("workspaceBranch");
            String bundle = bundlePath.toString();
            var lfs = Map.of("GIT_LFS_SKIP_SMUDGE", "1");
            try {
                git(wsDir, "clone", lfs, "clone", "--quiet", "-b",
                        branch, bundle, checkout.toString());
            } catch (IllegalStateException e) {
                throw RpcException.internal("clone from transfer bundle failed: " + e.getMessage().substring("clone: ".length()));
            }
            try {
                git(checkout, "remove", null, "remote", "remove", "origin");
            } catch (IllegalStateException e) {
                throw RpcException.internal("remove bundle origin failed: " + e.getMessage());
            }
            String head = GitCli.commitOf(checkout, "HEAD");
            if (head == null) {
                throw RpcException.internal("materialized repo has no HEAD commit");
            }
            if (!head.equals(refs.get("workspaceHeadSha"))) {
                throw RpcException.internal("materialized checkout tip " + head + " does not match bundled head " + refs.get("workspaceHeadSha"));
            }
            hydrateSubmodules(checkout, bundlePath.getParent(), refs);
            if (refs.get("baseBundleRef") instanceof String bundleRef && refs.get("baseRef") instanceof String baseRef && !baseRef.equals(branch)) {
                Result r = GitCli.run(checkout, "fetch", "--no-tags", "--quiet", bundle,
                        "+" + bundleRef + ":refs/heads/" + baseRef);
                if (!r.ok()) {
                    throw RpcException.internal("fetch base ref from bundle failed: " + r.err().strip());
                }
            }
            if (refs.get("workspaceWipCommitSha") != null && !TransferGit.unwindWip(checkout)) {
                throw RpcException.internal("manifest records a workspace WIP snapshot but the checkout tip is not one");
            }
            TransferRemotes.restore(checkout, bundle, refs, workspaceId);
            return new Materialized(checkout, branch, refs.get("baseSha") instanceof String s ? s : null);
        } catch (RuntimeException e) {
            if (checkout != null) {
                AppBundle.deleteTree(checkout);
            }
            try {
                Files.deleteIfExists(wsDir);
            } catch (IOException ignored) {
                // Not empty: left alone.
            }
            throw e;
        }
    }

    static void rollback(Materialized m, Path wsDir) {
        AppBundle.deleteTree(m.checkoutDir());
        try {
            Files.deleteIfExists(wsDir);
        } catch (IOException ignored) {
            // Not empty.
        }
    }

    @SuppressWarnings("unchecked")
    private static void hydrateSubmodules(Path checkout, Path bundleDir, Map<String, Object> refs) {
        List<Map<String, Object>> subs = refs.get("submodules") instanceof List<?> l ? (List<Map<String, Object>>) l : List.of();
        for (var sub : subs) {
            try {
                hydrate(checkout, bundleDir, sub);
            } catch (IllegalStateException e) {
                throw RpcException.internal("hydrate submodule " + sub.get("path") + " failed: " + e.getMessage());
            }
        }
    }

    static void checkRelative(String path) {
        if (path == null || path.isEmpty()) {
            throw new IllegalStateException("empty path");
        }
        for (String c : path.split("/", -1)) {
            if (c.isEmpty()
                    || c.equals(".")
                    || c.equals("..")
                    || c.contains("\\")
                    || c.contains("\0")) {
                throw new IllegalStateException("unsafe path " + Toml.rustDebug(path));
            }
        }
    }

    private static Path confined(Path checkout, Path path) {
        try {
            Path root = checkout.toRealPath();
            Path resolved = path.toRealPath();
            if (!resolved.startsWith(root)) {
                throw new IllegalStateException(path + " resolves to " + resolved + " outside the checkout " + root);
            }
            return resolved;
        } catch (IOException e) {
            throw new IllegalStateException("canonicalize " + path + ": " + FileService.ioText(e));
        }
    }

    private static void hydrate(Path checkout, Path bundleDir, Map<String, Object> sub) {
        String sha = (String) sub.get("commitSha");
        String name = (String) sub.get("name");
        String path = (String) sub.get("path");
        if (sha == null || !TransferRemotes.isFullSha(sha)) {
            throw new IllegalStateException("manifest commit sha " + Toml.rustDebug(String.valueOf(sha)) + " is not a full sha");
        }
        if (name == null
                || name.isEmpty()
                || name.contains("\n")
                || name.contains("\0")) {
            throw new IllegalStateException("manifest submodule name " + Toml.rustDebug(String.valueOf(name)) + " is invalid");
        }
        try {
            checkRelative(path);
        } catch (IllegalStateException e) {
            throw new IllegalStateException("manifest path: " + e.getMessage());
        }
        String entry = (String) sub.get("bundleEntry");
        if (entry == null || !entry.startsWith("git/")) {
            throw new IllegalStateException("bundle entry " + Toml.rustDebug(String.valueOf(entry)) + " is not under git/");
        }
        checkRelative(entry.substring(4));
        Path bundle = bundleDir.resolve(entry.substring(4));
        if (!Files.isRegularFile(bundle)) {
            throw new IllegalStateException("bundle " + entry + " missing from archive");
        }
        int slash = path.lastIndexOf('/');
        Path parent = slash >= 0 ? checkout.resolve(path.substring(0, slash)) : checkout;
        String rel = slash >= 0 ? path.substring(slash + 1) : path;
        if (!Files.exists(parent.resolve(".git"))) {
            throw new IllegalStateException("containing repository " + parent + " is not checked out (the archive did not bundle its published parent submodule; re-export with a current daemon)");
        }
        parent = confined(checkout, parent);
        String gitlink = git(parent, "ls-tree", null, "ls-tree", "HEAD", "--",
                rel);
        String[] f = gitlink.split("\\s+");
        if (f.length < 3 || !f[0].equals("160000") || !f[1].equals("commit")) {
            throw new IllegalStateException("path is not a submodule gitlink at the containing tip");
        }
        if (!f[2].equals(sha)) {
            throw new IllegalStateException("containing tip records gitlink " + f[2] + ", manifest bundled " + sha);
        }
        Result gm = GitCli.run(parent, "config", "--blob", "HEAD:.gitmodules", "--get",
                "submodule." + name + ".path");
        if (!gm.ok()) {
            throw new IllegalStateException("submodule." + name + ".path missing from .gitmodules at the containing tip: " + gm.err().strip());
        }
        if (!gm.out()
               .strip()
               .equals(rel)) {
            throw new IllegalStateException(".gitmodules names submodule "
                    + Toml.rustDebug(name)
                    + " at path "
                    + Toml.rustDebug(gm.out().strip())
                    + ", manifest places it at "
                    + Toml.rustDebug(rel));
        }
        Path module = parent.resolve(rel);
        if (Files.exists(module, LinkOption.NOFOLLOW_LINKS)) {
            confined(checkout, module);
        }
        String urlKey = "submodule." + name + ".url";
        try {
            git(parent, "point submodule at bundle failed", null, "config", urlKey,
                    bundle.toString());
            git(
                    parent,
                    "submodule update from bundle failed",
                    Map.of("GIT_LFS_SKIP_SMUDGE", "1"),
                    "-c",
                    "protocol.file.allow=always",
                    "submodule",
                    "update",
                    "--init",
                    "--quiet",
                    "--",
                    rel);
            String moduleHead = GitCli.commitOf(module, "HEAD");
            if (!sha.equals(moduleHead)) {
                throw new IllegalStateException("hydrated submodule HEAD " + moduleHead + " does not match bundled commit " + sha);
            }
            if (sub.get("branch") instanceof String b) {
                git(module, "recreate branch " + b + " failed", Map.of("GIT_LFS_SKIP_SMUDGE", "1"), "checkout",
                        "--quiet", "-B", b, sha);
            }
            if (sub.get("originUrl") instanceof String url) {
                git(parent, "restore submodule url failed",
                        null, "config", urlKey, url);
                git(module, "restore origin url failed", null, "remote", "set-url", "origin",
                        url);
            } else {
                git(parent, "unset submodule url failed",
                        null, "config", "--unset", urlKey);
                git(module, "remove bundle origin failed",
                        null, "remote", "remove", "origin");
            }
        } catch (IllegalStateException e) {
            throw e;
        }
    }
}
