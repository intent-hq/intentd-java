package dev.intentapp.intentd.service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Unpublished-submodule detection for workspace transfer ({@code
 * transfer_submodules.rs}) on the git CLI: every initialized submodule
 * (nested ones included, up to 10 levels) whose checked-out commit is on no
 * {@code refs/remotes/*} ref, plus every ancestor of such a finding (flagged
 * {@code published}). A submodule counts only when its containing tip
 * records it: the superproject index at the top level, the parent's HEAD
 * tree below. Submodules are read from {@code .gitmodules} (libgit2 also
 * merges config and index entries).
 */
final class TransferSubmodules {
    static final int MAX_SUBMODULE_NESTING = 10;

    private TransferSubmodules() {}

    record Unpublished(
            String name,
            String path,
            String commitSha,
            String branch,
            String originUrl,
            Path repoDir,
            boolean published) {}

    static List<Unpublished> find(Path repoPath) {
        var out = new ArrayList<Unpublished>();
        collect(repoPath, "", 0, out);
        out.sort((a, b) -> AppBundle.compareBytes(a.path(), b.path()));
        return out;
    }

    /**
     * {@code (name, path)} of the registered submodules, in {@code .gitmodules}
     * order.
     */
    static List<String[]> submodules(Path repo) {
        var out = new ArrayList<String[]>();
        if (!Files.isRegularFile(repo.resolve(".gitmodules"))) {
            return out;
        }
        Result r = GitCli.run(repo, "config", "-z", "-f", ".gitmodules", "--get-regexp",
                "^submodule\\..*\\.path$");
        if (!r.ok()) {
            return out;
        }
        for (String entry : r.out().split("\0")) {
            int nl = entry.indexOf('\n');
            if (nl < 0) {
                continue;
            }
            String key = entry.substring(0, nl);
            String value = entry.substring(nl + 1);
            if (key.startsWith("submodule.") && key.endsWith(".path")) {
                out.add(new String[] {key.substring("submodule.".length(), key.length() - ".path".length()), value});
            }
        }
        return out;
    }

    /** {@code safe_rel_path}: relative, without {@code ..} or a root. */
    static boolean safeRelPath(String rel) {
        if (rel.isEmpty() || rel.startsWith("/")) {
            return false;
        }
        for (String c : rel.split("/", -1)) {
            if (c.equals("..")) {
                return false;
            }
        }
        return true;
    }

    private static void collect(Path workdir, String prefix, int depth,
            List<Unpublished> out) {
        for (String[] sm : submodules(workdir)) {
            String rel = sm[1].replace('\\', '/');
            if (!safeRelPath(rel)) {
                continue;
            }
            Path subDir = workdir.resolve(rel);
            if (!Files.exists(subDir.resolve(".git"))) {
                continue;
            }
            Result top = GitCli.run(subDir, "rev-parse", "--show-toplevel");
            if (!top.ok()) {
                continue;
            }
            String fullPath = prefix.isEmpty() ? rel : prefix + "/" + rel;
            String name = sm[0].isEmpty() ? rel : sm[0];
            Unpublished found = inspect(subDir, name, fullPath);
            if (found == null) {
                continue;
            }
            String recorded = recordedGitlink(workdir, rel, depth);
            if (recorded == null || (depth != 0 && !recorded.equals(found.commitSha()))) {
                continue;
            }
            int before = out.size();
            if (depth + 1 < MAX_SUBMODULE_NESTING) {
                collect(subDir, fullPath, depth + 1, out);
            }
            if (!found.published() || out.size() > before) {
                out.add(found);
            }
        }
    }

    private static Unpublished inspect(Path subDir, String name, String fullPath) {
        String head = GitCli.commitOf(subDir, "HEAD");
        if (head == null) {
            return null;
        }
        Result sym = GitCli.run(subDir, "symbolic-ref", "-q", "--short", "HEAD");
        String branch = sym.ok() && !sym.out()
                                        .strip()
                                        .isEmpty()
                ? sym.out().strip()
                : null;
        Result origin = GitCli.run(subDir, "config", "--get", "remote.origin.url");
        String originUrl = origin.ok() ? stripUrlCredentials(origin.out().strip()) : null;
        return new Unpublished(name, fullPath, head, branch, originUrl, subDir,
                reachableFromRemote(subDir, head));
    }

    /** {@code strip_url_credentials}. */
    static String stripUrlCredentials(String url) {
        int schemeEnd = url.indexOf("://");
        if (schemeEnd < 0) {
            return url;
        }
        String scheme = url.substring(0, schemeEnd + 3);
        String rest = url.substring(schemeEnd + 3);
        int authorityEnd = rest.indexOf('/');
        if (authorityEnd < 0) {
            authorityEnd = rest.length();
        }
        String authority = rest.substring(0, authorityEnd);
        String tail = rest.substring(authorityEnd);
        int at = authority.lastIndexOf('@');
        if (at < 0) {
            return url;
        }
        String userinfo = authority.substring(0, at);
        String host = authority.substring(at + 1);
        boolean http = scheme.equalsIgnoreCase("http://") || scheme.equalsIgnoreCase("https://");
        if (http) {
            return scheme + host + tail;
        }
        int colon = userinfo.indexOf(':');
        String user = colon >= 0 ? userinfo.substring(0, colon) : userinfo;
        return scheme + user + "@" + host + tail;
    }

    /** {@code recorded_gitlink}: the index at the top level, the HEAD tree below. */
    static String recordedGitlink(Path repo, String rel, int depth) {
        Result r = depth == 0 ? GitCli.run(repo, "ls-files", "-s", "--", rel) : GitCli.run(repo, "ls-tree", "HEAD", "--", rel);
        if (!r.ok()) {
            return null;
        }
        for (String line : r.out().split("\n")) {
            int tab = line.indexOf('\t');
            if (tab < 0 || !line.substring(tab + 1).equals(rel)) {
                continue;
            }
            String[] f = line.substring(0, tab).split(" ");
            if (f.length >= 2 && f[0].equals("160000")) {
                if (depth == 0 && (f.length < 3 || !f[2].equals("0"))) {
                    continue;
                }
                return depth == 0 ? f[1] : f[2];
            }
        }
        return null;
    }

    static boolean reachableFromRemote(Path repo, String oid) {
        Result r = GitCli.run(repo, "for-each-ref", "--contains", oid, "--format=%(refname)", "refs/remotes/");
        return r.ok() && !r.out()
                           .strip()
                           .isEmpty();
    }

    static long estimateBundleBytes(Path repoDir, String... revs) {
        var args = new ArrayList<String>(List.of("rev-list", "--disk-usage", "--objects"));
        args.addAll(List.of(revs));
        Result r = GitCli.run(repoDir, args.toArray(String[]::new));
        if (!r.ok()) {
            return 0;
        }
        try {
            return Long.parseLong(r.out().strip());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
