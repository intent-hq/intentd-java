package dev.intentapp.intentd.service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;
import dev.intentapp.intentd.store.Store.GitRootRow;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code ws.pr.snapshot}'s {@code localAhead} / {@code localDiverged} (intentd
 * {@code pr_hints.rs} {@code LocalCheckouts} and {@code local_branch_lead}):
 * a fix committed but not pushed. The checkouts are the workspace worktree
 * under the workspace repository, each registered git root under its own,
 * and, when the PR's repository has none of those, the initialized
 * submodules of every checkout under the repository their own {@code origin}
 * names. Local refs and objects only, no fetch.
 */
final class PrLocalLead {
    private PrLocalLead() {}

    /** {@code LocalBranchLead}. */
    record Lead(long ahead, boolean diverged) {}

    private record Checkout(RepoRef repo, Path path) {}

    private static boolean same(RepoRef a, RepoRef b) {
        return a != null
                && b != null
                && a.owner()
                    .toLowerCase(Locale.ROOT)
                    .equals(b.owner().toLowerCase(Locale.ROOT))
                && a.name()
                    .toLowerCase(Locale.ROOT)
                    .equals(b.name().toLowerCase(Locale.ROOT));
    }

    private static RepoRef ref(String owner, String name) {
        return owner == null
                        || name == null
                        || owner.isEmpty()
                        || name.isEmpty()
                ? null
                : new RepoRef(owner, name);
    }

    /**
     * The first checkout of {@code repo} whose {@code branch} leads the PR
     * head, or null.
     */
    static Lead lead(WorkspaceRow w, List<GitRootRow> roots, RepoRef repo,
                     String branch, String headSha) {
        var checkouts = new ArrayList<Checkout>();
        Path wt = GitService.worktreePath(w);
        RepoRef primary = ref(w.str("repository_owner"), w.str("repository_name"));
        if (primary != null && wt != null) {
            push(checkouts, primary, wt);
        }
        for (var root : roots) {
            RepoRef r = ref(root.str("repo_owner"), root.str("repo_name"));
            if (r != null && root.str("path") != null) {
                push(checkouts, r, Path.of(root.str("path")));
            }
        }
        if (checkouts.stream().noneMatch(c -> same(c.repo(), repo))) {
            addSubmodules(checkouts);
        }
        for (var c : checkouts) {
            if (same(c.repo(), repo)) {
                Lead lead = branchLead(c.path(), branch, headSha);
                if (lead != null) {
                    return lead;
                }
            }
        }
        return null;
    }

    private static void push(List<Checkout> checkouts, RepoRef repo, Path path) {
        Path norm = path.normalize();
        if (checkouts.stream().noneMatch(c -> c.path().equals(norm))) {
            checkouts.add(new Checkout(repo, norm));
        }
    }

    /**
     * {@code add_submodules_for}: one level of initialized submodules, keyed by
     * their own origin.
     */
    private static void addSubmodules(List<Checkout> checkouts) {
        for (var parent : List.copyOf(checkouts)) {
            var paths = GitCli.run(parent.path(), "config", "--file", ".gitmodules", "--get-regexp",
                    "^submodule\\..*\\.path$");
            if (!paths.ok()) {
                continue;
            }
            for (String line : paths.out().split("\n")) {
                int sp = line.indexOf(' ');
                if (sp < 0) {
                    continue;
                }
                Path sub = parent.path()
                                 .resolve(line.substring(sp + 1).strip())
                                 .normalize();
                if (!sub.startsWith(parent.path()) || !Files.exists(sub.resolve(".git"))) {
                    continue;
                }
                var origin = GitCli.run(sub, "config", "--get", "remote.origin.url");
                GitRemoteUrl url = origin.ok() ? GitRemoteUrl.parse(origin.out().strip()) : null;
                RepoRef r = url == null ? null : url.repoSlug();
                if (r != null) {
                    push(checkouts, r, sub);
                }
            }
        }
    }

    /** {@code local_branch_lead}. */
    static Lead branchLead(Path path, String branch, String headSha) {
        if (branch == null
                || branch.isEmpty()
                || headSha == null
                || !headSha.matches("[0-9a-fA-F]{40}")
                || !Files.isDirectory(path)) {
            return null;
        }
        var local = GitCli.run(path, "rev-parse", "--verify", "--quiet", "refs/heads/" + branch + "^{commit}");
        if (!local.ok()) {
            return null;
        }
        String tip = local.out().strip();
        if (tip.equalsIgnoreCase(headSha) || pushed(path, branch, tip)) {
            return null;
        }
        if (!GitCli.run(path, "cat-file", "-e", headSha + "^{commit}").ok()) {
            return null;
        }
        var counts = GitCli.run(path, "rev-list", "--left-right", "--count", tip + "..." + headSha);
        if (!counts.ok()) {
            return null;
        }
        String[] parts = counts.out()
                               .strip()
                               .split("\\s+");
        if (parts.length != 2) {
            return null;
        }
        long ahead = Long.parseLong(parts[0]);
        long behind = Long.parseLong(parts[1]);
        return ahead > 0 ? new Lead(ahead, behind > 0) : null;
    }

    /**
     * {@code pushed}: the upstream (else {@code origin/<branch>}) already
     * contains the local tip.
     */
    private static boolean pushed(Path path, String branch, String tip) {
        var upstream = GitCli.run(path, "rev-parse", "--verify", "--quiet", "refs/heads/" + branch + "@{upstream}");
        String remote = upstream.ok() ? upstream.out().strip() : null;
        if (remote == null || remote.isEmpty()) {
            var origin = GitCli.run(path, "rev-parse", "--verify", "--quiet", "refs/remotes/origin/" + branch);
            remote = origin.ok() ? origin.out().strip() : null;
        }
        if (remote == null || remote.isEmpty()) {
            return false;
        }
        return remote.equals(tip) || GitCli.run(path, "merge-base", "--is-ancestor", tip, remote).ok();
    }
}
