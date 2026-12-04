package dev.intentapp.intentd.service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Network git operations, ported from intentd's {@code intent_git::fetch},
 * {@code push} and {@code pull} on the git command line (no prompts). The
 * GitHub token helper and the authorization error mapping come with the
 * source-control integrations.
 */
final class GitRemoteOps {
    private GitRemoteOps() {}

    static final Duration FETCH_TIMEOUT = Duration.ofSeconds(100);
    static final Duration SUBMODULE_TIMEOUT = Duration.ofSeconds(100);
    static final Duration PUSH_TIMEOUT = Duration.ofSeconds(300);
    static final String PULL_STASH_MESSAGE = "Intent: auto-stash before pull";
    static final String POP_CONFLICT_MSG = "Pull succeeded but your local changes conflict with the pulled changes. Your changes are saved in the stash. Run 'git stash pop' and resolve conflicts manually, or use 'git stash drop' to discard your local changes.";
    static final String CONFLICT_MSG = "Conflicts detected. Please rebase manually.";
    static final String REBASE_FAIL_MSG = "Rebase failed. Please try rebasing manually.";

    /**
     * {@code fetch}: {@code +refs/heads/<b>:refs/remotes/<remote>/<b>};
     * failures are internal errors.
     */
    /**
     * The native GitLab credential of a qualified checkout's workspace
     * (§5.53): bound while {@code git.fetch} / {@code git.push} run for it.
     */
    static final ScopedValue<String> NATIVE_TOKEN = ScopedValue.newInstance();

    /** A remote transfer: with the native credential helper when one is bound. */
    private static Result remote(Path repo, Duration timeout, String... args) {
        if (!NATIVE_TOKEN.isBound()) {
            return GitCli.run(repo, timeout, args);
        }
        var all = new ArrayList<String>(List.of("-c", "credential.helper=", "-c", GitLabCheckout.CREDENTIAL_HELPER, "-c", "http.followRedirects=false"));
        all.addAll(List.of(args));
        return GitCli.runEnvTimeout(repo, timeout, Map.of("INTENT_GITLAB_CHECKOUT_TOKEN", NATIVE_TOKEN.get(), "GIT_TERMINAL_PROMPT", "0"),
                all.toArray(String[]::new));
    }

    static void fetch(Path repo, String remote, String branch) {
        if (branch.isEmpty()) {
            throw RpcException.internal("cannot fetch: empty branch name");
        }
        Result r = remote(repo, FETCH_TIMEOUT, "fetch", remote, "+refs/heads/" + branch + ":refs/remotes/" + remote + "/" + branch);
        if (r.ok()) {
            return;
        }
        if (r.exit() == -2) {
            throw RpcException.internal("git fetch timed out after " + FETCH_TIMEOUT.toSeconds() + "s");
        }
        if (r.exit() == -1) {
            throw RpcException.internal(r.err());
        }
        throw RpcException.internal("git fetch failed: " + r.err().strip());
    }

    record PushOutcome(String branch, String sha) {}

    /**
     * {@code push}: push the local branch to the same name, then advance the
     * tracking ref.
     */
    static PushOutcome push(Path repo, String remote, String branch,
                            boolean force) {
        if (branch.isEmpty()) {
            throw RpcException.internal("cannot push: empty branch name");
        }
        String sha = GitCli.commitOf(repo, "refs/heads/" + branch);
        if (sha == null) {
            throw RpcException.internal("cannot push: branch " + branch + " has no commit");
        }
        if (!GitCli.run(repo, "config", "--get", "remote." + remote + ".url").ok()) {
            throw RpcException.internal("remote '" + remote + "' does not exist");
        }
        String ref = "refs/heads/" + branch;
        Result r = remote(repo, PUSH_TIMEOUT, "push", "--porcelain", "--no-verify", remote,
                (force ? "+" : "") + ref + ":" + ref);
        if (!r.ok()) {
            String all = r.out() + r.err();
            if (all.contains("[rejected]") && all.contains("fetch first")) {
                throw RpcException.internal("cannot push because a reference that you are trying to update on the remote contains commits that are not present locally.");
            }
            if (all.contains("[rejected]") && all.contains("non-fast-forward")) {
                throw RpcException.internal("cannot push non-fastforwardable reference");
            }
            throw RpcException.internal(r.exit() == -2 ? "git push timed out" : r.err().strip());
        }
        GitCli.run(repo, "update-ref", "-m", "update refs/remotes/" + remote + "/" + branch + " after push",
                "refs/remotes/" + remote + "/" + branch, sha);
        return new PushOutcome(branch, sha);
    }

    /**
     * {@code rebase::is_dirty}: any status entry, untracked included,
     * submodules excluded.
     */
    static boolean isDirty(Path repo) {
        Result r = GitCli.run(repo, "status", "--porcelain", "--untracked-files=all", "--ignore-submodules=all");
        return r.ok() && !r.out().isBlank();
    }

    /**
     * The identity a rebase commits with: the configured one, else "Intent
     * <intent@local>".
     */
    private static Map<String, String> rebaseIdentity(Path repo) {
        if (GitCli.run(repo, "config", "--get", "user.name").ok() && GitCli.run(repo, "config", "--get", "user.email").ok()) {
            return Map.of();
        }
        return Map.of("GIT_COMMITTER_NAME", "Intent", "GIT_COMMITTER_EMAIL", "intent@local");
    }

    /**
     * {@code run_rebase}: rebase HEAD onto {@code upstream}, aborting on any
     * failure.
     */
    static String rebase(Path repo, String upstream) {
        if (GitCli.commitOf(repo, upstream) == null) {
            return REBASE_FAIL_MSG;
        }
        Map<String, String> env = new HashMap<>(rebaseIdentity(repo));
        env.put("GIT_EDITOR", "true");
        Result r = GitCli.runEnv(repo, env, null, "-c", "rebase.autoStash=false", "rebase",
                "--no-verify", upstream);
        if (r.ok()) {
            return null;
        }
        boolean conflict = !GitCli.run(repo, "ls-files", "-u")
                .out()
                .isBlank()
                || (r.out() + r.err()).contains("CONFLICT");
        GitCli.run(repo, "rebase", "--abort");
        return conflict ? CONFLICT_MSG : REBASE_FAIL_MSG;
    }

    private static Map<String, Object> result(boolean ok, String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", ok);
        if (error != null) {
            m.put("error", error);
        }
        return m;
    }

    private static String fetchFailure(RpcException e) {
        return e.detail();
    }

    /**
     * {@code pull_branch}: fetch, then (when checked out) auto-stash, rebase,
     * pop, sync submodules.
     */
    static Map<String, Object> pull(Path repo, String branch) {
        String current = GitStatus.currentBranch(repo);
        try {
            fetch(repo, "origin", branch);
        } catch (RpcException e) {
            return result(false, fetchFailure(e));
        }
        if (!current.equals(branch)) {
            return result(true, null);
        }
        boolean stashed = false;
        if (isDirty(repo)) {
            String before = GitCli.commitOf(repo, "refs/stash");
            Result s = GitCli.runEnv(repo, rebaseIdentity(repo), null, "stash", "push",
                    "--include-untracked", "-m", PULL_STASH_MESSAGE);
            if (!s.ok()) {
                return result(false, "Failed to auto-stash changes: " + s.err().strip());
            }
            String after = GitCli.commitOf(repo, "refs/stash");
            stashed = after != null && !after.equals(before);
        }
        String failure = rebase(repo, "refs/remotes/origin/" + branch);
        if (failure != null) {
            if (stashed) {
                GitCli.run(repo, "stash", "pop");
            }
            return result(false, failure);
        }
        if (stashed) {
            Result apply = GitCli.run(repo, "stash", "apply");
            boolean conflicted = !GitCli.run(repo, "ls-files", "-u")
                    .out()
                    .isBlank();
            if (conflicted) {
                return result(false, POP_CONFLICT_MSG);
            }
            if (!apply.ok()) {
                String msg = (apply.out() + apply.err()).contains("CONFLICT") ? POP_CONFLICT_MSG : "Pull succeeded but failed to restore your local changes: " + apply.err().strip() + ". Your changes are saved in the stash - run 'git stash pop' to restore them.";
                return result(false, msg);
            }
            GitCli.run(repo, "stash", "drop", "-q");
        }
        if (Files.exists(repo.resolve(".gitmodules"))) {
            Result sub = GitCli.run(repo, SUBMODULE_TIMEOUT, "submodule", "update", "--init", "--recursive");
            if (!sub.ok()) {
                String why = sub.exit() == -2 ? "git submodule update timed out after " + SUBMODULE_TIMEOUT.toSeconds() + "s" : "git submodule update failed: " + sub.err().strip();
                return result(false, "Pull succeeded but failed to update submodules: " + why);
            }
        }
        return result(true, null);
    }
}
