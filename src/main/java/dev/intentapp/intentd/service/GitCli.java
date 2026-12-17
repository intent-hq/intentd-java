package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * The git operations behind workspace creation, ported from intentd's {@code
 * intent_git} ({@code worktree::provision_worktree}, {@code
 * branches::ensure_unique_branch_name}, {@code fetch::refresh_workspace_base})
 * on the {@code git} command line instead of libgit2 (recorded decision). Every
 * call runs with {@code GIT_TERMINAL_PROMPT=0} and {@code LC_ALL=C}. One
 * difference from libgit2: {@code git worktree add} names the worktree's admin
 * entry after the folder, not after the workspace id.
 */
final class GitCli {
    private GitCli() {}

    static final Duration FETCH_TIMEOUT = Duration.ofSeconds(100);

    static String enhancedGitPath() {
        var dirs = PathUtils.enhancedPathDirs();
        if (dirs.isEmpty()) {
            return null;
        }
        String sep = File.pathSeparator;
        var joined = new StringBuilder();
        for (Path dir : dirs) {
            String s = dir.toString();
            if (s.isEmpty() || s.contains(sep)) {
                continue;
            }
            if (!joined.isEmpty()) {
                joined.append(sep);
            }
            joined.append(s);
        }
        return joined.isEmpty() ? null : joined.toString();
    }

    static void applyEnhancedGitPath(ProcessBuilder pb) {
        String path = enhancedGitPath();
        if (path != null) {
            pb.environment().put("PATH", path);
        }
    }

    /** A finished git process. */
    record Result(int exit, String out, String err) {
        boolean ok() {
            return exit == 0;
        }
    }

    static Result run(Path dir, Duration timeout, String... args) {
        return exec(dir, timeout, null, Map.of(), args);
    }

    /** {@link #run} with {@code input} written to the process's stdin. */
    static Result runInput(Path dir, String input, String... args) {
        return exec(dir, Duration.ofSeconds(60), input, Map.of(),
                args);
    }

    /** {@link #run} with extra environment and optional stdin. */
    static Result runEnvTimeout(Path dir, Duration timeout, Map<String, String> env,
            String... args) {
        return exec(dir, timeout, null, env, args);
    }

    static Result runEnv(Path dir, Map<String, String> env, String input,
                         String... args) {
        return exec(dir, Duration.ofSeconds(60), input, env, args);
    }

    private static Result exec(Path dir, Duration timeout, String input,
            Map<String, String> env, String... args) {
        var cmd = new ArrayList<String>();
        cmd.add("git");
        cmd.addAll(List.of(args));
        var pb = new ProcessBuilder(cmd).directory(dir.toFile());
        applyEnhancedGitPath(pb);
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        pb.environment().put("LC_ALL", "C");
        pb.environment().putAll(env);
        try {
            Process p = pb.start();
            if (input != null) {
                Thread.ofVirtual().start(() -> {
                    try (var os = p.getOutputStream()) {
                        os.write(input.getBytes(StandardCharsets.UTF_8));
                    } catch (IOException ignored) {
                        // The process exited early; its exit code reports why.
                    }
                });
            } else {
                p.getOutputStream().close();
            }
            byte[][] streams = new byte[2][];
            Thread o = Thread.ofVirtual().start(() -> {
                try {
                    streams[0] = p.getInputStream().readAllBytes();
                } catch (IOException e) {
                    streams[0] = new byte[0];
                }
            });
            Thread e = Thread.ofVirtual().start(() -> {
                try {
                    streams[1] = p.getErrorStream().readAllBytes();
                } catch (IOException ex) {
                    streams[1] = new byte[0];
                }
            });
            if (!p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                p.destroyForcibly();
                p.waitFor();
                o.join();
                e.join();
                return new Result(-2, "", "timeout");
            }
            o.join();
            e.join();
            return new Result(p.exitValue(), new String(streams[0], StandardCharsets.UTF_8), new String(streams[1], StandardCharsets.UTF_8));
        } catch (IOException ex) {
            return new Result(-1, "", "failed to spawn git: " + ex.getMessage());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return new Result(-1, "", "interrupted");
        }
    }

    /** Raw stdout bytes of a successful git command, or null. */
    static byte[] runBytes(Path dir, String... args) {
        var cmd = new ArrayList<String>();
        cmd.add("git");
        cmd.addAll(List.of(args));
        var pb = new ProcessBuilder(cmd)
                .directory(dir.toFile())
                .redirectError(Redirect.DISCARD);
        applyEnhancedGitPath(pb);
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        pb.environment().put("LC_ALL", "C");
        try {
            Process p = pb.start();
            p.getOutputStream().close();
            byte[] out = p.getInputStream().readAllBytes();
            return p.waitFor() == 0 ? out : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    static Result run(Path dir, String... args) {
        return run(dir, Duration.ofSeconds(60), args);
    }

    static boolean isRepo(Path dir) {
        return Files.exists(dir.resolve(".git"));
    }

    /** {@code rev-parse --verify -q <spec>^{commit}}, or null. */
    static String commitOf(Path repo, String spec) {
        Result r = run(repo, "rev-parse", "--verify", "-q", spec + "^{commit}");
        return r.ok() ? r.out().strip() : null;
    }

    /**
     * {@code existing_branch_names}: local names and remote short names (no
     * remote {@code HEAD}).
     */
    static Set<String> branchNames(Path repo) {
        var names = new HashSet<String>();
        Result r = run(repo, "for-each-ref", "--format=%(refname)", "refs/heads", "refs/remotes");
        for (String line : r.out().split("\n")) {
            if (line.startsWith("refs/heads/")) {
                names.add(line.substring("refs/heads/".length()));
            } else if (line.startsWith("refs/remotes/")) {
                String name = line.substring("refs/remotes/".length());
                if (name.endsWith("/HEAD")) {
                    continue;
                }
                int slash = name.indexOf('/');
                names.add(slash < 0 ? name : name.substring(slash + 1));
            }
        }
        return names;
    }

    /**
     * {@code ensure_unique_branch_name}: {@code desired}, else {@code
     * desired-2}, {@code -3}, …
     */
    static String uniqueBranch(Path repo, String desired) {
        Set<String> taken = branchNames(repo);
        if (!taken.contains(desired)) {
            return desired;
        }
        for (int n = 2; ; n++) {
            String candidate = desired + "-" + n;
            if (!taken.contains(candidate)) {
                return candidate;
            }
        }
    }

    /**
     * {@code workspace_base_refresh_branch}: the base branch to fetch, when
     * {@code refs/remotes/<remote>/<base>} exists and is not symbolic.
     */
    static String refreshBranch(Path repo, String baseRef, String remote) {
        if (baseRef == null || baseRef.isEmpty()) {
            return null;
        }
        String prefix = "refs/remotes/" + remote + "/";
        String branch = baseRef.startsWith(prefix) ? baseRef.substring(prefix.length()) : baseRef;
        String tracking = prefix + branch;
        if (branch.equals("HEAD") || !run(repo, "check-ref-format", tracking).ok()) {
            return null;
        }
        if (!run(repo, "show-ref", "--verify", "-q", tracking).ok()) {
            return null;
        }
        // A symbolic tracking ref names no remote branch.
        return run(repo, "symbolic-ref", "-q", tracking).ok() ? null : branch;
    }

    /** {@code classify_fetch_error}. */
    static String classifyFetchError(String stderr) {
        String m = SearchService.lower(stderr);
        Predicate<List<String>> any = needles -> needles.stream().anyMatch(m::contains);
        if (any.test(List.of("host key verification failed"))) {
            return "ssh-host-key";
        }
        if (any.test(List.of("permission denied (publickey", "could not read username", "could not read password",
                "authentication failed", "terminal prompts disabled", "returned error: 401"))) {
            return "auth-required";
        }
        if (any.test(
                List.of(
                        "could not resolve host",
                        "could not resolve hostname",
                        "connection refused",
                        "connection timed out",
                        "operation timed out",
                        "network is unreachable",
                        "no route to host",
                        "failed to connect to",
                        "connection reset by peer",
                        "connection closed by",
                        "kex_exchange_identification",
                        "could not resolve proxy"))) {
            return "network";
        }
        if (any.test(List.of("repository not found", "does not appear to be a git repository", "returned error: 404"))) {
            return "repo-not-found";
        }
        if (any.test(List.of("returned error: 403", "403 forbidden", "denied to"))) {
            return "access-denied";
        }
        return "other";
    }

    /**
     * {@code refresh_workspace_base_with_timeout}: fetch the base branch from
     * the remote; failures are {@code base-refresh-failed} errors.
     */
    static void refreshBase(Path repo, String baseRef, String remote,
                            Duration timeout) {
        String branch = refreshBranch(repo, baseRef, remote);
        if (branch == null) {
            return;
        }
        Result r = run(repo, timeout, "fetch", remote, "+refs/heads/" + branch + ":refs/remotes/" + remote + "/" + branch);
        if (r.ok()) {
            return;
        }
        String category;
        String raw;
        if (r.exit() == -2) {
            category = "timeout";
            raw = timeout.toMillis() >= 1000 ? "git fetch timed out after " + timeout.toSeconds() + "s" : "git fetch timed out after " + timeout.toMillis() + "ms";
        } else {
            raw = r.err()
                   .strip()
                   .isEmpty()
                    ? "git fetch failed" : r.err().strip();
            category = r.exit() == -1 ? "other" : classifyFetchError(raw);
        }
        String detail = boundedTail(redactCredentials(raw), 4096);
        String cause = detail.lines()
                             .map(String::strip)
                             .filter(l -> !l.isEmpty() && !l.toLowerCase(Locale.ROOT).startsWith("hint:") && !l.toLowerCase(Locale.ROOT).startsWith("warning:"))
                             .findFirst()
                             .orElse(detail.strip());
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "base-refresh-failed");
        data.put("category", category);
        data.put("detail", detail);
        data.put("baseRef", branch);
        data.put("remote", remote);
        throw new RpcException(RpcException.INTERNAL, "Couldn't update " + branch + " from " + remote + ": " + cause, data);
    }

    /**
     * {@code workspace_base_refresh_branch}: the remote branch a base refresh
     * will fetch (the base names an existing, non-symbolic tracking branch of
     * {@code remote}), else null.
     */
    static String baseRefreshBranch(Path repo, String baseRef, String remote) {
        if (baseRef == null || baseRef.isEmpty()) {
            return null;
        }
        String prefix = "refs/remotes/" + remote + "/";
        String branch = baseRef.startsWith(prefix) ? baseRef.substring(prefix.length()) : baseRef;
        String tracking = prefix + branch;
        if (branch.equals("HEAD") || !run(repo, "check-ref-format", tracking).ok()) {
            return null;
        }
        boolean found = run(repo, "show-ref", "--verify", "-q", tracking).ok() && !run(repo, "symbolic-ref", "-q", tracking).ok();
        return found ? branch : null;
    }

    static final String NEW_REPO_GITIGNORE = "# Dependencies\nnode_modules/\n.pnpm-store/\n\n# Build outputs\ndist/\nbuild/\nout/\n\n# IDE\n.idea/\n.vscode/\n*.swp\n*.swo\n\n# OS\n.DS_Store\nThumbs.db\n\n# Environment\n.env\n.env.local\n.env.*.local\n\n# Logs\n*.log\nnpm-debug.log*\n";

    /**
     * {@code initialize_repository_blocking}: create the folder, and unless
     * the repository already has a commit, {@code git init -b main}, set the
     * identity (global, else "Intent" / "intent@local"), add a starter
     * {@code .gitignore} and {@code README.md}, and commit everything. Errors
     * are internal with the "workspace.initializeRepository: " prefix. Unlike
     * intentd, an existing {@code .gitignore} or {@code README.md} in the
     * folder is kept (intentd overwrites the user's files).
     */
    static void initializeRepository(Path repo) {
        String pfx = "workspace.initializeRepository: ";
        try {
            Files.createDirectories(repo);
        } catch (IOException e) {
            throw RpcException.internal(pfx + "mkdir " + repo + " failed: " + FileService.ioText(e));
        }
        if (Files.exists(repo.resolve(".git"))) {
            Result head = run(repo, "rev-parse", "HEAD");
            if (head.ok() && !head.out().isEmpty()) {
                return;
            }
        }
        Consumer<String[]> git = args -> {
            Result r = run(repo, args);
            if (r.exit() == -1) {
                throw RpcException.internal(pfx
                        + "git "
                        + String.join(" ", args)
                        + " failed to spawn: "
                        + r.err());
            }
            if (!r.ok()) {
                throw RpcException.internal(pfx
                        + "git "
                        + String.join(" ", args)
                        + " failed: "
                        + r.err().strip());
            }
        };
        git.accept(new String[] {"init", "-b", "main"});
        Function<String, String> global = key -> {
            Result r = run(repo, "config", "--global", key);
            String v = r.ok() ? r.out().strip() : "";
            return v.isEmpty() ? null : v;
        };
        String name = global.apply("user.name");
        String email = global.apply("user.email");
        git.accept(new String[] {"config", "user.name", name == null ? "Intent" : name});
        git.accept(new String[] {"config", "user.email", email == null ? "intent@local" : email});
        Path ignore = repo.resolve(".gitignore");
        if (!Files.exists(ignore, LinkOption.NOFOLLOW_LINKS)) {
            try {
                Files.writeString(ignore, NEW_REPO_GITIGNORE);
            } catch (IOException e) {
                throw RpcException.internal(pfx + "write .gitignore failed: " + FileService.ioText(e));
            }
        }
        Path readme = repo.resolve("README.md");
        if (!Files.exists(readme, LinkOption.NOFOLLOW_LINKS)) {
            String repoName = repo.getFileName() == null ? "workspace" : repo.getFileName().toString();
            try {
                Files.writeString(readme, "# " + repoName + "\n\nA new project created with Intent.\n");
            } catch (IOException e) {
                throw RpcException.internal(pfx + "write README.md failed: " + FileService.ioText(e));
            }
        }
        git.accept(new String[] {"add", "."});
        Result commit = run(repo, "commit", "-m", "Initial commit");
        if (commit.exit() == -1) {
            throw RpcException.internal(pfx + "git commit failed to spawn: " + commit.err());
        }
        if (!commit.ok() && !commit.out().contains("nothing to commit")) {
            throw RpcException.internal(pfx + "git commit failed: " + commit.err().strip());
        }
    }

    /**
     * An {@code isNewRepo} workspace works directly in the repository: check
     * out {@code branch} (an existing one, else created at {@code baseRef} or
     * HEAD, as intentd's {@code checkout_branch} / {@code create_branch_at} /
     * {@code create_branch}); returns HEAD.
     */
    static String directCheckout(Path repo, String branch, String baseRef) {
        boolean done = commitOf(repo, "refs/heads/" + branch) != null && run(repo, "checkout", "-q", branch, "--").ok();
        if (!done) {
            String at;
            if (baseRef != null && !baseRef.isEmpty()) {
                at = commitOf(repo, "refs/heads/" + baseRef);
                if (at == null) {
                    at = commitOf(repo, baseRef);
                }
                if (at == null) {
                    throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: cannot resolve base ref '" + baseRef + "'",
                            ordered("code", "base-ref-unresolvable", "baseRef", baseRef));
                }
            } else {
                at = commitOf(repo, "HEAD");
                if (at == null) {
                    Result sym = run(repo, "symbolic-ref", "-q", "HEAD");
                    throw RpcException.internal("reference '"
                            + (sym.ok() ? sym.out().strip() : "HEAD")
                            + "' not found");
                }
            }
            if (run(repo, "show-ref", "--verify", "-q", "refs/heads/" + branch).ok()) {
                throw RpcException.internal("failed to write reference 'refs/heads/" + branch + "': a reference with that name already exists.");
            }
            Result made = run(repo, "branch", "--no-track", branch, at);
            if (!made.ok()) {
                throw RpcException.internal(made.err().strip());
            }
            Result co = run(repo, "checkout", "-q", branch, "--");
            if (!co.ok()) {
                throw RpcException.internal(co.err().strip());
            }
        }
        return commitOf(repo, "HEAD");
    }

    /**
     * {@code provision_worktree}: create or reuse {@code branch} and add a
     * worktree at {@code worktreePath} on it; returns the checked-out SHA.
     */
    static String provisionWorktree(Path repo, Path worktreePath, String branch,
            String baseRef, String remote) {
        run(repo, "worktree", "prune");
        String base;
        if (baseRef != null && !baseRef.isEmpty()) {
            base = null;
            for (String spec : List.of("refs/remotes/" + remote + "/" + baseRef, "refs/heads/" + baseRef, baseRef)) {
                base = commitOf(repo, spec);
                if (base != null) {
                    break;
                }
            }
            if (base == null) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: cannot resolve base ref '" + baseRef + "'",
                        ordered("code", "base-ref-unresolvable", "baseRef", baseRef));
            }
        } else {
            base = commitOf(repo, "HEAD");
            if (base == null) {
                throw RpcException.internal("git error: reference 'refs/heads/master' not found");
            }
        }
        if (commitOf(repo, "refs/heads/" + branch) == null) {
            String remoteTip = commitOf(repo, "refs/remotes/" + remote + "/" + branch);
            Result made = run(repo, "branch", branch,
                    remoteTip != null ? remoteTip : base);
            if (!made.ok()) {
                throw RpcException.internal("git error: " + made.err().strip());
            }
            if (remoteTip != null) {
                run(repo, "branch", "--set-upstream-to=" + remote + "/" + branch, branch);
            }
        }
        try {
            Files.createDirectories(worktreePath.toAbsolutePath()
                    .getParent());
        } catch (IOException e) {
            throw RpcException.internal("cannot create worktree parent dir: " + e.getMessage());
        }
        Result added = run(repo, "worktree", "add", worktreePath.toString(), branch);
        if (!added.ok()) {
            if (added.err().contains("already checked out") || added.err().contains("already used by worktree")) {
                throw RpcException.invalidParams("invalid params: branch '" + branch + "' is already checked out in another worktree; choose a different branch or remove the conflicting worktree");
            }
            throw RpcException.internal("git error: " + added.err().strip());
        }
        String sha = commitOf(worktreePath, "HEAD");
        return sha == null ? "" : sha;
    }

    /**
     * {@code cleanup_workspace_worktree_locked}: detach the worktree (git
     * removes its folder and admin entry), drop the workspace's {@code
     * .workspace} metadata and the then-empty parent, and delete the branch
     * only when the daemon generated it, it is still the one checked out, and
     * it is not {@code main} / {@code master}.
     */
    static void removeWorktree(Path repo, Path worktree, String branch,
            boolean branchAutoGenerated) {
        Result head = Files.isDirectory(worktree) ? run(worktree, "symbolic-ref", "--short", "-q", "HEAD") : null;
        String checkedOut = head != null && head.ok()
                ? head.out().strip()
                : null;
        if (Files.exists(repo)) {
            Result removed = run(repo, "worktree", "remove", "--force", "--force",
                    worktree.toString());
            if (!removed.ok()) {
                run(repo, "worktree", "prune");
            }
        }
        Path parent = worktree.getParent();
        if (parent != null) {
            Path meta = parent.resolve(".workspace");
            try (var walk = Files.walk(meta)) {
                for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            } catch (IOException | UncheckedIOException ignored) {
                // Already gone.
            }
            try {
                Files.deleteIfExists(parent);
            } catch (IOException ignored) {
                // Not empty.
            }
        }
        if (branchAutoGenerated
                && branch != null
                && branch.equals(checkedOut)
                && !branch.equals("main")
                && !branch.equals("master")
                && Files.exists(repo)) {
            run(repo, "branch", "-D", branch);
        }
    }

    /** An error {@code data} object in serde field order. */
    static Map<String, Object> ordered(Object... kv) {
        var m = new LinkedHashMap<String, Object>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    /**
     * {@code bounded_tail}: the last {@code max} UTF-8 bytes, on a character
     * boundary.
     */
    static String boundedTail(String text, int max) {
        byte[] b = text.getBytes(StandardCharsets.UTF_8);
        if (b.length <= max) {
            return text;
        }
        int start = b.length - max;
        while ((b[start] & 0xC0) == 0x80) {
            start++;
        }
        return new String(b, start, b.length - start, StandardCharsets.UTF_8);
    }

    /**
     * {@code redact::redact_credentials}: mask {@code user[:pass]@} in URLs
     * ({@code ://} authority pass), then in bare {@code user@host} fragments.
     */
    static String redactCredentials(String text) {
        var out = new StringBuilder(text.length());
        String rest = text;
        int scheme;
        while ((scheme = rest.indexOf("://")) >= 0) {
            out.append(rest, 0, scheme + 3);
            rest = rest.substring(scheme + 3);
            int end = rest.length();
            for (int i = 0; i < rest.length(); i++) {
                char ch = rest.charAt(i);
                if (ch == '/'
                        || ch == ' '
                        || ch == '\t'
                        || ch == '\n') {
                    end = i;
                    break;
                }
            }
            String authority = rest.substring(0, end);
            int at = authority.lastIndexOf('@');
            if (at >= 0) {
                out.append("***@").append(authority, at + 1, authority.length());
            } else {
                out.append(authority);
            }
            rest = rest.substring(end);
        }
        out.append(rest);
        return redactBareUserinfo(out.toString());
    }

    private static String redactBareUserinfo(String text) {
        var out = new StringBuilder(text.length());
        String rest = text;
        int at;
        while ((at = rest.indexOf('@')) >= 0) {
            int start = 0;
            for (int i = at - 1; i >= 0; i--) {
                char ch = rest.charAt(i);
                if (ch == ' '
                        || ch == '\t'
                        || ch == '\r'
                        || ch == '\n'
                        || ch == '/'
                        || ch == '\''
                        || ch == '"') {
                    start = i + 1;
                    break;
                }
            }
            out.append(rest, 0, start);
            if (start < at) {
                out.append("***");
            }
            out.append('@');
            rest = rest.substring(at + 1);
        }
        out.append(rest);
        return out.toString();
    }

    /** {@code worktree_folder_slug}. */
    static String folderSlug(String repoName) {
        var slug = new StringBuilder();
        for (int cp : SearchService.lower(repoName)
                .codePoints()
                .toArray()) {
            if (slug.length() >= 50) {
                break;
            }
            if ((cp >= 'a' && cp <= 'z')
                    || (cp >= '0' && cp <= '9')
                    || (cp >= 'A' && cp <= 'Z')) {
                slug.append((char) cp);
            } else if (!slug.isEmpty() && slug.charAt(slug.length() - 1) != '-') {
                slug.append('-');
            }
        }
        String s = slug.toString().replaceAll("-+$", "");
        return s.isEmpty() ? "repo" : s;
    }

    /** {@code known_repo_name}. */
    static String repoName(String explicit, String path) {
        if (explicit != null && !explicit.isEmpty()) {
            return explicit;
        }
        String base = path.substring(path.lastIndexOf('/') + 1);
        return base.isEmpty() ? "Unknown" : base;
    }
}
