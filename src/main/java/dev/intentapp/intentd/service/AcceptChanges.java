package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitHub.Pull;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitStatus.FileStatus;
import dev.intentapp.intentd.service.GitStatus.Status;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code accept-changes.*} (§5.18): the workspace git status for the accept
 * flow, the prepare stats, and the execute pipeline (commit, push, merge to
 * trunk, undo, reset, rebase) plus addRemote. Ports {@code accept_changes.rs}
 * and the {@code ac_*} handlers of intentd's {@code lib.rs}. The forge steps
 * (create-pr, mergePR) go through {@link GitHub}.
 */
final class AcceptChanges {
    static final List<String> ACTIONS = List.of("commit", "push", "create-pr", "merge", "export", "undo-push",
            "undo-commit", "reset-to-trunk", "rebase-onto-trunk");
    private static final String STASH_MESSAGE = "Intent: auto-stash before merge rebase";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final SecretStore secrets;
    private final Map<Path, Object> locks = new ConcurrentHashMap<>();

    AcceptChanges(Store store, EventBus events, AgentService agents,
                  SecretStore secrets) {
        this.store = store;
        this.events = events;
        this.agents = agents;
        this.secrets = secrets;
    }

    /**
     * The review branch of prepare / execute (native review), set once GitLab
     * is wired.
     */
    volatile NativeReview nativeReview;

    void useNativeReview(NativeReview nativeReview) {
        this.nativeReview = nativeReview;
    }

    void register(Router router) {
        router.register("accept-changes.getStatus", (p, c) -> getStatus(requireWs(p)));
        router.register(
                "accept-changes.prepare",
                (p, c) -> {
                    if (p.raw().containsKey("review")) {
                        var nr = nativeReview;
                        if (nr == null) {
                            throw RpcException.invalidParams("Invalid native review parameters");
                        }
                        return nr.prepare(p, c);
                    }
                    String ws = requireWs(p);
                    String action = GitService.requireStr(p, "action");
                    return prepare(ws, action,
                            strArray(p.raw().get("files")));
                });
        router.register("accept-changes.execute",
                (p, c) -> {
                    if (p.raw().containsKey("review")) {
                        var nr = nativeReview;
                        if (nr == null) {
                            throw RpcException.invalidParams("Invalid native review parameters");
                        }
                        return nr.execute(p, c);
                    }
                    String ws = requireWs(p);
                    GitService.requireStr(p, "action");
                    return execute(ws, p.raw());
                });
        router.register("accept-changes.mergePR",
                (p, c) -> {
                    String ws = requireWs(p);
                    if (!(p.raw().get("prNumber") instanceof Long n) || n < 0) {
                        throw RpcException.invalidParams("Missing required parameter: prNumber");
                    }
                    return mergePr(ws, n, GitHubMethods.optStr(p, "mergeMethod"), GitHubMethods.optStr(p, "commitTitle"),
                            GitHubMethods.optStr(p, "commitMessage"));
                });
        router.register("accept-changes.addRemote",
                (p, c) -> addRemote(requireWs(p), GitService.requireStr(p, "remoteUrl")));
    }

    private static String requireWs(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    private static List<String> strArray(Object v) {
        if (!(v instanceof List<?> l)) {
            return null;
        }
        var out = new ArrayList<String>();
        for (Object o : l) {
            if (o instanceof String s) {
                out.add(s);
            }
        }
        return out;
    }

    static String validateAction(String action) {
        if (!ACTIONS.contains(action)) {
            throw RpcException.invalidParams("invalid params: invalid action: " + action);
        }
        return action;
    }

    /** {@code is_safe_ref}. */
    static boolean isSafeRef(String name) {
        if (name.isEmpty()) {
            return false;
        }
        char first = name.charAt(0);
        if (!(isAsciiAlnum(first)
                || first == '.'
                || first == '_'
                || first == '/')) {
            return false;
        }
        for (int i = 1; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!(isAsciiAlnum(c)
                    || c == '.'
                    || c == '_'
                    || c == '-'
                    || c == '/')) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiAlnum(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9');
    }

    /** {@code is_valid_git_remote_url}. */
    static boolean isValidGitRemoteUrl(String url) {
        for (int i = 0; i < url.length(); i++) {
            char c = url.charAt(i);
            if (Character.isWhitespace(c) || ";|&`$(){}[]!#~<>'\"\\".indexOf(c) >= 0) {
                return false;
            }
        }
        if (url.startsWith("https://") || url.startsWith("http://")) {
            return url.length() > "https://".length();
        }
        if (url.startsWith("ssh://") || url.startsWith("git://")) {
            return url.length() > "ssh://".length();
        }
        if (url.startsWith("git@")) {
            String rest = url.substring(4);
            int colon = rest.indexOf(':');
            return colon > 0 && colon < rest.length() - 1;
        }
        return false;
    }

    /** {@code trunk_branch}. */
    static String trunkBranch(WorkspaceRow w) {
        String r = w.str("base_ref");
        if (r == null) {
            return "main";
        }
        if (r.startsWith("origin/")) {
            r = r.substring("origin/".length());
        }
        return r.isEmpty() ? "main" : r;
    }

    /** {@code existing_pr_value}. */
    static Object existingPr(WorkspaceRow w) {
        if (!(w.str("active_pull_request") instanceof String raw) || !(safeParse(raw) instanceof Map<?, ?> pr)) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("number", pr.get("number"));
        m.put("url", pr.get("url"));
        m.put("htmlUrl", pr.get("url"));
        m.put("title", pr.get("title"));
        m.put("state", pr.get("status"));
        return m;
    }

    private static Object safeParse(String raw) {
        try {
            return Json.parse(raw);
        } catch (RuntimeException e) {
            return null;
        }
    }

    static Map<String, Object> minimalStatus(WorkspaceRow w, String trunk) {
        var m = new LinkedHashMap<String, Object>();
        m.put("branch", w.str("branch"));
        m.put("trunkBranch", trunk);
        m.put("aheadOfTrunk", 0L);
        m.put("behindTrunk", 0L);
        m.put("hasRemote", false);
        m.put("isPushed", false);
        m.put("uncommittedCount", 0L);
        m.put("stagedCount", 0L);
        m.put("localCommits", new ArrayList<>());
        m.put("existingPR", existingPr(w));
        m.put("remoteUrl", null);
        m.put("owner", null);
        m.put("repo", null);
        return m;
    }

    static String originUrl(Path wt) {
        Result r = GitCli.run(wt, "config", "--get", "remote.origin.url");
        if (!r.ok()) {
            return null;
        }
        String url = r.out().strip();
        return url.isEmpty() ? null : url;
    }

    static boolean remoteTrackingExists(Path wt, String branch) {
        return !branch.isEmpty() && GitCli.commitOf(wt, "refs/remotes/origin/" + branch) != null;
    }

    static String resolveTrunkRef(Path wt, String trunk, boolean hasRemote) {
        return hasRemote && remoteTrackingExists(wt, trunk)
                ? "origin/" + trunk
                : trunk;
    }

    /** {@code ahead_behind}: (0, 0) when HEAD or the base is missing. */
    static long[] aheadBehind(Path wt, String baseRef) {
        String head = GitCli.commitOf(wt, "HEAD");
        String base = GitCli.commitOf(wt, baseRef);
        if (head == null || base == null) {
            return new long[] {0, 0};
        }
        Result r = GitCli.run(wt, "rev-list", "--left-right", "--count", head + "..." + base);
        if (!r.ok()) {
            return new long[] {0, 0};
        }
        String[] parts = r.out()
                          .strip()
                          .split("\\s+");
        try {
            return new long[] {Long.parseLong(parts[0]), Long.parseLong(parts[1])};
        } catch (RuntimeException e) {
            return new long[] {0, 0};
        }
    }

    /**
     * {@code history_since}: first-parent commits since the base, with the
     * pushed chain.
     */
    static List<Map<String, Object>> historySince(Path wt, String baseRef, int limit) {
        if (GitCli.commitOf(wt, "HEAD") == null) {
            return List.of();
        }
        String base = baseRef == null ? null : GitCli.commitOf(wt, baseRef);
        var commits = base == null ? GitHistory.history(wt, limit, "--first-parent", "HEAD") : GitHistory.history(wt, limit, "--first-parent", "HEAD", "^" + base);
        String branch = GitStatus.currentBranch(wt);
        String upstream = branch.isEmpty() ? null : GitCli.commitOf(wt, "refs/remotes/origin/" + branch);
        boolean chain = false;
        var out = new ArrayList<Map<String, Object>>();
        for (var c : commits) {
            if (upstream != null && !chain) {
                chain = c.hash().equals(upstream) || GitCli.run(wt, "merge-base", "--is-ancestor", c.hash(), upstream).ok();
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("hash", c.hash());
            m.put("message", c.message());
            m.put("author", c.author());
            m.put("date", c.date());
            m.put("isPushed", upstream != null && chain);
            if (c.agentId() != null) {
                m.put("agentId", c.agentId());
            }
            if (c.linkedNoteId() != null) {
                m.put("linkedNoteId", c.linkedNoteId());
            }
            out.add(m);
        }
        return out;
    }

    // ---- the git status refresher (events/git_status_refresher.rs) ----------------------------

    /** Workspaces with a refresh scheduled. */
    private final Set<String> refreshDue = ConcurrentHashMap.newKeySet();

    /**
     * {@code GitStatusRefresher}: file:* events and .git metadata changes
     * ({@link FileWatchers}) schedule one recompute per workspace 1 s after the
     * first trigger of a burst, published as {@code changes:git-status}.
     */
    void startStatusRefresher() {
        if (FileWatchers.disabled()) {
            return;
        }
        events.listen(e -> {
            if (e.get("type") instanceof String type
                    && (type.equals("file:created") || type.equals("file:changed") || type.equals("file:deleted"))
                    && e.get("workspaceId") instanceof String ws
                    && !ws.isEmpty()) {
                triggerRefresh(ws);
            }
        });
        FileWatchers.onGitMetadata = this::triggerRefresh;
    }

    void triggerRefresh(String ws) {
        if (!refreshDue.add(ws)) {
            return;
        }
        Thread.ofVirtual()
                .name("git-status-refresh")
                .start(() -> {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    } finally {
                        refreshDue.remove(ws);
                    }
                    try {
                        refreshWorkspace(ws);
                    } catch (RuntimeException e) {
                        Logger.getLogger(AcceptChanges.class.getName()).warning("git-status refresh failed: " + e.getMessage());
                    }
                });
    }

    /**
     * {@code refresh_workspace}: remote, plain-folder and checkout-less
     * workspaces are skipped; a checkout missing on disk keeps its last
     * published status.
     */
    private void refreshWorkspace(String ws) {
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("is_remote") || w.flag("plain_folder")) {
            return;
        }
        Path wt = GitService.worktreePath(w);
        if (wt == null || !Files.isDirectory(wt)) {
            return;
        }
        var status = statusValue(wt, w);
        if (!Files.isDirectory(wt)) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("status", status);
        events.publish("changes:git-status", ws, data);
    }

    /** {@code build_git_status_value}. */
    Map<String, Object> statusValue(Path wt, WorkspaceRow w) {
        String trunk = trunkBranch(w);
        if (!Files.exists(wt.resolve(".git"))) {
            return minimalStatus(w, trunk);
        }
        var status = GitStatus.status(wt);
        String branch = status.branch().isEmpty() ? w.str("branch") : status.branch();
        String remoteUrl = originUrl(wt);
        boolean hasRemote = remoteUrl != null;
        boolean isPushed = hasRemote && remoteTrackingExists(wt, branch);
        String trunkRef = resolveTrunkRef(wt, trunk, hasRemote);
        long[] ab = aheadBehind(wt, trunkRef);
        var commits = historySince(wt, trunkRef, 200);
        var uncommitted = new HashSet<String>();
        var staged = new HashSet<String>();
        for (var f : status.files()) {
            uncommitted.add(f.path());
            if (f.staged()) {
                staged.add(f.path());
            }
        }
        String owner = null;
        String repo = null;
        if (remoteUrl != null) {
            var parsed = GitRemoteUrl.parse(remoteUrl);
            var gh = parsed == null ? null : parsed.githubRepo();
            if (gh != null) {
                owner = gh.owner();
                repo = gh.name();
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("branch", branch);
        m.put("trunkBranch", trunk);
        m.put("aheadOfTrunk", ab[0]);
        m.put("behindTrunk", ab[1]);
        m.put("hasRemote", hasRemote);
        m.put("isPushed", isPushed);
        m.put("uncommittedCount", (long) uncommitted.size());
        m.put("stagedCount", (long) staged.size());
        m.put("localCommits", commits);
        m.put("existingPR", existingPr(w));
        m.put("remoteUrl", remoteUrl);
        m.put("owner", owner);
        m.put("repo", repo);
        m.put("gitStatus", GitStatus.toWire(status));
        String identity = historyIdentity(wt, w);
        if (identity != null) {
            m.put("historyIdentity", identity);
        }
        return m;
    }

    /**
     * {@code history_refresh_identity}: a digest of the refs the history view
     * depends on (HEAD, branch, upstream, base refs, fallback, boundary).
     */
    static String historyIdentity(Path wt, WorkspaceRow w) {
        if (GitCli.run(wt, "rev-parse", "--is-shallow-repository")
                .out()
                .strip()
                .equals("true")) {
            return null;
        }
        var before = refInputs(wt, w);
        if (before == null) {
            return null;
        }
        String boundary = FileTracking.resolveBoundary(wt, w.str("base_ref"), w.str("base_commit_sha"));
        if ((w.str("base_ref") != null || w.str("base_commit_sha") != null) && boundary == null) {
            return null;
        }
        var after = refInputs(wt, w);
        if (after == null || !Json.write(before).equals(Json.write(after))) {
            return null;
        }
        var list = new ArrayList<Object>();
        list.add(before);
        list.add(boundary);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(Json.write(list)
                    .getBytes(StandardCharsets.UTF_8));
            var sb = new StringBuilder("v1:");
            for (byte b : digest) {
                sb.append(String.format("%02x", b & 0xff));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            return null;
        }
    }

    private static Map<String, Object> refInputs(Path wt, WorkspaceRow w) {
        String head = GitCli.commitOf(wt, "HEAD");
        if (head == null) {
            return null;
        }
        String branch = GitStatus.currentBranch(wt);
        String upstream = branch.isEmpty() ? null : GitCli.commitOf(wt, "refs/remotes/origin/" + branch);
        var boundaryRefs = new ArrayList<Object>();
        String base = w.str("base_ref");
        if (base != null) {
            boundaryRefs.add(GitCli.commitOf(wt, "origin/" + base));
            boundaryRefs.add(GitCli.commitOf(wt, base));
        }
        String fallback = w.str("base_commit_sha") == null ? null : GitCli.commitOf(wt, w.str("base_commit_sha"));
        var m = new LinkedHashMap<String, Object>();
        m.put("head", head);
        m.put("branch", branch);
        m.put("upstream", upstream);
        m.put("baseRef", base);
        m.put("baseCommitSha", w.str("base_commit_sha"));
        m.put("boundaryRefs", boundaryRefs);
        m.put("fallbackOid", fallback);
        return m;
    }

    private WorkspaceRow workspace(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElse(null);
    }

    /** {@code ac_get_status}. */
    Map<String, Object> getStatus(String wsId) {
        var w = workspace(wsId);
        if (w == null) {
            throw RpcException.internal("Workspace not found: " + wsId);
        }
        String trunk = trunkBranch(w);
        Path wt = w.flag("is_remote") ? null : GitService.worktreePath(w);
        if (wt == null) {
            return minimalStatus(w, trunk);
        }
        return statusValue(wt, w);
    }

    static Map<String, Object> prepareInvalid(String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("valid", false);
        m.put("warnings", new ArrayList<>());
        m.put("errors", List.of(error));
        m.put("filesCount", 0L);
        m.put("additions", 0L);
        m.put("deletions", 0L);
        m.put("files", new ArrayList<>());
        return m;
    }

    private record PrepFile(String path, long additions, long deletions,
                            boolean staged) {}

    /** {@code ac_prepare} / {@code build_prepare_value}. */
    Map<String, Object> prepare(String wsId, String action, List<String> filter) {
        validateAction(action);
        var w = workspace(wsId);
        if (w == null) {
            return prepareInvalid("Workspace not found");
        }
        Path wt = GitService.worktreePath(w);
        if (wt == null) {
            return prepareInvalid("Workspace has no path");
        }
        String trunk = trunkBranch(w);
        boolean hasGit = Files.exists(wt.resolve(".git"));
        boolean hasRemote = hasGit && originUrl(wt) != null;
        String trunkRef = resolveTrunkRef(wt, trunk, hasRemote);
        var warnings = new ArrayList<String>();
        var errors = new ArrayList<String>();
        if ((action.equals("push") || action.equals("create-pr")) && !hasRemote) {
            errors.add("No remote configured for this repository");
        }
        if (action.equals("merge") && hasGit) {
            long behind = aheadBehind(wt, trunkRef)[1];
            if (behind > 0) {
                warnings.add("Branch is " + behind + " commits behind " + trunk + ". Consider rebasing first.");
            }
        }
        long additions = 0;
        long deletions = 0;
        var files = new ArrayList<PrepFile>();
        if (hasGit) {
            if (GitCli.commitOf(wt, trunkRef) != null && GitCli.commitOf(wt, "HEAD") != null) {
                for (var fd : numstat(wt, "diff", "--numstat", "-z", "--no-renames",
                        trunkRef + "...HEAD")) {
                    additions += fd.additions();
                    deletions += fd.deletions();
                }
            }
            for (var fd : numstat(wt, "diff", "--numstat", "-z", "--no-renames", "--cached")) {
                additions += fd.additions();
                deletions += fd.deletions();
                files.add(new PrepFile(fd.path(), fd.additions(), fd.deletions(),
                        true));
            }
            for (var fd : numstat(wt, "diff", "--numstat", "-z", "--no-renames")) {
                additions += fd.additions();
                deletions += fd.deletions();
                files.add(new PrepFile(fd.path(), fd.additions(), fd.deletions(),
                        false));
            }
            for (var f : GitStatus.status(wt).files()) {
                if (files.stream().noneMatch(p -> p.path().equals(f.path()) && p.staged() == f.staged())) {
                    files.add(new PrepFile(f.path(), 0, 0, f.staged()));
                }
            }
        }
        if (filter != null && !filter.isEmpty()) {
            files.removeIf(f -> !filter.contains(f.path()));
        }
        var unique = new HashSet<String>();
        files.forEach(f -> unique.add(f.path()));
        var messages = (hasGit ? historySince(wt, trunkRef, 200) : List.<Map<String, Object>>of()).stream()
                .map(c -> (String) c.get("message"))
                .toList();
        String suggested = messages.size() == 1 ? messages.getFirst() : String.join("\n- ", messages);
        String title = w.str("title") == null || w.str("title").isEmpty()
                ? "Changes"
                : w.str("title");
        String prTitle = messages.size() == 1 ? messages.getFirst() : title + " (" + messages.size() + " commits)";
        var fileRows = new ArrayList<Object>();
        for (var f : files) {
            var m = new LinkedHashMap<String, Object>();
            m.put("path", f.path());
            m.put("additions", f.additions());
            m.put("deletions", f.deletions());
            m.put("staged", f.staged());
            fileRows.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("valid", errors.isEmpty());
        out.put("warnings", warnings);
        out.put("errors", errors);
        out.put("suggestedCommitMessage", suggested);
        out.put("suggestedPRTitle", prTitle);
        out.put("suggestedPRBody", "");
        out.put("filesCount", (long) unique.size());
        out.put("additions", additions);
        out.put("deletions", deletions);
        out.put("files", fileRows);
        return out;
    }

    /** {@code git diff --numstat -z} rows; binary files count 0/0. */
    private static List<PrepFile> numstat(Path wt, String... args) {
        Result r = GitCli.run(wt, args);
        var out = new ArrayList<PrepFile>();
        if (!r.ok()) {
            return out;
        }
        for (String rec : r.out().split("\0")) {
            String[] parts = rec.split("\t", 3);
            if (parts.length < 3 || parts[2].isEmpty()) {
                continue;
            }
            long add = parts[0].equals("-") ? 0 : Long.parseLong(parts[0].strip());
            long del = parts[1].equals("-") ? 0 : Long.parseLong(parts[1]);
            out.add(new PrepFile(parts[2], add, del, false));
        }
        return out;
    }

    // ---- execute -------------------------------------------------------------------------------

    static Map<String, Object> step(String id, String name, String status,
            String message, String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("name", name);
        m.put("status", status);
        if (message != null) {
            m.put("message", message);
        }
        if (error != null) {
            m.put("error", error);
        }
        return m;
    }

    static Map<String, Object> result(boolean success, List<Object> steps, Map<String, Object> result,
            String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("success", success);
        m.put("steps", steps);
        if (result != null && !result.isEmpty()) {
            m.put("result", result);
        }
        if (error != null) {
            m.put("error", error);
        }
        return m;
    }

    /** A handler failure that already built its {@code AcceptChangesResult}. */
    private static final class Failed extends RuntimeException {
        final Map<String, Object> value;

        Failed(Map<String, Object> value) {
            super(null, null, false, false);
            this.value = value;
        }
    }

    /** {@code ac_step_failure}. */
    private static Failed stepFailure(List<Object> steps, String id, String name,
            String stepError, String topError) {
        var copy = new ArrayList<>(steps);
        copy.add(step(id, name, "failed", null, stepError));
        return new Failed(result(false, copy, null, topError));
    }

    /** {@code fail_step}: the domain error's text on the step and the result. */
    private static Map<String, Object> failStep(String id, String name, List<Object> steps,
            Map<String, Object> res, RuntimeException e) {
        String msg = e instanceof RpcException r ? AgentBindings.errorText(r) : String.valueOf(e.getMessage());
        var copy = new ArrayList<>(steps);
        copy.add(step(id, name, "failed", null, msg));
        return result(false, copy, res, msg);
    }

    private record UndoMeta(String agentId, String linkedNoteId, List<String> files) {}

    @SuppressWarnings("unchecked")
    Map<String, Object> execute(String wsId, Map<String, Object> params) {
        String action = validateAction((String) params.get("action"));
        List<String> files = strArray(params.get("files"));
        String commitMessage = params.get("commitMessage") instanceof String s ? s : null;
        String targetBranch = params.get("targetBranch") instanceof String s ? s : null;
        String prTitle = params.get("prTitle") instanceof String s ? s : null;
        String prBody = params.get("prBody") instanceof String s ? s : null;
        var options = params.get("options") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.<String, Object>of();
        boolean stageUnstaged = Boolean.TRUE.equals(options.get("stageUnstaged"));
        boolean pushAfter = Boolean.TRUE.equals(options.get("pushAfterCommit"));
        boolean createPrAfter = Boolean.TRUE.equals(options.get("createPRAfterPush"));
        boolean rebaseFirst = Boolean.TRUE.equals(options.get("rebaseFirst"));
        boolean localOnly = Boolean.TRUE.equals(options.get("localOnly"));
        String upTo = params.get("upToCommitHash") instanceof String s ? s : null;
        String strategy = params.get("mergeStrategy") instanceof String s ? s : null;
        var undoMeta = new ArrayList<UndoMeta>();
        if (params.get("undoCommitsMetadata") instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof Map<?, ?> m) {
                    var fl = strArray(m.get("files"));
                    undoMeta.add(
                            new UndoMeta(
                                    m.get("agentId") instanceof String a ? a : null,
                                    m.get("linkedNoteId") instanceof String n ? n : null,
                                    fl == null ? List.of() : fl));
                }
            }
        }
        var w = workspace(wsId);
        if (w == null) {
            throw RpcException.internal("Workspace not found: " + wsId);
        }
        String trunk = trunkBranch(w);
        if (w.flag("is_remote")) {
            String msg = "remote workspaces are not supported by intentd yet";
            return result(false, List.of(step(action, "Execute", "failed", null, msg)), null, msg);
        }
        Path wt = GitService.worktreePath(w);
        if (wt == null) {
            throw RpcException.internal("Workspace has no path: " + wsId);
        }
        String branch = w.str("branch");
        synchronized (locks.computeIfAbsent(wt.toAbsolutePath().normalize(),
                k -> new Object())) {
            var steps = new ArrayList<Object>();
            var res = new LinkedHashMap<String, Object>();
            try {
                switch (action) {
                    case "commit" -> {
                        try {
                            String hash = commit(wsId, wt, commitMessage, files, stageUnstaged);
                            steps.add(step("commit", "Commit changes", "completed",
                                    "Committed " + hash.substring(0, Math.min(7, hash.length())), null));
                            res.put("commitHash", hash);
                        } catch (RpcException e) {
                            return failStep("commit", "Commit changes", steps, res, e);
                        }
                        if (pushAfter) {
                            try {
                                res.put("pushedSha", push(wsId, wt, branch));
                                steps.add(step("push", "Push to remote", "completed", null, null));
                            } catch (RpcException e) {
                                return failStep("push", "Push to remote", steps, res, e);
                            }
                        }
                        if (createPrAfter) {
                            try {
                                createPr(wsId, res, prTitle, prBody, targetBranch);
                                steps.add(step("create-pr", "Create pull request", "completed", null, null));
                            } catch (RpcException e) {
                                return failStep("create-pr", "Create pull request", steps, res, e);
                            }
                        }
                    }
                    case "push" -> {
                        try {
                            res.put("pushedSha", push(wsId, wt, branch));
                            steps.add(step("push", "Push to remote", "completed", null, null));
                        } catch (RpcException e) {
                            return failStep("push", "Push to remote", steps, res, e);
                        }
                    }
                    case "create-pr" -> {
                        try {
                            createPr(wsId, res, prTitle, prBody, targetBranch);
                            steps.add(step("create-pr", "Create pull request", "completed", null, null));
                        } catch (RpcException e) {
                            return failStep("create-pr", "Create pull request", steps, res, e);
                        }
                    }
                    case "undo-commit" -> undoCommit(wsId, wt, upTo, undoMeta, steps);
                    case "undo-push" -> undoPush(wt, branch, upTo, steps);
                    case "reset-to-trunk" -> resetToTrunk(wt, trunk, steps, res);
                    case "rebase-onto-trunk" -> rebaseOntoTrunk(wt, branch, trunk, steps, res);
                    case "merge" -> merge(wsId, wt, branch, trunk, strategy, rebaseFirst,
                            localOnly, commitMessage, steps, res);
                    default -> {
                        String msg = "the '" + action + "' action is not supported by intentd yet";
                        steps.add(step(action, "Execute", "failed", null, msg));
                        return result(false, steps, null, msg);
                    }
                }
            } catch (Failed f) {
                return f.value;
            }
            emitAfterMutation(wsId, wt);
            return result(true, steps, res, null);
        }
    }

    /**
     * {@code ac_create_pr}: an already-linked PR is reused; otherwise the
     * forge opens one from the workspace branch, the link is saved, {@code
     * pr:linked} goes out and pushed attribution moves to the PR stage.
     */
    private void createPr(String wsId, Map<String, Object> res, String title,
                          String body, String target) {
        var w = workspace(wsId);
        if (w == null) {
            throw RpcException.internal("Workspace not found: " + wsId);
        }
        if (w.cols().get("pr_number") instanceof Long n) {
            res.put("prNumber", n);
            res.put("prUrl", w.str("pr_url") == null ? "" : w.str("pr_url"));
            return;
        }
        String owner = w.str("repository_owner");
        String name = w.str("repository_name");
        if (owner == null || name == null) {
            throw RpcException.internal("No remote configured for this repository");
        }
        String branch = w.str("branch");
        String base = target != null && !target.isEmpty()
                ? target
                : trunkBranch(w);
        String prTitle = title != null && !title.isEmpty()
                ? title
                : branch;
        Pull pr;
        try {
            pr = GitHub.open(secrets).createPr(owner, name, prTitle, body, branch, base,
                    false);
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
        var info = prInfo(pr);
        var data = store.tx(
                db -> {
                    var cur = store.findWorkspace(db, wsId).orElseThrow();
                    var list = upsertPrInfo(cur.str("pull_requests"), info);
                    store.exec(
                            db,
                            "UPDATE workspace SET pr_number = ?, pr_url = ?, pr_status = ?, active_pull_request = ?, pull_requests = ?, updated_at = ? WHERE id = ?",
                            pr.number(),
                            pr.url(),
                            info.get("status"),
                            Json.write(info),
                            Json.write(list),
                            Ids.now(),
                            wsId);
                    var d = new LinkedHashMap<String, Object>();
                    d.put("workspaceId", wsId);
                    d.put("prNumber", pr.number());
                    d.put("prUrl", pr.url());
                    d.put("prStatus", info.get("status"));
                    d.put("activePullRequest", info);
                    d.put("pullRequests", list);
                    return d;
                });
        events.publish("pr:linked", wsId, data);
        moveStage(wsId, "pushed", "pull_request");
        res.put("prNumber", pr.number());
        res.put("prUrl", pr.url());
    }

    /** {@code derive_pr_status}: merged, closed, then draft before open. */
    static String prStatus(Pull pr) {
        return switch (pr.state()) {
            case "merged" -> "Merged";
            case "closed" -> "Closed";
            default -> pr.draft() ? "Draft" : "Open";
        };
    }

    /** {@code build_pr_info}: the persisted {@code PullRequestInfo}. */
    static Map<String, Object> prInfo(Pull pr) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", Long.toString(pr.number()));
        m.put("number", pr.number());
        m.put("url", pr.url());
        m.put("title", pr.title());
        m.put("status", prStatus(pr));
        m.put("createdAt", pr.createdAt());
        m.put("updatedAt", pr.updatedAt());
        if (!pr.targetBranch().isEmpty()) {
            m.put("baseRef", pr.targetBranch());
        }
        if (!pr.sourceBranch().isEmpty()) {
            m.put("headRef", pr.sourceBranch());
        }
        if (pr.headSha() != null && !pr.headSha().isEmpty()) {
            m.put("headSha", pr.headSha());
        }
        if (!pr.author().isEmpty()) {
            m.put("author", pr.author());
        }
        if (pr.mergeable() != null) {
            m.put("mergeable", pr.mergeable());
        }
        if (pr.mergeableState() != null) {
            m.put("mergeableState", pr.mergeableState());
        }
        m.put("isDraft", pr.draft());
        return m;
    }

    /**
     * {@code upsert_pr_info}: replace the entry with the same number (merging
     * duplicates at the first one's place) or append; a queued entry with the
     * same URL and head lends an open snapshot its merge-queue flag.
     */
    @SuppressWarnings("unchecked")
    static List<Object> upsertPrInfo(String raw, Map<String, Object> info) {
        var items = new ArrayList<Object>();
        if (raw != null && safeParse(raw) instanceof List<?> l) {
            items.addAll(l);
        }
        Object number = info.get("number");
        int first = -1;
        for (int i = 0; i < items.size(); i++) {
            if (items.get(i) instanceof Map<?, ?> m && number.equals(m.get("number"))) {
                if (first < 0) {
                    first = i;
                    carryMergeQueue(info, (Map<String, Object>) m);
                }
            }
        }
        if (first < 0) {
            items.add(info);
            return items;
        }
        int at = first;
        var out = new ArrayList<Object>();
        for (int i = 0; i < items.size(); i++) {
            if (i == at) {
                out.add(info);
            } else if (!(items.get(i) instanceof Map<?, ?> m && number.equals(m.get("number")))) {
                out.add(items.get(i));
            }
        }
        return out;
    }

    /** {@code carry_merge_queue_signal}. */
    static void carryMergeQueue(Map<String, Object> fresh, Map<String, Object> previous) {
        if (fresh.get("isInMergeQueue") != null
                || !Boolean.TRUE.equals(previous.get("isInMergeQueue"))
                || !(previous.get("url") instanceof String pu)
                || !ModelNames.asciiLower(pu).equals(ModelNames.asciiLower((String) fresh.get("url")))) {
            return;
        }
        boolean open = "Open".equals(fresh.get("status")) && !Boolean.TRUE.equals(fresh.get("isDraft"));
        Object a = fresh.get("headSha");
        if (open && a != null && a.equals(previous.get("headSha"))) {
            fresh.put("isInMergeQueue", true);
        }
    }

    /** {@code ac_commit}: stage the requested (or every changed) path and commit. */
    String commit(String wsId, Path wt, String message,
                  List<String> files, boolean stageUnstaged) {
        if (message == null || message.strip().isEmpty()) {
            throw RpcException.internal("Commit message is required");
        }
        List<String> toStage = files != null && !files.isEmpty()
                ? files
                : stageUnstaged ? GitService.changedPaths(wt) : List.of();
        if (!toStage.isEmpty()) {
            GitStage.stage(wt, toStage);
        }
        var outcome = GitCommit.commitIndex(wt, GitCommit.buildMessage(message, null, null));
        for (String path : outcome.files()) {
            String key = FileTracking.normalizePath(path);
            store.tx(db -> {
                store.exec(db, "UPDATE tracked_changes SET stage = 'committed', updated_at = ? WHERE workspace_id = ? AND path = ? AND stage IN ('staged', 'unstaged')",
                        Ids.now(), wsId, key);
                return null;
            });
        }
        return outcome.hash();
    }

    /** {@code ac_push}. */
    String push(String wsId, Path wt, String branch) {
        if (originUrl(wt) == null) {
            throw RpcException.internal("No remote configured for this repository");
        }
        var outcome = GitRemoteOps.push(wt, "origin", branch, false);
        moveStage(wsId, "committed", "pushed");
        return outcome.sha();
    }

    void moveStage(String wsId, String from, String to) {
        store.tx(db -> store.exec(db, "UPDATE tracked_changes SET stage = ?, updated_at = ? WHERE workspace_id = ? AND stage = ?",
                to, Ids.now(), wsId, from));
    }

    private void undoCommit(String wsId, Path wt, String hash,
                            List<UndoMeta> meta, List<Object> steps) {
        if (hash == null || hash.isEmpty()) {
            throw new Failed(result(false, new ArrayList<>(steps), null, "Commit hash required for undo-commit"));
        }
        Result r = GitCli.run(wt, "reset", "--soft", hash);
        if (!r.ok()) {
            throw stepFailure(steps, "undo-commit", "Undo local commit", ie(r), "Failed to undo commit");
        }
        restoreUndoAttribution(wsId, wt, meta);
        steps.add(step("undo-commit", "Undo local commit", "completed", null, null));
    }

    /**
     * {@code ac_restore_undo_attribution}: re-attribute the undone paths to
     * their agents.
     */
    private void restoreUndoAttribution(String wsId, Path wt, List<UndoMeta> meta) {
        if (meta.isEmpty() || agents.runtime.fileTracking == null) {
            return;
        }
        var byPath = new HashMap<String, Object[]>();
        for (var f : GitStatus.files(wt, false)) {
            String word = switch (f.status()) {
                case "A", "?" -> "added";
                case "D" -> "deleted";
                default -> "modified";
            };
            String key = FileTracking.normalizePath(f.path());
            var entry = byPath.computeIfAbsent(key,
                    k -> new Object[] {f.staged(), word});
            if (f.staged()) {
                entry[0] = true;
                entry[1] = word;
            }
        }
        for (var m : meta) {
            if (m.agentId() == null) {
                continue;
            }
            for (String file : m.files()) {
                String key = FileTracking.normalizePath(file);
                var hit = byPath.get(key);
                if (hit == null) {
                    continue;
                }
                agents.runtime.fileTracking.trackChange(
                        wsId,
                        key,
                        (Boolean) hit[0] ? "staged" : "unstaged",
                        (String) hit[1],
                        m.agentId(),
                        m.linkedNoteId(),
                        null);
            }
        }
    }

    private void undoPush(Path wt, String branch, String hash,
                          List<Object> steps) {
        if (hash == null || hash.isEmpty()) {
            throw new Failed(result(false, new ArrayList<>(steps), null, "Commit hash required for undo-push"));
        }
        Result r = GitCli.run(wt, "push", "--force", "--no-verify", "origin",
                hash + ":refs/heads/" + branch);
        if (!r.ok()) {
            throw stepFailure(steps, "undo-push", "Undo pushed commits", ie(r), "Failed to undo push");
        }
        fetchQuietly(wt, branch);
        steps.add(step("undo-push", "Undo pushed commits", "completed", null, null));
    }

    private static void fetchQuietly(Path wt, String branch) {
        try {
            GitRemoteOps.fetch(wt, "origin", branch);
        } catch (RuntimeException e) {
            // best-effort, like git_fetch_bounded's ignored result
        }
    }

    private void resetToTrunk(Path wt, String trunk, List<Object> steps,
            Map<String, Object> res) {
        Status status;
        try {
            status = GitStatus.status(wt);
        } catch (RuntimeException e) {
            throw stepFailure(steps, "reset-to-trunk", "Reset to trunk", "Failed to verify worktree state", "Unable to verify worktree is clean before reset. Please try again.");
        }
        if (!status.files().isEmpty()) {
            throw stepFailure(steps, "reset-to-trunk", "Reset to trunk", "Cannot reset: uncommitted or staged changes exist", "Cannot reset while there are uncommitted or staged changes. Please commit or discard changes first.");
        }
        if (!isSafeRef(trunk)) {
            throw stepFailure(steps, "reset-to-trunk", "Reset to trunk", "Invalid trunk branch name", "Invalid trunk branch name: " + trunk);
        }
        boolean hasRemote = originUrl(wt) != null;
        if (hasRemote) {
            fetchQuietly(wt, trunk);
        }
        String target = hasRemote ? "origin/" + trunk : trunk;
        Result r = GitCli.run(wt, "reset", "--hard", target);
        if (!r.ok()) {
            throw stepFailure(steps, "reset-to-trunk", "Reset to trunk", ie(r), "Failed to reset to trunk");
        }
        String head = GitCli.commitOf(wt, "HEAD");
        if (head == null) {
            throw stepFailure(steps, "reset-to-trunk", "Reset to trunk", "HEAD does not resolve", "Failed to reset to trunk");
        }
        steps.add(step("reset-to-trunk", "Reset to trunk", "completed", null, null));
        res.put("newHeadSha", head);
    }

    /**
     * {@code rebase_with_autostash}: stash, rebase, restore. Null on success,
     * else the error.
     */
    static String rebaseWithAutostash(Path wt, String trunkRef) {
        boolean stashed = false;
        if (GitRemoteOps.isDirty(wt)) {
            Result s = GitCli.run(wt, "stash", "push", "--include-untracked", "-m", STASH_MESSAGE);
            if (!s.ok()) {
                return "Failed to stash uncommitted changes before rebase. Please commit or stash your changes manually and retry.";
            }
            stashed = !s.out().contains("No local changes");
        }
        String error = GitRemoteOps.rebase(wt, trunkRef);
        if (stashed) {
            Result pop = GitCli.run(wt, "stash", "pop");
            if (!pop.ok()) {
                boolean conflict = (pop.out() + pop.err()).contains("CONFLICT") || (pop.out() + pop.err()).contains("conflict");
                if (error == null) {
                    return conflict ? "Rebase succeeded but your local changes conflict with the rebased code. Please resolve the conflicts in your working tree and then run 'git stash drop' to clean up the stash." : "Rebase succeeded but failed to restore your local changes. Your changes are saved in the stash - run 'git stash pop' to restore them.";
                }
                error = error + (conflict ? " Your uncommitted changes were partially applied with conflicts — resolve the conflicts in your working tree and run `git stash drop` to clean up." : " Your uncommitted changes are still in the stash — run `git stash pop` to recover them.");
            }
        }
        return error;
    }

    private void rebaseOntoTrunk(Path wt, String branch, String trunk,
            List<Object> steps, Map<String, Object> res) {
        String name = "Rebase onto trunk";
        if (!isSafeRef(trunk)) {
            throw stepFailure(steps, "rebase-onto-trunk", name, "Invalid trunk branch name", "Invalid trunk branch name: " + trunk);
        }
        if (!isSafeRef(branch)) {
            throw stepFailure(steps, "rebase-onto-trunk", name, "Invalid branch name", "Invalid branch name: " + branch);
        }
        boolean hasRemote = originUrl(wt) != null;
        String trunkRef = hasRemote ? "origin/" + trunk : trunk;
        if (hasRemote) {
            fetchQuietly(wt, trunk);
        }
        if (hasConflicts(wt, branch, trunkRef)) {
            throw stepFailure(steps, "rebase-onto-trunk", name, "Conflicts detected. Please rebase manually.", "Conflicts detected. Please rebase manually.");
        }
        String captured = GitCli.commitOf(wt, trunkRef);
        String error = rebaseWithAutostash(wt, trunkRef);
        if (error != null) {
            throw stepFailure(steps, "rebase-onto-trunk", name, error, error);
        }
        steps.add(step("rebase-onto-trunk", name, "completed", null, null));
        res.put("autoRebased", true);
        if (captured != null) {
            res.put("newBaseSha", captured);
        }
    }

    /** A git failure as intentd's {@code Error::Internal} displays it. */
    private static String ie(Result r) {
        return "internal error: " + r.err().strip();
    }

    private static boolean hasConflicts(Path wt, String branch, String trunkRef) {
        try {
            return !GitMerge.conflicts(wt, branch, trunkRef).isEmpty();
        } catch (RuntimeException e) {
            return false;
        }
    }

    private void merge(
            String wsId,
            Path wt,
            String branch,
            String trunk,
            String strategy,
            boolean rebaseFirst,
            boolean localOnly,
            String commitMessage,
            List<Object> steps,
            Map<String, Object> res) {
        String name = "Merge to trunk";
        Status status;
        try {
            status = GitStatus.status(wt);
        } catch (RpcException e) {
            throw stepFailure(steps, "merge", name, AgentBindings.errorText(e),
                    AgentBindings.errorText(e));
        }
        if (status.files()
                  .stream()
                  .anyMatch(FileStatus::staged)) {
            String message = commitMessage != null && !commitMessage.strip().isEmpty()
                    ? commitMessage
                    : "Changes for merge to " + trunk;
            try {
                commit(wsId, wt, message, null, false);
                steps.add(step("commit", "Commit staged changes", "completed", null, null));
            } catch (RpcException e) {
                throw stepFailure(steps, "commit", "Commit staged changes", AgentBindings.errorText(e), "Failed to commit staged changes");
            }
        }
        boolean hasRemote = originUrl(wt) != null;
        boolean isPushed = hasRemote && remoteTrackingExists(wt, branch);
        boolean diverged = isPushed && !GitCli.run(wt, "merge-base", "--is-ancestor", "origin/" + branch, branch).ok();
        boolean remoteTrunk = false;
        if (!localOnly && hasRemote) {
            Result ls = GitCli.run(wt, "ls-remote", "--heads", "origin", "refs/heads/" + trunk);
            if (!ls.ok()) {
                throw stepFailure(steps, "merge", name, null, "Unable to reach remote 'origin'. Check your network connection and authentication.");
            }
            remoteTrunk = !ls.out().isBlank();
        }
        if (remoteTrunk) {
            try {
                GitRemoteOps.fetch(wt, "origin", trunk);
            } catch (RpcException e) {
                throw stepFailure(steps, "merge", name, AgentBindings.errorText(e),
                        AgentBindings.errorText(e));
            }
        }
        String trunkRef = remoteTrunk ? "origin/" + trunk : trunk;
        if (rebaseFirst) {
            String error = rebaseWithAutostash(wt, trunkRef);
            if (error != null) {
                throw stepFailure(steps, "merge", name, error, error);
            }
        }
        if (remoteTrunk) {
            boolean force = (rebaseFirst && isPushed) || diverged;
            pushRefspec(wt, "HEAD", branch, force, steps, name,
                    null);
        }
        boolean canFastForward = GitCli.run(wt, "merge-base", "--is-ancestor", trunkRef, "HEAD").ok();
        boolean autoRebased = false;
        String rebaseBase = null;
        if (!canFastForward) {
            if (hasConflicts(wt, branch, trunkRef)) {
                throw stepFailure(steps, "merge", name, "Conflicts detected. Please rebase manually.", "Conflicts detected. Please rebase manually.");
            }
            String captured = GitCli.commitOf(wt, trunkRef);
            String error = rebaseWithAutostash(wt, trunkRef);
            if (error != null) {
                throw stepFailure(steps, "merge", name, error, error);
            }
            autoRebased = true;
            rebaseBase = captured;
            if (remoteTrunk) {
                pushRefspec(wt, "HEAD", branch, true, steps, name,
                        "Failed to push after rebase.");
            }
        }
        String mergeHash;
        if ("squash".equals(strategy)) {
            String parent = GitCli.commitOf(wt, trunkRef);
            if (parent == null) {
                throw stepFailure(steps, "merge", name, "cannot resolve " + trunkRef,
                        "cannot resolve " + trunkRef);
            }
            String message = commitMessage != null && !commitMessage.strip().isEmpty()
                    ? commitMessage
                    : "Squashed commit from " + branch;
            Result tree = GitCli.run(wt, "write-tree");
            Result made;
            try {
                made = tree.ok() ? GitCli.runEnv(
                        wt,
                        GitCommit.identityEnv(GitCommit.signature(wt)),
                        message,
                        "commit-tree",
                        tree.out().strip(),
                        "-p",
                        parent)
                        : tree;
            } catch (RpcException e) {
                throw stepFailure(steps, "merge", name, AgentBindings.errorText(e),
                        AgentBindings.errorText(e));
            }
            if (!made.ok()) {
                throw stepFailure(steps, "merge", name, ie(made),
                        ie(made));
            }
            mergeHash = made.out().strip();
        } else {
            mergeHash = GitCli.commitOf(wt, "HEAD");
            if (mergeHash == null) {
                throw stepFailure(steps, "merge", name, "HEAD does not resolve", "HEAD does not resolve");
            }
        }
        if (remoteTrunk) {
            pushRefspec(wt, mergeHash, trunk, false, steps, name,
                    null);
        } else {
            Result u = GitCli.run(wt, "update-ref", "refs/heads/" + trunk, mergeHash);
            if (!u.ok()) {
                throw stepFailure(steps, "merge", name, ie(u),
                        ie(u));
            }
        }
        steps.add(step("merge", name, "completed", null, null));
        res.put("mergeCommitHash", mergeHash);
        if (autoRebased) {
            res.put("autoRebased", true);
        }
        if (rebaseBase != null) {
            res.put("newBaseSha", rebaseBase);
        }
    }

    private static void pushRefspec(
            Path wt,
            String src,
            String dstBranch,
            boolean force,
            List<Object> steps,
            String name,
            String fixedError) {
        var args = new ArrayList<String>(List.of("push", "--no-verify"));
        if (force) {
            args.add("--force");
        }
        args.add("origin");
        args.add(src + ":refs/heads/" + dstBranch);
        Result r = GitCli.run(wt, args.toArray(String[]::new));
        if (!r.ok()) {
            String err = fixedError != null ? fixedError : ie(r);
            throw stepFailure(steps, "merge", name, err, err);
        }
    }

    /** {@code ac_emit_after_mutation}: metrics, then the fresh accept status. */
    private void emitAfterMutation(String wsId, Path wt) {
        if (agents.runtime.fileTracking != null) {
            agents.runtime.fileTracking.recomputeMetrics(wsId);
        }
        var w = workspace(wsId);
        if (w == null) {
            return;
        }
        try {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", wsId);
            data.put("status", statusValue(wt, w));
            events.publish("changes:git-status", wsId, data);
        } catch (RuntimeException e) {
            // best-effort
        }
    }

    /**
     * {@code ac_merge_pr}: merge through the forge; a forge refusal is a
     * failed step, success marks the PR merged and emits {@code pr:updated}.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> mergePr(String wsId, long prNumber, String method,
            String commitTitle, String commitMessage) {
        String m = method == null ? "merge" : method;
        if (!List.of("merge", "squash", "rebase").contains(m)) {
            throw RpcException.internal("mergeMethod must be one of: merge, squash, rebase");
        }
        var w = workspace(wsId);
        if (w == null) {
            throw RpcException.internal("Workspace not found: " + wsId);
        }
        String owner = w.str("repository_owner");
        String name = w.str("repository_name");
        if (owner == null || name == null) {
            throw RpcException.internal("No active PR");
        }
        GitHub gh;
        try {
            gh = GitHub.open(secrets);
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
        Object outcome;
        try {
            var body = new LinkedHashMap<String, Object>();
            body.put("merge_method", m);
            if (commitTitle != null) {
                body.put("commit_title", commitTitle);
            }
            if (commitMessage != null) {
                body.put("commit_message", commitMessage);
            }
            outcome = gh.put(GitHub.repoPath(owner, name, "/pulls/" + prNumber + "/merge"), body);
        } catch (ScError e) {
            String msg = e.getMessage();
            return result(false, List.of(step("merge", "Merge PR", "failed", null, msg)), null, msg);
        }
        var o = outcome instanceof Map<?, ?> om ? om : Map.of();
        var data = store.tx(
                db -> {
                    var cur = store.findWorkspace(db, wsId).orElse(null);
                    if (cur == null) {
                        return null;
                    }
                    Map<String, Object> active = cur.str("active_pull_request") != null && safeParse(cur.str("active_pull_request")) instanceof Map<?, ?> am
                            ? new LinkedHashMap<>((Map<String, Object>) am)
                            : null;
                    String list = cur.str("pull_requests");
                    // The original marks the active PR merged whatever number was merged
                    // (bugs note #42): only the merged number changes here.
                    Long merged = prNumber;
                    boolean activeMerged = active != null ? merged.equals(active.get("number")) : merged.equals(cur.cols().get("pr_number"));
                    if (active != null && activeMerged) {
                        active.put("status", "Merged");
                        active.remove("isInMergeQueue");
                        list = Json.write(upsertPrInfo(list, active));
                    } else if (list != null && safeParse(list) instanceof List<?> prs) {
                        var next = new ArrayList<Object>();
                        for (Object e : prs) {
                            if (e instanceof Map<?, ?> em && merged.equals(em.get("number"))) {
                                var copy = new LinkedHashMap<>((Map<String, Object>) em);
                                copy.put("status", "Merged");
                                copy.remove("isInMergeQueue");
                                next.add(copy);
                            } else {
                                next.add(e);
                            }
                        }
                        list = Json.write(next);
                    }
                    String status = activeMerged ? "Merged" : cur.str("pr_status");
                    store.exec(
                            db,
                            "UPDATE workspace SET pr_status = ?, active_pull_request = ?, pull_requests = ?, updated_at = ? WHERE id = ?",
                            status,
                            active == null ? cur.str("active_pull_request") : Json.write(active),
                            list,
                            Ids.now(),
                            wsId);
                    var d = new LinkedHashMap<String, Object>();
                    d.put("workspaceId", wsId);
                    d.put("prNumber", cur.cols().get("pr_number"));
                    d.put("prStatus", status);
                    d.put("activePullRequest", active);
                    d.put("pullRequests",
                            list == null ? List.of() : safeParse(list));
                    d.put("\0activeMerged", activeMerged);
                    return d;
                });
        if (data != null) {
            boolean activeMerged = Boolean.TRUE.equals(data.remove("\0activeMerged"));
            events.publish("pr:updated", wsId, data);
            if (activeMerged) {
                moveStage(wsId, "pull_request", "merged");
            }
        }
        var res = new LinkedHashMap<String, Object>();
        res.put("prNumber", prNumber);
        res.put("mergeCommitHash", o.get("sha") instanceof String s ? s : null);
        String message = o.get("message") instanceof String s ? s : "";
        return result(true, List.of(step("merge", "Merge PR", "completed", message, null)), res, null);
    }

    /** {@code ac_add_remote}. */
    Map<String, Object> addRemote(String wsId, String remoteUrl) {
        var w = workspace(wsId);
        if (w == null) {
            throw RpcException.internal("Workspace not found: " + wsId);
        }
        Path wt = GitService.worktreePath(w);
        if (wt == null) {
            throw RpcException.internal("Workspace has no path: " + wsId);
        }
        String trimmed = SkillService.rustTrim(remoteUrl);
        if (trimmed.isEmpty()) {
            throw RpcException.internal("Remote URL cannot be empty");
        }
        if (!isValidGitRemoteUrl(trimmed)) {
            throw RpcException.internal("Invalid remote URL. Accepted formats: https://, http://, git@host:path, ssh://, or git://");
        }
        String desired = w.str("branch") == null || w.str("branch").isEmpty()
                ? "main"
                : w.str("branch");
        addOrigin(wt, trimmed, desired);
        var status = statusValue(wt, w);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", wsId);
        data.put("status", status);
        events.publish("changes:git-status", wsId, data);
        return status;
    }

    /**
     * {@code add_origin}: add or retarget origin; an unborn repo's HEAD moves
     * to the branch.
     */
    static void addOrigin(Path wt, String url, String branch) {
        if (!Files.exists(wt.resolve(".git"))) {
            initRepo(wt, branch);
        }
        if (GitCli.run(wt, "config", "--get", "remote.origin.url").ok()) {
            throw RpcException.internal("remote 'origin' already exists");
        }
        Result r = GitCli.run(wt, "remote", "add", "origin", url);
        if (!r.ok()) {
            throw RpcException.internal(r.err().strip());
        }
    }

    /**
     * {@code init_repo}: main with an empty initial commit, renamed to the
     * desired branch.
     */
    private static void initRepo(Path wt, String branch) {
        Result init = GitCli.run(wt, "init", "-q", "-b", "main");
        if (!init.ok()) {
            throw RpcException.internal(init.err().strip());
        }
        String name = configValue(wt, "user.name", "Intent");
        String email = configValue(wt, "user.email", "intent@local");
        Result c = GitCli.runEnv(wt, GitCommit.identityEnv(new String[] {name, email}), null, "commit",
                "-q", "--allow-empty", "--no-verify", "-m", "Initial commit");
        if (!c.ok()) {
            throw RpcException.internal(c.err().strip());
        }
        if (!branch.equals("main") && !branch.isEmpty()) {
            GitCli.run(wt, "branch", "-M", "main", branch);
        }
    }

    private static String configValue(Path wt, String key, String fallback) {
        Result r = GitCli.run(wt, "config", "--get", key);
        String v = r.ok() ? r.out().strip() : "";
        return v.isEmpty() ? fallback : v;
    }
}
