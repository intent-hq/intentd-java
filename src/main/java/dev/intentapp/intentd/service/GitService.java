package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitCommit.Outcome;
import dev.intentapp.intentd.service.GitDiff.Budget;
import dev.intentapp.intentd.service.GitHistory.Commit;
import dev.intentapp.intentd.service.GitRemoteOps.PushOutcome;
import dev.intentapp.intentd.service.GitStatus.FileStatus;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.GitRootRow;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The {@code git.*} namespace (protocol §5.6), on the git command line. Reads
 * on an unknown, remote or non-repository workspace degrade to empty results,
 * as intentd's do; {@code gitRootId} scopes a read to a registered root.
 */
public final class GitService {
    private final Store store;

    public GitService(Store store) {
        this.store = store;
    }

    public void register(Router router) {
        router.register("git.status", (p, c) -> status(p));
        router.register("git.changes", (p, c) -> changes(p));
        router.register("git.stage", (p, c) -> pathOp(p, "stage"));
        router.register("git.unstage", (p, c) -> pathOp(p, "unstage"));
        router.register("git.discard", (p, c) -> pathOp(p, "discard"));
        router.register("git.stageHunk", (p, c) -> hunkOp(p, false));
        router.register("git.unstageHunk", (p, c) -> hunkOp(p, true));
        router.register("git.commits", (p, c) -> commits(p));
        router.register("git.commitDetails", (p, c) -> commitDetails(p));
        router.register("git.showFile", (p, c) -> showFile(p));
        router.register("git.showFileChunk", (p, c) -> showFileChunk(p));
        router.register("git.numstat", (p, c) -> numstat(p));
        router.register("git.diffs", (p, c) -> diffs(p));
        router.register("git.branchDiff", (p, c) -> branchDiff(p));
        router.register("git.agentCommit", (p, c) -> agentCommit(p));
        router.register("git.createBranch", (p, c) -> branchWrite(p, "create"));
        router.register("git.checkoutBranch", (p, c) -> branchWrite(p, "checkout"));
        router.register("git.renameBranch", (p, c) -> branchWrite(p, "rename"));
        router.register("git.removeLockFile", (p, c) -> removeLockFile(p));
        router.register("git.checkMergeConflicts", (p, c) -> checkMergeConflicts(p));
        router.register("git.push", (p, c) -> push(p));
        router.register("git.fetch", (p, c) -> fetch(p));
        router.register("git.pull", (p, c) -> pull(p));
        router.register("git.clone", (p, c) -> cloneRepo(p));
        router.register("gitRoot.list", (p, c) -> gitRootList(p));
        router.register("git.getBranches", (p, c) -> getBranches(p));
        router.register("git.branchStatus", (p, c) -> branchStatus(p));
        router.register("git.getRemoteUrl", (p, c) -> remoteUrl(p));
    }

    /** {@code require_ws_note}. */
    static String requireWorkspace(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    /** {@code opt_git_root_id}: blank counts as absent. */
    static String gitRootId(Params p) {
        return p.raw().get("gitRootId") instanceof String s && !s.isBlank()
                ? s
                : null;
    }

    /** {@code git_ops::worktree_path}: the worktree, else the repository path. */
    static Path worktreePath(WorkspaceRow w) {
        String wt = w.str("worktree_path");
        if (wt == null || wt.isEmpty()) {
            wt = w.str("repository_path");
        }
        return wt == null || wt.isEmpty()
                ? null
                : Path.of(wt);
    }

    /**
     * A home call's git root (node-link.md "Files and git on the home" point
     * 7): the backend's gitRootId and the root's path in the home checkout,
     * bound for one call on the machine.
     */
    static final ScopedValue<String[]> HOME_GIT_ROOT = ScopedValue.newInstance();

    /** {@code resolve_git_read_root}: the registered root, else the worktree. */
    Path readRoot(WorkspaceRow w, String gitRootId) {
        if (gitRootId == null) {
            return worktreePath(w);
        }
        if (HOME_GIT_ROOT.isBound() && gitRootId.equals(HOME_GIT_ROOT.get()[0])) {
            return Path.of(HOME_GIT_ROOT.get()[1]);
        }
        // An unknown id and another workspace's root fail identically.
        GitRootRow root = store.tx(db -> store.findGitRoot(db, gitRootId))
                               .filter(r -> w.id().equals(r.str("workspace_id")))
                               .orElseThrow(() -> RpcException.invalidParams("invalid params: Unknown git root: " + gitRootId));
        return Path.of(root.str("path"));
    }

    /**
     * The repository a read runs against, or empty for the degraded cases
     * (unknown workspace, remote, no path, not a repository).
     */
    Optional<Path> readRepo(Params p) {
        String id = requireWorkspace(p);
        String rootId = gitRootId(p);
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isEmpty()) {
            return Optional.empty();
        }
        Path path = readRoot(w.get(), rootId);
        if (path == null || w.get().flag("is_remote") || !Files.exists(path.resolve(".git"))) {
            return Optional.empty();
        }
        return Optional.of(path);
    }

    private Map<String, Object> status(Params p) {
        return readRepo(p)
                .map(repo -> GitStatus.toWire(GitStatus.status(repo)))
                .orElseGet(GitStatus::emptyWire);
    }

    /**
     * {@code git.changes}: the uncapped file list as a bare array (intentd's
     * code; the doc says {@code { files }}).
     */
    private List<Map<String, Object>> changes(Params p) {
        return readRepo(p)
                .map(repo -> GitStatus.files(repo, true)
                        .stream()
                        .map(FileStatus::toWire)
                        .toList())
                .orElseGet(List::of);
    }

    // ---- path-based branch reads -----------------------------------------------------------

    /** {@code require_str_param}: present, non-null and a string. */
    static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * {@code intent_git::is_repository}: libgit2 opens a work tree root, a git
     * dir, or a bare repository.
     */
    static boolean isRepository(Path path) {
        if (Files.exists(path.resolve(".git"))) {
            return true;
        }
        Result r = GitCli.run(path, "rev-parse", "--git-dir");
        return r.ok() && r.out()
                          .strip()
                          .equals(".");
    }

    /**
     * {@code git_ops::validate_repo_path}; the router sends the message without
     * a prefix.
     */
    static Path validateRepoPath(String repoPath) {
        Path path = Path.of(repoPath);
        if (!Files.exists(path)) {
            throw RpcException.invalidParams("Repository path does not exist: " + repoPath);
        }
        if (!Files.isDirectory(path) || !isRepository(path)) {
            throw RpcException.invalidParams("Path is not a git repository: " + repoPath);
        }
        return path;
    }

    /** Rust's byte-wise {@code str} ordering. */
    static int byteCompare(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private Map<String, Object> getBranches(Params p) {
        Path repo = validateRepoPath(requireStr(p, "repoPath"));
        Object flag = p.raw().get("includeRemote");
        boolean includeRemote = Boolean.TRUE.equals(flag) || "true".equals(flag);
        String current = GitStatus.currentBranch(repo);
        var local = new ArrayList<String>();
        var remote = new ArrayList<String>();
        Result refs = GitCli.run(repo, "for-each-ref", "--format=%(refname)", "refs/heads", "refs/remotes/origin");
        for (String ref : refs.out().split("\n")) {
            if (ref.startsWith("refs/heads/")) {
                local.add(ref.substring("refs/heads/".length()));
            } else if (ref.startsWith("refs/remotes/")) {
                remote.add(ref.substring("refs/remotes/".length()));
            }
        }
        // default_branch: origin/HEAD's target, else master when it exists locally, else main.
        String defaultBranch = local.contains("master") ? "master" : "main";
        Result originHead = GitCli.run(repo, "symbolic-ref", "-q", "refs/remotes/origin/HEAD");
        if (originHead.ok() && originHead.out()
                .strip()
                .startsWith("refs/remotes/origin/")) {
            defaultBranch = originHead.out()
                    .strip()
                    .substring("refs/remotes/origin/".length());
        }
        String dflt = defaultBranch;
        local.sort(Comparator.<String>comparingInt(b -> b.equals(dflt)
                        ? 0
                        : b.equals(current) ? 1 : 2)
                .thenComparing(GitService::byteCompare));
        List<String> remoteBranches = List.of();
        if (includeRemote) {
            var out = new ArrayList<String>();
            for (String name : remote) {
                String shortName = name.substring("origin/".length());
                if (name.equals("origin/HEAD") || local.contains(shortName)) {
                    continue;
                }
                out.add(name);
            }
            out.sort(Comparator.<String>comparingInt(n -> n.substring(7).equals(dflt) ? 0 : 1)
                    .thenComparing((a, b) -> byteCompare(a.substring(7), b.substring(7))));
            remoteBranches = out;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("branches", local);
        m.put("remoteBranches", remoteBranches);
        m.put("currentBranch", current);
        m.put("defaultBranch", defaultBranch);
        return m;
    }

    private Map<String, Object> branchStatus(Params p) {
        String repoPath;
        if (p.raw().get("repoPath") instanceof String s) {
            repoPath = s;
        } else if (gitRootId(p) != null) {
            String id = requireWorkspace(p);
            WorkspaceRow w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("not found: workspace " + id));
            repoPath = readRoot(w, gitRootId(p)).toString();
        } else {
            repoPath = requireStr(p, "repoPath");
        }
        String branch = requireStr(p, "branchName");
        Path repo = validateRepoPath(repoPath);
        String current = GitStatus.currentBranch(repo);
        long ahead = 0;
        long behind = 0;
        if (!branch.isEmpty() && GitCli.commitOf(repo, "HEAD") != null && GitCli.commitOf(repo, "refs/remotes/origin/" + branch) != null) {
            Result counts = GitCli.run(repo, "rev-list", "--left-right", "--count", "HEAD...refs/remotes/origin/" + branch);
            String[] parts = counts.ok() ? counts.out()
                    .strip()
                    .split("\\s+")
                    : new String[0];
            if (parts.length == 2) {
                ahead = Long.parseLong(parts[0]);
                behind = Long.parseLong(parts[1]);
            }
        }
        Result dirty = GitCli.run(repo, "status", "--porcelain", "--untracked-files=all", "--ignored=no");
        if (!dirty.ok()) {
            throw RpcException.internal(dirty.err().strip());
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("branch", branch);
        m.put("currentBranch", current);
        m.put("isCurrentBranch", current.equals(branch));
        m.put("ahead", ahead);
        m.put("behind", behind);
        m.put("hasUncommittedChanges", !dirty.out().isEmpty());
        return m;
    }

    private Map<String, Object> remoteUrl(Params p) {
        Path repo = validateRepoPath(requireStr(p, "repoPath"));
        String name = p.raw().get("remoteName") instanceof String s && !s.isBlank()
                ? s
                : "origin";
        Result r = GitCli.run(repo, "config", "--get", "remote." + name + ".url");
        var m = new LinkedHashMap<String, Object>();
        m.put("url", r.ok() ? r.out().strip() : null);
        return m;
    }

    // ---- working-tree writes ---------------------------------------------------------------

    /**
     * {@code git.stage} / {@code git.unstage} / {@code git.discard}: {@code {
     * ok, paths }}.
     */
    private Map<String, Object> pathOp(Params p, String op) {
        String id = requireWorkspace(p);
        Object raw = p.raw().get("paths");
        if (raw == null) {
            throw RpcException.invalidParams("Missing required parameter: paths");
        }
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isPresent() && "Retired".equals(w.get().str("status"))) {
            throw WorkspaceService.retired(id);
        }
        boolean discard = op.equals("discard");
        List<String> paths = GitStage.parsePaths(raw, discard ? GitStage.DISCARD_ALL_MSG : GitStage.STAGE_ALL_MSG,
                discard ? GitStage.NO_DISCARD_PATHS_MSG : GitStage.NO_PATHS_MSG);
        String what = switch (op) {
            case "stage" -> "Failed to stage files";
            case "unstage" -> "Failed to unstage files";
            default -> "Failed to discard changes";
        };
        if (w.isEmpty()) {
            throw RpcException.internal(what + ": not found: workspace " + id);
        }
        Path worktree = worktreePath(w.get());
        if (worktree == null) {
            throw RpcException.internal(what + ": workspace has no worktree");
        }
        switch (op) {
            case "stage" -> GitStage.stage(worktree, paths);
            case "unstage" -> GitStage.unstage(worktree, paths);
            default -> GitStage.discard(worktree, paths);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("paths", paths);
        return m;
    }

    /**
     * {@code git_stage_hunk} / {@code git_unstage_hunk}: one file's hunk patch
     * into or out of the index.
     */
    private Map<String, Object> hunkOp(Params p, boolean reverse) {
        String id = requireWorkspace(p);
        String filePath = requireStr(p, "filePath");
        String patch = requireStr(p, "hunkPatch");
        String what = reverse ? "Failed to unstage hunk" : "Failed to stage hunk";
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isPresent() && "Retired".equals(w.get().str("status"))) {
            throw WorkspaceService.retired(id);
        }
        if (w.isEmpty()) {
            throw RpcException.internal(what + ": not found: workspace " + id);
        }
        Path worktree = worktreePath(w.get());
        if (worktree == null) {
            throw RpcException.internal(what + ": workspace has no worktree");
        }
        validateSingleFilePatch(filePath, patch);
        String[] base = reverse ? new String[] {"apply", "--cached", "--reverse"} : new String[] {"apply", "--cached"};
        Result direct = GitCli.runInput(worktree, patch, base);
        if (!direct.ok()) {
            String[] threeWay = Arrays.copyOf(base, base.length + 1);
            threeWay[base.length] = "--3way";
            Result retry = GitCli.runInput(worktree, patch, threeWay);
            if (!retry.ok()) {
                throw RpcException.internal(applyError(retry, threeWay) + " (direct-apply error: " + applyError(direct, base) + ")");
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        return m;
    }

    private static String applyError(Result r, String[] args) {
        String err = r.err() == null ? "" : r.err().strip();
        return err.isEmpty() ? "git " + String.join(" ", args) + " failed" : err;
    }

    /**
     * {@code validate_single_file_patch}: every header must be exactly {@code
     * a/PATH b/PATH}.
     */
    static void validateSingleFilePatch(String filePath, String patch) {
        String expected = filePath.strip();
        if (expected.isEmpty()) {
            throw RpcException.invalidParams("invalid params: filePath is required");
        }
        String header = "a/" + expected + " b/" + expected;
        int count = 0;
        for (String line : patch.split("\r?\n", -1)) {
            if (!line.startsWith("diff --git ")) {
                continue;
            }
            count++;
            String rest = line.substring("diff --git ".length());
            if (!rest.equals(header)) {
                throw RpcException.invalidParams("invalid params: hunkPatch targets `" + rest + "`, expected `" + header + "`");
            }
        }
        if (count == 0) {
            throw RpcException.invalidParams("invalid params: hunkPatch is missing a `diff --git a/… b/…` header");
        }
    }

    // ---- history -----------------------------------------------------------------------------

    static final int DEFAULT_PAGE_LIMIT = 50;
    static final int MAX_PAGE_LIMIT = 200;

    /** {@code opt_int}: an integer, or a float truncated toward zero. */
    static Long optInt(Object v) {
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof Double d) {
            return (long) d.doubleValue();
        }
        return null;
    }

    /** {@code pagination::offset_token}. */
    static String offsetToken(long offset) {
        return Base64.getEncoder()
                .withoutPadding()
                .encodeToString(("{\"o\":" + offset + "}").getBytes(StandardCharsets.UTF_8));
    }

    /** {@code pagination::parse_offset}: a malformed token starts from 0. */
    static long parseOffset(String token) {
        if (token == null) {
            return 0;
        }
        try {
            byte[] bytes = Base64.getDecoder().decode(token.endsWith("=") ? "!" : token);
            if (Json.parse(new String(bytes, StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("o") instanceof Long o && o >= 0) {
                return o;
            }
        } catch (IllegalArgumentException | ParseException e) {
            // Malformed: the newest page.
        }
        return 0;
    }

    private Map<String, Object> commits(Params p) {
        String id = requireWorkspace(p);
        Long limitRaw;
        String token;
        if (p.raw().get("page") instanceof Map<?, ?> page) {
            limitRaw = optInt(page.get("limit"));
            token = page.get("continuationToken") instanceof String t ? t : null;
        } else {
            limitRaw = optInt(p.raw().get("limit"));
            token = p.raw().get("nextToken") instanceof String t ? t : null;
        }
        long limit = limitRaw == null ? DEFAULT_PAGE_LIMIT : Math.max(1, Math.min(MAX_PAGE_LIMIT, limitRaw));
        long skip = parseOffset(token);
        var empty = new LinkedHashMap<String, Object>();
        empty.put("items", List.of());
        empty.put("nextToken", null);
        Optional<Path> repo = readRepo(p);
        if (repo.isEmpty() || skip > Long.MAX_VALUE - limit - 1) {
            return empty;
        }
        long pageEnd = skip + limit;
        List<Commit> commits = GitHistory.history(repo.get(), pageEnd + 1);
        var items = commits.stream()
                           .skip(skip)
                           .limit(limit)
                           .map(Commit::summary)
                           .toList();
        var m = new LinkedHashMap<String, Object>();
        m.put("items", items);
        m.put("nextToken", commits.size() > pageEnd ? offsetToken(pageEnd) : null);
        return m;
    }

    private Map<String, Object> commitDetails(Params p) {
        requireWorkspace(p);
        String spec = requireStr(p, "commitHash");
        Optional<Path> repo = readRepo(p);
        if (repo.isEmpty()) {
            return GitHistory.emptyDetails(spec);
        }
        Map<String, Object> d = GitHistory.details(repo.get(), spec);
        return d == null ? GitHistory.emptyDetails(spec) : d;
    }

    // ---- file at a ref -----------------------------------------------------------------------

    static final long OBJECT_READ_MAX_BYTES = 480_000;

    /**
     * {@code show::relative_path}: an absolute path under the root becomes
     * relative.
     */
    static String relativePath(Path root, String filePath) {
        if (!filePath.startsWith("/")) {
            return filePath;
        }
        String wt = root.toString();
        if (filePath.equals(wt)) {
            return "";
        }
        return filePath.startsWith(wt + "/") ? filePath.substring(wt.length() + 1) : filePath;
    }

    /** {@code Error::NotAFile}. */
    static RpcException notAFile(String path, String mode) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "not-a-file");
        data.put("path", path);
        data.put("mode", mode);
        return new RpcException(RpcException.INVALID_PARAMS, "invalid params: path is not a file at this ref: " + path + " (mode " + mode + ")", data);
    }

    /**
     * {@code show::show_file_bytes}: blob bytes at {@code ref}, empty when the
     * path is missing there.
     */
    static byte[] showFileBytes(Path root, String ref, String filePath) {
        String rel = relativePath(root, filePath);
        if (rel.isEmpty()) {
            return new byte[0];
        }
        String objectSpec;
        String mode;
        if (ref.startsWith(":") && (ref.length() == 1 || ref.substring(1).matches("[+-]?\\d+"))) {
            // An index ref: ":0" (stage 0), ":1".."3" (conflict stages); a bare ":" is stage 0.
            String stage = ref.length() == 1 ? "0" : ref.substring(1).replace("+", "");
            Result ls = GitCli.run(root, "ls-files", "-s", "-z", "--",
                    ":(literal)" + rel);
            String[] hit = null;
            for (String rec : ls.out().split("\0")) {
                int tab = rec.indexOf('\t');
                if (tab > 0 && rec.substring(tab + 1).equals(rel)) {
                    String[] meta = rec.substring(0, tab).split(" ");
                    if (Long.parseLong(meta[2]) == Long.parseLong(stage)) {
                        hit = meta;
                    }
                }
            }
            if (hit == null) {
                return new byte[0];
            }
            mode = hit[0];
            objectSpec = hit[1];
        } else {
            if (GitCli.commitOf(root, ref) == null && !GitCli.run(root, "rev-parse", "--verify", "-q", ref).ok()) {
                throw RpcException.internal("revspec '" + ref + "' not found");
            }
            Result tree = GitCli.run(root, "rev-parse", "--verify", "-q", ref + "^{tree}");
            if (!tree.ok()) {
                throw RpcException.internal("the requested type does not match the type in the ODB");
            }
            Result entry = GitCli.run(
                    root,
                    "ls-tree",
                    "-z",
                    tree.out().strip(),
                    "--",
                    rel.endsWith("/") ? rel.substring(0, rel.length() - 1) : rel);
            String rec = entry.out().split("\0", -1)[0];
            if (!entry.ok() || rec.isEmpty()) {
                return new byte[0];
            }
            String[] meta = rec.substring(0, rec.indexOf('\t')).split(" ");
            mode = meta[0];
            objectSpec = meta[2];
        }
        if (mode.equals("160000") || mode.equals("040000")) {
            throw notAFile(rel, mode);
        }
        byte[] b = GitCli.runBytes(root, "cat-file", "blob", objectSpec);
        if (b == null) {
            throw RpcException.internal("object not found - no match for id (" + objectSpec + ")");
        }
        return b;
    }

    /**
     * {@code json_string_len} / {@code json_prefix} bounding ({@code
     * bound_text}).
     */
    static Map<String, Object> boundText(String content, Long max) {
        var m = new LinkedHashMap<String, Object>();
        if (max == null) {
            m.put("content", content);
            return m;
        }
        long total = content.getBytes(StandardCharsets.UTF_8).length;
        long used = 2;
        int end = content.length();
        for (int i = 0; i < content.length(); ) {
            int cp = content.codePointAt(i);
            used += NoteTasks.escapedLen(cp);
            if (used > max) {
                end = i;
                break;
            }
            i += Character.charCount(cp);
        }
        String prefix = content.substring(0, end);
        m.put("content", prefix);
        m.put("truncated", prefix.getBytes(StandardCharsets.UTF_8).length < total);
        m.put("totalBytes", total);
        return m;
    }

    private Map<String, Object> showFile(Params p) {
        String id = requireWorkspace(p);
        String filePath = requireStr(p, "filePath");
        String ref = requireStr(p, "ref");
        Long max = AssetService.maxBytes(p.raw().get("maxBytes"));
        Optional<Path> repo = readRepo(p);
        String content = repo.isEmpty() ? "" : Utf8.lossy(showFileBytes(repo.get(), ref, filePath));
        return boundText(content, max);
    }

    /**
     * {@code git.showFileChunk}: one base64 window of the blob {@code
     * git.showFile} reads (same fallbacks, as an empty blob).
     */
    private Map<String, Object> showFileChunk(Params p) {
        requireWorkspace(p);
        String filePath = requireStr(p, "filePath");
        String ref = requireStr(p, "ref");
        long offset = FileService.requireU64(p, "offset");
        long length = FileService.requireU64(p, "length");
        FileService.validateChunkLength(length);
        Optional<Path> repo = readRepo(p);
        return FileService.window(repo.isEmpty() ? new byte[0] : showFileBytes(repo.get(), ref, filePath),
                offset, length);
    }

    // ---- numstat -----------------------------------------------------------------------------

    static final String EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";

    static String optNonEmpty(Params p, String name) {
        return p.raw().get(name) instanceof String s && !s.isBlank()
                ? s
                : null;
    }

    /** {@code opt_str_array}: an array's string items, or null when not an array. */
    static List<String> optStrArray(Params p, String name) {
        if (!(p.raw().get(name) instanceof List<?> items)) {
            return null;
        }
        return items.stream()
                    .filter(String.class::isInstance)
                    .map(String.class::cast)
                    .toList();
    }

    /**
     * {@code resolve_branch_boundary}: the merge-base of {@code target} and
     * the base branch ({@code origin/<base>} first for a bare name), else
     * {@code baseSha} when it is {@code target} or one of its ancestors.
     */
    static String resolveBoundary(Path repo, String baseRef, String baseSha,
            String target) {
        String targetOid = GitCli.commitOf(repo, target);
        if (targetOid == null) {
            return null;
        }
        if (baseRef != null && !baseRef.isEmpty()) {
            List<String> candidates = baseRef.contains("/") ? List.of(baseRef) : List.of("origin/" + baseRef, baseRef);
            for (String cand : candidates) {
                String oid = GitCli.commitOf(repo, cand);
                if (oid == null) {
                    continue;
                }
                Result mb = GitCli.run(repo, "merge-base", targetOid, oid);
                if (mb.ok() && !mb.out().isBlank()) {
                    return mb.out()
                             .strip()
                             .split("\n")[0];
                }
            }
        }
        if (baseSha != null && !baseSha.isEmpty()) {
            String oid = GitCli.commitOf(repo, baseSha);
            if (oid == null) {
                return null;
            }
            if (oid.equals(targetOid) || GitCli.run(repo, "merge-base", "--is-ancestor", oid, targetOid).ok()) {
                return oid;
            }
        }
        return null;
    }

    /** {@code build_numstat}. */
    static List<Map<String, Object>> buildNumstat(Path repo, Boolean staged, String baseRef,
            String baseSha, String target, List<String> paths) {
        List<Map<String, Object>> files;
        if (baseRef != null || baseSha != null) {
            String boundary = resolveBoundary(repo, baseRef, baseSha, target);
            if (boundary == null) {
                return List.of();
            }
            // diff_two_dot: both sides peel to trees, else nothing.
            Result from = GitCli.run(repo, "rev-parse", "--verify", "-q", boundary + "^{tree}");
            Result to = GitCli.run(repo, "rev-parse", "--verify", "-q", target + "^{tree}");
            if (!from.ok() || !to.ok()) {
                return List.of();
            }
            files = GitHistory.numstat(
                    repo,
                    "diff-tree",
                    from.out().strip(),
                    to.out().strip());
        } else {
            String head = GitCli.commitOf(repo, "HEAD");
            if (Boolean.TRUE.equals(staged)) {
                files = GitHistory.numstat(repo, "diff-index", "--cached",
                        head == null ? EMPTY_TREE : head);
            } else if (Boolean.FALSE.equals(staged)) {
                files = GitHistory.numstat(repo, "diff-files");
            } else if (head == null) {
                return List.of();
            } else {
                files = GitHistory.numstat(repo, "diff-index", head);
            }
        }
        var out = new ArrayList<Map<String, Object>>();
        for (var f : files) {
            if (paths != null && !paths.contains((String) f.get("path"))) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("filePath", f.get("path"));
            m.put("additions", f.get("additions"));
            m.put("deletions", f.get("deletions"));
            out.add(m);
        }
        return out;
    }

    private List<Map<String, Object>> numstat(Params p) {
        String id = requireWorkspace(p);
        Boolean staged = p.raw().get("staged") instanceof Boolean b ? b : null;
        String baseRef = optNonEmpty(p, "baseRef");
        String baseSha = optNonEmpty(p, "baseCommitSha");
        String target = optNonEmpty(p, "targetRef");
        List<String> paths = optStrArray(p, "paths");
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isEmpty() || w.get().flag("is_remote")) {
            return List.of();
        }
        Path wt = worktreePath(w.get());
        if (wt == null || !Files.exists(wt.resolve(".git"))) {
            return List.of();
        }
        return buildNumstat(wt, staged, baseRef, baseSha,
                target == null ? "HEAD" : target, paths);
    }

    // ---- diffs -------------------------------------------------------------------------------

    /** {@code strict_opt_str_array}. */
    static List<String> strictStrArray(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null) {
            return null;
        }
        if (!(v instanceof List<?> items) || !items.stream().allMatch(String.class::isInstance)) {
            throw RpcException.invalidParams("`" + name + "` must be an array of strings");
        }
        return items.stream()
                    .map(String.class::cast)
                    .toList();
    }

    /** {@code git_diff_max_bytes}: a positive integer (integral floats too). */
    static Long diffMaxBytes(Params p) {
        Object v = p.raw().get("maxBytes");
        if (v == null) {
            return null;
        }
        if (v instanceof Long l && l >= 1) {
            return l;
        }
        if (v instanceof Double d && d >= 1 && d == Math.rint(d)) {
            return d >= 9.2e18 ? Long.MAX_VALUE : (long) d.doubleValue();
        }
        throw RpcException.invalidParams("maxBytes must be a positive integer");
    }

    private List<Object> diffs(Params p) {
        String id = requireWorkspace(p);
        var paths = new ArrayList<String>();
        List<String> given = strictStrArray(p, "paths");
        if (given != null) {
            paths.addAll(given);
        }
        if (p.raw().get("path") instanceof String one && !paths.contains(one)) {
            paths.add(one);
        }
        Object stagedRaw = p.raw().get("staged");
        boolean staged = Boolean.TRUE.equals(stagedRaw) || "true".equals(stagedRaw);
        String commitHash = p.raw().get("commitHash") instanceof String s ? s : null;
        Budget budget = Budget.of(diffMaxBytes(p));
        String token = p.raw().get("nextToken") instanceof String t && !t.isEmpty()
                ? t
                : null;
        String after = token == null ? null : GitDiff.decodeToken("git.diffs", token);
        Optional<Path> repo = readRepo(p);
        if (repo.isEmpty()) {
            return List.of();
        }
        List<String> normalized = GitDiff.normalizePaths(repo.get(), paths);
        return GitDiff.buildDiffs(repo.get(), normalized.isEmpty() ? null : normalized,
                staged, commitHash, budget, after);
    }

    private List<Object> branchDiff(Params p) {
        String id = requireWorkspace(p);
        String baseRef = optNonEmpty(p, "baseRef");
        String baseSha = optNonEmpty(p, "baseCommitSha");
        if (baseRef == null && baseSha == null) {
            throw RpcException.invalidParams("git.branchDiff requires baseRef or baseCommitSha");
        }
        String target = optNonEmpty(p, "targetRef");
        List<String> paths = optStrArray(p, "paths");
        Budget budget = Budget.of(diffMaxBytes(p));
        String token = p.raw().get("nextToken") instanceof String t && !t.isEmpty()
                ? t
                : null;
        String after = token == null ? null : GitDiff.decodeToken("git.branchDiff", token);
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isEmpty() || w.get().flag("is_remote")) {
            return List.of();
        }
        Path wt = worktreePath(w.get());
        if (wt == null || !Files.exists(wt.resolve(".git"))) {
            return List.of();
        }
        return GitDiff.buildBranchDiff(
                wt,
                baseRef,
                baseSha,
                target == null ? "HEAD" : target,
                paths,
                budget,
                after);
    }

    // ---- agentCommit -------------------------------------------------------------------------

    /**
     * The task note an idle auto-commit links (the {@code Linked-Note-Id}
     * trailer).
     */
    static final ScopedValue<String> LINKED_NOTE = ScopedValue.newInstance();

    static final String AUTO_COMMIT_DISABLED_MSG = "Auto-commit is disabled for this workspace: the user has turned off agent commits here and does not want agents committing. Do not work around this gate — do not commit via raw `git commit` or any other means. Retry `ws.git.commit` with `userRequested: true` only if the user has explicitly asked you to commit.";

    private SettingsService settings;
    private EventBus events;

    /** Late wiring for the commit gate and its events. */
    public void use(SettingsService settings, EventBus events) {
        this.settings = settings;
        this.events = events;
    }

    /**
     * {@code effective_auto_commit}: the workspace override, else the global
     * {@code git.autoCommit}.
     */
    boolean effectiveAutoCommit(String id) {
        Boolean own = store.tx(db -> store.autoCommitEnabled(db, id));
        if (own != null) {
            return own;
        }
        return !(settings != null && Boolean.FALSE.equals(settings.effective("git.autoCommit")));
    }

    /**
     * {@code git_agent_commit} for a wire caller (no agent context, so no
     * attribution): explicit {@code files} are committed path-limited, a
     * user-requested call commits the index, anything else is refused.
     */
    private Map<String, Object> agentCommit(Params p) {
        String id = requireWorkspace(p);
        String message = requireStr(p, "message");
        List<String> files = optStrArray(p, "files");
        Object ur = p.raw().get("userRequested");
        boolean userRequested = Boolean.TRUE.equals(ur) || "true".equals(ur);
        String rootId = gitRootId(p);
        Optional<WorkspaceRow> found = store.tx(db -> store.findWorkspace(db, id));
        if (found.isPresent() && "Retired".equals(found.get().str("status"))) {
            throw WorkspaceService.retired(id);
        }
        boolean autoCommit = effectiveAutoCommit(id);
        Path worktree = null;
        if (rootId != null) {
            WorkspaceRow w = found.orElseThrow(() -> RpcException.internal("Failed to commit: not found: workspace " + id));
            worktree = readRoot(w, rootId);
        }
        if (!userRequested && !autoCommit) {
            throw RpcException.internal(AUTO_COMMIT_DISABLED_MSG);
        }
        WorkspaceRow w = found.orElseThrow(() -> RpcException.internal("Failed to commit: not found: workspace " + id));
        if (worktree == null) {
            worktree = worktreePath(w);
            if (worktree == null) {
                throw RpcException.internal("Failed to commit: workspace has no worktree");
            }
        }
        List<String> toCommit;
        boolean needsStage;
        boolean attributionFiltered = false;
        String agentId = CallerAgent.id();
        if (files != null && !files.isEmpty()) {
            var otherRoots = store.tx(db -> store.rows(db, "SELECT id, path FROM git_root WHERE workspace_id = ?", id));
            Path targetNorm = worktree.toAbsolutePath().normalize();
            otherRoots = otherRoots.stream()
                                   .filter(r -> r.get("path") instanceof String rp && !Path.of(rp)
                                           .toAbsolutePath()
                                           .normalize()
                                           .equals(targetNorm))
                                   .toList();
            GitStage.rejectAgentCommitPaths(GitStage.workdir(worktree), GitStage.submodulePaths(worktree, GitStage.index(worktree)), GitStage.ignoresCase(worktree),
                    files, otherRoots);
            toCommit = files;
            needsStage = true;
        } else if (userRequested) {
            toCommit = GitCommit.stagedPaths(worktree);
            needsStage = false;
        } else if (rootId != null) {
            throw RpcException.internal("Agent-initiated commit on a registered git root requires an explicit `files` list");
        } else if (agentId == null) {
            throw RpcException.internal("Agent-initiated commit without an agentId cannot be attributed: pass an explicit `files` list");
        } else {
            // monorepo#939: only the paths the attribution pipeline credits to this agent, still changed.
            var attributed = new HashSet<String>();
            for (var r : store.tx(db -> store.rows(db, "SELECT path FROM tracked_changes WHERE workspace_id = ? AND stage IN ('unstaged', 'staged') AND agent_id = ?",
                    id, agentId))) {
                attributed.add(FileTracking.normalizePath((String) r.get("path")));
            }
            var filtered = new ArrayList<String>();
            for (String path : changedPaths(worktree)) {
                if (attributed.contains(FileTracking.normalizePath(path))) {
                    filtered.add(path);
                }
            }
            var subs = GitStage.submodulePaths(worktree, GitStage.index(worktree));
            Path wd = GitStage.workdir(worktree);
            filtered.removeIf(path ->
                    subs.stream().anyMatch(sm -> path.startsWith(sm + "/")) || GitStage.nestedRepositoryContaining(wd, path) != null);
            toCommit = filtered;
            needsStage = true;
            attributionFiltered = true;
        }
        if (toCommit.isEmpty() && !(userRequested && !needsStage && GitCommit.hasPendingMerge(worktree))) {
            throw RpcException.internal(userRequested ? "No staged changes found to commit" : "No uncommitted changes found for this agent");
        }
        String linkedNote = LINKED_NOTE.isBound() && !LINKED_NOTE.get().isEmpty()
                ? LINKED_NOTE.get()
                : null;
        String body = GitCommit.buildMessage(message, agentId, linkedNote);
        Outcome out = needsStage ? GitCommit.commitPaths(worktree, body, toCommit) : GitCommit.commitIndex(worktree, body);
        if (attributionFiltered) {
            for (String path : out.files()) {
                String key = FileTracking.normalizePath(path);
                store.tx(db -> store.exec(db, "UPDATE tracked_changes SET stage = 'committed', commit_hash = ?, updated_at = ? WHERE workspace_id = ? AND path = ? AND stage IN ('staged', 'unstaged')",
                        out.hash(), Ids.now(), id, key));
            }
        }
        if (events != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", w.id());
            data.put("operation", "commit");
            data.put("commit", out.hash());
            data.put("message", message);
            data.put("files", out.files());
            if (rootId != null) {
                data.put("gitRootId", rootId);
            }
            events.publish("git:commit", w.id(), data);
            var status = new LinkedHashMap<String, Object>();
            status.put("workspaceId", w.id());
            Map<String, Object> st;
            try {
                st = GitStatus.toWire(GitStatus.status(worktree));
            } catch (RpcException e) {
                st = GitStatus.emptyWire();
            }
            status.put("status", st);
            if (rootId != null) {
                status.put("gitRootId", rootId);
            }
            events.publish("changes:git-status", w.id(), status);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("hash", out.hash());
        m.put("files", out.files());
        m.put("fileCount", (long) out.files().size());
        return m;
    }

    /** {@code all_changed_paths}: every staged, unstaged or untracked path. */
    static List<String> changedPaths(Path worktree) {
        var out = new ArrayList<String>();
        Result st = GitCli.run(worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all");
        if (!st.ok()) {
            return out;
        }
        String[] parts = st.out().split("\0", -1);
        for (int i = 0; i < parts.length; i++) {
            String e = parts[i];
            if (e.length() < 4) {
                continue;
            }
            out.add(e.substring(3));
            if (e.charAt(0) == 'R' || e.charAt(0) == 'C') {
                i++;
            }
        }
        return out;
    }

    // ---- branch writes -----------------------------------------------------------------------

    /**
     * A workspace for a write: refused when retired; a lookup failure is
     * "<what>: not found: workspace <id>".
     */
    private WorkspaceRow writeWorkspace(String id, String what) {
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isPresent() && "Retired".equals(w.get().str("status"))) {
            throw WorkspaceService.retired(id);
        }
        return w.orElse(null);
    }

    private Path writeWorktree(WorkspaceRow w, String id, String what) {
        if (w == null) {
            throw RpcException.internal(what + ": not found: workspace " + id);
        }
        Path wt = worktreePath(w);
        if (wt == null) {
            throw RpcException.internal(what + ": workspace has no worktree");
        }
        return wt;
    }

    private static boolean validRefName(Path repo, String branch) {
        return GitCli.run(repo, "check-ref-format", "refs/heads/" + branch).ok();
    }

    /**
     * libgit2's checkout_tree (safe) refusal, from git's list of files that
     * block the switch.
     */
    private static RpcException checkoutError(Result r) {
        long n = r.err()
                  .lines()
                  .filter(l -> l.startsWith("\t"))
                  .count();
        if (n > 0) {
            return RpcException.internal(n + (n == 1 ? " conflict prevents checkout" : " conflicts prevent checkout"));
        }
        return RpcException.internal(r.err().strip());
    }

    private void publishStatus(String wsId, Path wt) {
        if (events == null) {
            return;
        }
        var status = new LinkedHashMap<String, Object>();
        status.put("workspaceId", wsId);
        Map<String, Object> st;
        try {
            st = GitStatus.toWire(GitStatus.status(wt));
        } catch (RpcException e) {
            st = GitStatus.emptyWire();
        }
        status.put("status", st);
        events.publish("changes:git-status", wsId, status);
    }

    private void publishBranch(String wsId, String op, String branch,
            String old) {
        if (events == null) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", wsId);
        data.put("operation", "branch");
        data.put("branchOp", op);
        data.put("branch", branch);
        if (old != null) {
            data.put("oldBranch", old);
        }
        events.publish("git:branch", wsId, data);
    }

    private final Map<Path, Object> worktreeLocks = new ConcurrentHashMap<>();

    private Object lockFor(Path wt) {
        return worktreeLocks.computeIfAbsent(wt.toAbsolutePath().normalize(),
                k -> new Object());
    }

    /**
     * {@code git.createBranch} / {@code git.checkoutBranch} / {@code
     * git.renameBranch}.
     */
    private Map<String, Object> branchWrite(Params p, String op) {
        String id = requireWorkspace(p);
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        if (op.equals("rename")) {
            String oldName = requireStr(p, "oldBranchName");
            String newName = requireStr(p, "newBranchName");
            WorkspaceRow w = writeWorkspace(id, "Failed to rename branch");
            if (oldName.isBlank()) {
                throw RpcException.invalidParams("invalid params: oldBranchName cannot be empty");
            }
            String trimmed = newName.strip();
            if (trimmed.isEmpty()) {
                throw RpcException.invalidParams("invalid params: newBranchName cannot be empty");
            }
            m.put("oldBranch", oldName);
            m.put("newBranch", trimmed);
            if (oldName.equals(trimmed)) {
                return m;
            }
            Path wt = writeWorktree(w, id, "Failed to rename branch");
            synchronized (lockFor(wt)) {
                if (GitCli.commitOf(wt, "refs/heads/" + oldName) == null && !GitCli.run(wt, "show-ref", "--verify", "-q", "refs/heads/" + oldName).ok()) {
                    throw RpcException.internal("cannot locate local branch '" + oldName + "'");
                }
                if (!validRefName(wt, trimmed)) {
                    throw RpcException.internal("the given reference name 'refs/heads/" + trimmed + "' is not valid");
                }
                if (GitCli.run(wt, "show-ref", "--verify", "-q", "refs/heads/" + trimmed).ok()) {
                    throw RpcException.internal("failed to write reference 'refs/heads/" + trimmed + "': a reference with that name already exists.");
                }
                Result r = GitCli.run(wt, "branch", "-m", oldName, trimmed);
                if (!r.ok()) {
                    throw RpcException.internal(r.err().strip());
                }
            }
            publishBranch(w.id(), "rename", trimmed, oldName);
            publishStatus(w.id(), wt);
            return m;
        }
        String branch = requireStr(p, "branchName");
        boolean checkout = true;
        if (op.equals("create") && p.raw().containsKey("checkout")) {
            Object v = p.raw().get("checkout");
            checkout = Boolean.TRUE.equals(v) || "true".equals(v);
        }
        String what = op.equals("create") ? "Failed to create branch" : "Failed to checkout branch";
        WorkspaceRow w = writeWorkspace(id, what);
        if (branch.isBlank()) {
            throw RpcException.invalidParams("invalid params: branchName is required");
        }
        Path wt = writeWorktree(w, id, what);
        synchronized (lockFor(wt)) {
            if (op.equals("create")) {
                String head = GitCli.commitOf(wt, "HEAD");
                if (head == null) {
                    Result sym = GitCli.run(wt, "symbolic-ref", "-q", "HEAD");
                    throw RpcException.internal("reference '"
                            + (sym.ok() ? sym.out().strip() : "HEAD")
                            + "' not found");
                }
                if (!validRefName(wt, branch)) {
                    throw RpcException.internal("the given reference name 'refs/heads/" + branch + "' is not valid");
                }
                if (GitCli.run(wt, "show-ref", "--verify", "-q", "refs/heads/" + branch).ok()) {
                    throw RpcException.internal("failed to write reference 'refs/heads/" + branch + "': a reference with that name already exists.");
                }
                Result made = GitCli.run(wt, "branch", "--no-track", branch, head);
                if (!made.ok()) {
                    throw RpcException.internal(made.err().strip());
                }
            } else if (GitCli.commitOf(wt, "refs/heads/" + branch) == null) {
                throw RpcException.internal("revspec 'refs/heads/" + branch + "' not found");
            }
            if (checkout) {
                Result r = GitCli.run(wt, "checkout", "-q", branch, "--");
                if (!r.ok()) {
                    throw checkoutError(r);
                }
            }
        }
        publishBranch(w.id(), op, branch, null);
        if (checkout) {
            publishStatus(w.id(), wt);
        }
        m.put("branch", branch);
        return m;
    }

    /** {@code git.removeLockFile}: delete the worktree's {@code index.lock}. */
    private Map<String, Object> removeLockFile(Params p) {
        String id = requireWorkspace(p);
        WorkspaceRow w = writeWorkspace(id, "Failed to remove lock file");
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        if (w != null && w.flag("is_remote")) {
            m.put("removed", false);
            return m;
        }
        Path wt = writeWorktree(w, id, "Failed to remove lock file");
        Result gitDir = GitCli.run(wt, "rev-parse", "--absolute-git-dir");
        if (!gitDir.ok()) {
            throw RpcException.internal(gitDir.err().strip());
        }
        Path lock = Path.of(gitDir.out().strip(), "index.lock");
        boolean removed;
        synchronized (lockFor(wt)) {
            try {
                removed = Files.deleteIfExists(lock);
            } catch (IOException e) {
                throw RpcException.internal("failed to remove " + lock + ": " + e.getMessage());
            }
        }
        m.put("removed", removed);
        return m;
    }

    // ---- merge conflicts ---------------------------------------------------------------------

    private Map<String, Object> checkMergeConflicts(Params p) {
        String id = requireWorkspace(p);
        String target = p.raw().get("targetBranch") instanceof String s ? s : null;
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.internal("Could not find workspace git info"));
        Path wt = worktreePath(w);
        if (wt == null) {
            throw RpcException.internal("Could not find workspace git info");
        }
        String current = GitStatus.currentBranch(wt);
        if (current.isEmpty()) {
            throw RpcException.internal("Failed to get current branch: No branch checked out (detached HEAD?)");
        }
        if (target == null) {
            for (String name : List.of("main", "master")) {
                if (GitCli.run(wt, "show-ref", "--verify", "-q", "refs/heads/" + name).ok()) {
                    target = name;
                    break;
                }
            }
            if (target == null) {
                throw RpcException.internal("Could not determine target branch. Please specify a targetBranch parameter.");
            }
        }
        var m = new LinkedHashMap<String, Object>();
        if (current.equals(target)) {
            m.put("hasConflicts", false);
            m.put("conflictedFiles", List.of());
            m.put("targetBranch", target);
            m.put("currentBranch", current);
            return m;
        }
        List<String> conflicts = GitMerge.conflicts(wt, current, target);
        m.put("hasConflicts", conflicts != null && !conflicts.isEmpty());
        m.put("conflictedFiles", conflicts == null ? List.of() : conflicts);
        if (conflicts == null) {
            m.put("cannotDetermine", true);
        }
        m.put("targetBranch", target);
        m.put("currentBranch", current);
        return m;
    }

    // ---- network -----------------------------------------------------------------------------

    static final Duration PULL_TIMEOUT = Duration.ofSeconds(120);

    private Map<String, Object> push(Params p) {
        String id = requireWorkspace(p);
        Object fv = p.raw().get("force");
        boolean force = Boolean.TRUE.equals(fv) || "true".equals(fv);
        WorkspaceRow w = writeWorkspace(id, "Failed to push");
        Path wt = writeWorktree(w, id, "Failed to push");
        PushOutcome out;
        Map<String, Object> st;
        synchronized (lockFor(wt)) {
            String branch = GitStatus.currentBranch(wt);
            if (branch.isEmpty()) {
                throw RpcException.internal("Failed to push: no branch checked out (detached HEAD?)");
            }
            out = GitRemoteOps.push(wt, "origin", branch, force);
        }
        if (events != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", w.id());
            data.put("operation", "push");
            data.put("branch", out.branch());
            data.put("commit", out.sha());
            data.put("force", force);
            events.publish("git:push", w.id(), data);
        }
        publishStatus(w.id(), wt);
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("branch", out.branch());
        m.put("pushedSha", out.sha());
        return m;
    }

    private Map<String, Object> fetch(Params p) {
        String id = requireWorkspace(p);
        WorkspaceRow w = writeWorkspace(id, "Failed to fetch");
        Path wt = writeWorktree(w, id, "Failed to fetch");
        synchronized (lockFor(wt)) {
            String branch = GitStatus.currentBranch(wt);
            if (branch.isEmpty()) {
                throw RpcException.internal("Failed to fetch: no branch checked out (detached HEAD?)");
            }
            GitRemoteOps.fetch(wt, "origin", branch);
        }
        publishStatus(w.id(), wt);
        return Map.of("ok", true);
    }

    /**
     * {@code find_workspace_by_worktree_path}: the workspace whose worktree is
     * this path.
     */
    private Optional<WorkspaceRow> workspaceByWorktree(Path repo) {
        Path target;
        try {
            target = repo.toRealPath();
        } catch (IOException e) {
            return Optional.empty();
        }
        List<WorkspaceRow> all = store.tx(db -> store.listWorkspacesPage(db, true, true, null, null, Integer.MAX_VALUE));
        return all.stream()
                  .filter(w -> {
                      String wt = w.str("worktree_path");
                      if (wt == null) {
                          return false;
                      }
                      try {
                          return Path.of(wt)
                                  .toRealPath()
                                  .equals(target);
                      } catch (IOException e) {
                          return false;
                      }
                  })
                  .findFirst();
    }

    /**
     * {@code git.pull}: path-based; ordinary failures are {@code { ok: false,
     * error }}.
     */
    private Map<String, Object> pull(Params p) {
        String repoPath = requireStr(p, "repoPath");
        String branch = requireStr(p, "branchName");
        Path repo = validateRepoPath(repoPath);
        if (branch.isBlank()) {
            throw RpcException.invalidParams("branchName is required");
        }
        Map<String, Object> out;
        var task = Executors.newVirtualThreadPerTaskExecutor();
        try {
            var future = task.submit(() -> GitRemoteOps.pull(repo, branch));
            out = future.get(PULL_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            out = new LinkedHashMap<>();
            out.put("ok", false);
            out.put("error", "git.pull timed out after " + PULL_TIMEOUT.toSeconds() + "s");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RpcException rpc) {
                throw rpc;
            }
            throw RpcException.internal("git.pull task failed: " + e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw RpcException.internal("git.pull task failed: interrupted");
        } finally {
            task.shutdown();
        }
        if (Boolean.TRUE.equals(out.get("ok"))) {
            Optional<WorkspaceRow> w = workspaceByWorktree(repo);
            if (w.isPresent() && events != null) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", w.get().id());
                data.put("operation", "pull");
                data.put("branch", branch);
                events.publish("git:pull", w.get().id(),
                        data);
                publishStatus(w.get().id(), repo);
            }
        }
        return out;
    }

    // ---- clone -------------------------------------------------------------------------------

    /**
     * {@code git.clone}: acknowledge at once; the clone streams {@code
     * git:clone:*} events.
     */
    private Map<String, Object> cloneRepo(Params p) {
        String url = requireStr(p, "url");
        String parentDir = requireStr(p, "parentDir");
        String targetName = p.raw().get("targetName") instanceof String s ? s : null;
        String requestId = p.raw().get("requestId") instanceof String s && !s.isBlank()
                ? s
                : null;
        if (url.isBlank()) {
            throw RpcException.invalidParams("invalid params: url is required");
        }
        Path target = GitClone.resolveTarget(parentDir, url, targetName);
        if (Files.exists(target)) {
            throw RpcException.internal("target already exists: " + target);
        }
        if (events == null) {
            throw RpcException.internal("event bus not wired; git.clone requires streaming");
        }
        String id = requestId != null ? requestId : UUID.randomUUID().toString();
        Thread.ofVirtual()
                .name("git-clone-" + id)
                .start(() -> GitClone.run(events, id, url, target));
        var m = new LinkedHashMap<String, Object>();
        m.put("requestId", id);
        m.put("targetPath", target.toString());
        return m;
    }

    // ---- gitRoot.list ------------------------------------------------------------------------

    /** The wire {@code WorkspaceGitRoot}, plus the live {@code branch}. */
    static Map<String, Object> gitRootWire(GitRootRow r) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", r.str("id"));
        m.put("workspaceId", r.str("workspace_id"));
        m.put("path", r.str("path"));
        m.put("source", r.str("source"));
        if (r.str("repo_owner") != null) {
            m.put("repoOwner", r.str("repo_owner"));
        }
        if (r.str("repo_name") != null) {
            m.put("repoName", r.str("repo_name"));
        }
        try {
            Object agents = Json.parse(r.str("registered_by_agent_ids"));
            if (agents instanceof List<?> l && !l.isEmpty()) {
                m.put("registeredByAgentIds", l);
            }
        } catch (ParseException ignored) {
            // A malformed column reads as empty.
        }
        if (r.str("registered_commit_sha") != null) {
            m.put("registeredCommitSha", r.str("registered_commit_sha"));
        }
        if (r.cols().get("pr_number") != null) {
            m.put("prNumber", r.cols().get("pr_number"));
        }
        if (r.str("pr_url") != null) {
            m.put("prUrl", r.str("pr_url"));
        }
        if (r.str("pr_status") != null) {
            m.put("prStatus", r.str("pr_status"));
        }
        if (r.str("pull_requests") != null) {
            try {
                m.put("pullRequests", Json.parse(r.str("pull_requests")));
            } catch (ParseException ignored) {
                // Omitted when unreadable.
            }
        }
        m.put("createdAt", r.str("created_at"));
        m.put("updatedAt", r.str("updated_at"));
        String branch = GitStatus.currentBranch(Path.of(r.str("path")));
        if (!branch.isEmpty()) {
            m.put("branch", branch);
        }
        return m;
    }

    /**
     * {@code git_root_register} ({@code ws.git.registerRoot}): a secondary git
     * root of the workspace, idempotent by canonical path. A relative path
     * resolves against the worktree; the root needs a {@code .git} entry and is
     * not the workspace's own primary root. Emits {@code gitRoot:registered}
     * for a new row, {@code gitRoot:updated} when the caller is merged into an
     * existing one.
     */
    Map<String, Object> registerRoot(String ws, String path, String agentId) {
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        if (w.flag("plain_folder")) {
            throw RpcException.invalidParams("Registering a git root needs a git repository; this workspace is a plain folder");
        }
        String trimmed = path == null ? "" : path.strip();
        if (trimmed.isEmpty()) {
            throw RpcException.invalidParams("path is required");
        }
        Path requested;
        if (Path.of(trimmed).isAbsolute()) {
            requested = Path.of(trimmed);
        } else {
            Path worktree = worktreePath(w);
            if (worktree == null) {
                throw RpcException.invalidParams("Relative path requires a workspace worktree to resolve against: " + trimmed);
            }
            requested = worktree.resolve(trimmed);
        }
        Path canonical;
        try {
            canonical = requested.toRealPath();
        } catch (IOException e) {
            throw RpcException.invalidParams("Path does not exist: " + trimmed);
        }
        if (!Files.exists(canonical.resolve(".git"))) {
            throw RpcException.invalidParams("Not a git repository root (no .git entry): " + canonical);
        }
        Path primary = worktreePath(w);
        try {
            if (primary != null && primary.toRealPath().equals(canonical)) {
                throw RpcException.invalidParams("The workspace's primary git root is tracked implicitly; only secondary roots can be registered");
            }
        } catch (IOException ignored) {
            // No primary on disk.
        }
        String owner = null;
        String name = null;
        var origin = GitCli.run(canonical, "config", "--get", "remote.origin.url");
        if (origin.ok()) {
            var m = Pattern.compile("github\\.com[:/]+([^/]+)/([^/]+?)(?:\\.git)?/?$").matcher(origin.out()
                    .strip());
            if (m.find()) {
                owner = m.group(1);
                name = m.group(2);
            }
        }
        var head = GitCli.run(canonical, "rev-parse", "--verify", "-q", "HEAD");
        String sha = head.ok() && !head.out().isBlank()
                ? head.out().strip()
                : null;
        String canonicalPath = canonical.toString();
        String repoOwner = owner;
        String repoName = name;
        String now = Ids.now();
        boolean[] inserted = {false};
        String id = store.tx(
                db -> {
                    var existing = store.rows(db, "SELECT id, registered_by_agent_ids FROM workspace_git_root WHERE workspace_id = ? AND path = ?", ws, canonicalPath);
                    if (existing.isEmpty()) {
                        String fresh = UUID.randomUUID().toString();
                        store.exec(
                                db,
                                "INSERT INTO workspace_git_root (id, workspace_id, path, source, repo_owner, repo_name, registered_by_agent_ids, created_at, updated_at, registered_commit_sha) " + "VALUES (?, ?, ?, 'agent', ?, ?, ?, ?, ?, ?)",
                                fresh,
                                ws,
                                canonicalPath,
                                repoOwner,
                                repoName,
                                Json.write(List.of(agentId)),
                                now,
                                now,
                                sha);
                        inserted[0] = true;
                        return fresh;
                    }
                    var row = existing.getFirst();
                    var agents = new ArrayList<Object>();
                    if (Json.parse((String) row.get("registered_by_agent_ids")) instanceof List<?> l) {
                        agents.addAll(l);
                    }
                    if (!agents.contains(agentId)) {
                        agents.add(agentId);
                    }
                    store.exec(db, "UPDATE workspace_git_root SET registered_by_agent_ids = ?, source = 'agent', repo_owner = COALESCE(?, repo_owner), repo_name = COALESCE(?, repo_name), updated_at = ? WHERE id = ?",
                            Json.write(agents), repoOwner, repoName, now, row.get("id"));
                    return (String) row.get("id");
                });
        GitRootRow stored = store.tx(db -> store.findGitRoot(db, id)).orElseThrow();
        if (events != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            var root = gitRootWire(stored);
            root.remove("branch");
            data.put("gitRoot", root);
            events.publish(inserted[0] ? "gitRoot:registered" : "gitRoot:updated", ws, data);
        }
        return gitRootWire(stored);
    }

    /**
     * {@code git_root_unregister} ({@code ws.git.unregisterRoot}): by the
     * spelling that registered it.
     */
    Map<String, Object> unregisterRoot(String ws, String path) {
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
        String trimmed = path == null ? "" : path.strip();
        if (trimmed.isEmpty()) {
            throw RpcException.invalidParams("path is required");
        }
        Path worktree = worktreePath(w);
        Path requested = worktree != null && !Path.of(trimmed).isAbsolute()
                ? worktree.resolve(trimmed)
                : Path.of(trimmed);
        String lookup;
        try {
            lookup = requested.toRealPath().toString();
        } catch (IOException e) {
            lookup = trimmed;
        }
        String key = lookup;
        var rows = store.tx(db -> store.rows(db, "SELECT id, path FROM workspace_git_root WHERE workspace_id = ? AND path = ?",
                ws, key));
        if (rows.isEmpty()) {
            throw RpcException.notFound("No git root registered for path: " + lookup);
        }
        String id = (String) rows.getFirst().get("id");
        store.tx(db -> store.exec(db, "DELETE FROM workspace_git_root WHERE id = ?", id));
        if (events != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", ws);
            data.put("gitRootId", id);
            data.put("path", key);
            events.publish("gitRoot:unregistered", ws, data);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("gitRootId", id);
        out.put("path", key);
        return out;
    }

    private Map<String, Object> gitRootList(Params p) {
        String id = requireWorkspace(p);
        store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("not found: workspace " + id));
        var rows = store.tx(db -> store.listGitRoots(db, id));
        return Map.of("gitRoots",
                rows.stream()
                    .map(GitService::gitRootWire)
                    .toList());
    }
}
