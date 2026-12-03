package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitHistory.Commit;
import dev.intentapp.intentd.service.GitStatus.FileStatus;
import dev.intentapp.intentd.store.Store;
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
        router.register("git.commits", (p, c) -> commits(p));
        router.register("git.commitDetails", (p, c) -> commitDetails(p));
        router.register("git.showFile", (p, c) -> showFile(p));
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

    /** {@code resolve_git_read_root}: the registered root, else the worktree. */
    Path readRoot(WorkspaceRow w, String gitRootId) {
        if (gitRootId == null) {
            return worktreePath(w);
        }
        // Secondary git roots come with gitRoot.*; until then every id is unknown.
        throw RpcException.invalidParams("invalid params: Unknown git root: " + gitRootId);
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
}
