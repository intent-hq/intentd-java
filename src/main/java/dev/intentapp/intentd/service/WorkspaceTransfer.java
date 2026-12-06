package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Function;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * Workspace transfer ({@code intent-svc-transfer}, PROTOCOL §5.1): {@code
 * workspace.transfer.plan}, the read-only preview of a transfer: the
 * versioned manifest (per-table row stats over the transfer tables, assets,
 * attachments, the git summary with unpublished submodules), the size
 * estimate and the pre-flight warnings.
 */
public final class WorkspaceTransfer {
    static final int TRANSFER_FORMAT_VERSION = 2;

    /**
     * {@code TRANSFER_TABLES}: every workspace-scoped table that rides the
     * archive, with its scope predicate.
     */
    static final List<String[]> TRANSFER_TABLES = List.of(
            new String[] {"workspace", "id = ?1"},
            new String[] {"note", "workspace_id = ?1"},
            new String[] {"note_version", "workspace_id = ?1"},
            new String[] {"note_line_attribution", "workspace_id = ?1"},
            new String[] {"comment", "workspace_id = ?1"},
            new String[] {"discussion_conversation", "workspace_id = ?1"},
            new String[] {"workspace_discussion_conversation", "workspace_id = ?1"},
            new String[] {"discussion_participant", "workspace_id = ?1"},
            new String[] {"workspace_discussion_message", "workspace_id = ?1"},
            new String[] {"discussion_reaction", "workspace_id = ?1"},
            new String[] {"draft", "workspace_id = ?1"},
            new String[] {"agent_session", "workspace_id = ?1"},
            new String[] {"script_monitor", "workspace_id = ?1"},
            new String[] {"script_notification_job", "workspace_id = ?1"},
            new String[] {"agent_queue_admission", "workspace_id = ?1 AND phase != 'completed'"},
            new String[] {"agent_message", "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)"},
            new String[] {"agent_message_payload", "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)"},
            new String[] {"agent_usage_cell", "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1)"},
            new String[] {"agent_queue", "agent_id IN (SELECT id FROM agent_session WHERE workspace_id = ?1) AND NOT EXISTS (SELECT 1 FROM agent_queue_admission d WHERE d.id=agent_queue.id AND d.phase='completed') AND NOT EXISTS (SELECT 1 FROM json_tree(payload) ref WHERE ref.key='discussionMessageId')"},
            new String[] {"interrupted_agent", "workspace_id = ?1"},
            new String[] {"agent_flipped_completion", "workspace_id = ?1"},
            new String[] {"delegation_group", "workspace_id = ?1"},
            new String[] {"completion_watch", "parent_workspace_id = ?1 OR child_workspace_id = ?1"},
            new String[] {"event_subscription", "workspace_id = ?1"},
            new String[] {"hook", "workspace_id = ?1"},
            new String[] {"pr_monitor", "workspace_id = ?1"},
            new String[] {"script", "workspace_id = ?1"},
            new String[] {"task_agent_link", "workspace_id = ?1"},
            new String[] {"tracked_changes", "workspace_id = ?1"},
            new String[] {"diffs", "workspace_id = ?1"},
            new String[] {"workspace_metrics", "workspace_id = ?1"},
            new String[] {"agent_metrics", "workspace_id = ?1"},
            new String[] {"workspace_context_item", "workspace_id = ?1"},
            new String[] {"workspace_ui_context", "workspace_id = ?1"},
            new String[] {"attachments", "workspace_id = ?1"},
            new String[] {"pull_request_workspace", "workspace_id = ?1"});

    /**
     * {@code AGENT_SESSION_PROMPT_COLUMNS}: ride inside each exported {@code
     * agent_session} row.
     */
    static final List<String> AGENT_SESSION_PROMPT_COLUMNS = List.of("system_prompt", "prompt_breakdown");

    private final Store store;
    private final EventBus events;
    private final FileService files;
    private final Path assetsRoot;

    public WorkspaceTransfer(Store store, EventBus events, FileService files,
            Path assetsRoot) {
        this.store = store;
        this.events = events;
        this.files = files;
        this.assetsRoot = assetsRoot;
    }

    public void register(Router router) {
        router.register("workspace.transfer.plan",
                (p, c) -> Map.of("plan", plan(GitService.requireWorkspace(p))));
    }

    private TransferExport export;

    /**
     * The export and import halves, which need the agents and workspaces (late
     * wiring).
     */
    public void useAgents(AgentService agents, WorkspaceService workspaces, SetupService setup,
                          Router router) {
        export = new TransferExport(store, events, this, agents, workspaces, files,
                assetsRoot);
        export.register(router);
        export.sweepStaleStaging();
        new TransferImport(store, events, workspaces, agents, assetsRoot, setup).register(router);
    }

    // ---- plan ------------------------------------------------------------------------------

    /**
     * {@code transfer_table_stats}: rows and payload bytes per transfer table
     * (zero rows listed too).
     */
    List<Map<String, Object>> tableStats(String workspaceId) {
        return store.tx(
                db -> {
                    var columns = new HashMap<String, List<String>>();
                    var names = new StringBuilder();
                    for (String[] t : TRANSFER_TABLES) {
                        names.append(names.isEmpty() ? "" : ", ")
                             .append('\'')
                             .append(t[0])
                             .append('\'');
                    }
                    for (var row : store.rows(db, "SELECT m.name AS t, p.name AS c FROM sqlite_master m JOIN pragma_table_info(m.name) p " + "WHERE m.type = 'table' AND m.name IN (" + names + ") ORDER BY m.name, p.cid")) {
                        columns.computeIfAbsent((String) row.get("t"), k -> new ArrayList<>()).add((String) row.get("c"));
                    }
                    var out = new ArrayList<Map<String, Object>>();
                    for (String[] t : TRANSFER_TABLES) {
                        List<String> cols = columns.get(t[0]);
                        long n = 0;
                        long b = 0;
                        if (cols != null) {
                            String size = cols.isEmpty() ? "0" : String.join(" + ",
                                    cols.stream()
                                        .map(c -> "COALESCE(OCTET_LENGTH(\"" + c + "\"), 0)")
                                        .toList());
                            if (t[0].equals("agent_session")) {
                                String prompt = String.join(" + ",
                                        AGENT_SESSION_PROMPT_COLUMNS.stream()
                                                .map(c -> "COALESCE(OCTET_LENGTH(p.\"" + c + "\"), 0)")
                                                .toList());
                                size = size + " + COALESCE((SELECT " + prompt + " FROM agent_session_prompt p WHERE p.agent_id = agent_session.id), 0)";
                            }
                            var r = store.rows(db, "SELECT COUNT(*) AS n, COALESCE(SUM(" + size + "), 0) AS b FROM \"" + t[0] + "\" WHERE " + t[1], workspaceId).getFirst();
                            n = ((Number) r.get("n")).longValue();
                            b = ((Number) r.get("b")).longValue();
                        }
                        var stat = new LinkedHashMap<String, Object>();
                        stat.put("name", t[0]);
                        stat.put("rowCount", n);
                        stat.put("approxBytes", b);
                        out.add(stat);
                    }
                    return out;
                });
    }

    /**
     * {@code transfer_assets}: {@code <assets_root>/<workspaceId>/} files,
     * sorted by id.
     */
    List<Map<String, Object>> assets(String workspaceId) {
        var out = new ArrayList<Map<String, Object>>();
        Path dir = assetsRoot.resolve(workspaceId);
        try (var list = Files.list(dir)) {
            for (Path p : list.toList()) {
                if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(p)) {
                    continue;
                }
                var a = new LinkedHashMap<String, Object>();
                a.put("id", p.getFileName().toString());
                a.put("sizeBytes", Files.size(p));
                out.add(a);
            }
        } catch (IOException e) {
            return out;
        }
        out.sort((a, b) -> AppBundle.compareBytes((String) a.get("id"), (String) b.get("id")));
        return out;
    }

    /** {@code transfer_attachments}: registry rows with the stored file probed. */
    List<Map<String, Object>> attachments(String workspaceId) {
        var rows = store.tx(db -> store.rows(db, "SELECT id, file_name, stored_path FROM attachments WHERE workspace_id = ? ORDER BY rowid", workspaceId));
        var out = new ArrayList<Map<String, Object>>();
        if (rows.isEmpty()) {
            return out;
        }
        String root = files.root(workspaceId);
        for (var r : rows) {
            Long size = null;
            if (root != null && !root.isEmpty()) {
                try {
                    Path p = FileService.resolveWithin(root, (String) r.get("stored_path"));
                    if (Files.isRegularFile(p)) {
                        size = Files.size(p);
                    }
                } catch (RuntimeException | IOException ignored) {
                    // Escaping or missing: deleted-is-deleted.
                }
            }
            var a = new LinkedHashMap<String, Object>();
            a.put("id", r.get("id"));
            a.put("fileName", r.get("file_name"));
            a.put("sizeBytes", size == null ? 0L : size);
            a.put("exists", size != null);
            out.add(a);
        }
        return out;
    }

    /** {@code nested_repo_dirs}: untracked directories that hold a {@code .git}. */
    static List<String> nestedRepoDirs(Path root) {
        Result r = GitCli.run(root, "-c", "core.quotePath=false", "status", "--porcelain=v1", "-z",
                "--untracked-files=all", "--ignored=no");
        var out = new TreeSet<String>(AppBundle::compareBytes);
        if (!r.ok()) {
            return List.of();
        }
        for (String e : r.out().split("\0")) {
            if (!e.startsWith("?? ")) {
                continue;
            }
            String path = e.substring(3);
            if (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            Path full = root.resolve(path);
            if (Files.isDirectory(full, LinkOption.NOFOLLOW_LINKS) && Files.exists(full.resolve(".git"))) {
                out.add(path);
            }
        }
        return new ArrayList<>(out);
    }

    /** {@code human_bytes}: one decimal below 10 units, none above. */
    static String humanBytes(long bytes) {
        String[] units = {"B", "KB", "MB", "GB", "TB"};
        long tenths = bytes > Long.MAX_VALUE / 10 ? Long.MAX_VALUE : bytes * 10;
        int unit = 0;
        while (tenths >= 10 * 1024 && unit < units.length - 1) {
            tenths /= 1024;
            unit++;
        }
        if (unit == 0) {
            return bytes + " B";
        }
        if (tenths >= 100) {
            return (tenths / 10) + " " + units[unit];
        }
        return (tenths / 10)
                + "."
                + (tenths % 10)
                + " "
                + units[unit];
    }

    @SuppressWarnings("unchecked")
    static String submoduleWarning(List<Map<String, Object>> submodules, long carriedBytes) {
        if (submodules.isEmpty()) {
            return null;
        }
        Function<Map<String, Object>, String> describe = s -> {
            String sha = (String) s.get("commitSha");
            String shortSha = sha.substring(0, Math.min(7, sha.length()));
            return s.get("branch") instanceof String b ? s.get("path")
                    + " @ "
                    + shortSha
                    + " ("
                    + b
                    + ")"
                    : s.get("path") + " @ " + shortSha;
        };
        var carried = submodules.stream()
                                .filter(s -> Boolean.TRUE.equals(s.get("carried")) && !Boolean.TRUE.equals(s.get("published")))
                                .map(describe)
                                .toList();
        var parents = submodules.stream()
                                .filter(s -> Boolean.TRUE.equals(s.get("carried")) && Boolean.TRUE.equals(s.get("published")))
                                .map(describe)
                                .toList();
        String message = carried.isEmpty() ? "Submodule(s) point at commits not on any remote." : carried.size()
                + " submodule(s) point at commits not on any remote and will ride in the archive (~"
                + humanBytes(carriedBytes)
                + "): "
                + String.join(", ", carried)
                + ". Transfer will not push them; publish the branches yourself when ready.";
        if (!parents.isEmpty()) {
            message += " Also bundled so the nested submodule(s) can be checked out: " + String.join(", ", parents) + ".";
        }
        return message;
    }

    /** {@code workspace_transfer_plan_op}. */
    @SuppressWarnings("unchecked")
    Map<String, Object> plan(String id) {
        if (WorkspaceService.CHIEF_ID.equals(id)) {
            throw RpcException.invalidParams("invalid params: The chief workspace cannot be transferred");
        }
        WorkspaceRow ws = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        var tables = tableStats(id);
        var assets = assets(id);
        var attachments = attachments(id);
        Path worktree = GitService.worktreePath(ws);
        var git = new LinkedHashMap<String, Object>();
        long bundleBytes = 0;
        long submoduleBytes = 0;
        List<String> nested = List.of();
        if (worktree != null && GitCli.isRepo(worktree)) {
            String branch;
            List<String> dirty;
            try {
                var st = GitStatus.status(worktree);
                branch = st.branch();
                var paths = new TreeSet<String>(AppBundle::compareBytes);
                st.files().forEach(f -> paths.add(f.path()));
                dirty = new ArrayList<>(paths);
            } catch (RuntimeException e) {
                String b = GitStatus.currentBranch(worktree);
                branch = b.isEmpty() ? null : b;
                dirty = List.of();
            }
            long bundle = TransferSubmodules.estimateBundleBytes(worktree, "HEAD", "--glob=refs/remotes");
            nested = nestedRepoDirs(worktree);
            var subs = new ArrayList<Map<String, Object>>();
            var seen = new HashSet<String>();
            for (var s : TransferSubmodules.find(worktree)) {
                if (seen.add(s.path() + "\0" + s.commitSha())) {
                    submoduleBytes += TransferSubmodules.estimateBundleBytes(s.repoDir(), s.commitSha());
                    var m = new LinkedHashMap<String, Object>();
                    m.put("name", s.name());
                    m.put("path", s.path());
                    m.put("commitSha", s.commitSha());
                    if (s.branch() != null) {
                        m.put("branch", s.branch());
                    }
                    m.put("carried", true);
                    m.put("published", s.published());
                    subs.add(m);
                }
            }
            git.put("hasRepository", true);
            if (branch != null) {
                git.put("branch", branch);
            }
            git.put("dirtyFiles", dirty);
            git.put("sandboxBranches", List.of());
            git.put("submodules", subs);
            bundleBytes = bundle + submoduleBytes;
        } else {
            git.put("hasRepository", false);
            git.put("dirtyFiles", List.of());
            git.put("sandboxBranches", List.of());
            git.put("submodules", List.of());
        }
        var warnings = new ArrayList<Map<String, Object>>();
        long running = store.tx(db -> store.rows(db, "SELECT is_active, status FROM agent_session WHERE workspace_id = ?", id))
                            .stream()
                            .filter(r ->
                                    (r.get("is_active") instanceof Number n && n.longValue() != 0) || List.of("pending", "active", "Processing").contains(r.get("status")))
                            .count();
        if (running > 0) {
            warnings.add(warning("agents-running", running + " agent(s) are running or starting; they will be stopped before export and marked interrupted on the target"));
        }
        if (!((List<?>) git.get("dirtyFiles")).isEmpty()) {
            warnings.add(warning("uncommitted-changes", ((List<?>) git.get("dirtyFiles")).size() + " uncommitted file(s) will be snapshotted as a WIP commit in the bundle"));
        }
        if (!nested.isEmpty()) {
            warnings.add(warning("nested-repos-skipped", nested.size() + " nested git repo(s)/worktree(s) will not travel with the export: " + String.join(", ", nested)));
        }
        String sub = submoduleWarning((List<Map<String, Object>>) git.get("submodules"), submoduleBytes);
        if (sub != null) {
            warnings.add(warning("submodule-unpublished-commits", sub));
        }
        long dbRowBytes = tables.stream()
                                .mapToLong(t -> Math.max(0, (Long) t.get("approxBytes")))
                                .sum();
        long assetBytes = assets.stream()
                                .mapToLong(a -> (Long) a.get("sizeBytes"))
                                .sum();
        long attachmentBytes = attachments.stream()
                .mapToLong(a -> (Long) a.get("sizeBytes"))
                .sum();
        var manifest = new LinkedHashMap<String, Object>();
        manifest.put("formatVersion", (long) TRANSFER_FORMAT_VERSION);
        manifest.put("creatingIntentdVersion", Version.INTENTD_COMPAT);
        manifest.put("workspaceId", id);
        manifest.put("createdAt", Ids.now());
        manifest.put("tables", tables);
        manifest.put("assets", assets);
        manifest.put("attachments", attachments);
        manifest.put("git", git);
        var plan = new LinkedHashMap<String, Object>();
        plan.put("manifest", manifest);
        plan.put("totalSizeBytes", dbRowBytes + assetBytes + attachmentBytes + bundleBytes);
        plan.put("dbRowBytes", dbRowBytes);
        plan.put("assetBytes", assetBytes);
        plan.put("attachmentBytes", attachmentBytes);
        plan.put("estimatedGitBundleBytes", bundleBytes);
        plan.put("warnings", warnings);
        return plan;
    }

    private static Map<String, Object> warning(String code, String message) {
        var w = new LinkedHashMap<String, Object>();
        w.put("code", code);
        w.put("message", message);
        return w;
    }
}
