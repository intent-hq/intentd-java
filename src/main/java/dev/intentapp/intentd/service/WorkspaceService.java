package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.ToIntFunction;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * Workspaces (protocol §5.1): the full intentd {@code Workspace} row and wire
 * shape, {@code workspace.get} (with the virtual Chief workspace) and the
 * paged {@code workspace.list}, enriched like intentd's {@code
 * enrich_workspace_aggregates_with_unread}: derived {@code activity}, {@code
 * lastActivity} (row, notes), {@code taskStats} (the spec's linked children),
 * {@code agentSummary} and {@code displayStatus}. No agents are ported, so
 * {@code activity} is {@code idle} and the agent summary is empty.
 * {@code workspace.create} makes a row without a repository (git worktrees
 * come with the git port).
 */
public final class WorkspaceService {
    static final String CHIEF_ID = "__chief__";
    static final String CHIEF_TIMESTAMP = "2026-01-01T00:00:00.000Z";
    static final int LIST_DEFAULT_LIMIT = 100;
    static final int LIST_MAX_LIMIT = 200;
    static final int LIST_PR_CAP = 20;

    private final Store store;
    private final EventBus events;

    public WorkspaceService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    public void register(Router router) {
        router.register("workspace.create", (p, c) -> create(p));
        router.register("workspace.get", (p, c) -> get(p));
        router.register("workspace.list", (p, c) -> list(p));
    }

    // ---- rows --------------------------------------------------------------------------------

    /** A new row with intentd's column defaults. */
    static WorkspaceRow newRow(String id, String title, String branch,
            List<String> tags, String now) {
        var cols = new LinkedHashMap<String, Object>();
        for (String col : Store.WORKSPACE_COLUMNS) {
            cols.put(col, null);
        }
        cols.put("id", id);
        cols.put("title", title);
        cols.put("branch", branch);
        cols.put("status", "Active");
        cols.put("attention", "none");
        cols.put("skip_worktree", 0L);
        cols.put("is_remote", 0L);
        cols.put("archived", 0L);
        cols.put("tags", Json.write(tags));
        cols.put("created_at", now);
        cols.put("updated_at", now);
        cols.put("auto_archive_disabled", 0L);
        cols.put("plain_folder", 0L);
        cols.put("work_done", 0L);
        return new WorkspaceRow(cols);
    }

    /** The synthesized Chief of Staff workspace ({@code chief_workspace}). */
    static WorkspaceRow chief() {
        var row = newRow(CHIEF_ID, "Assistant", "", List.of(), CHIEF_TIMESTAMP);
        return row.with(Map.of("last_activity", CHIEF_TIMESTAMP));
    }

    WorkspaceRow require(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found: " + id));
    }

    private WorkspaceRow requireForWorkspaceMethod(String id) {
        if (CHIEF_ID.equals(id)) {
            return chief();
        }
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
    }

    private static String requireWorkspaceId(Params p) {
        if (p.raw().get("workspaceId") instanceof String id && !id.isEmpty()) {
            return id;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    // ---- wire --------------------------------------------------------------------------------

    /** Values derived on read, never stored. */
    record Derived(String lastActivity, Map<String, Object> taskStats, Map<String, Object> agentSummary,
                   String displayStatus, String pendingDeleteAt) {}

    private static Object json(WorkspaceRow w, String col) {
        String raw = w.str(col);
        return raw == null ? null : Json.parse(raw);
    }

    private static void putIf(Map<String, Object> m, String key, Object value) {
        if (value != null) {
            m.put(key, value);
        }
    }

    private static void putTrue(Map<String, Object> m, String key, boolean value) {
        if (value) {
            m.put(key, true);
        }
    }

    /** intentd's {@code Workspace} in serde's field order. */
    static Map<String, Object> toWire(WorkspaceRow w, Derived d, boolean slim) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", w.id());
        m.put("title", w.title());
        m.put("branch", w.str("branch"));
        putIf(m, "baseRef", w.str("base_ref"));
        putIf(m, "baseCommitSha", w.str("base_commit_sha"));
        m.put("status", w.str("status"));
        putIf(m, "statusMessage", w.str("status_message"));
        putIf(m, "statusImageAssetId", w.str("status_image_asset_id"));
        putIf(m, "label", w.str("label"));
        putTrue(m, "autoArchiveDisabled", w.flag("auto_archive_disabled"));
        putTrue(m, "plainFolder", w.flag("plain_folder"));
        putTrue(m, "workDone", w.flag("work_done"));
        putIf(m, "parentWorkspaceId", w.str("parent_workspace_id"));
        m.put("activity", "idle");
        m.put("attention", w.str("attention"));
        m.put("createdAt", w.createdAt());
        m.put("updatedAt", w.updatedAt());
        putIf(m, "lastActivity",
                d != null && d.lastActivity() != null
                        ? d.lastActivity()
                        : w.str("last_activity"));
        putIf(m, "lastContentActivity", w.str("last_content_activity"));
        m.put("tags", w.tags());
        putIf(m, "path", w.str("path"));
        putIf(m, "repositoryPath", w.str("repository_path"));
        putIf(m, "repositoryOwner", w.str("repository_owner"));
        putIf(m, "repositoryName", w.str("repository_name"));
        putIf(m, "worktreePath", w.str("worktree_path"));
        putIf(m, "scope", w.str("scope"));
        m.put("skipWorktree", w.flag("skip_worktree"));
        if (!slim) {
            putIf(m, "setupScript", json(w, "setup_script"));
        }
        m.put("isRemote", w.flag("is_remote"));
        putIf(m, "defaultModel", w.str("default_model"));
        putIf(m, "prNumber",
                w.cols().get("pr_number"));
        putIf(m, "prUrl", w.str("pr_url"));
        putIf(m, "prStatus", w.str("pr_status"));
        putIf(m, "activePullRequest", slimPr(json(w, "active_pull_request"), slim));
        Object prs = json(w, "pull_requests");
        if (prs instanceof List<?> list) {
            var out = new ArrayList<Object>();
            for (Object pr : list) {
                out.add(slimPr(pr, slim));
            }
            if (slim && out.size() > LIST_PR_CAP) {
                m.put("pullRequests", capPullRequests(out));
                m.put("pullRequestsTotal", (long) out.size());
            } else {
                m.put("pullRequests", out);
            }
        }
        if (!slim) {
            putIf(m, "contextLinks", json(w, "context_links"));
        }
        m.put("archived", w.archived());
        putIf(m, "archivedAt", w.str("archived_at"));
        putIf(m, "retiredAt", w.str("retired_at"));
        if (d != null) {
            putIf(m, "taskStats", d.taskStats());
            if (!(slim && w.archived())) {
                putIf(m, "agentSummary", d.agentSummary());
            }
            putIf(m, "displayStatus", d.displayStatus());
        }
        if (!slim) {
            putIf(m, "tokenUsage", json(w, "token_usage"));
        }
        putIf(m, "checkoutMode", w.str("checkout_mode"));
        putIf(m, "browserClientId", w.str("browser_client_id"));
        if (d != null) {
            putIf(m, "pendingDeleteAt", d.pendingDeleteAt());
        }
        return m;
    }

    /** {@code PullRequestInfo::slim_for_list}: list rows drop headSha and author. */
    @SuppressWarnings("unchecked")
    private static Object slimPr(Object pr, boolean slim) {
        if (!slim || !(pr instanceof Map<?, ?> m)) {
            return pr;
        }
        var copy = new LinkedHashMap<>((Map<String, Object>) m);
        copy.remove("headSha");
        copy.remove("author");
        return copy;
    }

    /** The list cap: drafts, then open, then the rest, newest first, 20 kept. */
    @SuppressWarnings("unchecked")
    private static List<Object> capPullRequests(List<Object> prs) {
        var sorted = new ArrayList<>(prs);
        ToIntFunction<Object> priority = pr -> switch (pr instanceof Map<?, ?> m ? String.valueOf(m.get("status")) : "") {
            case "Draft" -> 0;
            case "Open" -> 1;
            default -> 2;
        };
        sorted.sort(
                Comparator.comparingInt(priority).thenComparing((Object pr) ->
                        pr instanceof Map<?, ?> m && m.get("updatedAt") instanceof String u
                                ? u
                                : "",
                        Comparator.reverseOrder()));
        return new ArrayList<>(sorted.subList(0, LIST_PR_CAP));
    }

    // ---- enrichment --------------------------------------------------------------------------

    private static String latest(String... candidates) {
        String best = null;
        for (String c : candidates) {
            if (c != null && (best == null || c.compareTo(best) > 0)) {
                best = c;
            }
        }
        return best;
    }

    /**
     * {@code compute_task_stats}: the spec's linked direct-child tasks (all
     * children when unlinked).
     */
    static Map<String, Object> taskStats(List<NoteRow> notes) {
        Set<String> linked = notes.stream()
                .filter(n -> n.id().equals("spec"))
                .findFirst()
                .map(n -> TaskService.specTaskIds(n.content()))
                .orElse(Set.of());
        long total = 0;
        long completed = 0;
        long inProgress = 0;
        for (NoteRow n : notes) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t == null
                    || !"spec".equals(n.parentId())
                    || (!linked.isEmpty() && !linked.contains(n.id()))) {
                continue;
            }
            switch (t.status()) {
                case "cancelled" -> {}
                case "complete" -> {
                    total++;
                    completed++;
                }
                case "in_progress", "review_required" -> {
                    total++;
                    inProgress++;
                }
                default -> total++;
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("total", total);
        m.put("completed", completed);
        m.put("inProgress", inProgress);
        return m;
    }

    /**
     * {@code compute_display_status} without agents, monitors or git-root
     * PRs: review_required attention, then the PR / task rollup.
     */
    @SuppressWarnings("unchecked")
    static String displayStatus(WorkspaceRow w, Map<String, Object> stats) {
        if ("review_required".equals(w.str("attention"))) {
            return "needs_attention";
        }
        Object active = json(w, "active_pull_request");
        List<Map<String, Object>> pool = new ArrayList<>();
        if (json(w, "pull_requests") instanceof List<?> list) {
            for (Object pr : list) {
                if (pr instanceof Map<?, ?> m) {
                    pool.add((Map<String, Object>) m);
                }
            }
        }
        Map<String, Object> activePr = active instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Predicate<Map<String, Object>> open = pr -> "Open".equals(pr.get("status")) || "Draft".equals(pr.get("status"));
        Predicate<Map<String, Object>> queued = pr ->
                "Open".equals(pr.get("status"))
                        && !Boolean.TRUE.equals(pr.get("isDraft"))
                        && (Boolean.TRUE.equals(pr.get("isInMergeQueue")) || "queued".equals(pr.get("mergeableState")));
        if ((activePr != null && queued.test(activePr)) || pool.stream().anyMatch(queued)) {
            return "pr_queued";
        }
        Comparator<Map<String, Object>> byUpdated = Comparator.comparing(pr -> pr.get("updatedAt") instanceof String u ? u : "");
        Map<String, Object> openPr = activePr != null && open.test(activePr)
                ? activePr
                : pool.stream()
                      .filter(open)
                      .max(byUpdated)
                      .orElse(null);
        if (openPr != null) {
            boolean draft = "Draft".equals(openPr.get("status")) || Boolean.TRUE.equals(openPr.get("isDraft"));
            boolean clean = Boolean.TRUE.equals(openPr.get("mergeable")) && "clean".equals(openPr.get("mergeableState"));
            return clean && !draft ? "pr_ready" : "pr_open";
        }
        String prStatus = w.str("pr_status");
        if ("Open".equals(prStatus) || "Draft".equals(prStatus)) {
            return "pr_open";
        }
        long total = (long) stats.get("total");
        long completed = (long) stats.get("completed");
        long inProgress = (long) stats.get("inProgress");
        if (total == 0 && w.flag("work_done")) {
            total = 1;
            completed = 1;
        }
        if (total > 0 && completed < total) {
            return "idle";
        }
        Map<String, Object> latestPr = activePr != null ? activePr : pool.stream()
                .max(byUpdated)
                .orElse(null);
        if ((latestPr != null && "Merged".equals(latestPr.get("status"))) || "Merged".equals(prStatus)) {
            return "pr_merged";
        }
        if (total > 0 && completed == total) {
            return "complete";
        }
        return "idle";
    }

    private static Map<String, Object> emptyAgentSummary() {
        var m = new LinkedHashMap<String, Object>();
        m.put("count", 0L);
        m.put("agents", List.of());
        m.put("agentIds", List.of());
        return m;
    }

    /** The derived fields of one row. */
    Derived derive(WorkspaceRow w) {
        if (CHIEF_ID.equals(w.id())) {
            return null;
        }
        String maxNote = store.tx(db -> store.maxNoteUpdatedAt(db, w.id())).orElse(null);
        List<NoteRow> notes = store.tx(db -> store.listNotes(db, w.id()));
        Map<String, Object> stats = taskStats(notes);
        String last = latest(w.str("last_activity"), w.updatedAt(), w.createdAt(),
                maxNote);
        return new Derived(last, stats, emptyAgentSummary(), displayStatus(w, stats),
                null);
    }

    Map<String, Object> wire(WorkspaceRow w) {
        return toWire(w, derive(w), false);
    }

    // ---- methods -----------------------------------------------------------------------------

    private Map<String, Object> get(Params p) {
        String id = requireWorkspaceId(p);
        WorkspaceRow w = requireForWorkspaceMethod(id);
        return Map.of("workspace", wire(w));
    }

    private Map<String, Object> list(Params p) {
        boolean includeArchived = Boolean.TRUE.equals(p.raw().get("includeArchived"));
        Object ir = p.raw().get("includeRetired");
        if (p.raw().containsKey("includeRetired") && !(ir instanceof Boolean)) {
            throw RpcException.invalidParams("includeRetired must be a boolean");
        }
        boolean includeRetired = Boolean.TRUE.equals(ir);
        Object l = p.raw().get("limit");
        if (l != null && !(l instanceof Long)) {
            throw RpcException.invalidParams("limit must be an integer");
        }
        Object t = p.raw().get("nextToken");
        if (t != null && !(t instanceof String)) {
            throw RpcException.invalidParams("nextToken must be a string");
        }
        int limit = l == null ? LIST_DEFAULT_LIMIT : (int) Math.min(Math.max((Long) l, 1), LIST_MAX_LIMIT);
        var scope = new ArrayList<Object>(List.of("workspace.list", includeArchived, includeRetired));
        String[] after = t == null ? null : decodeKeyset((String) t, scope);
        List<WorkspaceRow> rows = new ArrayList<>(
                store.tx(
                        db -> store.listWorkspacesPage(
                                db,
                                includeArchived,
                                includeRetired,
                                after == null ? null : after[0],
                                after == null ? null : after[1],
                                limit + 1L)));
        boolean more = rows.size() > limit;
        if (more) {
            rows = new ArrayList<>(rows.subList(0, limit));
        }
        String lastScanned = rows.isEmpty() ? null : encodeKeyset(scope, rows.getLast());
        var out = new ArrayList<Object>();
        for (WorkspaceRow w : rows) {
            out.add(toWire(w, derive(w), true));
        }
        int kept = out.size();
        long total = 2;
        for (int i = 0; i < out.size(); i++) {
            long size = NoteReadBounds.jsonLen(out.get(i)) + 1;
            if (i > 0 && total + size > NoteReadBounds.BUDGET) {
                kept = i;
                break;
            }
            total += size;
        }
        String next;
        if (kept < out.size()) {
            out = new ArrayList<>(out.subList(0, kept));
            next = encodeKeyset(scope, rows.get(kept - 1));
        } else {
            next = more ? lastScanned : null;
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("workspaces", out);
        result.put("nextToken", next);
        return result;
    }

    /** {@code encode_keyset_token}. */
    private static String encodeKeyset(List<Object> scope, WorkspaceRow last) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 1L);
        m.put("scope", scope);
        m.put("created_at", last.createdAt());
        m.put("id", last.id());
        return Json.write(m);
    }

    /** {@code decode_keyset_token}. */
    private static String[] decodeKeyset(String token, List<Object> scope) {
        RpcException invalid = RpcException.invalidParams("invalid or mismatched nextToken");
        Object parsed;
        try {
            parsed = Json.parse(token);
        } catch (ParseException e) {
            throw invalid;
        }
        if (!(parsed instanceof Map<?, ?> m)
                || !Long.valueOf(1).equals(m.get("version"))
                || !scope.equals(m.get("scope"))
                || !(m.get("created_at") instanceof String c)
                || !(m.get("id") instanceof String id)
                || c.isEmpty()
                || id.isEmpty()) {
            throw invalid;
        }
        return new String[] {c, id};
    }

    private Map<String, Object> create(Params p) {
        String title = p.requireString("title").strip();
        if (title.isEmpty()) {
            throw RpcException.invalidParams("title must not be empty");
        }
        List<String> tags = p.optStringList("tags");
        String now = Ids.now();
        WorkspaceRow row = store.tx(
                db -> {
                    String base = p.has("id") ? p.requireString("id") : Ids.slug(title);
                    String id = base;
                    for (int n = 2; store.findWorkspace(db, id).isPresent(); n++) {
                        if (p.has("id")) {
                            throw RpcException.invalidParams("workspace id already exists: " + base);
                        }
                        id = base + "-" + n;
                    }
                    var w = newRow(
                            id,
                            title,
                            p.has("branch") ? p.requireString("branch") : id,
                            tags == null ? List.of() : tags,
                            now);
                    store.insertWorkspace(db, w);
                    var spec = new NoteRow(
                            // intentd's workspace spec has the literal id "spec".
                            "spec",
                            id,
                            "Spec",
                            "",
                            "markdown",
                            List.of("spec"),
                            // intentd's ensure_spec_note seeds the spec pinned.
                            true,
                            false,
                            true,
                            null,
                            "workspace",
                            null,
                            0,
                            now,
                            now);
                    store.insertNote(db, spec);
                    // intentd seeds the spec with its first version (insert_note_with_version_if_absent).
                    store.appendNoteVersion(db, spec, now, VersionAuthor.SYSTEM);
                    return w;
                });
        Map<String, Object> workspace = toWire(row, null, false);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", row.id());
        data.put("workspace", workspace);
        events.publish("workspace:created", row.id(), data);
        // ensure_spec_note announces the seeded spec after the workspace.
        var spec = new LinkedHashMap<String, Object>();
        spec.put("noteId", "spec");
        spec.put("title", "Spec");
        spec.put("action", "create");
        events.publish("note:created", row.id(), spec);
        return Map.of("workspace", workspace);
    }
}
