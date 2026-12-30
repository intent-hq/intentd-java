package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.System.Logger.Level;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;
import java.util.logging.Logger;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentTmp.Removal;
import dev.intentapp.intentd.service.ArchiveScripts.Trigger;
import dev.intentapp.intentd.service.GitCli.Result;
import dev.intentapp.intentd.service.GitClone.Failure;
import dev.intentapp.intentd.service.GitClone.Frame;
import dev.intentapp.intentd.service.GitClone.Sink;
import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;
import dev.intentapp.intentd.service.PlainFolder.Guard;
import dev.intentapp.intentd.service.PlainFolder.Target;
import dev.intentapp.intentd.service.RemoteAgents.Drain;
import dev.intentapp.intentd.service.RemoteAgents.DrainHold;
import dev.intentapp.intentd.service.StandaloneWork.RemoteLookup;
import dev.intentapp.intentd.service.StandaloneWork.RemoteRefCache;
import dev.intentapp.intentd.store.RemoteLedger;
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
 * {@code agentSummary}, {@code displayStatus} and {@code waiting} (from
 * {@link WorkspaceStatus}).
 * {@code workspace.create} makes a row without a repository (git worktrees
 * come with the git port).
 */
public final class WorkspaceService {
    static final String CHIEF_ID = "__chief__";
    static final String CHIEF_TIMESTAMP = "2026-01-01T00:00:00.000Z";
    static final int LIST_DEFAULT_LIMIT = 100;
    static final int LIST_MAX_LIMIT = 200;
    static final int LIST_PR_CAP = 5;
    static final int PR_PAGE_DEFAULT_LIMIT = 50;
    static final int PR_PAGE_MAX_LIMIT = 200;
    static final int PR_PAGE_BUDGET_BYTES = 480_000;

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
        router.register("workspace.listPullRequests", (p, c) -> listPullRequests(p));
        router.register("workspace.update", (p, c) -> update(p));
        router.register("workspace.getAutoCommit", (p, c) -> getAutoCommit(p));
        router.register("workspace.setAutoCommit", (p, c) -> setAutoCommit(p));
        router.register("git.getConfig", (p, c) -> gitConfig(p));
        router.register("system.capabilities", (p, c) -> capabilities());
        router.register("workspace.getContext", (p, c) -> getContext(p));
        router.register("workspace.getTokenUsage", (p, c) -> getTokenUsage(p));
        router.register("workspace.updateContext", (p, c) -> updateContext(p));
        router.register("workspace.getUiContext", (p, c) -> getUiContext(p));
        router.register("workspace.updateUiContext", (p, c) -> updateUiContext(p));
        router.register("workspace.archive",
                (p, c) ->
                        Map.of("workspace", withMembership(archive(requireWorkspaceId(p)))));
        router.register("workspace.unarchive",
                (p, c) ->
                        Map.of("workspace", withMembership(unarchive(requireWorkspaceId(p)))));
        router.register("workspace.markSeen",
                (p, c) ->
                        Map.of("workspace", withMembership(clearAttention(requireWorkspaceId(p), true))));
        router.register("workspace.dismissAttention",
                (p, c) ->
                        Map.of("workspace", withMembership(clearAttention(requireWorkspaceId(p), false))));
        router.register("workspace.delete", (p, c) -> delete(p));
        router.register("workspace.initializeRepository", (p, c) -> initializeRepository(p));
        router.register("workspace.cleanup", (p, c) -> cleanupWorkspace(workspaceIdParam(p)));
        router.register("repo.list", (p, c) -> listKnownRepos());
        router.register("repo.warmCache", (p, c) -> warmCache(GitService.requireStr(p, "githubUrl")));
        router.register("repo.remove", (p, c) -> removeKnownRepo(GitService.requireStr(p, "path")));
        router.register("workspace.retire",
                (p, c) ->
                        Map.of("workspace", withMembership(retire(requireWorkspaceId(p)))));
        router.register("workspace.restore",
                (p, c) ->
                        Map.of("workspace", withMembership(unarchive(requireWorkspaceId(p)))));
        router.register("workspace.cancelDelete", (p, c) -> cancelDelete(requireWorkspaceId(p)));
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
    record Derived(
            String lastActivity,
            Map<String, Object> taskStats,
            Map<String, Object> agentSummary,
            String displayStatus,
            String pendingDeleteAt,
            String activity,
            boolean waiting) {}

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

    /**
     * Late wiring: {@code Workspace.scriptsRunning} (a command run in flight),
     * read live and seeding the change event's baseline.
     */
    static volatile Predicate<String> scriptsRunning;

    /** Late wiring: {@code Workspace.backgroundTasksRunning} (§5.5b roll-up). */
    static volatile Predicate<String> backgroundTasksRunning;

    /** intentd's {@code Workspace} in serde's field order. */
    /** The orchestrator's workspace homes, when remote machines are on. */
    static volatile Homes homes;

    /** The home chosen for the workspace this thread is creating. */
    private static final ThreadLocal<Map<String, Object>> PENDING_HOME = new ThreadLocal<>();

    static Map<String, Object> toWire(WorkspaceRow w, Derived d, boolean slim) {
        var m = toWireBase(w, d, slim);
        var h = homes;
        if (h != null && DaemonMode.orchestrator()) {
            var home = h.wire(w.id());
            if (home != null) {
                m.put("home", home);
            }
        }
        return m;
    }

    private static Map<String, Object> toWireBase(WorkspaceRow w, Derived d, boolean slim) {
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
        m.put("activity",
                d != null && d.activity() != null
                        ? d.activity()
                        : "idle");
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
        Object activePr = json(w, "active_pull_request");
        putIf(m, "activePullRequest", slimPr(activePr, slim));
        Object prs = json(w, "pull_requests");
        if (prs instanceof List<?> list) {
            var out = new ArrayList<Object>();
            for (Object pr : list) {
                out.add(slimPr(pr, slim));
            }
            if (out.size() > LIST_PR_CAP) {
                m.put("pullRequests", capPullRequests(out, activePr));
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
            putTrue(m, "waiting", d.waiting());
            var running = scriptsRunning;
            putTrue(m, "scriptsRunning", running != null && running.test(w.id()));
            var background = backgroundTasksRunning;
            putTrue(m, "backgroundTasksRunning", background != null && background.test(w.id()));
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

    /**
     * Deterministic lifecycle-priority ordering for pull requests (#4675):
     * draft, open, merged, closed; within each state active PR leads, then
     * updatedAt desc, number desc, url asc.
     */
    private static void sortPullRequestsByPriority(List<Object> prs, Object activePr) {
        ToIntFunction<Object> priority = pr -> {
            if (!(pr instanceof Map<?, ?> m)) {
                return 3;
            }
            String st = String.valueOf(m.get("status"));
            if ("Draft".equals(st) || ("Open".equals(st) && Boolean.TRUE.equals(m.get("isDraft")))) {
                return 0;
            }
            return switch (st) {
                case "Open" -> 1;
                case "Merged" -> 2;
                default -> 3;
            };
        };
        prs.sort(
                Comparator.comparingInt(priority)
                        .thenComparingInt(pr -> samePullRequest(pr, activePr) ? 0 : 1)
                        .thenComparing(pr ->
                                pr instanceof Map<?, ?> m && m.get("updatedAt") instanceof String u
                                        ? u
                                        : "",
                                Comparator.reverseOrder())
                        .thenComparing(pr ->
                                pr instanceof Map<?, ?> m && m.get("number") instanceof Number n
                                        ? n.longValue()
                                        : 0L,
                                Comparator.reverseOrder())
                        .thenComparing(pr ->
                                pr instanceof Map<?, ?> m && m.get("url") instanceof String u
                                        ? u
                                        : ""));
    }

    private static boolean samePullRequest(Object a, Object b) {
        if (!(a instanceof Map<?, ?> ma) || !(b instanceof Map<?, ?> mb)) {
            return false;
        }
        String ua = ma.get("url") instanceof String s ? s.trim() : "";
        String ub = mb.get("url") instanceof String s ? s.trim() : "";
        if (!ua.isEmpty() || !ub.isEmpty()) {
            return !ua.isEmpty() && ua.equals(ub);
        }
        Object na = ma.get("number");
        Object nb = mb.get("number");
        return na instanceof Number n1 && nb instanceof Number n2 && n1.longValue() == n2.longValue();
    }

    /** The cap: drafts, open, merged, closed; active leads; LIST_PR_CAP kept. */
    private static List<Object> capPullRequests(List<Object> prs, Object activePr) {
        var sorted = new ArrayList<>(prs);
        sortPullRequestsByPriority(sorted, activePr);
        return new ArrayList<>(sorted.subList(0, Math.min(LIST_PR_CAP, sorted.size())));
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
        PendingDelete pending = pendingDeletes.get(w.id());
        var status = WorkspaceStatus.current();
        if (status != null) {
            var sessions = status.sessions(w.id());
            String newest = WorkspaceStatus.newestSession(sessions);
            if (newest != null) {
                last = latest(last, newest);
            }
            String activity = status.activity(w.id());
            String display = status.displayStatus(w, stats, sessions, activity);
            boolean waiting = status.waiting(w.id(), sessions);
            status.seed(w.id(), display, waiting);
            return new Derived(
                    last,
                    stats,
                    WorkspaceStatus.agentSummary(sessions),
                    display,
                    pending == null ? null : pending.deleteAt(),
                    activity,
                    waiting);
        }
        return new Derived(
                last,
                stats,
                emptyAgentSummary(),
                displayStatus(w, stats),
                pending == null ? null : pending.deleteAt(),
                "idle",
                false);
    }

    Map<String, Object> wire(WorkspaceRow w) {
        var m = toWire(w, derive(w), false);
        attachMembership(m, w.id());
        return m;
    }

    /**
     * {@code attach_workspace_membership} ({@code workspace_membership_summaries},
     * multiplayer w1): the row's {@code canManage}, {@code ownerPrincipalId},
     * {@code myRole}, {@code memberCount} and {@code openInviteCount}, relative
     * to the bound wire caller, or the primary principal for the daemon, an
     * agent or an unbound local request. The app gates the composer and the
     * model picker on {@code myRole} / {@code canManage}. Best effort: a
     * failed read leaves the row without the fields, as intentd does.
     */
    /**
     * A reply's workspace row with the caller's membership summary
     * ({@code attach_workspace_membership}); copied when the row is
     * immutable. Rows without an {@code id} pass through.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> withMembership(Object row) {
        if (!(row instanceof Map<?, ?> m) || !(m.get("id") instanceof String id)) {
            return (Map<String, Object>) row;
        }
        var copy = new LinkedHashMap<String, Object>((Map<String, Object>) m);
        attachMembership(copy, id);
        return copy;
    }

    void attachMembership(Map<String, Object> row, String wsId) {
        try {
            var summary = store.tx(db -> membershipSummary(db, wsId));
            if (summary != null) {
                row.putAll(summary);
            }
        } catch (RuntimeException e) {
            Logger.getLogger(WorkspaceService.class.getName()).fine("workspace membership summary failed: " + e.getMessage());
        }
    }

    private Map<String, Object> membershipSummary(Connection db, String wsId) throws SQLException {
        String viewer = Caller.principalId();
        if (viewer == null) {
            var primary = store.rows(db, "SELECT id FROM principal WHERE is_primary = 1 LIMIT 1");
            viewer = primary.isEmpty() ? null : (String) primary.getFirst().get("id");
        }
        var rows = store.rows(db, "WITH viewer AS (SELECT p.id, p.is_primary, h.principal_id IS NOT NULL AS is_host_member "
                + "FROM principal p LEFT JOIN host_member h ON h.principal_id = p.id WHERE p.id = ?) "
                + "SELECT w.owner_principal_id, "
                + "COALESCE(v.is_primary OR CASE WHEN v.is_host_member THEN w.id <> ? ELSE m.role = 'owner' END, 0) AS can_manage, "
                + "(SELECT COUNT(*) FROM (SELECT principal_id FROM workspace_member WHERE workspace_id = w.id "
                + "UNION SELECT principal_id FROM host_member WHERE w.id <> ?)) AS member_count, "
                + "(SELECT COUNT(*) FROM workspace_invite i WHERE i.workspace_id = w.id AND "
                + Sharing.INVITE_OPEN
                + ") AS open_invite_count, "
                + "COALESCE(m.role, CASE WHEN v.is_host_member AND w.id <> ? THEN 'collaborator' END) AS my_role "
                + "FROM workspace w LEFT JOIN viewer v ON 1 = 1 "
                + "LEFT JOIN workspace_member m ON m.workspace_id = w.id AND m.principal_id = v.id "
                + "WHERE w.id = ?",
                viewer, CHIEF_ID, CHIEF_ID, Sharing.now(), CHIEF_ID, wsId);
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var out = new LinkedHashMap<String, Object>();
        out.put("canManage", r.get("can_manage") instanceof Number n && n.longValue() != 0);
        if (r.get("owner_principal_id") != null) {
            out.put("ownerPrincipalId", r.get("owner_principal_id"));
        }
        if (r.get("my_role") != null) {
            out.put("myRole", r.get("my_role"));
        }
        out.put("memberCount", ((Number) r.get("member_count")).longValue());
        out.put("openInviteCount", ((Number) r.get("open_invite_count")).longValue());
        return out;
    }

    // ---- methods -----------------------------------------------------------------------------

    private Map<String, Object> get(Params p) {
        String id = requireWorkspaceId(p);
        WorkspaceRow w = requireForWorkspaceMethod(id);
        var row = wire(w);
        // A detail read adds the home's setup output (nodes.md "Opening the home").
        var h = homes;
        if (h != null && row.containsKey("home")) {
            h.attachSetupOutput(row);
        }
        return Map.of("workspace", row);
    }

    /**
     * {@code workspace.listPullRequests}: paged full merged pull-request pool
     * (#4675).
     */
    private Map<String, Object> listPullRequests(Params p) {
        String id = requireWorkspaceId(p);
        Object l = p.raw().get("limit");
        if (l != null && !(l instanceof Long)) {
            throw RpcException.invalidParams("limit must be an integer");
        }
        Object t = p.raw().get("nextToken");
        if (t != null && !(t instanceof String)) {
            throw RpcException.invalidParams("nextToken must be a string");
        }
        int limit = l == null ? PR_PAGE_DEFAULT_LIMIT : (int) Math.min(Math.max((Long) l, 1), PR_PAGE_MAX_LIMIT);
        List<Object> scope = List.of("workspace.listPullRequests", id);
        int start = t == null ? 0 : decodeOffsetToken((String) t, scope);
        if (CHIEF_ID.equals(id)) {
            var out = new LinkedHashMap<String, Object>();
            out.put("pullRequests", List.of());
            out.put("total", 0L);
            out.put("nextToken", null);
            return out;
        }
        WorkspaceRow w = requireForWorkspaceMethod(id);
        Object prsRaw = json(w, "pull_requests");
        var prs = new ArrayList<Object>();
        if (prsRaw instanceof List<?> list) {
            prs.addAll(list);
        }
        sortPullRequestsByPriority(prs, json(w, "active_pull_request"));
        int total = prs.size();
        int from = Math.min(start, total);
        int to = Math.min(from + limit, total);
        var window = prs.subList(from, to);
        int kept = window.size();
        long bytes = 2;
        for (int i = 0; i < window.size(); i++) {
            long sz = NoteReadBounds.jsonLen(window.get(i)) + 1;
            if (i > 0 && bytes + sz > PR_PAGE_BUDGET_BYTES) {
                kept = i;
                break;
            }
            bytes += sz;
        }
        int end = from + kept;
        var out = new LinkedHashMap<String, Object>();
        out.put("pullRequests", new ArrayList<>(window.subList(0, kept)));
        out.put("total", (long) total);
        out.put("nextToken", end < total ? encodeOffsetToken(scope, end) : null);
        return out;
    }

    private static String encodeOffsetToken(List<Object> scope, int offset) {
        var m = new LinkedHashMap<String, Object>();
        m.put("version", 1L);
        m.put("scope", scope);
        m.put("offset", (long) offset);
        return Json.write(m);
    }

    private static int decodeOffsetToken(String token, List<Object> scope) {
        try {
            Object parsed = Json.parse(token);
            if (parsed instanceof Map<?, ?> m
                    && m.get("version") instanceof Long v
                    && v == 1L
                    && scope.equals(m.get("scope"))
                    && m.get("offset") instanceof Long o
                    && o >= 0
                    && o <= Integer.MAX_VALUE) {
                return o.intValue();
            }
        } catch (RuntimeException ignored) {
            // fall through to invalid params
        }
        throw RpcException.invalidParams("invalid or mismatched nextToken");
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
        return listPage(includeArchived, includeRetired, limit, (String) t, false);
    }

    private static final int WORKSPACE_LIST_CONCURRENCY = 3;
    private static final long WORKSPACE_LIST_DEADLINE_SECS = 25;
    private final Semaphore workspaceListGate = new Semaphore(WORKSPACE_LIST_CONCURRENCY);

    /**
     * {@code list_workspaces_page}: one keyset page of list rows; {@code
     * lite} (the {@code workspace.subscribe} seq-0 page) omits {@code
     * agentSummary}. Lite and enriched pages share one token scope.
     */
    Map<String, Object> listPage(boolean includeArchived, boolean includeRetired, int limit,
            String t, boolean lite) {
        var scope = new ArrayList<Object>(List.of("workspace.list", includeArchived, includeRetired));
        String[] after = t == null ? null : decodeKeyset(t, scope);
        boolean acquired = false;
        try {
            if (!lite) {
                acquired = workspaceListGate.tryAcquire(WORKSPACE_LIST_DEADLINE_SECS, TimeUnit.SECONDS);
                if (!acquired) {
                    throw RpcException.internal("workspace list read did not finish within " + WORKSPACE_LIST_DEADLINE_SECS + "s; retry later");
                }
            } else {
                workspaceListGate.acquire();
                acquired = true;
            }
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
                var row = toWire(w, derive(w), true);
                attachMembership(row, w.id());
                if (lite) {
                    row.remove("agentSummary");
                }
                out.add(row);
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
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw RpcException.internal("workspace list read interrupted");
        } finally {
            if (acquired) {
                workspaceListGate.release();
            }
        }
    }

    /**
     * A workspace re-read in the {@code workspace.list} row shape, or null when
     * unknown.
     */
    Map<String, Object> listRow(String id) {
        var w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isEmpty()) {
            return null;
        }
        var row = toWire(w.get(), derive(w.get()), true);
        attachMembership(row, id);
        return row;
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

    // ---- create ------------------------------------------------------------------------------

    private SettingsService settings;
    private Path bootRoot = defaultWorkspacesRoot();
    private boolean rootPinned = System.getenv("INTENTD_WORKSPACES_DIR") != null;

    /** Ids chosen by in-flight creates, so two creates never pick the same one. */
    private final Set<String> reservedIds = ConcurrentHashMap.newKeySet();

    /** intentd's per-repository provisioning lock. */
    private final Map<Path, Object> repoLocks = new ConcurrentHashMap<>();

    /** Late wiring: the settings registry is built after this service. */
    /**
     * The GitHub token source a purge check's remote read uses (set with the
     * settings).
     */
    private static volatile Supplier<String> purgeGithubToken;

    public void useSettings(SettingsService settings) {
        purgeGithubToken = settings == null ? null : settings::githubToken;
        GitClone.useGithubToken(purgeGithubToken);
        RepoCache.useGithubToken(purgeGithubToken);
        this.settings = settings;
    }

    /**
     * {@code default_workspaces_root}: {@code $INTENTD_WORKSPACES_DIR}, else
     * {@code ~/intent/workspaces}.
     */
    static Path defaultWorkspacesRoot() {
        String dir = System.getenv("INTENTD_WORKSPACES_DIR");
        if (dir != null) {
            return Path.of(dir);
        }
        Path home = PathUtils.homeDir();
        return (home == null ? Path.of(System.getProperty("java.io.tmpdir")) : home).resolve("intent").resolve("workspaces");
    }

    private Object setting(String path) {
        return settings == null ? null : settings.effective(path);
    }

    static String expandTilde(String path) {
        if (path.equals("~") || path.startsWith("~/")) {
            return String.valueOf(PathUtils.homeDir()) + path.substring(1);
        }
        return path;
    }

    // ---- known repositories --------------------------------------------------------------------

    /**
     * {@code configured_worktrees_location}: the absolute, unpinned setting, or
     * null.
     */
    private Path configuredWorktreesLocation() {
        if (rootPinned) {
            return null;
        }
        String location = setting("workspace.worktreesLocation") instanceof String s ? SetContentRules.trimUnicode(s) : "";
        if (location.isEmpty()) {
            return null;
        }
        Path dir = Path.of(expandTilde(location));
        return dir.isAbsolute() ? dir : null;
    }

    /**
     * {@code known_repo_name}: the explicit name, else the last path segment,
     * else "Unknown".
     */
    static String knownRepoName(String explicit, String path) {
        if (explicit != null && !explicit.isEmpty()) {
            return explicit;
        }
        String base = path.substring(path.lastIndexOf('/') + 1);
        return base.isEmpty() ? "Unknown" : base;
    }

    /**
     * {@code is_workspace_owned_checkout}: a daemon-provisioned checkout
     * ({@code <parent>/<id>/<slug>} that is also the worktree) or a path
     * under a workspaces root.
     */
    static boolean isWorkspaceOwnedCheckout(String id, String repoPath, String worktreePath,
            List<Path> roots) {
        if (worktreePath != null
                && !worktreePath.isEmpty()
                && worktreePath.equals(repoPath)
                && parentIsWorkspaceDir(repoPath, id)) {
            return true;
        }
        Path path = Path.of(repoPath);
        return roots.stream().anyMatch(path::startsWith);
    }

    /**
     * At create: register the repository (never a plain folder or a
     * workspace-owned checkout).
     */
    private void registerKnownRepo(WorkspaceRow ws, Path createParent) {
        var roots = new ArrayList<Path>(List.of(createParent));
        if (!roots.contains(bootRoot)) {
            roots.add(bootRoot);
        }
        if (ws.flag("plain_folder")) {
            return;
        }
        String repo = ws.str("repository_path");
        if (repo == null || repo.isEmpty()) {
            repo = ws.str("path");
        }
        if (repo == null || repo.isEmpty() || isWorkspaceOwnedCheckout(ws.id(), repo, ws.str("worktree_path"), roots)) {
            return;
        }
        String path = repo;
        try {
            store.tx(db -> {
                store.upsertKnownRepo(db, path, knownRepoName(ws.str("repository_name"), path), ws.str("repository_owner"),
                        Ids.now());
                return null;
            });
        } catch (RuntimeException e) {
            System.err.println("failed to register repo in registry: " + e.getMessage());
        }
    }

    private final AtomicBoolean repoRegistrySynced = new AtomicBoolean();

    /**
     * {@code repo.list}: the registry; the first call per process also syncs
     * it from existing workspaces in the background.
     */
    Map<String, Object> listKnownRepos() {
        var repos = store.tx(store::listKnownRepos);
        if (repoRegistrySynced.compareAndSet(false, true)) {
            var roots = new ArrayList<Path>(List.of(bootRoot));
            Path location = configuredWorktreesLocation();
            if (location != null && !roots.contains(location)) {
                roots.add(location);
            }
            Thread.ofVirtual().start(() -> {
                try {
                    syncKnownRepos(roots);
                } catch (RuntimeException e) {
                    System.err.println("failed to sync workspace repos to registry: " + e.getMessage());
                }
            });
        }
        return Map.of("repos", repos);
    }

    /**
     * {@code sync_repos_from_workspaces}: register every workspace's
     * repository (all statuses), then drop rows that are workspace-owned
     * checkouts.
     */
    void syncKnownRepos(List<Path> roots) {
        List<WorkspaceRow> all = store.tx(db -> store.listWorkspaces(db, true));
        var standalone = new HashSet<String>();
        for (WorkspaceRow ws : all) {
            String repo = ws.str("repository_path");
            if (repo == null || repo.isEmpty()) {
                continue;
            }
            if (repo.equals(ws.str("worktree_path")) && parentIsWorkspaceDir(repo, ws.id())) {
                standalone.add(repo);
            }
            if (isWorkspaceOwnedCheckout(ws.id(), repo, ws.str("worktree_path"), roots)) {
                continue;
            }
            store.tx(db -> {
                store.upsertKnownRepo(db, repo, knownRepoName(ws.str("repository_name"), repo), ws.str("repository_owner"),
                        Ids.now());
                return null;
            });
        }
        for (var row : store.tx(store::listKnownRepos)) {
            String path = (String) row.get("path");
            if (standalone.contains(path) || roots.stream().anyMatch(Path.of(path)::startsWith)) {
                store.tx(db -> store.removeKnownRepo(db, path));
            }
        }
    }

    /** The one opportunistic cache warm in flight daemon-wide: {owner, repo}. */
    private final AtomicReference<String[]> warmInFlight = new AtomicReference<>();

    /**
     * {@code repo.warmCache}: start a background refresh of one repository's
     * cache slot; a second warm while one runs is {@code warm-in-flight}.
     */
    Map<String, Object> warmCache(String githubUrl) {
        String url = SetContentRules.trimUnicode(githubUrl);
        GitRemoteUrl parsed = GitRemoteUrl.parse(url);
        RepoRef slug = parsed == null ? null : parsed.repoSlug();
        if (slug == null) {
            throw RpcException.invalidParams("invalid params: githubUrl carries no owner/repo pair: " + url);
        }
        for (String[] seg : new String[][] {{"owner", slug.owner()}, {"repo", slug.name()}}) {
            String v = seg[1];
            if (v.isEmpty()
                    || v.equals(".")
                    || v.equals("..")
                    || v.startsWith("-")
                    || v.contains("/")
                    || v.contains("\\")
                    || v.contains("\0")) {
                throw RpcException.invalidParams("invalid params: githubUrl carries an invalid " + seg[0] + " segment: " + Toml.rustDebug(v));
            }
        }
        Path cacheRoot = RepoCache.cacheRoot(workspacesParent());
        String[] mine = {slug.owner(), slug.name()};
        if (!warmInFlight.compareAndSet(null, mine)) {
            String[] cur = warmInFlight.get();
            String o = cur == null ? slug.owner() : cur[0];
            String r = cur == null ? slug.name() : cur[1];
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "warm-in-flight");
            data.put("owner", o);
            data.put("repo", r);
            throw new RpcException(RpcException.INTERNAL, "repo cache warm already in flight for " + o + "/" + r, data);
        }
        Thread.ofVirtual().start(() -> {
            try {
                RepoCache.ensure(cacheRoot, url, mine[0], mine[1], null);
            } catch (RuntimeException e) {
                System.getLogger("intentd.workspaces").log(Level.WARNING, "opportunistic repo cache warm failed: " + e.getMessage());
            } finally {
                warmInFlight.compareAndSet(mine, null);
            }
        });
        var out = new LinkedHashMap<String, Object>();
        out.put("started", true);
        out.put("owner", slug.owner());
        out.put("repo", slug.name());
        return out;
    }

    Map<String, Object> removeKnownRepo(String path) {
        return Map.of("removed", store.tx(db -> store.removeKnownRepo(db, path)));
    }

    /** {@code resolve_workspaces_parent}. */
    /**
     * The repo cache's parent for reads ({@code configured_worktrees_location}
     * unless the root is pinned, else the root); never creates a folder.
     */
    /** The workspace's git checkout (its worktree), or null when it has none. */
    /**
     * {@code refuse_local_folder_on_orchestrator}: an orchestrator creates
     * workspaces from GitHub or GitLab only; a repositoryPath passes only when
     * it is exactly an existing git workspace's. Port difference: the repo
     * cache path rule is not ported.
     */
    private void refuseLocalFolderOnOrchestrator(boolean plainFolder, boolean isNewRepo, String clonePath,
            String worktreePath, String path, String repositoryPath) {
        if (!DaemonMode.orchestrator()) {
            return;
        }
        if (plainFolder
                || isNewRepo
                || nonEmpty(clonePath) != null
                || nonEmpty(worktreePath) != null
                || nonEmpty(path) != null) {
            throw DaemonMode.localFolder();
        }
        String repo = nonEmpty(repositoryPath);
        if (repo == null) {
            return;
        }
        Path wanted;
        try {
            wanted = Path.of(repo.startsWith("~/") ? System.getProperty("user.home") + repo.substring(1) : repo).toRealPath();
        } catch (IOException | RuntimeException e) {
            throw DaemonMode.localFolder();
        }
        for (var r : store.tx(db -> store.rows(db, "SELECT repository_path, plain_folder FROM workspace WHERE repository_path IS NOT NULL AND lower(status) != 'deleted'"))) {
            if (Boolean.TRUE.equals(r.get("plain_folder")) || Long.valueOf(1).equals(r.get("plain_folder"))) {
                continue;
            }
            try {
                if (Path.of((String) r.get("repository_path"))
                        .toRealPath()
                        .equals(wanted)) {
                    return;
                }
            } catch (IOException | RuntimeException e) {
                // a row whose folder is gone does not match
            }
        }
        throw DaemonMode.localFolder();
    }

    Path repositoryPath(String workspaceId) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        if (w == null) {
            return null;
        }
        for (String col : List.of("path", "worktree_path", "repository_path")) {
            String v = w.str(col);
            if (v != null && !v.isEmpty() && Files.exists(Path.of(v).resolve(".git"))) {
                return Path.of(v);
            }
        }
        return null;
    }

    public Path cacheReadParent() {
        String location = setting("workspace.worktreesLocation") instanceof String s ? s.strip() : "";
        if (!rootPinned && !location.isEmpty()) {
            var dir = Path.of(expandTilde(location));
            if (dir.isAbsolute()) {
                return dir;
            }
        }
        return bootRoot;
    }

    /**
     * {@code try_workspaces_provisioning_parent}: the root {@code
     * workspace.create} provisions under, or null.
     */
    public Path provisioningParent() {
        try {
            return workspacesParent();
        } catch (RuntimeException e) {
            return null;
        }
    }

    Path workspacesParent() {
        String location = setting("workspace.worktreesLocation") instanceof String s ? s.strip() : "";
        if (rootPinned || location.isEmpty()) {
            return bootRoot;
        }
        var dir = Path.of(expandTilde(location));
        if (!dir.isAbsolute()) {
            throw RpcException.internal("workspace.worktreesLocation must be an absolute path, got `" + location + "`");
        }
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw RpcException.internal("cannot create workspace.worktreesLocation directory " + dir + ": " + e.getMessage());
        }
        return dir;
    }

    /** {@code canonicalise_base_ref}. */
    static String canonicaliseBaseRef(String raw) {
        for (String prefix : List.of("origin/", "upstream/", "fork/")) {
            if (raw.startsWith(prefix) && raw.length() > prefix.length()) {
                return raw.substring(prefix.length());
            }
        }
        return raw;
    }

    /** Typed reads of the serde {@code WorkspaceCreate} fields. */
    private static String createString(Map<String, Object> raw, String key) {
        Object v = raw.get(key);
        if (v == null || v instanceof String) {
            return (String) v;
        }
        throw invalidField(key, "a string", v);
    }

    private static boolean createBool(Map<String, Object> raw, String key) {
        Object v = raw.get(key);
        if (v == null || v instanceof Boolean) {
            return Boolean.TRUE.equals(v);
        }
        throw invalidField(key, "a boolean", v);
    }

    private static String nonEmpty(String s) {
        return s == null || s.isEmpty()
                ? null
                : s;
    }

    /**
     * {@code derive_workspace_id}: prompt slug or a random pair, never an id
     * used before.
     */
    private String deriveId(String prompt, Path root) {
        String slug = prompt == null ? null : Slugs.fromPrompt(prompt);
        String base = slug != null ? slug : Slugs.generate();
        for (int n = 1; ; n++) {
            String candidate = n == 1 ? base : Slugs.withSuffix(base, n);
            boolean used = store.tx(db -> store.workspaceIdEverUsed(db, candidate));
            if (!used && !Files.exists(root.resolve(candidate)) && reservedIds.add(candidate)) {
                return candidate;
            }
        }
    }

    /** One in-flight keyed create per idempotency key. */
    private final Map<String, Object> createKeyLocks = new ConcurrentHashMap<>();

    /**
     * {@code workspace.create}: the request is type- and shape-checked first;
     * the rest runs under the idempotency key (a replay returns the stored
     * result) and reports {@code progressId} milestones.
     */
    /**
     * A qualified GitLab checkout ({@code workspace.create.repositoryCheckout},
     * §5.53): the selected project, branch and commit, provisioned into the
     * workspace's {@code <root>/<id>/<slug>} instead of a clone or worktree.
     */
    public interface Qualified {
        String name();

        String branch();

        String sha();

        void provision(Path checkout, String workspaceBranch, CreateProgress progress);
    }

    /** Bound while {@code workspace.create} runs for a qualified checkout. */
    public static final ScopedValue<Qualified> QUALIFIED = ScopedValue.newInstance();

    private Map<String, Object> create(Params p) {
        Map<String, Object> raw = p.raw();
        for (String key : List.of("title", "statusMessage", "branch", "baseRef", "baseCommitSha")) {
            createString(raw, key);
        }
        Object tagsRaw = raw.get("tags");
        if (tagsRaw != null && !(tagsRaw instanceof List<?> l && l.stream().allMatch(String.class::isInstance))) {
            throw invalidField("tags", "a sequence", tagsRaw instanceof List<?> ? "a string" : tagsRaw);
        }
        for (String key : List.of("path", "repositoryPath", "repositoryOwner", "repositoryName", "worktreePath", "scope")) {
            createString(raw, key);
        }
        createBool(raw, raw.containsKey("skipIsolation") ? "skipIsolation" : "skipWorktree");
        createBool(raw, "isRemote");
        createString(raw, "defaultModel");
        createString(raw, "remote");
        for (String key : List.of("skipBaseRefresh", "plainFolder", "isNewRepo")) {
            createBool(raw, key);
        }
        for (String key : List.of("githubUrl", "clonePath", "progressId", "parentWorkspaceId")) {
            createString(raw, key);
        }
        PlainFolder.validateCreateShape(raw);
        String progressId = raw.get("progressId") instanceof String pid && !SetContentRules.trimUnicode(pid).isEmpty()
                ? SetContentRules.trimUnicode(pid)
                : null;
        String key = raw.get("idempotencyKey") instanceof String k ? k : null;
        Object lock = key == null ? new Object() : createKeyLocks.computeIfAbsent(key, k -> new Object());
        synchronized (lock) {
            try {
                if (key != null) {
                    var stored = store.tx(db -> store.findIdempotent(db, "", key));
                    if (stored.isPresent()) {
                        @SuppressWarnings("unchecked")
                        var replay = (Map<String, Object>) Json.parse(stored.get());
                        return replay;
                    }
                }
                CreateProgress[] progress = new CreateProgress[1];
                try {
                    Map<String, Object> result = createBody(raw, progressId, progress);
                    if (key != null) {
                        String json = Json.write(result);
                        store.tx(db -> {
                            store.insertIdempotent(db, "", key, "workspace.create", json,
                                    Ids.now());
                            return null;
                        });
                    }
                    if (progress[0] != null) {
                        progress[0].doneOk();
                    }
                    return result;
                } catch (RpcException e) {
                    CreateProgress reporter = progress[0] != null
                            ? progress[0]
                            : progressId != null ? new CreateProgress(events, "", progressId) : null;
                    if (reporter != null) {
                        reporter.doneErr(e);
                    }
                    throw e;
                }
            } finally {
                if (key != null) {
                    createKeyLocks.remove(key, lock);
                }
            }
        }
    }

    private Map<String, Object> createBody(Map<String, Object> raw, String progressId, CreateProgress[] progressSlot) {
        String title = createString(raw, "title");
        String setupScript = createString(raw, "setupScript");
        String statusMessage = createString(raw, "statusMessage");
        String explicitBranch = nonEmpty(createString(raw, "branch"));
        String baseRef = createString(raw, "baseRef");
        String baseCommitSha = createString(raw, "baseCommitSha");
        Object tagsRaw = raw.get("tags");
        if (tagsRaw != null && !(tagsRaw instanceof List<?> l && l.stream().allMatch(String.class::isInstance))) {
            throw invalidField("tags", "a sequence", tagsRaw instanceof List<?> ? "a string" : tagsRaw);
        }
        @SuppressWarnings("unchecked")
        List<String> tags = tagsRaw == null ? List.of() : (List<String>) tagsRaw;
        String path = createString(raw, "path");
        String repositoryPath = createString(raw, "repositoryPath");
        String repositoryOwner = createString(raw, "repositoryOwner");
        String repositoryName = createString(raw, "repositoryName");
        String worktreePath = createString(raw, "worktreePath");
        String scope = createString(raw, "scope");
        boolean skipIsolation = raw.containsKey("skipIsolation") ? createBool(raw, "skipIsolation") : createBool(raw, "skipWorktree");
        boolean isRemote = createBool(raw, "isRemote");
        String defaultModel = createString(raw, "defaultModel");
        String remote = createString(raw, "remote");
        boolean skipBaseRefresh = createBool(raw, "skipBaseRefresh");
        boolean plainFolder = createBool(raw, "plainFolder");
        boolean isNewRepo = createBool(raw, "isNewRepo");
        String githubUrl = createString(raw, "githubUrl");
        String clonePathArg = createString(raw, "clonePath");
        PlainFolder.validateCreateShape(raw);
        refuseLocalFolderOnOrchestrator(plainFolder, isNewRepo, clonePathArg, worktreePath, path, repositoryPath);
        // An orchestrator's workspace gets a home, chosen before any write (nodes.md "Choosing the home").
        PENDING_HOME.set(DaemonMode.orchestrator() && homes != null
                ? homes.choose()
                : null);
        String prompt = null;
        Object agentPlan = null;
        Object rawAgent = raw.get("initialAgent");
        if (rawAgent != null && !(rawAgent instanceof Map<?, ?>)) {
            throw RpcException.invalidParams("invalid params: initialAgent must be an object");
        }
        if (rawAgent instanceof Map<?, ?> agent) {
            if (agent.get("prompt") instanceof String s && !SetContentRules.trimUnicode(s).isEmpty()) {
                prompt = SetContentRules.trimUnicode(s);
            }
            var planner = initialAgents;
            if (planner != null) {
                // Checked before any workspace effect: a bad provider, model or specialist fails the create.
                agentPlan = planner.plan(agent, repositoryPath == null ? null : expandTilde(repositoryPath),
                        plainFolder);
            }
        }
        String parentId = null;
        if (raw.get("parentWorkspaceId") != null) {
            parentId = createString(raw, "parentWorkspaceId").strip();
            if (parentId.isEmpty()) {
                throw RpcException.invalidParams("invalid params: parentWorkspaceId must be a non-blank string");
            }
            String pid = parentId;
            if (!CHIEF_ID.equals(pid) && store.tx(db -> store.findWorkspace(db, pid)).isEmpty()) {
                throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: parent workspace " + pid + " not found",
                        GitCli.ordered("code", "parent-workspace-not-found", "parentWorkspaceId", pid));
            }
        }
        if (repositoryPath != null) {
            repositoryPath = expandTilde(repositoryPath);
        }
        Target plain = null;
        if (plainFolder) {
            var roots = new ArrayList<Path>(List.of(bootRoot));
            String location = setting("workspace.worktreesLocation") instanceof String loc ? SetContentRules.trimUnicode(loc) : "";
            if (!location.isEmpty()) {
                roots.add(Path.of(expandTilde(location)));
            }
            plain = PlainFolder.resolveTarget(Path.of(repositoryPath), roots);
        }
        refuseParentInPlainFolder();
        Path root = workspacesParent();
        String id = deriveId(prompt, root);
        try {
            CreateProgress progress = progressId == null ? null : new CreateProgress(events, id, progressId);
            progressSlot[0] = progress;
            if (progress != null) {
                progress.milestone("starting", 0, "Preparing workspace...");
            }
            // Repository source: an existing repository, a new one (isNewRepo), or a GitHub clone.
            boolean newRepoDirect = false;
            Qualified qualified = QUALIFIED.isBound() ? QUALIFIED.get() : null;
            if (qualified != null) {
                repositoryPath = root.resolve(id)
                                     .resolve(GitCli.folderSlug(qualified.name()))
                                     .toString();
                repositoryName = qualified.name();
                baseRef = qualified.branch();
                baseCommitSha = qualified.sha();
                if (Files.exists(Path.of(repositoryPath))) {
                    throw GitLabCheckout.unavailable();
                }
            }
            Path cacheHydration = null;
            String hydrationUrl = null;
            boolean existingRepo = nonEmpty(repositoryPath) != null && Files.exists(Path.of(repositoryPath).resolve(".git"));
            boolean hasGithubUrl = githubUrl != null && !SetContentRules.trimUnicode(githubUrl).isEmpty();
            if (plain == null && !existingRepo && qualified == null) {
                if (hasGithubUrl) {
                    String url = SetContentRules.trimUnicode(githubUrl);
                    String clonePath = createString(raw, "clonePath");
                    boolean explicitClonePath = clonePath != null && !SetContentRules.trimUnicode(clonePath).isEmpty();
                    boolean provisions = !isRemote && !skipIsolation && nonEmpty(worktreePath) == null;
                    GitRemoteUrl parsed = GitRemoteUrl.parse(url);
                    if (!explicitClonePath
                            && provisions
                            && parsed != null
                            && parsed.repoSlug() != null) {
                        RepoRef slug = parsed.repoSlug();
                        Sink legacy = GitClone.legacy(events, id,
                                UUID.randomUUID().toString());
                        if (progress != null) {
                            progress.milestone("cache", 5, "Preparing repository cache...");
                        } else {
                            legacy.progress(new Frame("starting", 0, "Preparing repository cache..."), null);
                        }
                        Path cachePath;
                        try {
                            cachePath = RepoCache.ensure(
                                    RepoCache.cacheRoot(root),
                                    url,
                                    slug.owner(),
                                    slug.name(),
                                    progress == null ? null : progress.cacheSink());
                        } catch (RpcException e) {
                            String detail = GitCli.redactCredentials(e.code() == RpcException.INTERNAL ? e.detail() : e.getMessage());
                            String code = GitClone.classify(detail);
                            if (progress == null) {
                                legacy.done(false, detail, code);
                            }
                            throw cloneFailed(code, detail);
                        }
                        if (progress != null) {
                            progress.milestone("cache", CreateProgress.CLONE_SEGMENT_END, "Repository cache ready");
                        } else {
                            legacy.progress(new Frame("checkout", 90, "Repository cache ready"), null);
                            legacy.done(true, null, null);
                        }
                        RepoRef cachedGh = parsed.githubRepo();
                        if (cachedGh != null) {
                            if (repositoryOwner == null) {
                                repositoryOwner = cachedGh.owner();
                            }
                            if (repositoryName == null) {
                                repositoryName = cachedGh.name();
                            }
                        }
                        String slugName = nonEmpty(repositoryName) != null ? repositoryName : slug.name();
                        repositoryPath = root.resolve(id)
                                             .resolve(GitCli.folderSlug(slugName))
                                             .toString();
                        cacheHydration = cachePath;
                        hydrationUrl = url;
                    } else {
                        Path target = explicitClonePath ? Path.of(expandTilde(clonePath)) : root.resolve("clones").resolve(GitClone.defaultTarget(url));
                        Path name = target.getFileName();
                        if (target.toString().isEmpty()
                                || name == null
                                || name.toString().isEmpty()
                                || name.toString().equals("..")
                                || name.toString().equals(".")) {
                            throw cloneFailed("path-invalid", "clonePath must resolve to a non-empty target");
                        }
                        if (targetExistsNonEmpty(target)) {
                            throw cloneFailed("destination-exists-non-empty", "clone target already exists and is not empty: " + target);
                        }
                        Sink sink = progress != null ? progress.cloneSink() : GitClone.legacy(events, id,
                                UUID.randomUUID().toString());
                        Failure failure = GitClone.clone(url, target, true, sink);
                        if (failure != null) {
                            throw cloneFailed(failure.code(), failure.detail());
                        }
                        repositoryPath = target.toString();
                        RepoRef gh = parsed == null ? null : parsed.githubRepo();
                        if (gh != null) {
                            if (repositoryOwner == null) {
                                repositoryOwner = gh.owner();
                            }
                            if (repositoryName == null) {
                                repositoryName = gh.name();
                            }
                        }
                    }
                } else if (isNewRepo) {
                    if (nonEmpty(repositoryPath) == null) {
                        throw RpcException.invalidParams("invalid params: repositoryPath is required when isNewRepo is true");
                    }
                    initializeRepositoryForCreate(Path.of(repositoryPath));
                    newRepoDirect = true;
                }
            } else if (plain == null && isNewRepo && !hasGithubUrl) {
                initializeRepositoryForCreate(Path.of(repositoryPath));
                newRepoDirect = true;
            }
            // Owner / name: from a GitHub origin, else the name from the folder.
            RepoRef derived = null;
            if (nonEmpty(repositoryPath) != null && Files.exists(Path.of(repositoryPath).resolve(".git"))) {
                Result origin = GitCli.run(Path.of(repositoryPath), "config", "--get", "remote.origin.url");
                if (origin.ok()) {
                    derived = GitRemoteUrl.github(origin.out().strip());
                }
            }
            if (nonEmpty(repositoryOwner) == null && derived != null) {
                repositoryOwner = derived.owner();
            }
            if (nonEmpty(repositoryName) == null) {
                if (derived != null) {
                    repositoryName = derived.name();
                } else if (nonEmpty(repositoryPath) != null) {
                    String base = repositoryPath.substring(Math.max(repositoryPath.lastIndexOf('/'), repositoryPath.lastIndexOf('\\')) + 1);
                    if (!base.isEmpty()) {
                        repositoryName = base;
                    }
                }
            }
            Map<String, Object> created = createWith(
                    id,
                    root,
                    title,
                    statusMessage,
                    explicitBranch,
                    baseRef,
                    baseCommitSha,
                    tags,
                    path,
                    repositoryPath,
                    repositoryOwner,
                    repositoryName,
                    worktreePath,
                    scope,
                    skipIsolation,
                    isRemote,
                    defaultModel,
                    remote,
                    skipBaseRefresh,
                    prompt,
                    parentId,
                    plain,
                    newRepoDirect,
                    cacheHydration,
                    hydrationUrl,
                    progress);
            if (agentPlan != null) {
                var started = initialAgents.start(id, agentPlan);
                var withAgent = new LinkedHashMap<String, Object>();
                for (var e : created.entrySet()) {
                    withAgent.put(e.getKey(), e.getValue());
                    if (e.getKey().equals("workspace")) {
                        withAgent.put("initialAgent", started.get("agent"));
                    }
                }
                withAgent.putIfAbsent("initialAgent", started.get("agent"));
                if (started.get("notice") != null) {
                    withAgent.put("notice", started.get("notice"));
                }
                created = withAgent;
            }
            var setup = setupHook;
            if (setup != null) {
                store.tx(db -> store.findWorkspace(db, id)).ifPresent(row -> setup.accept(row, setupScript));
            }
            return created;
        } finally {
            reservedIds.remove(id);
        }
    }

    /**
     * {@code Error::CloneFailed}: -32602 for a bad target, else -32603; data
     * {@code { code, detail }}.
     */
    static RpcException cloneFailed(String code, String detail) {
        int rpc = code.equals("path-invalid") || code.equals("destination-exists-non-empty")
                ? RpcException.INVALID_PARAMS
                : RpcException.INTERNAL;
        return new RpcException(rpc, "workspace.create clone failed (" + code + "): " + detail, GitCli.ordered("code", code, "detail", detail));
    }

    /**
     * {@code target_exists_non_empty}: an existing path that is not an empty
     * directory.
     */
    static boolean targetExistsNonEmpty(Path target) {
        if (!Files.exists(target)) {
            return false;
        }
        try (var entries = Files.list(target)) {
            return entries.findAny().isPresent();
        } catch (IOException e) {
            return true;
        }
    }

    /**
     * {@code initialize_repository_for_create}: the init with the create's
     * error prefix.
     */
    private static void initializeRepositoryForCreate(Path repo) {
        try {
            GitCli.initializeRepository(repo);
        } catch (RpcException e) {
            String detail = e.detail();
            if (detail.startsWith("workspace.initializeRepository: ")) {
                detail = detail.substring("workspace.initializeRepository: ".length());
            }
            throw RpcException.internal("workspace.create: repository initialization failed: " + detail);
        }
    }

    /**
     * {@code workspace.initializeRepository}. intentd resolves a relative
     * path against the daemon's working directory; the port refuses it.
     */
    private Map<String, Object> initializeRepository(Params p) {
        String path = GitService.requireStr(p, "path");
        if (!Path.of(path).isAbsolute()) {
            throw RpcException.invalidParams("invalid params: path must be absolute: " + path);
        }
        GitCli.initializeRepository(Path.of(path));
        return Map.of("success", true);
    }

    /** The plain-folder guard over the store's plain folders. */
    Guard plainFolderGuard() {
        return new Guard(store.tx(store::plainFolderPaths));
    }

    /**
     * {@code refuse_parent_in_plain_folder}: never provision inside a user's
     * plain folder.
     */
    private void refuseParentInPlainFolder() {
        String location = setting("workspace.worktreesLocation") instanceof String loc ? SetContentRules.trimUnicode(loc) : "";
        Path parent = rootPinned || location.isEmpty()
                ? bootRoot
                : Path.of(expandTilde(location));
        if (plainFolderGuard().isInside(parent)) {
            throw RpcException.invalidParams("invalid params: the workspaces folder " + parent + " is inside a plain-folder workspace; choose another workspace.worktreesLocation");
        }
    }

    private Map<String, Object> createWith(
            String id,
            Path root,
            String title,
            String statusMessage,
            String explicitBranch,
            String baseRef,
            String baseCommitSha,
            List<String> tags,
            String path,
            String repositoryPath,
            String repositoryOwner,
            String repositoryName,
            String worktreePath,
            String scope,
            boolean skipIsolation,
            boolean isRemote,
            String defaultModel,
            String remote,
            boolean skipBaseRefresh,
            String prompt,
            String parentId,
            Target plain,
            boolean newRepoDirect,
            Path cacheHydration,
            String hydrationUrl,
            CreateProgress progress) {
        Path gitRepo = nonEmpty(repositoryPath) == null || plain != null
                ? null
                : Path.of(repositoryPath);
        if (gitRepo != null && !GitCli.isRepo(gitRepo)) {
            gitRepo = null;
        }
        // Branch naming: an explicit branch wins; else <prefix><slug>, unique in the repo.
        boolean branchAutoGenerated = explicitBranch == null && plain == null;
        String branch;
        if (plain != null) {
            branch = "";
        } else if (explicitBranch != null) {
            branch = explicitBranch;
        } else {
            String slug = prompt == null ? null : Slugs.fromPrompt(prompt);
            String prefix = setting("workspace.branchPrefix") instanceof String s ? s : "";
            if (nonEmpty(repositoryPath) != null) {
                String repoPrefix = RepoConfigFile.branchPrefix(Path.of(repositoryPath));
                if (nonEmpty(repoPrefix) != null) {
                    prefix = repoPrefix;
                }
            }
            String desired = prefix + (slug != null ? slug : Slugs.generate());
            branch = gitRepo != null ? GitCli.uniqueBranch(gitRepo, desired) : desired;
        }
        String now = Ids.now();
        var cols = new LinkedHashMap<String, Object>();
        cols.put("status_message", statusMessage);
        cols.put("base_ref", baseRef == null ? null : canonicaliseBaseRef(baseRef));
        cols.put("base_commit_sha", baseCommitSha);
        cols.put("last_activity", now);
        cols.put("path", path);
        cols.put("repository_path", repositoryPath);
        cols.put("repository_owner", repositoryOwner);
        cols.put("repository_name", repositoryName);
        cols.put("worktree_path", worktreePath);
        cols.put("scope", scope);
        cols.put("skip_worktree", skipIsolation ? 1L : 0L);
        cols.put("is_remote", isRemote ? 1L : 0L);
        cols.put("default_model", defaultModel);
        cols.put("parent_workspace_id", parentId);
        if (plain != null) {
            cols.put("plain_folder", 1L);
            cols.put("path", null);
            cols.put("worktree_path", null);
            cols.put("base_ref", null);
            cols.put("base_commit_sha", null);
        }
        WorkspaceRow row = newRow(id, title == null ? "" : title.strip(),
                branch, tags, now)
                .with(cols);
        if (QUALIFIED.isBound()) {
            // repositoryCheckout: the selected GitLab branch and commit, checked out natively.
            Path checkout = Path.of(repositoryPath);
            Path wsDir = root.resolve(id);
            try {
                Files.createDirectories(wsDir);
                QUALIFIED.get().provision(checkout, branch, progress);
            } catch (IOException e) {
                removeDirIfEmpty(wsDir);
                throw GitLabCheckout.unavailable();
            } catch (RuntimeException e) {
                RepoCache.removeTree(checkout);
                removeDirIfEmpty(wsDir);
                throw e;
            }
            var native_ = new LinkedHashMap<String, Object>();
            native_.put("worktree_path", checkout.toString());
            native_.put("checkout_mode", "direct");
            native_.put("base_commit_sha", QUALIFIED.get().sha());
            row = row.with(native_);
        } else if (cacheHydration != null) {
            // githubUrl: hydrate <root>/<id>/<slug> from the repository cache (CoW copy, else a local clone).
            Path checkout = Path.of(repositoryPath);
            Path wsDir = root.resolve(id);
            try {
                Files.createDirectories(wsDir);
            } catch (IOException e) {
                throw RpcException.internal("cannot create workspace dir for cache hydration: " + FileService.ioText(e));
            }
            boolean cow = RepoCache.cowSupported(cacheHydration, wsDir);
            if (progress != null) {
                progress.milestone(cow ? "cow-copy" : "checkout", 88,
                        cow ? "Copying repository..." : "Checking out repository...");
            }
            String base = row.str("base_ref");
            Path cache = cacheHydration;
            String url = hydrationUrl;
            String[] provisioned;
            try {
                provisioned = RepoCache.withLock(cache,
                        () -> {
                            if (cow) {
                                String sha = RepoCache.provisionCow(cache, checkout, branch, base);
                                if (sha != null) {
                                    GitCli.run(checkout, "remote", "set-url", "origin", url);
                                    return new String[] {"cow", sha};
                                }
                                removeDirIfEmpty(wsDir);
                            }
                            String sha = RepoCache.provisionDirect(cache, checkout, url, branch, base,
                                    progress == null ? null : progress.submoduleHydrationSink());
                            return new String[] {"direct", sha};
                        });
            } catch (RuntimeException e) {
                removeDirIfEmpty(wsDir);
                throw e;
            }
            var hydrated = new LinkedHashMap<String, Object>();
            hydrated.put("worktree_path", checkout.toString());
            hydrated.put("checkout_mode", provisioned[0]);
            if (row.str("base_commit_sha") == null) {
                hydrated.put("base_commit_sha", provisioned[1]);
            }
            row = row.with(hydrated);
        } else if (newRepoDirect) {
            // isNewRepo: work directly in the repository folder, on the workspace branch.
            if (gitRepo != null
                    && !isRemote
                    && !skipIsolation
                    && nonEmpty(worktreePath) == null) {
                Path repo = gitRepo;
                String base = row.str("base_ref");
                if (progress != null) {
                    progress.milestone("checkout", 50, "Checking out workspace branch...");
                }
                String sha;
                synchronized (repoLocks.computeIfAbsent(repo.toAbsolutePath().normalize(),
                        k -> new Object())) {
                    sha = GitCli.directCheckout(repo, branch, base);
                }
                var direct = new LinkedHashMap<String, Object>();
                direct.put("checkout_mode", "direct");
                direct.put("worktree_path", repositoryPath);
                if (row.str("base_commit_sha") == null) {
                    direct.put("base_commit_sha", sha);
                }
                row = row.with(direct);
            }
        } else if (gitRepo != null
                && !isRemote
                && !skipIsolation
                && nonEmpty(worktreePath) == null) {
            Path wsDir = root.resolve(id);
            Path wt = wsDir.resolve(GitCli.folderSlug(GitCli.repoName(repositoryName, repositoryPath)));
            String rem = nonEmpty(remote) == null ? "origin" : remote;
            String base = row.str("base_ref");
            Path repo = gitRepo;
            String sha;
            // The base refresh milestone, when the checkout first fetches a remote-tracking base.
            String refreshing = progress == null || skipBaseRefresh
                    ? null
                    : GitCli.baseRefreshBranch(repo, base, rem);
            if (progress != null && refreshing == null) {
                progress.milestone("worktree", 30, "Creating linked worktree...");
            }
            try {
                synchronized (repoLocks.computeIfAbsent(repo.toAbsolutePath().normalize(),
                        k -> new Object())) {
                    if (refreshing != null) {
                        progress.milestone("base-refresh", 20, "Updating " + refreshing + " from " + rem + "...");
                    }
                    if (!skipBaseRefresh) {
                        GitCli.refreshBase(repo, base, rem, GitCli.FETCH_TIMEOUT);
                    }
                    if (refreshing != null) {
                        progress.milestone("worktree", 30, "Creating linked worktree...");
                    }
                    sha = GitCli.provisionWorktree(repo, wt, branch, base, rem);
                }
            } catch (RuntimeException e) {
                removeDirIfEmpty(wsDir);
                throw e;
            }
            var provisioned = new LinkedHashMap<String, Object>();
            provisioned.put("worktree_path", wt.toString());
            provisioned.put("checkout_mode", "worktree");
            if (row.str("base_commit_sha") == null) {
                provisioned.put("base_commit_sha", sha);
            }
            row = row.with(provisioned);
        }
        Boolean autoCommit = setting("git.autoCommit") instanceof Boolean b ? b : Boolean.TRUE;
        if (progress != null) {
            progress.milestone("finalizing", 95, "Finalizing workspace...");
        }
        boolean createdPlainFolder = plain != null && plain.materialize();
        if (plain != null) {
            try {
                row = row.with(Map.of("repository_path",
                        plain.path()
                             .toRealPath()
                             .toString()));
            } catch (IOException e) {
                if (createdPlainFolder) {
                    removeDirIfEmpty(plain.path());
                }
                throw RpcException.internal("cannot resolve plain folder " + plain.path() + ": " + FileService.ioText(e));
            }
        }
        WorkspaceRow inserted = row;
        try {
            store.tx(
                    db -> {
                        store.insertWorkspace(db, inserted);
                        store.setAutoCommitEnabled(db, id, autoCommit);
                        if (branchAutoGenerated) {
                            store.setBranchAutoGenerated(db, id, true);
                        }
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
                        return null;
                    });
        } catch (RuntimeException e) {
            if (createdPlainFolder) {
                removeDirIfEmpty(plain.path());
            }
            throw e;
        }
        var homeChoice = PENDING_HOME.get();
        PENDING_HOME.remove();
        if (homeChoice != null) {
            homes.record(id, homeChoice);
        }
        Map<String, Object> workspace = toWire(inserted, null, false);
        writeMetadataFile(root, id, workspace);
        attachMembership(workspace, id);
        registerKnownRepo(inserted, root);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", id);
        data.put("workspace", workspace);
        events.publish("workspace:created", id, data);
        // ensure_spec_note announces the seeded spec after the workspace.
        var spec = new LinkedHashMap<String, Object>();
        spec.put("noteId", "spec");
        spec.put("title", "Spec");
        spec.put("action", "create");
        events.publish("note:created", id, spec);
        return Map.of("workspace", workspace);
    }

    private static void removeDirIfEmpty(Path dir) {
        try {
            Files.deleteIfExists(dir);
        } catch (IOException ignored) {
            // Not empty, or already gone.
        }
    }

    // ---- retire / revive ----------------------------------------------------------------------

    static final String PURGED_STATUS = "Workspace folder purged to free disk space.";

    /** {@code Error::RetireUnsupported}. */
    static RpcException retireUnsupported(WorkspaceRow w, boolean plainFolder) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "retire-unsupported");
        if (!plainFolder && w.str("checkout_mode") != null) {
            data.put("checkoutMode", w.str("checkout_mode"));
        }
        if (plainFolder) {
            data.put("plainFolder", true);
        }
        String message = plainFolder ? "workspace.retire is not available in plain-folder workspaces" : "workspace " + w.id() + " cannot be retired: only git worktree workspaces can retire";
        return new RpcException(RpcException.INVALID_PARAMS, message, data);
    }

    /** {@code retire_supported}. */
    static void retireSupported(WorkspaceRow w) {
        if (w.flag("plain_folder")) {
            throw retireUnsupported(w, true);
        }
        if (w.flag("is_remote")
                || w.flag("skip_worktree")
                || nonEmpty(w.str("worktree_path")) == null
                || nonEmpty(w.str("repository_path")) == null) {
            throw retireUnsupported(w, false);
        }
    }

    /**
     * {@code resolve_within_root}: canonical, strictly below {@code root}, or
     * null.
     */
    static Path resolveWithinRoot(Path path, Path root) {
        if (!path.isAbsolute()) {
            return null;
        }
        for (Path part : path) {
            if (part.toString().equals("..") || part.toString().equals(".")) {
                return null;
            }
        }
        try {
            Path r = root.toRealPath();
            Path existing = path;
            var missing = new ArrayList<String>();
            while (!Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) {
                if (existing.getFileName() == null || existing.getParent() == null) {
                    return null;
                }
                missing.add(existing.getFileName().toString());
                existing = existing.getParent();
            }
            Path resolved = existing.toRealPath();
            for (int i = missing.size() - 1; i >= 0; i--) {
                resolved = resolved.resolve(missing.get(i));
            }
            return !resolved.equals(r) && resolved.startsWith(r)
                    ? resolved
                    : null;
        } catch (IOException e) {
            return null;
        }
    }

    private static boolean parentIsWorkspaceDir(String wt, String id) {
        Path parent = Path.of(wt).getParent();
        return parent != null && parent.getFileName() != null && parent.getFileName()
                .toString()
                .equals(id);
    }

    static boolean isRegisteredWorktree(Path repo, Path wt) {
        Result r = GitCli.run(repo, "worktree", "list", "--porcelain");
        Path want;
        try {
            want = wt.toRealPath();
        } catch (IOException e) {
            want = wt.toAbsolutePath().normalize();
        }
        // Line form: "-z" needs git 2.36.
        for (String rec : r.out().split("\n")) {
            if (rec.startsWith("worktree ")) {
                Path p = Path.of(rec.substring("worktree ".length()));
                try {
                    p = p.toRealPath();
                } catch (IOException ignored) {
                    // A pruned entry compares by its recorded path.
                }
                if (p.equals(want)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code require_owned_worktree}: the checkout is ours (under a workspaces
     * root, in {@code <id>/}) and registered.
     */
    void requireOwnedWorktree(WorkspaceRow w) {
        String wt = w.str("worktree_path");
        var roots = new ArrayList<Path>();
        roots.add(bootRoot);
        String location = setting("workspace.worktreesLocation") instanceof String s && !s.isBlank()
                ? expandTilde(s.strip())
                : null;
        if (location != null) {
            roots.add(Path.of(location));
        }
        boolean owned = wt != null && parentIsWorkspaceDir(wt, w.id()) && roots.stream().anyMatch(root -> {
            Path resolved = resolveWithinRoot(Path.of(wt), root);
            return resolved != null && parentIsWorkspaceDir(resolved.toString(), w.id()) && resolveWithinRoot(resolved.getParent(), root) != null;
        });
        boolean registered;
        if (owned && isStandalone(w)) {
            // A standalone checkout is its own repository.
            registered = Objects.equals(w.str("repository_path"), wt) && (!Files.exists(Path.of(wt)) || Files.isDirectory(Path.of(wt).resolve(".git"), LinkOption.NOFOLLOW_LINKS));
        } else {
            registered = owned
                         && (!Files.exists(Path.of(wt)) || (w.str("repository_path") != null && isRegisteredWorktree(Path.of(w.str("repository_path")), Path.of(wt))));
        }
        if (!registered) {
            throw retireUnsupported(w, false);
        }
    }

    /**
     * {@code is_standalone_checkout}: a {@code cow} / {@code direct} folder is
     * its own repository.
     */
    static boolean isStandalone(WorkspaceRow w) {
        return "cow".equals(w.str("checkout_mode")) || "direct".equals(w.str("checkout_mode"));
    }

    private static String segment(String s) {
        return s != null
                        && !s.isEmpty()
                        && !s.equals(".")
                        && !s.equals("..")
                        && !s.contains("/")
                        && !s.contains("\\")
                ? s
                : null;
    }

    /**
     * {@code provision_standalone_revive}: a standalone workspace comes back
     * as a clone of the repository cache it was hydrated from (cloned again
     * from the URL an eviction recorded), on a new branch {@code
     * <previous>-N} from the cache's default branch. [branch, sha].
     */
    private String[] provisionStandaloneRevive(WorkspaceRow w, Path wt, String previous) {
        String owner = segment(w.str("repository_owner"));
        String name = segment(w.str("repository_name"));
        Path cache = null;
        if (owner != null
                && name != null
                && wt.getParent() != null
                && wt.getParent().getParent() != null) {
            Path cacheRoot = RepoCache.cacheRoot(wt.getParent().getParent());
            Path slot = RepoCache.cachePath(cacheRoot, owner, name);
            if (Files.exists(slot.resolve(".git"))) {
                cache = slot;
            } else {
                String url = RepoCacheUpkeep.evictedOriginUrl(cacheRoot, owner, name);
                if (url != null) {
                    try {
                        cache = RepoCache.ensure(cacheRoot, url, owner, name, null);
                    } catch (RpcException e) {
                        System.err.println("revive: the evicted repository cache could not be cloned again: " + w.id() + ": " + e.detail());
                    }
                }
            }
        }
        if (cache == null) {
            throw RpcException.invalidParams("invalid input: workspace " + w.id() + " cannot be revived: its folder was its own repository and no repository cache holds that repository; create a new workspace instead");
        }
        Path slot = cache;
        String[] out = new String[2];
        Path[] trash = new Path[1];
        RepoCache.withLock(
                slot,
                () -> {
                    if (Files.exists(wt, LinkOption.NOFOLLOW_LINKS)) {
                        if (!Files.isDirectory(wt.resolve(".git"), LinkOption.NOFOLLOW_LINKS)) {
                            throw retireUnsupported(w, false);
                        }
                        Path moved = wt.resolveSibling("." + wt.getFileName() + ".trash-" + System.nanoTime());
                        try {
                            Files.move(wt, moved);
                        } catch (IOException e) {
                            throw RpcException.internal("cannot move the old checkout away: " + FileService.ioText(e));
                        }
                        trash[0] = moved;
                    }
                    String base = repoDefaultBranch(slot);
                    String origin = RepoCacheUpkeep.originUrl(slot);
                    if (origin == null) {
                        throw RpcException.invalidParams("invalid input: workspace " + w.id() + " cannot be revived: the repository cache has no origin");
                    }
                    String branch;
                    if (previous.isEmpty()) {
                        branch = GitCli.uniqueBranch(slot, "revived");
                    } else {
                        Set<String> taken = GitCli.branchNames(slot);
                        int n = 2;
                        while (taken.contains(previous + "-" + n)) {
                            n++;
                        }
                        branch = previous + "-" + n;
                    }
                    out[0] = branch;
                    out[1] = RepoCache.provisionDirect(slot, wt, origin, branch, base, null);
                    return null;
                });
        if (trash[0] != null) {
            deleteTree(trash[0]);
        }
        return out;
    }

    /**
     * {@code merged_pr_heads}: head SHAs of the workspace's merged PRs (stored
     * records).
     */
    static List<String> mergedPrHeads(WorkspaceRow w) {
        var heads = new TreeSet<String>();
        if (json(w, "pull_requests") instanceof List<?> prs) {
            for (Object o : prs) {
                if (o instanceof Map<?, ?> pr
                        && "merged".equals(pr.get("status"))
                        && pr.get("headSha") instanceof String h
                        && !h.isBlank()) {
                    heads.add(h);
                }
            }
        }
        return new ArrayList<>(heads);
    }

    /**
     * {@code refuse_standalone_work}: a standalone checkout whose folder still
     * holds work no remote has cannot be retired by hand.
     */
    static void refuseStandaloneWork(WorkspaceRow w) {
        if (!isStandalone(w)) {
            return;
        }
        String reason;
        String work = "unknown";
        String checkout = nonEmpty(w.str("worktree_path")) != null ? w.str("worktree_path") : w.str("repository_path");
        if (checkout == null) {
            reason = "work that could not be evaluated";
        } else {
            Path co = Path.of(checkout);
            Path parent = co.getParent();
            Path scanRoot = parent != null && parent.getFileName() != null && parent.getFileName()
                            .toString()
                            .equals(w.id())
                    ? parent
                    : co;
            try {
                var found = StandaloneWork.scan(scanRoot, mergedPrHeads(w), new RemoteLookup(RemoteRefCache.SHARED, purgeGithubToken));
                reason = found == null ? null : found.kind().text;
                if (found != null) {
                    work = found.kind()
                                .name()
                                .toLowerCase(Locale.ROOT)
                                .replace('_', '-');
                }
            } catch (RpcException e) {
                System.err.println("purge: workspace folder could not be evaluated; kept: " + w.id() + ": " + e.detail());
                reason = "work that could not be evaluated";
            }
        }
        if (reason != null) {
            // RetireRefused (intentd ce1cb65cd): the refusal sentence with no "invalid input" prefix,
            // and error.data = {code: "retire-refused", reason: "local-work", work}.
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "retire-refused");
            data.put("reason", "local-work");
            data.put("work", work);
            throw new RpcException(RpcException.INVALID_PARAMS, "workspace " + w.id() + " cannot be retired: its folder is its own repository and still holds work no remote has (" + reason + "); push or discard it first",
                    data);
        }
    }

    /**
     * {@code drain_for_purge}: the remote-agent holds left after the drain
     * (agent, machine id, machine name, online), empty when every machine
     * confirmed.
     */
    private volatile BiFunction<String, String, List<DrainHold>> purgeDrain;

    void usePurgeDrain(BiFunction<String, String, Drain> drain) {
        this.purgeDrain = (ws, caller) -> drain.apply(ws, caller).holds();
    }

    /**
     * {@code refuse_remote_caller_purge}: a remote agent of a standalone
     * checkout cannot purge its own workspace (its machine pushes into the
     * folder and it cannot be stopped mid-call).
     */
    private void refuseRemoteCallerPurge(WorkspaceRow ws, String caller) {
        if (caller == null || !isStandalone(ws)) {
            return;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT workspace_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", caller));
        if (!rows.isEmpty() && ws.id().equals(rows.getFirst().get("workspace_id"))) {
            throw RpcException.invalidParams("invalid input: workspace " + ws.id() + " cannot be retired by its own remote agent " + caller + ": its machine pushes into the folder; retire it from the app or another agent");
        }
    }

    /**
     * {@code remote_holds_refusal}: the {@code remote-agents} refusal naming
     * how many agents on which machines have not confirmed.
     */
    static RpcException remoteHoldsRefusal(String id, List<DrainHold> holds) {
        var machines = new ArrayList<LinkedHashMap<String, Object>>();
        for (var h : holds) {
            LinkedHashMap<String, Object> m = null;
            for (var x : machines) {
                if (h.machineId().equals(x.get("machineId"))) {
                    m = x;
                }
            }
            if (m == null) {
                m = new LinkedHashMap<>();
                m.put("machineId", h.machineId());
                m.put("name", h.machineName());
                m.put("online", h.online());
                m.put("agents", 0L);
                machines.add(m);
            }
            m.put("agents", (Long) m.get("agents") + 1);
            m.put("online", (Boolean) m.get("online") && h.online());
        }
        long total = 0;
        boolean anyOffline = false;
        var on = new ArrayList<String>();
        for (var m : machines) {
            long n = (Long) m.get("agents");
            total += n;
            boolean isOnline = (Boolean) m.get("online");
            anyOffline |= !isOnline;
            on.add(n
                    + " remote "
                    + (n == 1 ? "agent" : "agents")
                    + " on "
                    + m.get("name")
                    + (isOnline ? "" : " (offline)"));
        }
        String verb = total == 1 ? "has" : "have";
        String its = total == 1 ? "its" : "their";
        String advice = anyOffline ? "Retry once the machine is online, or remove the machine." : "Retry in a minute.";
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "retire-refused");
        data.put("reason", "remote-agents");
        data.put("machines", machines);
        return new RpcException(RpcException.INVALID_PARAMS, "workspace "
                + id
                + " cannot be retired yet: "
                + String.join(", ", on)
                + " "
                + verb
                + " not confirmed saving "
                + its
                + " work into this folder. "
                + advice,
                data);
    }

    /**
     * {@code workspace.retire}: archive, flip to Retired, then remove the
     * checkout (the branch stays).
     */
    private final List<Consumer<String>> retireHooks = new CopyOnWriteArrayList<>();

    private final List<Consumer<String>> deleteHooks = new CopyOnWriteArrayList<>();
    private final List<Consumer<String>> beforeDeleteHooks = new CopyOnWriteArrayList<>();

    private final List<Consumer<String>> archiveHooks = new CopyOnWriteArrayList<>();

    private final ArchiveScripts archiveScripts = new ArchiveScripts(this::setStatusMessage);

    /** {@code live_repos}: case-folded repositories of live local workspaces. */
    Set<RepoRef> liveRepos() {
        var repos = new HashSet<RepoRef>();
        for (WorkspaceRow w : store.tx(db -> store.listWorkspaces(db, true))) {
            if (w.archived()
                    || "Retired".equals(w.str("status"))
                    || "Deleted".equals(w.str("status"))
                    || w.flag("is_remote")) {
                continue;
            }
            String owner = w.str("repository_owner");
            String name = w.str("repository_name");
            if (owner != null
                    && !owner.isEmpty()
                    && name != null
                    && !name.isEmpty()) {
                repos.add(new RepoRef(RepoCache.asciiLower(owner), RepoCache.asciiLower(name)));
            }
            String path = nonEmpty(w.str("worktree_path")) != null ? w.str("worktree_path") : w.str("repository_path");
            if (path != null && Files.isDirectory(Path.of(path))) {
                String url = RepoCacheUpkeep.originUrl(Path.of(path));
                GitRemoteUrl parsed = url == null ? null : GitRemoteUrl.parse(url);
                RepoRef slug = parsed == null ? null : parsed.repoSlug();
                if (slug != null) {
                    repos.add(new RepoRef(RepoCache.asciiLower(slug.owner()), RepoCache.asciiLower(slug.name())));
                }
            }
        }
        return repos;
    }

    /** {@code spawn_repo_cache_upkeep_loop}: after five minutes, then hourly. */
    public void startRepoCacheUpkeep() {
        Thread.ofVirtual()
                .name("repo-cache-upkeep")
                .start(() -> {
                    try {
                        Thread.sleep(RepoCacheUpkeep.START_DELAY);
                        Path root = RepoCache.cacheRoot(workspacesParent());
                        RepoCacheUpkeep.removeLeftovers(root);
                        while (true) {
                            long hours = settings != null && settings.effective("workspace.repoCacheRefreshHours") instanceof Number n
                                    ? n.longValue()
                                    : 24;
                            try {
                                var report = RepoCacheUpkeep.run(root, liveRepos(), hours, System.currentTimeMillis() / 1000);
                                if (!report.warmed().isEmpty() || !report.warmFailed().isEmpty() || !report.evicted().isEmpty()) {
                                    System.err.println("repo cache upkeep pass complete: " + report);
                                }
                            } catch (RuntimeException e) {
                                System.err.println("repo cache upkeep: workspace list failed; pass skipped: " + e);
                            }
                            Thread.sleep(RepoCacheUpkeep.TICK);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
    }

    /** The daemon's own {@code workspace.update { statusMessage }}. */
    void setStatusMessage(String id, String message) {
        var raw = new LinkedHashMap<String, Object>();
        raw.put("workspaceId", id);
        raw.put("statusMessage", message);
        update(new Params(raw));
    }

    private volatile BiConsumer<WorkspaceRow, String> setupHook;

    /**
     * The initial agent of {@code workspace.create} (§5.1 "Initial-agent
     * orchestration").
     */
    public interface InitialAgents {
        /**
         * Checks {@code initialAgent} before any workspace effect; returns what
         * {@link #start} persists.
         */
        Object plan(Map<?, ?> initialAgent, String repositoryPath,
                    boolean plainFolder);

        /**
         * Creates the agent in the new workspace and starts its first turn when
         * there is content: {@code { agent, notice? }}.
         */
        Map<String, Object> start(String workspaceId, Object plan);
    }

    volatile InitialAgents initialAgents;

    public void useInitialAgents(InitialAgents agents) {
        this.initialAgents = agents;
    }

    /**
     * Late wiring: the setup stage, given each created row and the create's
     * {@code setupScript}.
     */
    public void onCreated(BiConsumer<WorkspaceRow, String> hook) {
        this.setupHook = hook;
    }

    private final List<Consumer<String>> unarchiveHooks = new CopyOnWriteArrayList<>();

    /** Late wiring: called once an archive has been persisted. */
    public void onArchive(Consumer<String> hook) {
        archiveHooks.add(hook);
    }

    /** Late wiring: called once a plain unarchive has been persisted. */
    public void onUnarchive(Consumer<String> hook) {
        unarchiveHooks.add(hook);
    }

    /**
     * Late wiring: called with the workspace id just before its row is deleted.
     * intentd's foreign keys remove the workspace's agent, remote agent and home
     * rows with it, so a durable stop that reads them is written here.
     */
    public void onBeforeDelete(Consumer<String> hook) {
        beforeDeleteHooks.add(hook);
    }

    /** Late wiring: called with the workspace id once its row is deleted. */
    public void onDelete(Consumer<String> hook) {
        deleteHooks.add(hook);
    }

    /**
     * Late wiring: called with the workspace id once a retire has flipped the
     * row.
     */
    public void onRetire(Consumer<String> hook) {
        retireHooks.add(hook);
    }

    /** The boot workspaces root ({@code workspaces_root}). */
    Path bootRoot() {
        return bootRoot;
    }

    Map<String, Object> retire(String id) {
        if (CHIEF_ID.equals(id)) {
            throw RpcException.invalidParams("invalid params: cannot retire the chief workspace");
        }
        WorkspaceRow current = requireForWorkspaceMethod(id);
        if ("Retired".equals(current.str("status"))) {
            return plain(current);
        }
        retireSupported(current);
        requireOwnedWorktree(current);
        if (pendingDeletes.containsKey(id)) {
            throw RpcException.invalidParams("invalid params: workspace " + id + " has a pending delete; cancel it before retiring");
        }
        String caller = CallerAgent.id();
        refuseRemoteCallerPurge(current, caller);
        if (!current.archived()) {
            archive(id);
        }
        WorkspaceRow fresh = requireForWorkspaceMethod(id);
        if (!fresh.archived()) {
            throw RpcException.invalidParams("invalid input: workspace " + id + " was unarchived while it was being retired");
        }
        // A standalone checkout IS the workspace's repository: its remote agents' machines push their work
        // refs into it, so they are drained first (final stops, a bounded wait for the acknowledgements),
        // then the folder scan sees the refs that push saved. A refusal leaves the workspace archived.
        if (isStandalone(fresh)) {
            var drain = purgeDrain;
            if (drain != null) {
                var holds = drain.apply(id, caller);
                if (!holds.isEmpty()) {
                    throw remoteHoldsRefusal(id, holds);
                }
            }
        }
        refuseStandaloneWork(fresh);
        String retiredAt = Ids.now();
        var cols = new LinkedHashMap<String, Object>();
        cols.put("status", "Retired");
        cols.put("retired_at", retiredAt);
        cols.put("updated_at", retiredAt);
        cols.put("status_message", PURGED_STATUS);
        WorkspaceRow next = fresh.with(cols);
        store.tx(db -> {
            store.updateWorkspace(db, next);
            return null;
        });
        var changes = new LinkedHashMap<String, Object>();
        changes.put("status", "Retired");
        changes.put("retiredAt", retiredAt);
        changes.put("archived", true);
        changes.put("archivedAt", next.str("archived_at"));
        changes.put("statusMessage", PURGED_STATUS);
        publishUpdated(id, changes);
        retireHooks.forEach(h -> h.accept(id));
        try {
            while (true) {
                int removed = store.tx(db -> store.exec(db, "DELETE FROM pr_monitor WHERE rowid IN (" + "SELECT rowid FROM pr_monitor WHERE workspace_id = ? AND state IN ('completed', 'cancelled') LIMIT 500)",
                        id));
                if (removed < 500) {
                    break;
                }
            }
        } catch (RuntimeException ignored) {
            // Retention sweep will retry (#4195).
        }
        // The archive above ran the archive script; wait for it before the checkout goes.
        archiveScripts.waitFor(id);
        // Remove the checkout: detach the worktree (keeping the branch), then the workspace folders.
        Path root = workspacesParent();
        var repo = Path.of(next.str("repository_path"));
        var wt = Path.of(next.str("worktree_path"));
        if (!isCheckoutShared(id, wt)) {
            // A standalone checkout is its own repository: its folder just goes.
            if (!isStandalone(next)) {
                synchronized (repoLocks.computeIfAbsent(repo.toAbsolutePath().normalize(),
                        k -> new Object())) {
                    GitCli.removeWorktree(repo, wt, next.str("branch"), false);
                }
            }
            for (Path dir : dirCandidates(id, next.str("worktree_path"), bootRoot, root)) {
                if (!isCheckoutShared(id, dir) && (resolveWithinRoot(dir, bootRoot) != null || resolveWithinRoot(dir, root) != null)) {
                    deleteTree(dir);
                }
            }
        }
        return plain(next);
    }

    /**
     * {@code repo_default_branch}: origin/HEAD's target, else the branch HEAD
     * names.
     */
    static String repoDefaultBranch(Path repo) {
        Result origin = GitCli.run(repo, "symbolic-ref", "-q", "refs/remotes/origin/HEAD");
        if (origin.ok() && origin.out()
                .strip()
                .startsWith("refs/remotes/origin/")
                && origin.out()
                         .strip()
                         .length()
                > 20) {
            return origin.out()
                         .strip()
                         .substring("refs/remotes/origin/".length());
        }
        Result head = GitCli.run(repo, "symbolic-ref", "-q", "HEAD");
        if (head.ok() && head.out()
                             .strip()
                             .startsWith("refs/heads/")
                && head.out()
                       .strip()
                       .length()
                > 11) {
            return head.out()
                       .strip()
                       .substring("refs/heads/".length());
        }
        throw RpcException.internal("cannot determine default branch (no origin/HEAD and HEAD is not on a branch)");
    }

    /**
     * {@code revive_retired_checkout} + the unarchive flip: a fresh checkout
     * from the default branch.
     */
    private Map<String, Object> revive(WorkspaceRow w) {
        retireSupported(w);
        requireOwnedWorktree(w);
        var repo = Path.of(w.str("repository_path"));
        var wt = Path.of(w.str("worktree_path"));
        String previous = w.str("branch") == null ? "" : w.str("branch");
        String branch;
        String sha;
        if (isStandalone(w)) {
            String[] revived = provisionStandaloneRevive(w, wt, previous);
            branch = revived[0];
            sha = revived[1];
        } else {
            synchronized (repoLocks.computeIfAbsent(repo.toAbsolutePath().normalize(),
                    k -> new Object())) {
                if (Files.exists(wt)) {
                    if (!isRegisteredWorktree(repo, wt)) {
                        throw retireUnsupported(w, false);
                    }
                    GitCli.run(repo, "worktree", "remove", "--force", "--force",
                            wt.toString());
                }
                String base = repoDefaultBranch(repo);
                branch = GitCli.uniqueBranch(repo, previous.isEmpty() ? "revived" : previous);
                sha = GitCli.provisionWorktree(repo, wt, branch, base, "origin");
            }
        }
        boolean clearedPurge = PURGED_STATUS.equals(w.str("status_message"));
        var cols = new LinkedHashMap<String, Object>();
        cols.put("status", "Active");
        cols.put("archived", 0L);
        cols.put("archived_at", null);
        cols.put("retired_at", null);
        cols.put("branch", branch);
        cols.put("base_commit_sha", sha);
        cols.put("updated_at", Ids.now());
        if (clearedPurge) {
            cols.put("status_message", null);
        }
        WorkspaceRow next = w.with(cols);
        store.tx(db -> {
            store.updateWorkspace(db, next);
            store.setBranchAutoGenerated(db, w.id(), true);
            store.exec(db, "UPDATE remote_final_stop SET repo_path = '', submodules = '[]' WHERE workspace_id = ? AND reason = 'workspace_retired'",
                    w.id());
            return null;
        });
        WorkspaceRow stored = persistLastActivity(next);
        var changes = new LinkedHashMap<String, Object>();
        changes.put("archived", false);
        changes.put("status", stored.str("status"));
        changes.put("archivedAt", null);
        changes.put("retiredAt", null);
        changes.put("branch", branch);
        changes.put("baseCommitSha", sha);
        changes.put("revived", Map.of("reason", "manual"));
        if (clearedPurge && stored.str("status_message") == null) {
            changes.put("statusMessage", null);
        }
        publishUpdated(w.id(), changes);
        return plain(stored);
    }

    /**
     * #4453: returns true if another non-deleted workspace references {@code
     * candidate} (or a path nested inside/containing it) so retire/delete never
     * removes a shared checkout.
     */
    private boolean isCheckoutShared(String excludeWorkspaceId, Path candidate) {
        if (candidate == null) {
            return false;
        }
        Path target = candidate.toAbsolutePath().normalize();
        var others = store.tx(db -> store.rows(db, "SELECT worktree_path, repository_path FROM workspace WHERE id <> ? AND status <> 'Deleted'", excludeWorkspaceId));
        for (var r : others) {
            for (String col : List.of("worktree_path", "repository_path")) {
                if (r.get(col) instanceof String p && !p.isBlank()) {
                    try {
                        Path other = Path.of(p)
                                .toAbsolutePath()
                                .normalize();
                        if (other.equals(target) || other.startsWith(target)) {
                            return true;
                        }
                    } catch (RuntimeException ignored) {
                        // Ignore malformed path strings.
                    }
                }
            }
        }
        return false;
    }

    /** {@code write_workspace_metadata_file}: best effort, as in intentd. */
    private static void writeMetadataFile(Path root, String id, Map<String, Object> workspace) {
        var value = new LinkedHashMap<>(workspace);
        value.putIfAbsent("changesets", List.of());
        value.putIfAbsent("timeline", List.of());
        value.putIfAbsent("conversationInfo", List.of());
        value.put("managedBy", "intentd");
        try {
            var dir = root.resolve(id).resolve(".workspace");
            Files.createDirectories(dir);
            Files.writeString(dir.resolve("workspace.json"), Json.writePretty(value));
        } catch (IOException e) {
            System.getLogger("intentd.workspaces").log(Level.WARNING, "workspace.create: failed to write .workspace/workspace.json: " + e.getMessage());
        }
    }

    // ---- lifecycle -----------------------------------------------------------------------------

    /** A scheduled delete inside its undo window. */
    private record PendingDelete(String deleteAt, ScheduledFuture<?> timer) {}

    static final long MAX_UNDO_DELAY_MS = 60_000;
    private final Map<String, PendingDelete> pendingDeletes = new ConcurrentHashMap<>();
    private final ScheduledExecutorService deleteTimers = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual()
            .factory());

    static RpcException retired(String id) {
        return new RpcException(RpcException.INVALID_PARAMS, "workspace " + id + " is retired; its folder on disk was deleted",
                GitCli.ordered("code", "workspace-retired", "workspaceId", id));
    }

    // ---- autoCommit / git config / capabilities ------------------------------------------------

    static String workspaceIdParam(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private boolean globalAutoCommit() {
        return !(settings != null && Boolean.FALSE.equals(settings.effective("git.autoCommit")));
    }

    /**
     * {@code get_workspace_auto_commit}: the workspace override, else the
     * global setting.
     */
    private Map<String, Object> getAutoCommit(Params p) {
        String id = workspaceIdParam(p);
        var out = new LinkedHashMap<String, Object>();
        if (CHIEF_ID.equals(id)) {
            out.put("enabled", globalAutoCommit());
            out.put("source", "global");
        } else {
            var rows = store.tx(db -> store.rows(db, "SELECT auto_commit_enabled FROM workspace WHERE id = ?", id));
            if (rows.isEmpty()) {
                throw RpcException.notFound("Workspace not found");
            }
            Object v = rows.getFirst().get("auto_commit_enabled");
            if (v instanceof Number n) {
                out.put("enabled", n.longValue() != 0);
                out.put("source", "workspace");
            } else {
                out.put("enabled", globalAutoCommit());
                out.put("source", "global");
            }
        }
        var wrapped = new LinkedHashMap<String, Object>();
        wrapped.put("autoCommit", out);
        return wrapped;
    }

    /** {@code set_workspace_auto_commit}. */
    private Map<String, Object> setAutoCommit(Params p) {
        String id = workspaceIdParam(p);
        Object raw = p.raw().get("enabled");
        if (raw == null) {
            throw RpcException.invalidParams("Missing required parameter: enabled (boolean)");
        }
        if (!(raw instanceof Boolean enabled)) {
            throw RpcException.invalidParams("Invalid parameter: enabled must be a boolean");
        }
        if (CHIEF_ID.equals(id)) {
            throw RpcException.invalidParams("invalid params: cannot set autoCommit on chief workspace");
        }
        int n = store.tx(db -> store.exec(db, "UPDATE workspace SET auto_commit_enabled = ? WHERE id = ?",
                enabled ? 1L : 0L, id));
        if (n == 0) {
            throw RpcException.notFound("Workspace not found");
        }
        var changes = new LinkedHashMap<String, Object>();
        changes.put("autoCommitEnabled", enabled);
        publishUpdated(id, changes);
        var out = new LinkedHashMap<String, Object>();
        out.put("enabled", enabled);
        out.put("source", "workspace");
        var wrapped = new LinkedHashMap<String, Object>();
        wrapped.put("autoCommit", out);
        return wrapped;
    }

    /**
     * {@code git_get_config}: the repository's .git/config text (linked
     * worktrees resolved), else "".
     */
    private Map<String, Object> gitConfig(Params p) {
        String id = GitService.requireWorkspace(p);
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("not found: workspace " + id));
        String content = "";
        Path path = GitService.worktreePath(w);
        if (path != null && !w.flag("is_remote")) {
            content = readGitConfig(path);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("config", content);
        return out;
    }

    static String readGitConfig(Path path) {
        Path git = path.resolve(".git");
        Path config;
        if (Files.isRegularFile(git)) {
            try {
                String trimmed = SkillService.rustTrim(Files.readString(git));
                String gitdir = trimmed.startsWith("gitdir:") ? SkillService.rustTrim(trimmed.substring(7)) : trimmed;
                if (gitdir.length() > 1 && gitdir.startsWith("\"") && gitdir.endsWith("\"")) {
                    gitdir = gitdir.substring(1, gitdir.length() - 1);
                }
                Path gitdirPath = Path.of(gitdir).isAbsolute() ? Path.of(gitdir) : path.resolve(gitdir);
                try {
                    String common = SkillService.rustTrim(Files.readString(gitdirPath.resolve("commondir")));
                    config = gitdirPath.resolve(common).resolve("config");
                } catch (IOException e) {
                    config = gitdirPath.resolve("config");
                }
            } catch (IOException e) {
                config = git.resolve("config");
            }
        } else {
            config = git.resolve("config");
        }
        try {
            return Files.readString(config);
        } catch (IOException e) {
            Path current = path;
            for (int i = 0; i < 5; i++) {
                Path parent = current.getParent();
                if (parent == null) {
                    break;
                }
                try {
                    return Files.readString(parent.resolve(".git").resolve("config"));
                } catch (IOException ignored) {
                    current = parent;
                }
            }
            return "";
        }
    }

    /** {@code get_token_usage}: the last scan's snapshot, else the empty default. */
    private Map<String, Object> getTokenUsage(Params p) {
        String id = workspaceIdParam(p);
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        Object usage = w.str("token_usage") == null ? null : Json.parse(w.str("token_usage"));
        if (usage instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            var bounded = new LinkedHashMap<String, Object>((Map<String, Object>) rawMap);
            UsageStats.boundTokenUsage(bounded);
            usage = bounded;
        }
        if (usage == null) {
            var totals = new LinkedHashMap<String, Object>();
            totals.put("inputTokens", 0L);
            totals.put("outputTokens", 0L);
            totals.put("cacheReadTokens", 0L);
            totals.put("cacheCreationTokens", 0L);
            var def = new LinkedHashMap<String, Object>();
            def.put("byAgentId", new LinkedHashMap<String, Object>());
            def.put("totals", totals);
            def.put("byModel", new LinkedHashMap<String, Object>());
            def.put("lastScanAt", null);
            usage = def;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("tokenUsage", usage);
        return out;
    }

    private void requireWorkspaceRow(String id) {
        if (store.tx(db -> store.findWorkspace(db, id)).isEmpty()) {
            throw RpcException.notFound("Workspace not found");
        }
    }

    private List<Object> contextItems(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT payload FROM workspace_context_item WHERE workspace_id = ? ORDER BY ordinal", id));
        var out = new ArrayList<Object>();
        for (var r : rows) {
            out.add(Json.parse((String) r.get("payload")));
        }
        return out;
    }

    private Map<String, Object> getContext(Params p) {
        String id = workspaceIdParam(p);
        requireWorkspaceRow(id);
        var out = new LinkedHashMap<String, Object>();
        out.put("items", contextItems(id));
        return out;
    }

    /**
     * {@code require_context_items}: objects with a unique nonblank string
     * {@code id}.
     */
    private Map<String, Object> updateContext(Params p) {
        String id = workspaceIdParam(p);
        Object raw = p.raw().get("items");
        if (raw == null) {
            throw RpcException.invalidParams("items is required");
        }
        if (!(raw instanceof List<?> arr)) {
            throw RpcException.invalidParams("items must be an array");
        }
        var items = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        for (int idx = 0; idx < arr.size(); idx++) {
            Object entry = arr.get(idx);
            if (!(entry instanceof Map<?, ?> m)) {
                throw RpcException.invalidParams("items[" + idx + "] is not a valid ContextItem: invalid type: " + RepoConfigFile.unexpected(entry) + ", expected struct ContextItem");
            }
            if (!m.containsKey("id")) {
                throw RpcException.invalidParams("items[" + idx + "] is not a valid ContextItem: missing field `id`");
            }
            if (!(m.get("id") instanceof String itemId)) {
                throw RpcException.invalidParams("items[" + idx + "] is not a valid ContextItem: invalid type: " + RepoConfigFile.unexpected(m.get("id")) + ", expected a string");
            }
            if (SkillService.rustTrim(itemId).isEmpty()) {
                throw RpcException.invalidParams("items[" + idx + "].id must be a non-empty string");
            }
            if (!seen.add(itemId)) {
                throw RpcException.invalidParams("items[" + idx + "].id is a duplicate: " + Json.write(itemId));
            }
            var item = new LinkedHashMap<String, Object>();
            item.put("id", itemId);
            for (var e : m.entrySet()) {
                if (!"id".equals(e.getKey())) {
                    item.put(String.valueOf(e.getKey()), e.getValue());
                }
            }
            items.add(item);
        }
        requireWorkspaceRow(id);
        store.tx(db -> {
            store.exec(db, "DELETE FROM workspace_context_item WHERE workspace_id = ?", id);
            for (int i = 0; i < items.size(); i++) {
                store.exec(
                        db,
                        "INSERT INTO workspace_context_item (workspace_id, id, ordinal, payload) VALUES (?, ?, ?, ?)",
                        id,
                        items.get(i).get("id"),
                        (long) i,
                        Json.write(items.get(i)));
            }
            return null;
        });
        var persisted = contextItems(id);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", id);
        data.put("items", persisted);
        events.publish("workspace:context-changed", id, data);
        var out = new LinkedHashMap<String, Object>();
        out.put("items", persisted);
        return out;
    }

    private Map<String, Object> getUiContext(Params p) {
        String id = workspaceIdParam(p);
        requireWorkspaceRow(id);
        var rows = store.tx(db -> store.rows(db, "SELECT payload FROM workspace_ui_context WHERE workspace_id = ?", id));
        var out = new LinkedHashMap<String, Object>();
        out.put("uiContext", rows.isEmpty() ? null : Json.parse((String) rows.getFirst().get("payload")));
        return out;
    }

    private Map<String, Object> updateUiContext(Params p) {
        String id = workspaceIdParam(p);
        if (!p.raw().containsKey("uiContext")) {
            throw RpcException.invalidParams("uiContext required");
        }
        Object ui = p.raw().get("uiContext");
        requireWorkspaceRow(id);
        store.tx(db -> store.exec(db, "INSERT INTO workspace_ui_context (workspace_id, payload) VALUES (?, ?) ON CONFLICT(workspace_id) DO UPDATE SET payload = excluded.payload",
                id, Json.write(ui)));
        var rows = store.tx(db -> store.rows(db, "SELECT payload FROM workspace_ui_context WHERE workspace_id = ?", id));
        var out = new LinkedHashMap<String, Object>();
        out.put("uiContext", Json.parse((String) rows.getFirst().get("payload")));
        return out;
    }

    /**
     * {@code system_capabilities}: the machine-level capability map, minus
     * the features this daemon does not serve yet (discussions, guest roles,
     * session import, remote-agent skills, conversation goals, steering).
     */
    static Map<String, Object> capabilities() {
        var caps = new LinkedHashMap<String, Object>();
        // system_capabilities, without the multiplayer workspaceGuestRoles and remoteAgentSkills.
        for (String k : List.of(
                "discussionConversations",
                "discussionMessageActions",
                "discussionReactions",
                "discussionAgentMessaging",
                "discussionAgentActivity",
                "discussionPrincipalMentions",
                "discussionManagement",
                "workspaceLabels",
                "workspaceAutoArchiveOptOut",
                "mediaStream",
                "messageBlockPages",
                "sessionImport",
                "boundedReads",
                "scriptOutputCursor",
                "conversationGoal",
                "agentSteer")) {
            caps.put(k, 1L);
        }
        return caps;
    }

    private void publishUpdated(String id, Map<String, Object> changes) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", id);
        data.put("changes", changes);
        events.publish("workspace:updated", id, data);
    }

    /**
     * {@code derive_and_persist_last_activity}: the derived {@code
     * lastActivity}, stored when it moves forward.
     */
    private WorkspaceRow persistLastActivity(WorkspaceRow w) {
        String maxNote = store.tx(db -> store.maxNoteUpdatedAt(db, w.id())).orElse(null);
        String last = latest(w.str("last_activity"), w.updatedAt(), w.createdAt(),
                maxNote);
        if (last == null || last.equals(w.str("last_activity"))) {
            return w;
        }
        WorkspaceRow next = w.with(Map.of("last_activity", last));
        store.tx(db -> {
            store.updateWorkspace(db, next);
            return null;
        });
        return next;
    }

    /**
     * A mutation's reply row: the stored columns, {@code activity}, no card
     * aggregates.
     */
    /** The plain workspace wire (no aggregates) of a row. */
    static Map<String, Object> plainWire(WorkspaceRow w) {
        return plain(w);
    }

    private static Map<String, Object> plain(WorkspaceRow w) {
        return toWire(w, null, false);
    }

    Map<String, Object> archive(String id) {
        if (CHIEF_ID.equals(id)) {
            return plain(chief());
        }
        WorkspaceRow w = requireForWorkspaceMethod(id);
        if ("Retired".equals(w.str("status"))) {
            throw retired(id);
        }
        // The archive script runs only on a real Active → Archived flip.
        boolean leavesActive = !w.archived();
        String now = Ids.now();
        var cols = new LinkedHashMap<String, Object>();
        cols.put("status", "Archived");
        cols.put("archived", 1L);
        cols.put("archived_at", now);
        cols.put("updated_at", now);
        WorkspaceRow next = w.with(cols);
        store.tx(db -> {
            store.updateWorkspace(db, next);
            return null;
        });
        WorkspaceRow stored = persistLastActivity(next);
        var changes = new LinkedHashMap<String, Object>();
        changes.put("archived", true);
        changes.put("status", "Archived");
        changes.put("archivedAt", now);
        publishUpdated(id, changes);
        archiveHooks.forEach(h -> h.accept(id));
        if (leavesActive) {
            var claim = archiveScripts.claim(stored, Trigger.ARCHIVE);
            if (claim != null) {
                archiveScripts.runLater(claim);
            }
        }
        return plain(stored);
    }

    Map<String, Object> unarchive(String id) {
        return unarchive(id, null);
    }

    /**
     * {@code auto_unarchive_on_turn_start}: a real turn starting in an archived
     * workspace flips it Active; the delta carries {@code autoUnarchive:
     * {reason, agentId, agentName}}. True when this call flipped it.
     */
    public boolean autoUnarchive(String id, String agentId, String agentName) {
        var w = store.tx(db -> store.findWorkspace(db, id)).orElse(null);
        if (w == null || !w.archived() || "Retired".equals(w.str("status"))) {
            return false;
        }
        var stamp = new LinkedHashMap<String, Object>();
        stamp.put("reason", "agent_activity");
        stamp.put("agentId", agentId);
        stamp.put("agentName", agentName);
        unarchive(id, stamp);
        return true;
    }

    Map<String, Object> unarchive(String id, Map<String, Object> autoStamp) {
        if (CHIEF_ID.equals(id)) {
            return plain(chief());
        }
        WorkspaceRow w = requireForWorkspaceMethod(id);
        if ("Retired".equals(w.str("status"))) {
            return revive(w);
        }
        WorkspaceRow next = w;
        if (w.archived()) {
            var cols = new LinkedHashMap<String, Object>();
            cols.put("status", "Active");
            cols.put("archived", 0L);
            cols.put("archived_at", null);
            cols.put("updated_at", Ids.now());
            next = w.with(cols);
            WorkspaceRow write = next;
            store.tx(db -> {
                store.updateWorkspace(db, write);
                return null;
            });
        }
        WorkspaceRow stored = persistLastActivity(next);
        var changes = new LinkedHashMap<String, Object>();
        changes.put("archived", false);
        changes.put("status", stored.str("status"));
        changes.put("archivedAt", null);
        if (autoStamp != null) {
            changes.put("autoUnarchive", autoStamp);
        }
        publishUpdated(id, changes);
        if (w.archived()) {
            unarchiveHooks.forEach(h -> h.accept(id));
        }
        return plain(stored);
    }

    /**
     * {@code workspace.markSeen} (clears only {@code unread}; no agents means
     * every session is seen) and {@code workspace.dismissAttention} (clears
     * any flag). A change publishes {@code workspace:attention-changed}.
     */
    private Map<String, Object> clearAttention(String id, boolean unreadOnly) {
        if (CHIEF_ID.equals(id)) {
            return plain(chief());
        }
        WorkspaceRow w = requireForWorkspaceMethod(id);
        String attention = w.str("attention");
        boolean change = unreadOnly ? "unread".equals(attention) : !"none".equals(attention);
        if (change) {
            WorkspaceRow next = w.with(Map.of("attention", "none"));
            store.tx(db -> {
                store.updateWorkspace(db, next);
                return null;
            });
            w = next;
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", id);
            data.put("attention", "none");
            events.publish("workspace:attention-changed", id, data);
        }
        return plain(w);
    }

    private Map<String, Object> delete(Params p) {
        String id = requireWorkspaceId(p);
        Object raw = p.raw().get("undoDelayMs");
        long delay = 0;
        if (raw != null) {
            if (!(raw instanceof Long l) || l < 0) {
                throw RpcException.invalidParams("Invalid parameter: undoDelayMs must be a non-negative integer");
            }
            delay = l;
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("success", true);
        if (delay > 0) {
            long ms = Math.min(delay, MAX_UNDO_DELAY_MS);
            String deleteAt = Ids.iso(Instant.now().plusMillis(ms));
            if (!CHIEF_ID.equals(id)) {
                requireForWorkspaceMethod(id);
                var timer = deleteTimers.schedule(() -> {
                    pendingDeletes.remove(id);
                    try {
                        deleteNow(id);
                    } catch (RuntimeException e) {
                        System.getLogger("intentd.workspaces").log(Level.WARNING, "scheduled workspace delete failed: " + e.getMessage());
                    }
                },
                        ms, TimeUnit.MILLISECONDS);
                PendingDelete prior = pendingDeletes.put(id, new PendingDelete(deleteAt, timer));
                if (prior != null) {
                    prior.timer().cancel(false);
                }
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", id);
                data.put("deleteAt", deleteAt);
                events.publish("workspace:delete-scheduled", id, data);
            }
            result.put("scheduled", true);
            result.put("deleteAt", deleteAt);
            return result;
        }
        deleteNow(id);
        return result;
    }

    private void deleteNow(String id) {
        if (CHIEF_ID.equals(id)) {
            return;
        }
        requireForWorkspaceMethod(id);
        PendingDelete pending = pendingDeletes.remove(id);
        if (pending != null) {
            pending.timer().cancel(false);
        }
        WorkspaceRow gone = store.tx(db -> store.findWorkspace(db, id)).orElse(null);
        boolean branchAuto = store.tx(db -> store.branchAutoGenerated(db, id));
        var agentIds = AgentTmp.workspaceAgents(store, id);
        beforeDeleteHooks.forEach(h -> h.accept(id));
        store.tx(db -> store.deleteWorkspace(db, id, Ids.now()));
        agentIds.forEach(a -> AgentTmp.remove(a, Removal.DELETED));
        events.publish("workspace:deleted", id, Map.of("workspaceId", id));
        deleteHooks.forEach(h -> h.accept(id));
        if (gone != null) {
            Thread.ofVirtual()
                    .name("workspace-cleanup-" + id)
                    .start(() -> cleanUp(gone, branchAuto));
        }
    }

    /**
     * intentd's background delete cleanup: detach the worktree (and delete the
     * branch when the daemon named it), then remove the workspace folders,
     * unless a new workspace with this id reuses the folder.
     */
    private void cleanUp(WorkspaceRow w, boolean branchAutoGenerated) {
        try {
            var reused = store.tx(db -> store.findWorkspace(db, w.id())).orElse(null);
            // Archive script (intent-hq/intent#8850): an Active workspace runs it
            // now, before its folder goes; an archived one ran it at archive time.
            if (reused == null || !Objects.equals(reused.str("worktree_path"), w.str("worktree_path"))) {
                if (!w.archived() && !"Retired".equals(w.str("status"))) {
                    var claim = archiveScripts.claim(w, Trigger.DELETE);
                    if (claim != null) {
                        archiveScripts.run(claim, false);
                    }
                } else {
                    archiveScripts.waitFor(w.id());
                }
            }
            archiveScripts.forget(w.id());
            var recreated = store.tx(db -> store.findWorkspace(db, w.id())).orElse(null);
            String wt = nonEmpty(w.str("worktree_path"));
            if (recreated != null && Objects.equals(recreated.str("worktree_path"), w.str("worktree_path"))) {
                return;
            }
            Path root = workspacesParent();
            String repoPath = nonEmpty(w.str("repository_path"));
            boolean standalone = "direct".equals(w.str("checkout_mode")) || "cow".equals(w.str("checkout_mode"));
            Path location = configuredWorktreesLocation();
            boolean owned = wt != null
                    && parentIsWorkspaceDir(wt, w.id())
                    && (Path.of(wt).startsWith(bootRoot) || (location != null && Path.of(wt).startsWith(location)));
            if (standalone) {
                // Owned: removed with the workspace folder below. Not owned: the user's own repository, kept.
            } else if (!w.flag("plain_folder")
                    && repoPath != null
                    && wt != null
                    && !w.flag("skip_worktree")
                    && !w.flag("is_remote")) {
                var repo = Path.of(repoPath);
                var worktree = Path.of(wt);
                if (!isCheckoutShared(w.id(), worktree)) {
                    synchronized (repoLocks.computeIfAbsent(repo.toAbsolutePath().normalize(),
                            k -> new Object())) {
                        GitCli.removeWorktree(repo, worktree, w.str("branch"), branchAutoGenerated);
                    }
                }
            }
            Guard guard = plainFolderGuard();
            for (Path dir : dirCandidates(w.id(), wt, bootRoot, root)) {
                if (!guard.protects(dir) && !isCheckoutShared(w.id(), dir)) {
                    deleteTree(dir);
                }
            }
        } catch (RuntimeException e) {
            System.getLogger("intentd.workspaces").log(Level.WARNING, "workspace.delete cleanup failed: " + e.getMessage());
        }
    }

    /**
     * {@code cleanup_workspace}: best-effort removal of the daemon-owned
     * {@code <dir>/cache} folders (never inside a plain folder) and a {@code
     * git gc --auto} in the worktree.
     */
    private Map<String, Object> cleanupWorkspace(String id) {
        if (id.equals("__chief__")) {
            return Map.of("success", true);
        }
        var w = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        Guard guard = plainFolderGuard();
        String wt = nonEmpty(w.str("worktree_path"));
        Path location = configuredWorktreesLocation();
        var dirs = new ArrayList<Path>();
        if (wt != null) {
            var parent = Path.of(wt).getParent();
            if (parent != null && parent.getFileName() != null && parent.getFileName()
                    .toString()
                    .equals(id)) {
                dirs.add(parent);
            }
        }
        for (var dir : location == null ? List.of(bootRoot.resolve(id)) : List.of(bootRoot.resolve(id), location.resolve(id))) {
            if (!dirs.contains(dir)) {
                dirs.add(dir);
            }
        }
        for (Path dir : dirs) {
            Path cache = dir.resolve("cache");
            if (!guard.protects(cache)) {
                deleteTree(cache);
            }
        }
        if (wt != null && Files.exists(Path.of(wt))) {
            GitCli.run(Path.of(wt), "gc", "--auto");
        }
        return Map.of("success", true);
    }

    /** {@code workspace_dir_candidates}. */
    static List<Path> dirCandidates(String id, String worktreePath, Path bootRoot,
            Path location) {
        var dirs = new ArrayList<Path>();
        if (worktreePath != null) {
            var parent = Path.of(worktreePath).getParent();
            if (parent != null && parent.getFileName() != null && parent.getFileName()
                    .toString()
                    .equals(id)) {
                dirs.add(parent);
            }
        }
        for (var dir : List.of(bootRoot.resolve(id), location.resolve(id))) {
            if (!dirs.contains(dir)) {
                dirs.add(dir);
            }
        }
        return dirs;
    }

    private static void deleteTree(Path dir) {
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (var path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        } catch (IOException | UncheckedIOException e) {
            System.getLogger("intentd.workspaces").log(Level.WARNING, "workspace.delete: cannot remove " + dir + ": " + e.getMessage());
        }
    }

    private Map<String, Object> cancelDelete(String id) {
        PendingDelete pending = pendingDeletes.remove(id);
        boolean cancelled = pending != null && pending.timer().cancel(false);
        if (cancelled) {
            events.publish("workspace:delete-cancelled", id, Map.of("workspaceId", id));
        }
        return Map.of("cancelled", cancelled);
    }

    // ---- workspace.update ------------------------------------------------------------------

    /** {@code WorkspaceUpdate}'s fields in serde order: wire key, column, kind. */
    private static final String[][] UPDATE_FIELDS = {
        {"title", "title", "string"},
        {"statusMessage", "status_message", "string"},
        {"statusImageAssetId", "status_image_asset_id", "clearable"},
        {"label", "label", "clearable"},
        {"autoArchiveDisabled", "auto_archive_disabled", "present-bool"},
        {"workDone", "work_done", "present-bool"},
        {"branch", "branch", "string"},
        {"baseRef", "base_ref", "string"},
        {"baseCommitSha", "base_commit_sha", "string"},
        {"status", "status", "status"},
        {"tags", "tags", "strings"},
        {"path", "path", "string"},
        {"repositoryPath", "repository_path", "string"},
        {"repositoryOwner", "repository_owner", "string"},
        {"repositoryName", "repository_name", "string"},
        {"worktreePath", "worktree_path", "string"},
        {"scope", "scope", "string"},
        {"skipIsolation", "skip_worktree", "bool"},
        {"setupScript", "setup_script", "string"},
        {"isRemote", "is_remote", "bool"},
        {"defaultModel", "default_model", "string"},
        {"prNumber", "pr_number", "clearable-number"},
        {"prUrl", "pr_url", "clearable"},
        {"prStatus", "pr_status", "clearable-pr-status"},
        {"activePullRequest", "active_pull_request", "clearable-json"},
        {"pullRequests", "pull_requests", "clearable-json"},
        {"lastActivity", "last_activity", "string"},
        {"attention", "attention", "attention"},
        {"archived", "archived", "bool"}
    };

    private static final List<String> STATUSES = List.of("Active", "Inactive", "Archived", "Retired", "Deleted");

    /** serde's {@code invalid type} message for a JSON value. */
    private static RpcException invalidField(String key, String expected, Object got) {
        String unexpected = switch (got) {
            case null -> "null";
            case String str -> "string " + Toml.rustDebug(str);
            case Boolean b -> "boolean `" + b + "`";
            case Long l -> "integer `" + l + "`";
            case Double d -> "floating point `" + Json.writeDouble(d) + "`";
            case List<?> l -> "sequence";
            case Map<?, ?> m -> "map";
            default -> String.valueOf(got);
        };
        return RpcException.invalidParams("invalid params: invalid type: " + unexpected + ", expected " + expected);
    }

    private Map<String, Object> update(Params p) {
        String id = requireWorkspaceId(p);
        Map<String, Object> raw = p.raw();
        if (raw.containsKey("plainFolder")) {
            throw RpcException.invalidParams("invalid params: plainFolder is set only by workspace.create and cannot be changed");
        }
        if (raw.containsKey("parentWorkspaceId")) {
            throw RpcException.invalidParams("invalid params: parentWorkspaceId is set only by workspace.create and cannot be changed");
        }
        // Parse into (wire key -> value) with the double-option rules; NO_CHANGE = absent.
        var changes = new LinkedHashMap<String, Object>();
        var columns = new LinkedHashMap<String, Object>();
        for (String[] f : UPDATE_FIELDS) {
            String key = f[0];
            String wireKey = key;
            Object v;
            if (key.equals("skipIsolation") && !raw.containsKey(key) && raw.containsKey("skipWorktree")) {
                v = raw.get("skipWorktree");
            } else if (!raw.containsKey(key)) {
                continue;
            } else {
                v = raw.get(key);
            }
            switch (f[2]) {
                case "string" -> {
                    if (v == null) {
                        continue;
                    }
                    if (!(v instanceof String)) {
                        throw invalidField(key, "a string", v);
                    }
                }
                case "bool" -> {
                    if (v == null) {
                        continue;
                    }
                    if (!(v instanceof Boolean)) {
                        throw invalidField(key, "a boolean", v);
                    }
                }
                case "present-bool" -> {
                    if (!(v instanceof Boolean)) {
                        throw invalidField(key, "a boolean", v);
                    }
                }
                case "strings" -> {
                    if (v == null) {
                        continue;
                    }
                    if (!(v instanceof List<?> l) || !l.stream().allMatch(String.class::isInstance)) {
                        throw invalidField(key, "a sequence of strings", v);
                    }
                }
                case "clearable" -> {
                    if (v != null && !(v instanceof String)) {
                        throw invalidField(key, "a string", v);
                    }
                }
                case "clearable-number" -> {
                    if (v != null && !(v instanceof Long l && l >= 0)) {
                        throw invalidField(key, "u64", v);
                    }
                }
                case "clearable-pr-status" -> {
                    if (v != null && !(v instanceof String s && List.of("Open", "Closed", "Merged", "Draft").contains(s))) {
                        throw RpcException.invalidParams("invalid params: unknown variant `" + v + "`, expected one of `Open`, `Closed`, `Merged`, `Draft`");
                    }
                }
                case "clearable-json" -> {}
                case "status" -> {
                    if (v == null) {
                        continue;
                    }
                    if (!(v instanceof String s) || !STATUSES.contains(s)) {
                        throw RpcException.invalidParams("invalid params: unknown variant `" + v + "`, expected one of `Active`, `Inactive`, `Archived`, `Retired`, `Deleted`");
                    }
                }
                case "attention" -> {
                    if (v == null) {
                        continue;
                    }
                    if (!(v instanceof String s) || !List.of("none", "unread", "review_required").contains(s)) {
                        throw RpcException.invalidParams("invalid params: unknown variant `" + v + "`, expected one of `none`, `unread`, `review_required`");
                    }
                }
                default -> {}
            }
            changes.put(wireKey, v);
        }
        // Normalisation shared by the event and the write.
        if (changes.get("baseRef") instanceof String b) {
            for (String prefix : List.of("origin/", "upstream/", "fork/")) {
                if (b.startsWith(prefix) && b.length() > prefix.length()) {
                    changes.put("baseRef", b.substring(prefix.length()));
                    break;
                }
            }
        }
        if (changes.get("statusMessage") instanceof String sm && SetContentRules.trimUnicode(sm).isEmpty()) {
            changes.put("statusMessage", "");
            if (!Boolean.TRUE.equals(changes.get("workDone"))) {
                putInOrder(changes, "workDone", false);
            }
        }
        if (changes.get("statusImageAssetId") instanceof String img && SetContentRules.trimUnicode(img).isEmpty()) {
            changes.put("statusImageAssetId", null);
        }
        if (changes.get("label") instanceof String label) {
            String trimmed = SetContentRules.trimUnicode(label);
            if (trimmed.isEmpty()) {
                throw RpcException.invalidParams("workspace.update: `label` must not be empty (pass null to clear it)");
            }
            if (trimmed.codePointCount(0, trimmed.length()) > 64) {
                throw RpcException.invalidParams("workspace.update: `label` must be at most 64 characters");
            }
            changes.put("label", trimmed);
        }
        if (CHIEF_ID.equals(id) && changes.containsKey("autoArchiveDisabled")) {
            throw RpcException.invalidParams("workspace.update: `autoArchiveDisabled` does not apply to the Chief workspace");
        }
        if ("Retired".equals(changes.get("status"))) {
            throw RpcException.invalidParams("workspace.update: status \"Retired\" is set only by workspace.retire");
        }
        WorkspaceRow w = requireForWorkspaceMethod(id);
        Boolean wantArchived = null;
        Object archived = changes.get("archived");
        Object status = changes.get("status");
        if (archived instanceof Boolean a && status instanceof String st && a != st.equals("Archived")) {
            throw RpcException.invalidParams("workspace.update: `archived` and `status` disagree");
        }
        if (archived instanceof Boolean a) {
            wantArchived = a;
        } else if ("Archived".equals(status)) {
            wantArchived = true;
        } else if (status != null && w.archived()) {
            wantArchived = false;
        }
        for (String[] f : UPDATE_FIELDS) {
            if (!changes.containsKey(f[0]) || f[0].equals("archived")) {
                continue;
            }
            Object v = changes.get(f[0]);
            Object col = switch (f[2]) {
                case "bool", "present-bool" -> Boolean.TRUE.equals(v) ? 1L : 0L;
                case "strings", "clearable-json" -> v == null ? null : Json.write(v);
                default -> v;
            };
            if (f[0].equals("statusMessage") && v instanceof String sm && SetContentRules.trimUnicode(sm).isEmpty()) {
                col = null;
            }
            if (f[0].equals("setupScript")) {
                var script = new LinkedHashMap<String, Object>();
                script.put("script", v);
                script.put("updatedAt", System.currentTimeMillis());
                script.put("generatedBy", "user");
                col = Json.write(script);
            }
            if (f[0].equals("status") && wantArchived != null) {
                continue;
            }
            columns.put(f[1], col);
        }
        if (CHIEF_ID.equals(id)) {
            publishUpdated(id, changes);
            return Map.of("workspace",
                    plain(chief()
                            .with(columns)
                            .with(Map.of("created_at", CHIEF_TIMESTAMP, "updated_at", CHIEF_TIMESTAMP, "last_activity", CHIEF_TIMESTAMP))));
        }
        columns.put("updated_at", Ids.now());
        WorkspaceRow next = w.with(columns);
        store.tx(db -> {
            store.updateWorkspace(db, next);
            return null;
        });
        Map<String, Object> result;
        if (wantArchived != null) {
            result = wantArchived ? archive(id) : unarchive(id);
            changes.remove("archived");
            changes.remove("status");
        } else {
            result = plain(persistLastActivity(next));
        }
        if (!changes.isEmpty() || wantArchived == null) {
            publishUpdated(id, changes);
        }
        return Map.of("workspace", withMembership(result));
    }

    /**
     * #4205: periodic {@code git.root-maintenance} job — prunes stale worktrees
     * and runs {@code git gc --auto} on active git workspaces (recently active
     * within 30 minutes on normal ticks, all non-archived git workspaces on
     * full sweeps every 10th tick).
     */
    void runGitRootMaintenance(boolean fullSweep) {
        String sql = fullSweep ? "SELECT id, repository_path FROM workspace WHERE archived = 0 AND COALESCE(plain_folder, 0) = 0 AND repository_path IS NOT NULL" : "SELECT id, repository_path FROM workspace WHERE archived = 0 AND COALESCE(plain_folder, 0) = 0 AND repository_path IS NOT NULL AND last_activity >= ?";
        List<Map<String, Object>> rows = fullSweep ? store.tx(db -> store.rows(db, sql)) : store.tx(db -> store.rows(db, sql,
                Ids.iso(Instant.now().minus(Duration.ofMinutes(30)))));
        var seen = new HashSet<String>();
        for (var r : rows) {
            if (!(r.get("repository_path") instanceof String repoPath) || repoPath.isBlank() || !seen.add(repoPath)) {
                continue;
            }
            Path p = Path.of(repoPath);
            if (!Files.isDirectory(p)) {
                continue;
            }
            try {
                var prunePb = new ProcessBuilder("git", "-C", repoPath, "worktree", "prune").redirectErrorStream(true);
                GitCli.applyEnhancedGitPath(prunePb);
                prunePb.start().waitFor(10, TimeUnit.SECONDS);
                var gcPb = new ProcessBuilder("git", "-C", repoPath, "gc", "--auto").redirectErrorStream(true);
                GitCli.applyEnhancedGitPath(gcPb);
                gcPb.start().waitFor(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // Best-effort periodic git maintenance.
            }
        }
    }

    /** Insert {@code key} at its serde position among the update fields. */
    private static void putInOrder(LinkedHashMap<String, Object> changes, String key, Object value) {
        var copy = new LinkedHashMap<>(changes);
        changes.clear();
        for (String[] f : UPDATE_FIELDS) {
            if (f[0].equals(key)) {
                changes.put(key, value);
            } else if (copy.containsKey(f[0])) {
                changes.put(f[0], copy.get(f[0]));
            }
        }
    }
}
