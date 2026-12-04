package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.GitDiff.Delta;
import dev.intentapp.intentd.store.Store;

/**
 * Agent change attribution (§17.3/§17.4, {@code file_tracking} and {@code
 * file_tracking_ops}): every agent file write records which agent changed
 * which file at which git stage ({@code tracked_changes}), its working-tree
 * diff ({@code diffs}) and the line-change aggregates ({@code
 * workspace_metrics} / {@code agent_metrics}). Reads: {@code
 * file-tracking.getChanges}, {@code getAgentLocks}, {@code stage}, {@code
 * unstage}, {@code metrics.getAgentStats}. A changed lock set publishes
 * {@code changes:agent-locks}.
 */
public final class FileTracking {
    static final int MAX_TRACKED_FILES = 1000;
    private static final String ZERO = "0000000000000000000000000000000000000000";

    private final Store store;
    private final EventBus events;
    private final AgentService agents;
    private final Map<String, Map<String, Object>> lastLocks = new ConcurrentHashMap<>();

    public FileTracking(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    public void register(Router router) {
        router.register("file-tracking.getChanges", (p, c) -> getChanges(p));
        router.register("file-tracking.getAgentLocks", (p, c) -> locks(GitService.requireWorkspace(p)));
        router.register("file-tracking.loadCommits", (p, c) -> loadCommits(p));
        router.register("file-tracking.stage", (p, c) -> stageOp(p, false));
        router.register("file-tracking.unstage", (p, c) -> stageOp(p, true));
        router.register("metrics.getAgentStats", (p, c) -> agentStats(GitService.requireStr(p, "agentId")));
    }

    // ---- recording -----------------------------------------------------------------------------

    /**
     * {@code normalize_path}: forward slashes, no leading {@code /} or {@code
     * ./}, no repeats.
     */
    static String normalizePath(String path) {
        if (path == null || path.isEmpty()) {
            return "";
        }
        var out = new StringBuilder();
        boolean prevSlash = false;
        for (char ch : path.replace('\\', '/').toCharArray()) {
            if (ch == '/') {
                if (!prevSlash) {
                    out.append('/');
                }
                prevSlash = true;
            } else {
                out.append(ch);
                prevSlash = false;
            }
        }
        String t = out.toString();
        int a = 0;
        int b = t.length();
        while (a < b && t.charAt(a) == '/') {
            a++;
        }
        while (b > a && t.charAt(b - 1) == '/') {
            b--;
        }
        t = t.substring(a, b);
        return t.startsWith("./") ? t.substring(2) : t;
    }

    private record Summary(long additions, long deletions, String oldBlob,
                           String newBlob) {}

    /**
     * {@code record_agent_file_change}: best-effort; a tracking miss never
     * fails the agent's edit. Runs on its own virtual thread.
     */
    void recordAsync(String ws, String agentId, String sessionId,
                     String relPath, String action) {
        var count = inflight.computeIfAbsent(agentId, k -> new AtomicInteger());
        count.incrementAndGet();
        Thread.ofVirtual().start(() -> {
            try {
                record(ws, agentId, sessionId, relPath, action);
            } catch (RuntimeException e) {
                System.getLogger("intentd.file-tracking").log(Level.WARNING, "file-tracking: record failed: " + e.getMessage());
            } finally {
                count.decrementAndGet();
            }
        });
    }

    /**
     * Recordings still running per agent: an idle auto-commit waits for them
     * (at most 5 s).
     */
    private final Map<String, AtomicInteger> inflight = new ConcurrentHashMap<>();

    private void awaitRecordings(String agentId) {
        var count = inflight.get(agentId);
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (count != null && count.get() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    void record(String ws, String agentId, String sessionId,
                String relPath, String action) {
        if (relPath == null || relPath.isEmpty()) {
            return;
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("is_remote")) {
            return;
        }
        Path worktree = GitService.worktreePath(w);
        if (worktree == null) {
            return;
        }
        String rel = normalizePath(relPath);
        if (rel.isEmpty() || isIgnoredWrite(worktree, rel)) {
            return;
        }
        Summary summary = computeAndStore(worktree, ws, rel);
        String fallback = switch (action == null ? "" : action) {
            case "create" -> "added";
            case "delete" -> "deleted";
            default -> "modified";
        };
        String status = summary == null
                ? fallback
                : summary.oldBlob() == null
                        ? "added"
                        : summary.newBlob() == null ? "deleted" : "modified";
        long[] lines = trackChange(ws, rel, "unstaged", status, agentId, sessionId,
                summary);
        recomputeMetrics(ws);
        // Global usage stats (D5): the attributed lines-changed delta.
        var stats = agents.usageStats();
        if (stats != null && lines != null) {
            stats.recordLinesChanged(ws, agentId, lines[0], lines[1]);
        }
        refreshLocks(ws);
    }

    /**
     * Untracked and git-ignored: never committable, so never recorded
     * (intent#7266).
     */
    static boolean isIgnoredWrite(Path worktree, String rel) {
        var tracked = GitCli.run(worktree, "ls-files", "--error-unmatch", "--", ":(literal)" + rel);
        if (tracked.ok()) {
            return false;
        }
        return GitCli.run(worktree, "check-ignore", "-q", "--", rel).ok();
    }

    /**
     * {@code diffs::compute_and_store}: the file's index-to-worktree diff,
     * persisted.
     */
    private Summary computeAndStore(Path worktree, String ws, String rel) {
        if (!GitCli.run(worktree, "rev-parse", "--git-dir").ok()) {
            return null;
        }
        Delta delta = null;
        for (var d : GitDiff.unstagedDeltas(worktree, Set.of(rel))) {
            if (d.path().equals(rel)) {
                delta = d;
            }
        }
        if (delta == null) {
            return null;
        }
        List<Object> hunks = delta.binary() ? List.of() : GitDiff.hunks(worktree, delta, true);
        long additions = 0;
        long deletions = 0;
        var stored = new ArrayList<Object>();
        for (Object h : hunks) {
            if (!(h instanceof Map<?, ?> hm)) {
                continue;
            }
            var lines = new ArrayList<Object>();
            if (hm.get("lines") instanceof List<?> ls) {
                for (Object l : ls) {
                    if (!(l instanceof Map<?, ?> lm)) {
                        continue;
                    }
                    String type = switch (String.valueOf(lm.get("type"))) {
                        case "Addition" -> "add";
                        case "Deletion" -> "remove";
                        default -> "context";
                    };
                    if (type.equals("add")) {
                        additions++;
                    } else if (type.equals("remove")) {
                        deletions++;
                    }
                    var line = new LinkedHashMap<String, Object>();
                    line.put("type", type);
                    line.put("content", lm.get("content"));
                    line.put("oldLineNumber", lm.get("oldNumber"));
                    line.put("newLineNumber", lm.get("newNumber"));
                    lines.add(line);
                }
            }
            var hunk = new LinkedHashMap<String, Object>();
            hunk.put("oldStart", hm.get("oldStart"));
            hunk.put("oldLines", hm.get("oldLines"));
            hunk.put("newStart", hm.get("newStart"));
            hunk.put("newLines", hm.get("newLines"));
            hunk.put("lines", lines);
            stored.add(hunk);
        }
        String hunksJson = delta.binary() ? "[]" : Json.write(stored);
        String now = Ids.now();
        store.tx(db -> store.exec(db, "INSERT INTO diffs (id, workspace_id, file_path, staged, old_content, new_content, hunks_json, created_at, updated_at) " + "VALUES (?,?,?,0,NULL,NULL,?,?,?) ON CONFLICT(workspace_id, file_path, staged) DO UPDATE SET hunks_json = excluded.hunks_json, updated_at = excluded.updated_at",
                EventBus.uuidV7(), ws, rel, hunksJson, now, now));
        String oldBlob = delta.oldSha();
        String newBlob = delta.newSha();
        if (ZERO.equals(newBlob)) {
            var hash = GitCli.run(worktree, "hash-object", "--", rel);
            newBlob = hash.ok() ? hash.out().strip() : null;
        }
        return new Summary(additions, deletions, oldBlob, newBlob);
    }

    /**
     * {@code track_change}: upsert the (workspace, path, stage, agent) row;
     * returns the line delta over the row and its siblings (clamped at 0).
     */
    long[] trackChange(
            String ws,
            String rel,
            String stage,
            String status,
            String agentId,
            String sessionId,
            Summary s) {
        long additions = s == null ? 0 : s.additions();
        long deletions = s == null ? 0 : s.deletions();
        String now = Ids.now();
        var existing = store.tx(db -> store.rows(db, "SELECT id, additions, deletions FROM tracked_changes WHERE workspace_id = ? AND path = ? AND stage = ? AND agent_id IS ?",
                ws, rel, stage, agentId));
        long ownAdd = 0;
        long ownDel = 0;
        if (!existing.isEmpty()) {
            var r = existing.getFirst();
            ownAdd = (Long) r.get("additions");
            ownDel = (Long) r.get("deletions");
            store.tx(
                    db -> store.exec(
                            db,
                            "UPDATE tracked_changes SET status = ?, agent_id = ?, session_id = ?, turn = NULL, commit_hash = NULL, old_blob_sha = ?, new_blob_sha = ?, " + "additions = ?, deletions = ?, updated_at = ? WHERE id = ?",
                            status,
                            agentId,
                            sessionId,
                            s == null ? null : s.oldBlob(),
                            s == null ? null : s.newBlob(),
                            additions,
                            deletions,
                            now,
                            r.get("id")));
        } else {
            store.tx(
                    db -> store.exec(
                            db,
                            "INSERT INTO tracked_changes (id, workspace_id, path, stage, status, agent_id, session_id, turn, commit_hash, old_blob_sha, new_blob_sha, " + "additions, deletions, created_at, updated_at) VALUES (?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?)",
                            EventBus.uuidV7(),
                            ws,
                            rel,
                            stage,
                            status,
                            agentId,
                            sessionId,
                            s == null ? null : s.oldBlob(),
                            s == null ? null : s.newBlob(),
                            additions,
                            deletions,
                            now,
                            now));
        }
        if (additions <= ownAdd && deletions <= ownDel) {
            return new long[] {0, 0};
        }
        var sib = store.tx(db -> store.rows(db, "SELECT COALESCE(MAX(additions), 0) AS a, COALESCE(MAX(deletions), 0) AS d FROM tracked_changes " + "WHERE workspace_id = ? AND path = ? AND stage = ? AND agent_id IS NOT ?",
                ws, rel, stage, agentId))
                       .getFirst();
        long baseAdd = Math.max(ownAdd, (Long) sib.get("a"));
        long baseDel = Math.max(ownDel, (Long) sib.get("d"));
        return new long[] {Math.max(0, additions - baseAdd), Math.max(0, deletions - baseDel)};
    }

    /** {@code metrics::recompute}: the per-workspace and per-agent line totals. */
    void recomputeMetrics(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT path, stage, agent_id, additions, deletions FROM tracked_changes WHERE workspace_id = ?", ws));
        String now = Ids.now();
        if (rows.isEmpty()) {
            store.tx(db -> {
                store.exec(db, "DELETE FROM workspace_metrics WHERE workspace_id = ?", ws);
                store.exec(db, "DELETE FROM agent_metrics WHERE workspace_id = ?", ws);
                return null;
            });
            return;
        }
        var perPathStage = new HashMap<String, long[]>();
        var paths = new HashSet<String>();
        var byAgent = new TreeMap<String, Object[]>();
        for (var r : rows) {
            String path = (String) r.get("path");
            long a = (Long) r.get("additions");
            long d = (Long) r.get("deletions");
            var slot = perPathStage.computeIfAbsent(path + "\0" + r.get("stage"), k -> new long[2]);
            slot[0] = Math.max(slot[0], a);
            slot[1] = Math.max(slot[1], d);
            paths.add(path);
            if (r.get("agent_id") instanceof String agent && !agent.isEmpty()) {
                var acc = byAgent.computeIfAbsent(agent,
                        k -> new Object[] {0L, 0L, new HashSet<String>()});
                acc[0] = (Long) acc[0] + a;
                acc[1] = (Long) acc[1] + d;
                @SuppressWarnings("unchecked")
                var set = (Set<String>) acc[2];
                set.add(path);
            }
        }
        long wsAdd = 0;
        long wsDel = 0;
        for (long[] v : perPathStage.values()) {
            wsAdd += v[0];
            wsDel += v[1];
        }
        long fAdd = wsAdd;
        long fDel = wsDel;
        store.tx(db -> {
            store.exec(db, "INSERT INTO workspace_metrics (workspace_id, additions, deletions, files_changed, updated_at) VALUES (?,?,?,?,?) " + "ON CONFLICT(workspace_id) DO UPDATE SET additions = excluded.additions, deletions = excluded.deletions, files_changed = excluded.files_changed, updated_at = excluded.updated_at",
                    ws, fAdd, fDel, (long) paths.size(), now);
            store.exec(db, "DELETE FROM agent_metrics WHERE workspace_id = ?", ws);
            for (var e : byAgent.entrySet()) {
                @SuppressWarnings("unchecked")
                var set = (Set<String>) e.getValue()[2];
                store.exec(db, "INSERT INTO agent_metrics (agent_id, workspace_id, additions, deletions, files_changed, updated_at) VALUES (?,?,?,?,?,?)",
                        e.getKey(), ws, e.getValue()[0], e.getValue()[1], (long) set.size(), now);
            }
            return null;
        });
    }

    /**
     * {@code metrics_get_agent_stats}: the agent's totals over every workspace,
     * or null.
     */
    private Object agentStats(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT additions, deletions, files_changed FROM agent_metrics WHERE agent_id = ?", agentId));
        if (rows.isEmpty()) {
            return Router.JSON_NULL;
        }
        long a = 0;
        long d = 0;
        long f = 0;
        for (var r : rows) {
            a += (Long) r.get("additions");
            d += (Long) r.get("deletions");
            f += (Long) r.get("files_changed");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("additions", a);
        out.put("deletions", d);
        out.put("filesChanged", f);
        return out;
    }

    // ---- auto-commit on idle (auto_commit.rs) -------------------------------------------------

    static final int SUBJECT_MAX_CHARS = 72;
    static final String DEFAULT_SUBJECT = "Agent changes";

    // ---- stale-row sweep (tracked_changes_sweep.rs, intent#7266) ----------------------------------

    static final long SWEEP_INITIAL_DELAY_MS = 120_000;
    static final long SWEEP_INTERVAL_MS = 30 * 60_000;

    /** Rows judged clean by the previous pass: (id, updated_at). */
    private Set<String> previouslyClean = new HashSet<>();

    /**
     * {@code spawn_tracked_changes_sweep}: a working-stage row whose path git
     * reports clean on two consecutive passes (same updated_at) is deleted.
     */
    public void startSweep() {
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(SWEEP_INITIAL_DELAY_MS);
                while (true) {
                    try {
                        sweepOnce();
                    } catch (RuntimeException e) {
                        // a failed pass deletes nothing
                    }
                    Thread.sleep(SWEEP_INTERVAL_MS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    synchronized int sweepOnce() {
        var clean = new HashSet<String>();
        int deleted = 0;
        var byWorkspace = new TreeMap<String, List<Map<String, Object>>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id, workspace_id, path, stage, updated_at FROM tracked_changes WHERE stage IN ('unstaged', 'staged')"))) {
            byWorkspace.computeIfAbsent((String) r.get("workspace_id"), k -> new ArrayList<>()).add(r);
        }
        for (var e : byWorkspace.entrySet()) {
            var w = store.tx(db -> store.findWorkspace(db, e.getKey())).orElse(null);
            Path worktree = w == null || w.flag("is_remote")
                    ? null
                    : GitService.worktreePath(w);
            if (worktree == null || !Files.isDirectory(worktree)) {
                continue;
            }
            var st = GitCli.run(worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all");
            if (!st.ok()) {
                continue;
            }
            var dirty = new HashSet<String>(GitService.changedPaths(worktree));
            for (var r : e.getValue()) {
                String path = normalizePath((String) r.get("path"));
                if (dirty.contains(path)) {
                    continue;
                }
                String key = r.get("id") + "\0" + r.get("updated_at");
                if (previouslyClean.contains(key)) {
                    deleted += store.tx(db -> store.exec(db, "DELETE FROM tracked_changes WHERE id = ? AND updated_at = ? AND stage IN ('unstaged', 'staged')",
                            r.get("id"), r.get("updated_at")));
                } else {
                    clean.add(key);
                }
            }
            if (deleted > 0) {
                recomputeMetrics(e.getKey());
            }
        }
        previouslyClean = clean;
        return deleted;
    }

    static final List<String> LOCK_EVENTS = List.of(
            "agent:started",
            "agent:idle",
            "agent:status-changed",
            "agent:completed",
            "agent:failed",
            "agent:deleted",
            "agent:retired",
            "agent:restored",
            "task:status-changed",
            "workspace:updated",
            "changes:git-status",
            "changes:metrics-changed");
    private final Set<String> lockRefreshPending = ConcurrentHashMap.newKeySet();

    /**
     * {@code spawn_agent_locks_loop}: agent, task and auto-commit changes
     * recompute the workspace's locks (500 ms batches) and publish a moved set.
     */
    public void startLocksLoop() {
        events.listen(event -> {
            if (!(event.get("type") instanceof String type) || !LOCK_EVENTS.contains(type) || !(event.get("workspaceId") instanceof String ws)) {
                return;
            }
            if (type.equals("workspace:updated") && !(event.get("data") instanceof Map<?, ?> d && d.get("changes") instanceof Map<?, ?> ch && ch.containsKey("autoCommitEnabled"))) {
                return;
            }
            if (!lockRefreshPending.add(ws)) {
                return;
            }
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                lockRefreshPending.remove(ws);
                try {
                    if (!lastLocks.containsKey(ws) && store.tx(db -> store.rows(db, "SELECT 1 FROM tracked_changes WHERE workspace_id = ? LIMIT 1", ws)).isEmpty()) {
                        return;
                    }
                    refreshLocks(ws);
                } catch (RuntimeException e) {
                    // locks are a UI guard: never worth failing over
                }
            });
        });
    }

    /**
     * {@code spawn_auto_commit_loop}: every normally finished idle commits the
     * agent's attributed paths.
     */
    public void startAutoCommit(Router router) {
        events.listen(event -> {
            if (!"agent:idle".equals(event.get("type")) || !(event.get("data") instanceof Map<?, ?> data) || !(data.get("agentId") instanceof String agentId)) {
                return;
            }
            Object reason = data.get("finishReason");
            if (!List.of("end_turn", "max_tokens", "max_turn_requests", "stream_complete").contains(reason)) {
                return;
            }
            Thread.ofVirtual().start(() -> {
                try {
                    autoCommit(router, agentId);
                } catch (RuntimeException e) {
                    System.getLogger("intentd.auto-commit").log(Level.WARNING, "auto-commit failed: " + e.getMessage());
                }
            });
        });
    }

    static String normalizeSubject(String raw) {
        String collapsed = String.join(" ", raw.strip().split("\\s+"));
        return collapsed.codePointCount(0, collapsed.length()) <= SUBJECT_MAX_CHARS ? collapsed : collapsed.substring(0, collapsed.offsetByCodePoints(0, SUBJECT_MAX_CHARS));
    }

    private void autoCommit(Router router, String agentId) {
        awaitRecordings(agentId);
        var s = agents.load(agentId);
        if (s == null || s.skipAutoCommit) {
            return;
        }
        var w = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElse(null);
        if (w == null
                || w.flag("plain_folder")
                || GitService.worktreePath(w) == null
                || !Files.isDirectory(GitService.worktreePath(w))) {
            return;
        }
        String subject = generateMessage(GitService.worktreePath(w), s);
        if (subject == null && s.taskNoteId != null) {
            var note = store.tx(db -> store.findNote(db, s.workspaceId, s.taskNoteId));
            if (note.isPresent() && !note.get()
                    .title()
                    .strip()
                    .isEmpty()) {
                subject = normalizeSubject(note.get().title());
            }
        }
        if (subject == null && s.nameExplicitlySet && !s.name.strip().isEmpty()) {
            subject = normalizeSubject(s.name);
        }
        if (subject == null) {
            subject = DEFAULT_SUBJECT;
        }
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", s.workspaceId);
        p.put("message", subject);
        try {
            ScopedValue.where(GitService.LINKED_NOTE, s.taskNoteId == null ? "" : s.taskNoteId).call(() -> CallerAgent.runAs(agentId, () -> router.call("git.agentCommit", p, null)));
        } catch (RpcException e) {
            // auto-commit disabled, nothing attributed, a clean tree or a pending merge: skipped
        }
    }

    static final int DIFF_CAP_BYTES = 64 * 1024;
    static final int AGENTS_MD_CAP_BYTES = 8 * 1024;
    static final int RECENT_COMMITS_LIMIT = 10;
    static final long GENERATION_TIMEOUT_MS = 60_000;
    static final long GENERATION_COOLDOWN_MS = 10 * 60 * 1000;

    /** Workspaces whose last generation timed out ({@code auto_commit_cooldowns}). */
    private final Map<String, Long> cooldowns = new ConcurrentHashMap<>();

    private static long cooldownMs() {
        String env = System.getenv("INTENTD_AUTO_COMMIT_COOLDOWN_MS");
        if (env != null) {
            try {
                return Long.parseUnsignedLong(env);
            } catch (NumberFormatException ignored) {
                // default
            }
        }
        return GENERATION_COOLDOWN_MS;
    }

    /**
     * {@code generate_auto_commit_message}: a model-written message through
     * {@code agent.completeOnce} (type "commit"), or null (no runner, no
     * unstaged diff, cool-down, failure or an unparseable reply).
     */
    String generateMessage(Path worktree, Session s) {
        var runner = agents.completeOnce;
        if (runner == null || worktree == null) {
            return null;
        }
        Long timedOutAt = cooldowns.get(s.workspaceId);
        if (timedOutAt != null) {
            if (System.currentTimeMillis() - timedOutAt < cooldownMs()) {
                return null;
            }
            cooldowns.remove(s.workspaceId);
        }
        var diff = GitCli.run(worktree, "diff", "--numstat", "-z", "--no-renames");
        if (!diff.ok() || diff.out().isEmpty()) {
            return null;
        }
        var text = new StringBuilder();
        for (String rec : diff.out().split("\0")) {
            String[] parts = rec.split("\t", 3);
            if (parts.length < 3) {
                continue;
            }
            String line = parts[2]
                    + " | +"
                    + (parts[0].equals("-") ? "0" : parts[0])
                    + " -"
                    + (parts[1].equals("-") ? "0" : parts[1])
                    + "\n";
            if (text.length() + line.length() > DIFF_CAP_BYTES) {
                text.append("... (diff truncated)\n");
                break;
            }
            text.append(line);
        }
        if (text.isEmpty()) {
            return null;
        }
        var recent = GitHistory.history(worktree, RECENT_COMMITS_LIMIT, "--first-parent", "HEAD");
        String agentsMd = null;
        Path md = worktree.resolve("AGENTS.md");
        if (Files.exists(md)) {
            try {
                String content = Files.readString(md);
                byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
                if (bytes.length > AGENTS_MD_CAP_BYTES) {
                    int end = AGENTS_MD_CAP_BYTES;
                    while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
                        end--;
                    }
                    content = new String(bytes, 0, end, StandardCharsets.UTF_8) + "... (truncated)";
                }
                agentsMd = content;
            } catch (IOException | RuntimeException ignored) {
                // unreadable: no conventions section
            }
        }
        String taskTitle = null;
        if (s.taskNoteId != null) {
            var note = store.tx(db -> store.findNote(db, s.workspaceId, s.taskNoteId));
            taskTitle = note.map(n -> n.title()).orElse(null);
        }
        var parts = new ArrayList<String>();
        parts.add("# Uncommitted Changes\n\n```\n" + text + "\n```");
        if (!recent.isEmpty()) {
            var lines = new ArrayList<String>();
            recent.forEach(c -> lines.add("- " + c.message()));
            parts.add("\n# Recent Commit Messages (for style reference)\n\n" + String.join("\n", lines));
        }
        if (agentsMd != null) {
            parts.add("\n# Repository Conventions (AGENTS.md)\n\n" + agentsMd);
        }
        parts.add(taskTitle != null ? "\n# Task Context\n\nTask: " + taskTitle + "\nAgent: " + s.name : "\n# Agent\n\nAgent: " + s.name);
        String system = Instructions.withCommon(Instructions.forHarness(s.harnessVersion), "commit-message",
                k -> true, false);
        try {
            var reply = runner.completeOnce(String.join("\n", parts), system, null, "commit", s.workspaceId,
                    GENERATION_TIMEOUT_MS, null);
            return reply.get("text") instanceof String t ? parseCommitMessageJson(t) : null;
        } catch (RpcException e) {
            String detail = e.detail();
            if (detail != null && detail.contains("timed out") && cooldownMs() > 0) {
                cooldowns.put(s.workspaceId, System.currentTimeMillis());
            }
            return null;
        }
    }

    /**
     * {@code parse_commit_message_json}: the first JSON object with a non-empty
     * subject.
     */
    static String parseCommitMessageJson(String output) {
        for (int i = output.indexOf('{');
             i >= 0;
             i = output.indexOf('{', i + 1)) {
            Object v;
            try {
                v = Json.parsePrefix(output.substring(i));
            } catch (RuntimeException e) {
                continue;
            }
            if (!(v instanceof Map<?, ?> m) || !(m.get("subject") instanceof String subject)) {
                continue;
            }
            if (m.get("body") != null && !(m.get("body") instanceof String)) {
                continue;
            }
            subject = SkillService.rustTrim(subject);
            if (subject.isEmpty()) {
                continue;
            }
            String body = m.get("body") instanceof String b ? SkillService.rustTrim(b) : "";
            return body.isEmpty() ? subject : subject + "\n\n" + body;
        }
        return null;
    }

    // ---- reads ---------------------------------------------------------------------------------

    static long isoToMillis(String iso) {
        try {
            return Instant.parse(iso).toEpochMilli();
        } catch (RuntimeException e) {
            return 0;
        }
    }

    private Path worktreeOf(String ws) {
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        return w == null ? null : GitService.worktreePath(w);
    }

    /** {@code file_tracking_get_changes}. */
    private Map<String, Object> getChanges(Params p) {
        String ws = GitService.requireWorkspace(p);
        Map<?, ?> filter = p.raw().get("filter") instanceof Map<?, ?> m ? m : Map.of();
        List<String> stages = null;
        if (filter.get("stage") instanceof String st && !st.isEmpty()) {
            stages = List.of(st);
        } else if (filter.get("stage") instanceof List<?> l) {
            var s = new ArrayList<String>();
            l.forEach(x -> {
                if (x instanceof String str) {
                    s.add(str);
                }
            });
            stages = s.isEmpty() ? null : s;
        }
        String agentFilter = filter.get("agentId") instanceof String a && !a.isEmpty()
                ? a
                : null;
        String pattern = filter.get("filePattern") instanceof String fp && !fp.isEmpty()
                ? fp
                : null;
        Path worktree = worktreeOf(ws);
        var rows = new ArrayList<>(store.tx(db -> store.rows(db, "SELECT * FROM tracked_changes WHERE workspace_id = ? ORDER BY created_at, id", ws)));
        int total = rows.size();
        boolean truncated = total > MAX_TRACKED_FILES;
        if (truncated) {
            rows.sort((x, y) -> Long.compare(isoToMillis((String) y.get("updated_at")), isoToMillis((String) x.get("updated_at"))));
            rows = new ArrayList<>(rows.subList(0, MAX_TRACKED_FILES));
        }
        var changes = new ArrayList<Object>();
        for (var r : rows) {
            String path = (String) r.get("path");
            String file = worktree == null ? path : worktree.resolve(path).toString();
            if (stages != null && !stages.contains(r.get("stage"))) {
                continue;
            }
            if (agentFilter != null && !agentFilter.equals(r.get("agent_id"))) {
                continue;
            }
            if (pattern != null && !file.contains(pattern)) {
                continue;
            }
            long ts = isoToMillis((String) r.get("updated_at"));
            var attribution = new LinkedHashMap<String, Object>();
            if (r.get("agent_id") instanceof String agent) {
                var a = new LinkedHashMap<String, Object>();
                a.put("agentId", agent);
                a.put("agentName", "");
                a.put("sessionId", r.get("session_id") == null ? "" : r.get("session_id"));
                a.put("turnNumber", r.get("turn") == null ? 0L : r.get("turn"));
                a.put("timestamp", ts);
                attribution.put("agent", a);
            }
            attribution.put("timestamp", ts);
            var stats = new LinkedHashMap<String, Object>();
            stats.put("additions", r.get("additions"));
            stats.put("deletions", r.get("deletions"));
            var c = new LinkedHashMap<String, Object>();
            c.put("id", r.get("id"));
            c.put("file", file);
            c.put("relativePath", path);
            c.put("stage", r.get("stage"));
            c.put("status", r.get("status"));
            c.put("stats", stats);
            c.put("attribution", attribution);
            changes.add(c);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("changes", changes);
        out.put("truncated", truncated);
        out.put("totalCount", (long) total);
        return out;
    }

    /** {@code file_tracking_stage} / {@code unstage}: git, then the rows' stage. */
    private Map<String, Object> stageOp(Params p, boolean unstage) {
        String ws = GitService.requireWorkspace(p);
        if (!p.raw().containsKey("paths")) {
            throw RpcException.invalidParams("Missing required parameter: paths");
        }
        var w = store.tx(db -> store.findWorkspace(db, ws));
        if (w.isPresent() && "Retired".equals(w.get().str("status"))) {
            throw WorkspaceService.retired(ws);
        }
        var list = new ArrayList<String>();
        Object raw = p.raw().get("paths");
        if (raw instanceof List<?> items) {
            items.forEach(x -> {
                if (x instanceof String s && !s.strip().isEmpty()) {
                    list.add(s.strip());
                }
            });
        } else if (raw instanceof String s) {
            for (String part : s.split(",")) {
                if (!part.strip().isEmpty()) {
                    list.add(part.strip());
                }
            }
        }
        if (list.isEmpty()) {
            throw RpcException.internal("No file paths provided. Please specify at least one file path.");
        }
        String what = unstage ? "Failed to unstage files" : "Failed to stage files";
        if (w.isEmpty()) {
            throw RpcException.internal(what + ": not found: workspace " + ws);
        }
        Path worktree = GitService.worktreePath(w.get());
        if (worktree == null) {
            throw RpcException.internal(what + ": workspace has no worktree");
        }
        if (unstage) {
            GitStage.unstage(worktree, list);
        } else {
            GitStage.stage(worktree, list);
        }
        String from = unstage ? "staged" : "unstaged";
        String to = unstage ? "unstaged" : "staged";
        for (String rawPath : list) {
            Path pp = Path.of(rawPath);
            String rel = pp.isAbsolute() && pp.startsWith(worktree)
                    ? worktree.relativize(pp).toString()
                    : rawPath;
            String key = normalizePath(rel);
            store.tx(db -> store.exec(db, "UPDATE tracked_changes SET stage = ?, updated_at = ? WHERE workspace_id = ? AND path = ? AND stage = ?",
                    to, Ids.now(), ws, key, from));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        return out;
    }

    // ---- commits -------------------------------------------------------------------------------

    /**
     * {@code resolve_workspace_boundary}: merge-base with the base ref, else an
     * ancestor base commit.
     */
    static String resolveBoundary(Path worktree, String baseRef, String baseCommitSha) {
        if (GitCli.commitOf(worktree, "HEAD") == null) {
            return null;
        }
        if (baseRef != null && !baseRef.isEmpty()) {
            for (String ref : List.of("origin/" + baseRef, baseRef)) {
                if (GitCli.commitOf(worktree, ref) != null) {
                    var mb = GitCli.run(worktree, "merge-base", "HEAD", ref);
                    if (mb.ok() && !mb.out().isBlank()) {
                        return mb.out().strip();
                    }
                }
            }
        }
        if (baseCommitSha != null && !baseCommitSha.isEmpty()) {
            String full = GitCli.commitOf(worktree, baseCommitSha);
            if (full != null && GitCli.run(worktree, "merge-base", "--is-ancestor", full, "HEAD").ok()) {
                return full;
            }
        }
        return null;
    }

    /**
     * {@code file_tracking_load_commits}: the workspace's commits since its
     * boundary, paged.
     */
    private Map<String, Object> loadCommits(Params p) {
        String ws = GitService.requireWorkspace(p);
        Long rawLimit = p.raw().get("limit") instanceof Long l
                ? l
                : p.raw().get("limit") instanceof Double d ? (long) (double) d : null;
        int limit = Pagination.clampLimit(rawLimit);
        long skip = GitService.parseOffset(p.raw().get("nextToken") instanceof String t ? t : null);
        boolean includeOlder = Boolean.TRUE.equals(p.raw().get("includeOlder"));
        var empty = new LinkedHashMap<String, Object>();
        empty.put("commits", new ArrayList<Object>());
        empty.put("nextToken", null);
        empty.put("boundarySha", null);
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("is_remote")) {
            return empty;
        }
        Path worktree = GitService.worktreePath(w);
        if (worktree == null || !Files.exists(worktree.resolve(".git"))) {
            return empty;
        }
        String baseRef = w.str("base_ref");
        String baseCommit = w.str("base_commit_sha");
        String boundary = resolveBoundary(worktree, baseRef, baseCommit);
        if ((baseRef != null || baseCommit != null) && boundary == null) {
            return empty;
        }
        long pageEnd = skip + limit;
        var commits = GitHistory.historyBounded(worktree, boundary, pageEnd + 1, includeOlder);
        String upstream = GitCli.commitOf(worktree, "@{upstream}");
        boolean chainPushed = false;
        var values = new ArrayList<Object>();
        for (int i = 0;
             i < commits.size() && i < pageEnd;
             i++) {
            var c = commits.get(i);
            if (upstream != null && !chainPushed) {
                chainPushed = c.hash().equals(upstream) || GitCli.run(worktree, "merge-base", "--is-ancestor", c.hash(), upstream).ok();
            }
            if (i < skip) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("hash", c.hash());
            m.put("message", c.message());
            m.put("author", c.author());
            m.put("date", c.date());
            m.put("isPushed", upstream != null && chainPushed);
            if (c.agentId() != null) {
                m.put("agentId", c.agentId());
            }
            if (c.linkedNoteId() != null) {
                m.put("linkedNoteId", c.linkedNoteId());
            }
            values.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("commits", values);
        out.put("nextToken", commits.size() > pageEnd ? GitService.offsetToken(pageEnd) : null);
        out.put("boundarySha", boundary);
        return out;
    }

    // ---- agent locks ---------------------------------------------------------------------------

    /**
     * {@code compute_agent_locks}: working-stage paths of agents still at work,
     * when auto-commit is on.
     */
    Map<String, Object> locks(String ws) {
        boolean autoCommit = agents.git == null || agents.git.effectiveAutoCommit(ws);
        var locked = new TreeSet<String>();
        var paths = new TreeSet<String>();
        if (autoCommit) {
            var byAgent = new TreeMap<String, Set<String>>();
            for (var r : store.tx(db -> store.rows(db, "SELECT path, stage, agent_id FROM tracked_changes WHERE workspace_id = ? AND stage IN ('unstaged', 'staged') AND agent_id IS NOT NULL", ws))) {
                byAgent.computeIfAbsent((String) r.get("agent_id"), k -> new TreeSet<>()).add((String) r.get("path"));
            }
            Set<String> lockable = null;
            Path worktree = worktreeOf(ws);
            if (worktree != null && !byAgent.isEmpty()) {
                var status = GitCli.run(worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all");
                if (status.ok()) {
                    lockable = new HashSet<>();
                    String[] parts = status.out().split("\0", -1);
                    for (int i = 0; i < parts.length; i++) {
                        String e = parts[i];
                        if (e.length() < 4) {
                            continue;
                        }
                        lockable.add(e.substring(3));
                        if (e.charAt(0) == 'R' || e.charAt(0) == 'C') {
                            i++;
                        }
                    }
                }
            }
            for (var e : byAgent.entrySet()) {
                if (!activelyWorking(e.getKey())) {
                    continue;
                }
                var mine = new TreeSet<>(e.getValue());
                if (lockable != null) {
                    mine.retainAll(lockable);
                }
                if (!mine.isEmpty()) {
                    locked.add(e.getKey());
                    paths.addAll(mine);
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("autoCommitEnabled", autoCommit);
        out.put("lockedAgentIds", new ArrayList<Object>(locked));
        out.put("lockedFilePaths", new ArrayList<Object>(paths));
        return out;
    }

    /** {@code is_actively_working}: a running turn, or an open linked task. */
    private boolean activelyWorking(String agentId) {
        var s = agents.load(agentId);
        if (s == null || s.retiredAt != null || "deleted".equals(s.status)) {
            return false;
        }
        if (agents.runtime.isBusy(agentId)) {
            return true;
        }
        if (s.taskNoteId == null) {
            return false;
        }
        var note = store.tx(db -> store.findNote(db, s.workspaceId, s.taskNoteId));
        TaskMeta task = note.map(n -> TaskMeta.parse(n.taskJson())).orElse(null);
        return task != null && !List.of("complete", "cancelled").contains(task.status());
    }

    /**
     * {@code refresh_agent_locks}: publish {@code changes:agent-locks} when the
     * snapshot moved.
     */
    void refreshLocks(String ws) {
        var snap = locks(ws);
        var prev = lastLocks.put(ws, snap);
        if (snap.equals(prev)) {
            return;
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("plain_folder")) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.putAll(snap);
        events.publish("changes:agent-locks", ws, data);
    }
}
