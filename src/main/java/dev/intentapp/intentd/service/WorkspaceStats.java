package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.stream.Stream;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code workspace.localChanges} (unpushed and uncommitted work per
 * repository root) and {@code workspace.diskUsage} (the workspace folder's
 * allocated bytes, refreshed in the background with a 60-second cache).
 */
public final class WorkspaceStats {
    static final long MAX_UNPUSHED_COUNT = 1000;
    static final long DISK_USAGE_TTL_MS = 60_000;

    private final Store store;
    private final ConcurrentHashMap<Path, Object[]> diskCache = new ConcurrentHashMap<>();
    private final Set<Path> inFlight = ConcurrentHashMap.newKeySet();
    private final Semaphore walks = new Semaphore(1);

    public WorkspaceStats(Store store) {
        this.store = store;
    }

    public void register(Router router) {
        router.register("workspace.localChanges", (p, c) -> localChanges(workspaceId(p)));
        router.register("workspace.diskUsage", (p, c) -> diskUsage(workspaceId(p)));
    }

    private static String workspaceId(Params p) {
        if (p.raw().get("workspaceId") instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private WorkspaceRow row(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
    }

    // ---- local changes -------------------------------------------------------------------------

    /** {@code workspace_local_changes_op}. */
    Map<String, Object> localChanges(String id) {
        WorkspaceRow w = row(id);
        var roots = new ArrayList<Map<String, Object>>();
        if (!w.flag("is_remote") && !w.flag("skip_worktree")) {
            Path primary = GitService.worktreePath(w);
            if (primary != null && Files.exists(primary.resolve(".git"))) {
                roots.add(compute("primary", null, primary));
            }
        }
        var secondary = store.tx(db -> store.rows(db, "SELECT id, path FROM workspace_git_root WHERE workspace_id = ? ORDER BY created_at, id", id));
        for (var r : secondary) {
            roots.add(compute("secondary", (String) r.get("id"), Path.of((String) r.get("path"))));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("roots", roots);
        out.put("hasUnpushedCommits",
                roots.stream().anyMatch(r -> r.get("unpushedCount") instanceof Long n && n > 0));
        out.put("hasUncommittedChanges",
                roots.stream().anyMatch(r -> r.get("uncommittedCount") instanceof Long n && n > 0));
        return out;
    }

    /** {@code LocalChangesRow::compute} over {@code intent_git::local_changes}. */
    static Map<String, Object> compute(String kind, String gitRootId, Path path) {
        var row = new LinkedHashMap<String, Object>();
        row.put("kind", kind);
        if (gitRootId != null) {
            row.put("gitRootId", gitRootId);
        }
        row.put("path", path.toString());
        var top = GitCli.run(path, "rev-parse", "--git-dir");
        if (!top.ok()) {
            row.put("hasRemoteRefs", false);
            row.put("unpushedCount", 0L);
            row.put("uncommittedCount", 0L);
            row.put("error", "could not find repository at '" + path + "'; class=Repository (6); code=NotFound (-3)");
            return row;
        }
        var branch = GitCli.run(path, "symbolic-ref", "--short", "-q", "HEAD");
        boolean hasHead = GitCli.run(path, "rev-parse", "--verify", "-q", "HEAD").ok();
        if (branch.ok() && !branch.out().isBlank() && hasHead) {
            row.put("branch", branch.out().strip());
        }
        var remotes = GitCli.run(path, "for-each-ref", "--count=1", "--format=%(refname)", "refs/remotes");
        row.put("hasRemoteRefs", remotes.ok() && !remotes.out().isBlank());
        long unpushed = 0;
        if (hasHead) {
            var count = GitCli.run(path, "rev-list", "--count", "--max-count=" + MAX_UNPUSHED_COUNT, "HEAD",
                    "--not", "--remotes");
            if (count.ok()) {
                try {
                    unpushed = Math.min(MAX_UNPUSHED_COUNT, Long.parseLong(count.out().strip()));
                } catch (NumberFormatException ignored) {
                    // zero
                }
            }
        }
        row.put("unpushedCount", unpushed);
        var status = GitCli.run(path, "status", "--porcelain=v1", "-z", "--untracked-files=all");
        var paths = new HashSet<String>();
        if (status.ok()) {
            String[] parts = status.out().split("\0", -1);
            for (int i = 0; i < parts.length; i++) {
                String e = parts[i];
                if (e.length() < 4) {
                    continue;
                }
                paths.add(e.substring(3));
                if (e.charAt(0) == 'R' || e.charAt(0) == 'C') {
                    i++;
                }
            }
        }
        row.put("uncommittedCount", (long) paths.size());
        return row;
    }

    // ---- disk usage ----------------------------------------------------------------------------

    /**
     * {@code disk_usage_dir}: the workspace's own folder ({@code <root>/<id>}),
     * if any.
     */
    private Path diskUsageDir(WorkspaceRow w) {
        if (w.flag("is_remote") || w.flag("skip_worktree") || WorkspaceService.CHIEF_ID.equals(w.id())) {
            return null;
        }
        String wt = w.str("worktree_path");
        if (wt != null && !wt.isEmpty()) {
            Path parent = Path.of(wt).getParent();
            if (parent != null && parent.getFileName() != null && parent.getFileName()
                    .toString()
                    .equals(w.id())) {
                return parent;
            }
        }
        return WorkspaceService.defaultWorkspacesRoot().resolve(w.id());
    }

    /** {@code workspace_disk_usage_op}. */
    Map<String, Object> diskUsage(String id) {
        var out = new LinkedHashMap<String, Object>();
        if (WorkspaceService.CHIEF_ID.equals(id)) {
            out.put("refreshing", false);
            return out;
        }
        Path dir = diskUsageDir(row(id));
        if (dir == null || !Files.isDirectory(dir)) {
            out.put("refreshing", false);
            return out;
        }
        Object[] cached = diskCache.get(dir);
        boolean fresh = cached != null && System.currentTimeMillis() - (long) cached[1] < DISK_USAGE_TTL_MS;
        if (!fresh && inFlight.add(dir)) {
            Thread.ofVirtual().start(() -> {
                try {
                    walks.acquire();
                    try {
                        diskCache.put(dir, new Object[] {computeDirUsage(dir), System.currentTimeMillis()});
                    } finally {
                        walks.release();
                    }
                } catch (InterruptedException | IOException | RuntimeException e) {
                    // keep the last good value
                } finally {
                    inFlight.remove(dir);
                }
            });
        }
        out.put("refreshing", !fresh);
        if (cached != null) {
            out.put("diskUsage", cached[0]);
        }
        return out;
    }

    /**
     * {@code compute_dir_usage}: allocated bytes per top-level entry, loose
     * files as "other".
     */
    static Map<String, Object> computeDirUsage(Path root) throws IOException {
        var buckets = new ArrayList<Object[]>();
        long otherBytes = 0;
        long otherFiles = 0;
        var loose = new ArrayList<Path>();
        try (Stream<Path> entries = Files.list(root)) {
            for (Path e : entries.toList()) {
                if (Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                    buckets.add(new Object[] {e.getFileName().toString(), e});
                } else {
                    loose.add(e);
                }
            }
        }
        var out = new ArrayList<Map<String, Object>>();
        var tallies = new ArrayList<Object[]>();
        for (Object[] b : buckets) {
            long[] t = tally((Path) b[1]);
            tallies.add(new Object[] {b[0], t[0], t[1]});
        }
        if (!loose.isEmpty()) {
            long[] t = tallyPaths(loose);
            otherBytes = t[0];
            otherFiles = t[1];
        }
        if (otherBytes > 0 || otherFiles > 0) {
            tallies.add(new Object[] {"other", otherBytes, otherFiles});
        }
        tallies.sort((a, b) -> {
            int c = Long.compare((long) b[1], (long) a[1]);
            return c != 0 ? c : ((String) a[0]).compareTo((String) b[0]);
        });
        long bytes = 0;
        long files = 0;
        for (Object[] t : tallies) {
            var m = new LinkedHashMap<String, Object>();
            m.put("name", t[0]);
            m.put("bytes", t[1]);
            m.put("fileCount", t[2]);
            out.add(m);
            bytes += (long) t[1];
            files += (long) t[2];
        }
        var usage = new LinkedHashMap<String, Object>();
        usage.put("bytes", bytes);
        usage.put("fileCount", files);
        usage.put("computedAt", Ids.now());
        usage.put("breakdown", out);
        return usage;
    }

    private static long[] tally(Path dir) {
        return tallyPaths(List.of(dir));
    }

    /**
     * Allocated bytes ({@code du -s -B1}, hard links once) and regular files
     * under {@code paths}.
     */
    private static long[] tallyPaths(List<Path> paths) {
        var args = new ArrayList<String>(List.of("du", "-s", "-c", "-B1"));
        paths.forEach(p -> args.add(p.toString()));
        long bytes = 0;
        try {
            var proc = new ProcessBuilder(args)
                    .redirectErrorStream(false)
                    .start();
            String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            proc.waitFor();
            for (String line : out.split("\n")) {
                if (line.endsWith("\ttotal")) {
                    bytes = Long.parseLong(line.substring(0, line.indexOf('\t')).strip());
                }
            }
        } catch (IOException | InterruptedException | NumberFormatException e) {
            bytes = 0;
        }
        long files = 0;
        var seen = new HashSet<Object>();
        for (Path p : paths) {
            try (Stream<Path> walk = Files.walk(p)) {
                for (Path f : walk.toList()) {
                    if (!Files.isRegularFile(f, LinkOption.NOFOLLOW_LINKS)) {
                        continue;
                    }
                    try {
                        Object key = Files.readAttributes(f, "unix:ino,dev,nlink", LinkOption.NOFOLLOW_LINKS);
                        @SuppressWarnings("unchecked")
                        var attrs = (Map<String, Object>) key;
                        if (attrs.get("nlink") instanceof Integer n && n > 1 && !seen.add(List.of(attrs.get("dev"), attrs.get("ino")))) {
                            continue;
                        }
                    } catch (IOException | UnsupportedOperationException | IllegalArgumentException e) {
                        // count it
                    }
                    files++;
                }
            } catch (IOException | RuntimeException e) {
                // unreadable subtree: skipped
            }
        }
        return new long[] {bytes, files};
    }
}
