package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.TransferGit.Bundle;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The source-side export pipeline ({@code transfer_export.rs}): {@code
 * workspace.export.start} stops the workspace's agents (in-flight ones
 * captured as pending {@code interrupted_agent} rows first), then builds the
 * archive in the background (manifest + rows with author snapshots, the git
 * bundle with WIP snapshots, the zip), emitting {@code
 * workspace:transfer:progress} per stage and {@code :ready} or {@code
 * :failed}. {@code read} serves the sealed archive in chunks; {@code
 * finalize} settles the source; {@code abort} cancels. Sessions are memory
 * only; orphaned staging is swept.
 */
final class TransferExport {
    static final int MAX_CHUNK_BYTES = 16 * 1024 * 1024;

    private final Store store;
    private final EventBus events;
    private final WorkspaceTransfer plan;
    private final AgentService agents;
    private final WorkspaceService workspaces;
    private final FileService files;
    private final Path assetsRoot;

    /** {@code ExportSession}. */
    static final class Session {
        final String workspaceId;
        final Path staging;
        boolean aborted;
        Ready ready;
        List<Path> wipPaths = List.of();
        int maxChunkBytes = MAX_CHUNK_BYTES;

        Session(String workspaceId, Path staging) {
            this.workspaceId = workspaceId;
            this.staging = staging;
        }

        long totalChunks(long size) {
            return Math.max(1, (size + maxChunkBytes - 1) / maxChunkBytes);
        }
    }

    record Ready(Path archive, long sizeBytes, String sha256,
                 Map<String, Object> manifest) {}

    /** Guarded by itself. */
    private final Map<String, Session> exports = new HashMap<>();

    TransferExport(
            Store store,
            EventBus events,
            WorkspaceTransfer plan,
            AgentService agents,
            WorkspaceService workspaces,
            FileService files,
            Path assetsRoot) {
        this.store = store;
        this.events = events;
        this.plan = plan;
        this.agents = agents;
        this.workspaces = workspaces;
        this.files = files;
        this.assetsRoot = assetsRoot;
    }

    void register(Router router) {
        router.register("workspace.export.start", (p, c) -> start(GitService.requireWorkspace(p)));
        router.register("workspace.export.read",
                (p, c) -> read(GitService.requireStr(p, "exportId"), FileService.requireU64(p, "seq")));
        router.register("workspace.export.finalize", (p, c) -> finalizeExport(p));
        router.register("workspace.export.abort", (p, c) -> abort(GitService.requireStr(p, "exportId")));
    }

    boolean inProgress(String workspaceId) {
        synchronized (exports) {
            return exports.values()
                          .stream()
                          .anyMatch(s -> s.workspaceId.equals(workspaceId));
        }
    }

    Path stagingRoot() {
        return workspaces.bootRoot().resolve(".export-staging");
    }

    // ---- start -----------------------------------------------------------------------------

    static RpcException unsupported(String what) {
        return RpcException.unsupported(what);
    }

    /** {@code reject_private_discussion_export}. */
    static void rejectPrivateDiscussions(List<Object[]> rows) {
        var wide = new HashSet<String>();
        boolean conversations = false;
        boolean privateMessages = false;
        for (Object[] t : rows) {
            @SuppressWarnings("unchecked")
            var objects = (List<Map<String, Object>>) t[1];
            if (t[0].equals("workspace_discussion_conversation")) {
                objects.forEach(r -> {
                    if (r.get("id") instanceof String s) {
                        wide.add(s);
                    }
                });
            }
            if (t[0].equals("discussion_conversation") && !objects.isEmpty()) {
                conversations = true;
            }
        }
        for (Object[] t : rows) {
            if (t[0].equals("workspace_discussion_message")) {
                @SuppressWarnings("unchecked")
                var objects = (List<Map<String, Object>>) t[1];
                for (var r : objects) {
                    if (r.get("conversation_id") instanceof String id && !id.equals("default") && !wide.contains(id)) {
                        privateMessages = true;
                    }
                }
            }
        }
        if (conversations || privateMessages) {
            throw unsupported("This workspace contains private discussions that cannot be transferred");
        }
    }

    private static Object parsed(Map<String, Object> row, String key) {
        if (row.get(key) instanceof String s) {
            try {
                return Json.parse(s);
            } catch (RuntimeException e) {
                return null;
            }
        }
        return null;
    }

    /** {@code reject_private_monitor_export}. */
    static void rejectPrivateMonitors(List<Object[]> rows) {
        for (Object[] t : rows) {
            @SuppressWarnings("unchecked")
            var objects = (List<Map<String, Object>>) t[1];
            for (var row : objects) {
                boolean bad = switch ((String) t[0]) {
                    case "agent_message" -> Conversation.isQualifiedMonitor(parsed(row, "content"), parsed(row, "metadata"));
                    case "pr_monitor" ->
                            "captured-request".equals(row.get("target_provenance")) || List.of("last_snapshot", "baseline_snapshot")
                                    .stream()
                                    .anyMatch(k ->
                                            parsed(row, k) instanceof Map<?, ?> v && (v.containsKey("monitorBinding") || v.containsKey("qualifiedSnapshot")));
                    default -> false;
                };
                if (bad) {
                    throw unsupported("This workspace contains private review-monitor history that cannot be transferred");
                }
            }
        }
    }

    Map<String, Object> start(String id) {
        if (WorkspaceService.CHIEF_ID.equals(id)) {
            throw RpcException.invalidParams("invalid params: The chief workspace cannot be exported");
        }
        WorkspaceRow ws = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        boolean privateDiscussions = store.tx(db -> {
            var r = store.rows(db, "SELECT EXISTS(SELECT 1 FROM discussion_conversation WHERE workspace_id=?) OR EXISTS(SELECT 1 FROM workspace_discussion_message WHERE workspace_id=? AND conversation_id<>'default' AND NOT EXISTS(SELECT 1 FROM workspace_discussion_conversation wdc WHERE wdc.workspace_id=workspace_discussion_message.workspace_id AND wdc.id=workspace_discussion_message.conversation_id)) AS p",
                    id, id);
            return ((Number) r.getFirst().get("p"))
                    .longValue()
                    != 0;
        });
        if (privateDiscussions) {
            throw unsupported("This workspace contains private discussions that cannot be transferred");
        }
        rejectPrivateMonitors(monitorRows(id));
        String exportId = "export-" + UUID.randomUUID();
        Path staging = stagingRoot().resolve(exportId);
        synchronized (exports) {
            for (var e : exports.entrySet()) {
                if (e.getValue().workspaceId.equals(id)) {
                    throw RpcException.invalidParams("invalid params: an export of workspace " + id + " is already in progress (" + e.getKey() + ")");
                }
            }
            exports.put(exportId, new Session(id, staging));
        }
        sweepStaleStaging();
        try {
            Files.createDirectories(staging);
        } catch (IOException e) {
            synchronized (exports) {
                exports.remove(exportId);
            }
            throw RpcException.internal("create export staging dir failed: " + FileService.ioText(e));
        }
        Thread.ofVirtual()
                .name("workspace-export")
                .start(() -> runBuild(exportId, ws));
        var out = new LinkedHashMap<String, Object>();
        out.put("exportId", exportId);
        out.put("maxChunkBytes", (long) MAX_CHUNK_BYTES);
        return out;
    }

    private List<Object[]> monitorRows(String id) {
        return store.tx(db -> {
            var out = new ArrayList<Object[]>();
            for (String[] t : WorkspaceTransfer.TRANSFER_TABLES) {
                if (t[0].equals("pr_monitor") || t[0].equals("agent_message")) {
                    out.add(new Object[] {t[0], jsonRows(store.rows(db, "SELECT * FROM \"" + t[0] + "\" WHERE " + t[1], id))});
                }
            }
            return out;
        });
    }

    /** {@code row_to_json}: BLOBs as {@code {"$base64": ...}}. */
    static List<Map<String, Object>> jsonRows(List<Map<String, Object>> rows) {
        for (var r : rows) {
            r.replaceAll((k, v) -> v instanceof byte[] b
                    ? Map.of("$base64", Base64.getEncoder().encodeToString(b))
                    : v instanceof Float f ? (double) f : v);
        }
        return rows;
    }

    /**
     * {@code transfer_export_rows}: every transfer table in one read, then the
     * author snapshots.
     */
    List<Object[]> exportRows(String id) {
        return store.tx(db -> {
            var out = new ArrayList<Object[]>();
            for (String[] t : WorkspaceTransfer.TRANSFER_TABLES) {
                String sql = t[0].equals("agent_session") ? "SELECT agent_session.*, agent_session_prompt.system_prompt, agent_session_prompt.prompt_breakdown FROM agent_session LEFT JOIN agent_session_prompt ON agent_session_prompt.agent_id = agent_session.id WHERE " + t[1] : "SELECT * FROM \"" + t[0] + "\" WHERE " + t[1];
                out.add(new Object[] {t[0], jsonRows(store.rows(db, sql, id))});
            }
            TransferAuthorship.capture(store, db, out);
            return out;
        });
    }

    /**
     * {@code pin_source_selection}: an inherited provider becomes explicit in
     * the archive rows.
     */
    @SuppressWarnings("unchecked")
    static int pinSourceSelection(List<Object[]> rows, String sourceDefault) {
        int pinned = 0;
        for (Object[] t : rows) {
            if (!t[0].equals("agent_session")) {
                continue;
            }
            for (var map : (List<Map<String, Object>>) t[1]) {
                if (map.get("provider") instanceof String p && !p.isEmpty()) {
                    continue;
                }
                String legacy = null;
                if (map.get("model") instanceof String m && !m.isEmpty() && m.contains(":")) {
                    String trimmed = m.replaceFirst("^:+", "");
                    int colon = trimmed.indexOf(':');
                    if (colon >= 0) {
                        legacy = trimmed.substring(0, colon);
                    }
                }
                String provider = legacy != null ? legacy : sourceDefault;
                if (provider == null || provider.isEmpty()) {
                    continue;
                }
                var config = SkillCatalog.providerOrLegacyAlias(provider);
                map.put("provider", config == null ? provider : config.get("id"));
                pinned++;
            }
        }
        return pinned;
    }

    private void runBuild(String exportId, WorkspaceRow ws) {
        String id = ws.str("id");
        try {
            Ready ready = build(exportId, ws);
            if (ready == null) {
                cleanup(exportId);
                return;
            }
            Map<String, Object> data = null;
            synchronized (exports) {
                Session s = exports.get(exportId);
                if (s != null && !s.aborted) {
                    data = new LinkedHashMap<>();
                    data.put("workspaceId", id);
                    data.put("exportId", exportId);
                    data.put("manifest", ready.manifest());
                    data.put("archiveSizeBytes", ready.sizeBytes());
                    data.put("archiveSha256", ready.sha256());
                    data.put("maxChunkBytes", (long) s.maxChunkBytes);
                    data.put("totalChunks", s.totalChunks(ready.sizeBytes()));
                    s.ready = ready;
                }
            }
            if (data == null) {
                cleanup(exportId);
                return;
            }
            events.publish("workspace:transfer:ready", id, data);
        } catch (RuntimeException e) {
            cleanup(exportId);
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", id);
            data.put("exportId", exportId);
            data.put("reason", errorText(e));
            events.publish("workspace:transfer:failed", id, data);
        }
    }

    /** Rust's {@code Error} display of a failure. */
    static String errorText(RuntimeException e) {
        if (e instanceof RpcException r) {
            String m = r.getMessage();
            if (r.code() == RpcException.INTERNAL && r.data() instanceof String d) {
                return "internal error: " + d;
            }
            return m;
        }
        return "internal error: " + e;
    }

    private boolean aborted(String exportId) {
        synchronized (exports) {
            Session s = exports.get(exportId);
            return s == null || s.aborted;
        }
    }

    private void progress(String id, String exportId, String stage,
                          Long bytes) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", id);
        data.put("exportId", exportId);
        data.put("stage", stage);
        if (bytes != null) {
            data.put("bytesWritten", bytes);
        }
        events.publish("workspace:transfer:progress", id, data);
    }

    @SuppressWarnings("unchecked")
    private Ready build(String exportId, WorkspaceRow ws) {
        String id = ws.str("id");
        Path staging;
        synchronized (exports) {
            Session s = exports.get(exportId);
            if (s == null) {
                return null;
            }
            staging = s.staging;
        }
        progress(id, exportId, "stopping-agents", null);
        var sessions = store.tx(db -> store.rows(db, "SELECT id, status FROM agent_session WHERE workspace_id = ? ORDER BY created_at", id));
        var busy = agents.busyAgentIds();
        String now = Ids.now();
        for (var s : sessions) {
            String aid = (String) s.get("id");
            String status = (String) s.get("status");
            boolean inFlight = List.of("active", "Processing", "Waiting").contains(status);
            if (!inFlight && !busy.contains(aid)) {
                continue;
            }
            String prev = inFlight ? status : "active";
            try {
                store.tx(db -> store.exec(db, "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) VALUES (?, ?, ?, ?, NULL) " + "ON CONFLICT(agent_id) DO UPDATE SET prev_status = excluded.prev_status, interrupted_at = excluded.interrupted_at, reason = excluded.reason, resolution = 'pending', resolved_at = NULL",
                        aid, id, prev, now));
            } catch (RuntimeException ignored) {
                // intentd logs and continues.
            }
        }
        agents.stopAgents(sessions.stream()
                .map(s -> (String) s.get("id"))
                .toList());
        if (aborted(exportId)) {
            return null;
        }
        progress(id, exportId, "exporting-rows", null);
        Map<String, Object> manifest = (Map<String, Object>) plan.plan(id).get("manifest");
        List<Object[]> rows = exportRows(id);
        rejectPrivateMonitors(rows);
        rejectPrivateDiscussions(rows);
        pinSourceSelection(rows, agents.derivedDefaultProvider());
        var attachmentSources = new ArrayList<Object[]>();
        String root = files.root(id);
        var attachments = (List<Map<String, Object>>) manifest.get("attachments");
        if (root != null && !root.isEmpty() && attachments.stream().anyMatch(a -> Boolean.TRUE.equals(a.get("exists")))) {
            var stored = new HashMap<String, String>();
            store.tx(db -> store.rows(db, "SELECT id, stored_path FROM attachments WHERE workspace_id = ?", id)).forEach(r -> stored.put((String) r.get("id"), (String) r.get("stored_path")));
            for (var a : attachments) {
                if (!Boolean.TRUE.equals(a.get("exists")) || !stored.containsKey(a.get("id"))) {
                    continue;
                }
                try {
                    attachmentSources.add(new Object[] {a.get("id"), FileService.resolveWithin(root, stored.get(a.get("id")))});
                } catch (RuntimeException ignored) {
                    // Escaping: skipped.
                }
            }
        }
        if (aborted(exportId)) {
            return null;
        }
        Bundle bundle = null;
        if (Boolean.TRUE.equals(((Map<String, Object>) manifest.get("git"))
                .get("hasRepository"))) {
            progress(id, exportId, "bundling-git", null);
            Path worktree = GitService.worktreePath(ws);
            if (worktree == null) {
                throw RpcException.internal("workspace has no worktree or repository path");
            }
            bundle = TransferGit.createBundle(ws, worktree, staging);
            var wip = bundle.refs().get("workspaceWipCommitSha") != null ? List.of(worktree) : List.<Path>of();
            synchronized (exports) {
                Session s = exports.get(exportId);
                if (s != null) {
                    s.wipPaths = wip;
                }
            }
        }
        if (aborted(exportId)) {
            return null;
        }
        progress(id, exportId, "writing-archive", null);
        Ready ready = writeArchive(staging, manifest, rows, assetsRoot.resolve(id), attachmentSources,
                bundle);
        progress(id, exportId, "writing-archive", ready.sizeBytes());
        return ready;
    }

    /** {@code write_archive}: the zip, then its size and SHA-256. */
    @SuppressWarnings("unchecked")
    static Ready writeArchive(Path staging, Map<String, Object> manifest, List<Object[]> rows,
            Path assetsDir, List<Object[]> attachments, Bundle git) {
        Path archive = staging.resolve("archive.zip");
        try (var zip = new ZipOutputStream(Files.newOutputStream(archive))) {
            zip.putNextEntry(new ZipEntry("manifest.json"));
            zip.write(Json.write(manifest).getBytes(StandardCharsets.UTF_8));
            zip.closeEntry();
            for (Object[] t : rows) {
                var objects = (List<Map<String, Object>>) t[1];
                if (objects.isEmpty()) {
                    continue;
                }
                zip.putNextEntry(new ZipEntry("rows/" + t[0] + ".jsonl"));
                for (var o : objects) {
                    zip.write(Json.write(o).getBytes(StandardCharsets.UTF_8));
                    zip.write('\n');
                }
                zip.closeEntry();
            }
            for (var asset : (List<Map<String, Object>>) manifest.get("assets")) {
                String aid = (String) asset.get("id");
                byte[] bytes;
                try {
                    bytes = Files.readAllBytes(assetsDir.resolve(aid));
                } catch (IOException e) {
                    throw RpcException.internal("read asset " + aid + " failed: " + FileService.ioText(e));
                }
                zip.putNextEntry(new ZipEntry("assets/" + aid));
                zip.write(bytes);
                zip.closeEntry();
            }
            for (Object[] a : attachments) {
                InputStream in;
                try {
                    in = Files.newInputStream((Path) a[1]);
                } catch (NoSuchFileException e) {
                    continue;
                } catch (IOException e) {
                    throw RpcException.internal("read attachment " + a[0] + " failed: " + FileService.ioText(e));
                }
                try (in) {
                    zip.putNextEntry(new ZipEntry("attachments/" + a[0]));
                    in.transferTo(zip);
                    zip.closeEntry();
                }
            }
            if (git != null) {
                zip.putNextEntry(new ZipEntry("git/repo.bundle"));
                Files.copy(git.bundlePath(), zip);
                zip.closeEntry();
                for (String[] sb : git.submoduleBundles()) {
                    zip.putNextEntry(new ZipEntry(sb[1]));
                    Files.copy(Path.of(sb[0]), zip);
                    zip.closeEntry();
                }
                zip.putNextEntry(new ZipEntry("git/refs.json"));
                zip.write(Json.write(git.refs()).getBytes(StandardCharsets.UTF_8));
                zip.closeEntry();
            }
        } catch (IOException e) {
            throw RpcException.internal("export archive: write failed: " + FileService.ioText(e));
        }
        try (FileChannel ch = FileChannel.open(archive, StandardOpenOption.WRITE)) {
            ch.force(true);
        } catch (IOException ignored) {
            // Best effort.
        }
        if (git != null) {
            try {
                Files.deleteIfExists(git.bundlePath());
                for (String[] sb : git.submoduleBundles()) {
                    Files.deleteIfExists(Path.of(sb[0]));
                }
                if (!git.submoduleBundles().isEmpty()) {
                    Files.deleteIfExists(Path.of(git.submoduleBundles().getFirst()[0])
                            .getParent());
                }
            } catch (IOException ignored) {
                // Dead weight only.
            }
        }
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        long size = 0;
        try (InputStream in = Files.newInputStream(archive)) {
            byte[] buf = new byte[1024 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) {
                digest.update(buf, 0, n);
                size += n;
            }
        } catch (IOException e) {
            throw RpcException.internal("hash export archive failed: " + FileService.ioText(e));
        }
        return new Ready(archive, size,
                HexFormat.of().formatHex(digest.digest()), manifest);
    }

    // ---- read / finalize / abort -----------------------------------------------------------

    Map<String, Object> read(String exportId, long seq) {
        Path archive;
        long size;
        int max;
        long total;
        synchronized (exports) {
            Session s = exports.get(exportId);
            if (s == null) {
                throw RpcException.notFound("Workspace not found");
            }
            if (s.ready == null) {
                throw RpcException.invalidParams("invalid params: export " + exportId + " is still building — wait for workspace:transfer:ready");
            }
            archive = s.ready.archive();
            size = s.ready.sizeBytes();
            max = s.maxChunkBytes;
            total = s.totalChunks(size);
        }
        if (seq < 0 || seq >= total) {
            throw RpcException.invalidParams("invalid params: chunk seq " + Long.toUnsignedString(seq) + " out of range (archive has " + total + " chunks)");
        }
        long offset = seq * max;
        int len = (int) Math.min(size - offset, max);
        byte[] buf = new byte[len];
        try (FileChannel ch = FileChannel.open(archive, StandardOpenOption.READ)) {
            var bb = ByteBuffer.wrap(buf);
            while (bb.hasRemaining()) {
                if (ch.read(bb, offset + bb.position()) < 0) {
                    throw RpcException.internal("read export archive failed: unexpected end of file");
                }
            }
        } catch (IOException e) {
            throw RpcException.internal("read export archive failed: " + FileService.ioText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("exportId", exportId);
        out.put("seq", seq);
        out.put("totalChunks", total);
        out.put("data", Base64.getEncoder().encodeToString(buf));
        return out;
    }

    private Map<String, Object> finalizeExport(Params p) {
        String exportId = GitService.requireStr(p, "exportId");
        Object as = p.raw().get("archiveSource");
        if (as != null && !(as instanceof Boolean)) {
            throw RpcException.invalidParams("archiveSource must be a boolean");
        }
        boolean archiveSource = Boolean.TRUE.equals(as);
        String message = p.raw().get("finalStatusMessage") instanceof String s ? s : null;
        String workspaceId;
        synchronized (exports) {
            Session s = exports.get(exportId);
            if (s == null) {
                throw RpcException.notFound("Workspace not found");
            }
            if (s.ready == null) {
                throw RpcException.invalidParams("invalid params: export " + exportId + " is still building — finalize applies to a completed export");
            }
            workspaceId = s.workspaceId;
        }
        if (message != null) {
            workspaces.setStatusMessage(workspaceId, message);
        }
        Object ws = archiveSource ? workspaces.archive(workspaceId) : WorkspaceService.plainWire(store.tx(db -> store.findWorkspace(db, workspaceId))
                .orElseThrow(() -> RpcException.notFound("Workspace not found")));
        cleanup(exportId);
        var out = new LinkedHashMap<String, Object>();
        out.put("exportId", exportId);
        out.put("finalized", true);
        out.put("workspace", workspaces.withMembership(ws));
        return out;
    }

    Map<String, Object> abort(String exportId) {
        boolean building;
        synchronized (exports) {
            Session s = exports.get(exportId);
            var out = new LinkedHashMap<String, Object>();
            out.put("exportId", exportId);
            if (s == null) {
                out.put("aborted", false);
                return out;
            }
            building = s.ready == null;
            if (building) {
                s.aborted = true;
            }
        }
        if (!building) {
            cleanup(exportId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("exportId", exportId);
        out.put("aborted", true);
        return out;
    }

    void cleanup(String exportId) {
        Session s;
        synchronized (exports) {
            s = exports.remove(exportId);
        }
        if (s == null) {
            return;
        }
        for (Path p : s.wipPaths) {
            try {
                TransferGit.unwindWip(p);
            } catch (RuntimeException ignored) {
                // Logged by intentd.
            }
        }
        AppBundle.deleteTree(s.staging);
    }

    void sweepStaleStaging() {
        try (var list = Files.list(stagingRoot())) {
            for (Path p : list.toList()) {
                boolean live;
                synchronized (exports) {
                    live = exports.containsKey(p.getFileName().toString());
                }
                if (!live) {
                    AppBundle.deleteTree(p);
                }
            }
        } catch (IOException ignored) {
            // No staging root yet.
        }
    }
}
