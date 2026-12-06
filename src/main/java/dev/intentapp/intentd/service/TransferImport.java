package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.zip.ZipEntry;
import java.util.zip.ZipException;
import java.util.zip.ZipInputStream;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.TransferMaterialize.Materialized;
import dev.intentapp.intentd.store.Store;

/**
 * The staged, atomic workspace import ({@code transfer_import.rs}): {@code
 * begin} validates the manifest header (format, exact daemon version, id
 * collisions); {@code chunk} stages seq-numbered slices; {@code commit}
 * reassembles, verifies the SHA-256, extracts (contained), checks the
 * embedded manifest, validates every row's scope, prepares the authors,
 * transforms the rows (paths re-rooted, sessions stopped, in-flight agents
 * interrupted), materializes git and attachments, inserts every row in one
 * transaction, places assets and rehydrates the runtime state; {@code abort}
 * drops the staging. Nothing is listed until commit succeeds.
 */
final class TransferImport {
    static final int MAX_CHUNK_BYTES = 16 * 1024 * 1024;
    static final List<String> IN_FLIGHT = List.of("active", "Processing", "Waiting");

    private final Store store;
    private final EventBus events;
    private final WorkspaceService workspaces;
    private final AgentService agents;
    private final Path assetsRoot;
    private final SetupService setup;

    static final class Session {
        final Map<String, Object> manifest;
        final String workspaceId;
        final Path staging;
        final long declaredSize;
        final String declaredSha;
        final Map<Long, Long> chunkSizes = new HashMap<>();
        boolean committing;

        Session(Map<String, Object> manifest, String workspaceId, Path staging,
                long size, String sha) {
            this.manifest = manifest;
            this.workspaceId = workspaceId;
            this.staging = staging;
            this.declaredSize = size;
            this.declaredSha = sha;
        }

        long received() {
            return chunkSizes.values()
                             .stream()
                             .mapToLong(Long::longValue)
                             .sum();
        }
    }

    private final Map<String, Session> imports = new HashMap<>();

    TransferImport(Store store, EventBus events, WorkspaceService workspaces,
                   AgentService agents, Path assetsRoot, SetupService setup) {
        this.setup = setup;
        this.store = store;
        this.events = events;
        this.workspaces = workspaces;
        this.agents = agents;
        this.assetsRoot = assetsRoot;
    }

    void register(Router router) {
        router.register("workspace.import.begin", (p, c) -> begin(p));
        router.register(
                "workspace.import.chunk",
                (p, c) -> chunk(GitService.requireStr(p, "importId"), FileService.requireU64(p, "seq"), GitService.requireStr(p, "data")));
        router.register("workspace.import.commit", (p, c) -> commit(GitService.requireStr(p, "importId")));
        router.register("workspace.import.abort", (p, c) -> abort(GitService.requireStr(p, "importId")));
        sweepOrphans();
    }

    Path stagingRoot() {
        return workspaces.bootRoot().resolve(".import-staging");
    }

    static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    // ---- manifest --------------------------------------------------------------------------

    /** The manifest with serde's defaults filled, or a serde-like refusal. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> parseManifest(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw invalid("invalid transfer manifest: invalid type: expected struct TransferManifest");
        }
        for (String k : List.of("formatVersion", "creatingIntentdVersion", "workspaceId", "createdAt", "tables", "assets",
                "git")) {
            if (!m.containsKey(k)) {
                throw invalid("invalid transfer manifest: missing field `" + k + "`");
            }
        }
        if (!(m.get("formatVersion") instanceof Long fv) || fv < 0 || fv > 0xffffffffL) {
            throw invalid("invalid transfer manifest: invalid type for `formatVersion`");
        }
        for (String k : List.of("creatingIntentdVersion", "workspaceId", "createdAt")) {
            if (!(m.get(k) instanceof String)) {
                throw invalid("invalid transfer manifest: invalid type for `" + k + "`");
            }
        }
        var out = (Map<String, Object>) Json.parse(Json.write(m));
        out.putIfAbsent("attachments", new ArrayList<>());
        if (!(out.get("git") instanceof Map<?, ?> g)) {
            throw invalid("invalid transfer manifest: invalid type for `git`");
        }
        var git = (Map<String, Object>) g;
        for (String k : List.of("hasRepository", "dirtyFiles", "sandboxBranches")) {
            if (!git.containsKey(k)) {
                throw invalid("invalid transfer manifest: missing field `" + k + "`");
            }
        }
        git.putIfAbsent("submodules", new ArrayList<>());
        if (git.get("submodules") instanceof List<?> subs) {
            for (Object s : subs) {
                if (s instanceof Map<?, ?> sm) {
                    ((Map<String, Object>) sm).putIfAbsent("published", false);
                }
            }
        }
        return out;
    }

    // ---- begin / chunk / abort -------------------------------------------------------------

    private Map<String, Object> begin(Params p) {
        Object rawManifest = p.raw().get("manifest");
        if (rawManifest == null) {
            throw RpcException.invalidParams("manifest is required");
        }
        long size = FileService.requireU64(p, "archiveSizeBytes");
        String sha256 = GitService.requireStr(p, "archiveSha256");
        var manifest = parseManifest(rawManifest);
        long fv = (Long) manifest.get("formatVersion");
        if (fv != 1 && fv != WorkspaceTransfer.TRANSFER_FORMAT_VERSION) {
            throw invalid("unsupported transfer format version " + fv + " (this daemon supports " + WorkspaceTransfer.TRANSFER_FORMAT_VERSION + ")");
        }
        String version = (String) manifest.get("creatingIntentdVersion");
        if (!version.equals(Version.INTENTD_COMPAT)) {
            throw invalid("archive was created by intentd " + version + " but this daemon is " + Version.INTENTD_COMPAT + " — versions must match exactly");
        }
        String id = (String) manifest.get("workspaceId");
        if (WorkspaceService.CHIEF_ID.equals(id)) {
            throw invalid("The chief workspace cannot be imported");
        }
        if (size == 0) {
            throw invalid("archiveSizeBytes must be positive");
        }
        String sha = sha256.strip().toLowerCase(Locale.ROOT);
        if (sha.length() != 64 || !sha.chars().allMatch(c -> Character.digit(c, 16) >= 0 && c < 0x80)) {
            throw invalid("archiveSha256 must be 64 hex characters");
        }
        rejectCollision(id);
        String importId = "import-" + UUID.randomUUID();
        Path staging = stagingRoot().resolve(importId);
        synchronized (imports) {
            if (imports.values()
                       .stream()
                       .anyMatch(s -> s.workspaceId.equals(id))) {
                throw invalid("another import of workspace " + id + " is already in progress");
            }
            imports.put(importId, new Session(manifest, id, staging, size, sha));
        }
        sweepOrphans();
        try {
            Files.createDirectories(staging);
        } catch (IOException e) {
            synchronized (imports) {
                imports.remove(importId);
            }
            throw RpcException.internal("create import staging dir failed: " + FileService.ioText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("importId", importId);
        out.put("maxChunkBytes", (long) MAX_CHUNK_BYTES);
        return out;
    }

    void sweepOrphans() {
        try (var list = Files.list(stagingRoot())) {
            for (Path p : list.toList()) {
                boolean live;
                synchronized (imports) {
                    live = imports.containsKey(p.getFileName().toString());
                }
                if (!live) {
                    AppBundle.deleteTree(p);
                }
            }
        } catch (IOException ignored) {
            // No staging root yet.
        }
    }

    private void rejectCollision(String id) {
        var w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isPresent()) {
            throw invalid("workspace id " + id + " already exists on this daemon (title: " + Toml.rustDebug(w.get().str("title")) + ") — delete it or rename before importing");
        }
    }

    private static String chunkName(long seq) {
        return String.format("chunk-%08d", seq);
    }

    private Map<String, Object> chunk(String importId, long seq, String data) {
        byte[] bytes;
        try {
            bytes = AssetService.decodeStandard(data.strip());
        } catch (IllegalArgumentException e) {
            throw invalid("chunk data is not valid base64: " + e.getMessage());
        }
        if (bytes.length == 0) {
            throw invalid("chunk data is empty");
        }
        if (bytes.length > MAX_CHUNK_BYTES) {
            throw invalid("chunk of " + bytes.length + " bytes exceeds the " + MAX_CHUNK_BYTES + " byte cap");
        }
        Path staging;
        Long prior;
        long total;
        synchronized (imports) {
            Session s = imports.get(importId);
            if (s == null) {
                throw RpcException.notFound("Workspace not found");
            }
            if (s.committing) {
                throw invalid("import " + importId + " is committing — chunks are no longer accepted");
            }
            prior = s.chunkSizes.get(seq);
            total = s.received()
                    - (prior == null ? 0 : prior)
                    + bytes.length;
            if (total > s.declaredSize) {
                throw invalid("received " + total + " bytes exceed the declared archive size " + s.declaredSize);
            }
            s.chunkSizes.put(seq, (long) bytes.length);
            staging = s.staging;
        }
        try {
            Files.write(staging.resolve(chunkName(seq)), bytes);
        } catch (IOException e) {
            synchronized (imports) {
                Session s = imports.get(importId);
                if (s != null) {
                    if (prior == null) {
                        s.chunkSizes.remove(seq);
                    } else {
                        s.chunkSizes.put(seq, prior);
                    }
                }
            }
            throw RpcException.internal("write import chunk failed: " + FileService.ioText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("importId", importId);
        out.put("seq", seq);
        out.put("receivedBytes", total);
        return out;
    }

    private Map<String, Object> abort(String importId) {
        Session s;
        synchronized (imports) {
            Session live = imports.get(importId);
            if (live != null && live.committing) {
                throw invalid("import " + importId + " is committing — wait for the commit to settle");
            }
            s = imports.remove(importId);
        }
        if (s != null) {
            AppBundle.deleteTree(s.staging);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("importId", importId);
        out.put("aborted", s != null);
        return out;
    }

    // ---- commit ----------------------------------------------------------------------------

    private Map<String, Object> commit(String importId) {
        Session s;
        long[] seqs;
        synchronized (imports) {
            s = imports.get(importId);
            if (s == null) {
                throw RpcException.notFound("Workspace not found");
            }
            if (s.committing) {
                throw invalid("import " + importId + " is already committing");
            }
            long received = s.received();
            if (received != s.declaredSize) {
                throw invalid("archive incomplete: received " + received + " of " + s.declaredSize + " declared bytes");
            }
            seqs = s.chunkSizes.keySet()
                    .stream()
                    .mapToLong(Long::longValue)
                    .sorted()
                    .toArray();
            if (seqs.length == 0 || seqs[0] != 0 || seqs[seqs.length - 1] != seqs.length - 1) {
                throw invalid("chunk sequence has gaps: got seqs " + Arrays.toString(seqs) + ", expected contiguous from 0");
            }
            s.committing = true;
        }
        try {
            return commitBody(importId, s, seqs);
        } catch (RuntimeException e) {
            synchronized (imports) {
                Session live = imports.get(importId);
                if (live != null) {
                    live.committing = false;
                }
            }
            throw e;
        }
    }

    private static void assembleAndExtract(Path staging, long[] seqs, long declaredSize,
            String declaredSha, Path extracted) {
        Path archive = staging.resolve("archive.zip");
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        long total = 0;
        try (OutputStream out = Files.newOutputStream(archive)) {
            for (long seq : seqs) {
                byte[] bytes;
                try {
                    bytes = Files.readAllBytes(staging.resolve(chunkName(seq)));
                } catch (IOException e) {
                    throw RpcException.internal("read staged chunk " + seq + " failed: " + FileService.ioText(e));
                }
                digest.update(bytes);
                total += bytes.length;
                out.write(bytes);
            }
        } catch (IOException e) {
            throw RpcException.internal("assemble archive failed: " + FileService.ioText(e));
        }
        if (total != declaredSize) {
            throw invalid("assembled archive is " + total + " bytes, expected " + declaredSize);
        }
        String actual = HexFormat.of().formatHex(digest.digest());
        if (!actual.equals(declaredSha)) {
            throw invalid("archive checksum mismatch: expected sha256 " + declaredSha + ", got " + actual);
        }
        try {
            Files.createDirectories(extracted);
        } catch (IOException e) {
            throw RpcException.internal("create extraction dir failed: " + FileService.ioText(e));
        }
        Path root = extracted.toAbsolutePath().normalize();
        try (var zip = new ZipInputStream(Files.newInputStream(archive))) {
            ZipEntry e;
            while ((e = zip.getNextEntry()) != null) {
                String name = e.getName();
                if (name.startsWith("/") || name.contains("\\") || name.contains("\0")) {
                    throw invalid("archive extraction failed: invalid Zip archive: Invalid file path");
                }
                Path target = root.resolve(name).normalize();
                if (!target.startsWith(root) || target.equals(root) && !e.isDirectory()) {
                    throw invalid("archive extraction failed: invalid Zip archive: Invalid file path");
                }
                if (e.isDirectory()) {
                    Files.createDirectories(target);
                    continue;
                }
                Files.createDirectories(target.getParent());
                Files.copy(zip, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (ZipException ex) {
            throw invalid("archive is not a valid zip: " + ex.getMessage());
        } catch (IOException ex) {
            throw invalid("archive extraction failed: " + FileService.ioText(ex));
        }
    }

    /**
     * {@code load_row_files}: rows/<transfer table>.jsonl only, in directory
     * order.
     */
    @SuppressWarnings("unchecked")
    static List<Object[]> loadRows(Path rowsDir) {
        var out = new ArrayList<Object[]>();
        List<Path> files;
        try (var list = Files.list(rowsDir)) {
            files = list.sorted().toList();
        } catch (IOException e) {
            throw invalid("archive has no rows/ directory: " + FileService.ioText(e));
        }
        for (Path f : files) {
            String name = f.getFileName().toString();
            if (!name.endsWith(".jsonl")) {
                continue;
            }
            String table = name.substring(0, name.length() - 6);
            if (WorkspaceTransfer.TRANSFER_TABLES.stream().noneMatch(t -> t[0].equals(table))) {
                continue;
            }
            String content;
            try {
                content = Files.readString(f);
            } catch (IOException e) {
                throw RpcException.internal("read rows/" + name + " failed: " + FileService.ioText(e));
            }
            var rows = new ArrayList<Map<String, Object>>();
            String[] lines = content.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                if (lines[i].isBlank()) {
                    continue;
                }
                Object v;
                try {
                    v = Json.parse(lines[i]);
                } catch (RuntimeException e) {
                    throw invalid("rows/"
                            + name
                            + " line "
                            + (i + 1)
                            + " is invalid JSON: "
                            + e.getMessage());
                }
                if (!(v instanceof Map<?, ?>)) {
                    throw invalid(table + " row is not a JSON object");
                }
                rows.add((Map<String, Object>) v);
            }
            out.add(new Object[] {table, rows});
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> table(List<Object[]> rows, String name) {
        for (Object[] t : rows) {
            if (t[0].equals(name)) {
                return (List<Map<String, Object>>) t[1];
            }
        }
        return List.of();
    }

    private static String field(Map<String, Object> row, String key) {
        return row.get(key) instanceof String s ? s : "";
    }

    /** {@code validate_row_scope}. */
    @SuppressWarnings("unchecked")
    static void validateScope(List<Object[]> rows, String workspaceId) {
        Set<String> sessions = new HashSet<>();
        table(rows, "agent_session").forEach(r -> sessions.add(field(r, "id")));
        Set<String> messages = new HashSet<>();
        table(rows, "agent_message").forEach(r -> messages.add(field(r, "id")));
        for (Object[] t : rows) {
            String tbl = (String) t[0];
            for (var row : (List<Map<String, Object>>) t[1]) {
                boolean ok = switch (tbl) {
                    case "workspace" -> field(row, "id").equals(workspaceId);
                    case "script_monitor" -> {
                        Object m;
                        try {
                            m = Json.parse(field(row, "row_json"));
                        } catch (RuntimeException e) {
                            throw invalid("invalid imported script monitor: " + e.getMessage());
                        }
                        if (!(m instanceof Map<?, ?> mon)) {
                            throw invalid("invalid imported script monitor: expected an object");
                        }
                        yield field(row, "workspace_id").equals(workspaceId)
                                && workspaceId.equals(mon.get("workspaceId"))
                                && field(row, "id").equals(mon.get("monitorId"))
                                && field(row, "agent_id").equals(mon.get("agentId"))
                                && field(row, "script_id").equals(mon.get("scriptId"))
                                && field(row, "run_id").equals(mon.get("runId"))
                                && field(row, "state").equals(mon.get("state"))
                                && "active".equals(mon.get("state"))
                                && sessions.contains(String.valueOf(mon.get("agentId")));
                    }
                    case "script_notification_job", "agent_queue_admission" -> {
                        boolean job = tbl.equals("script_notification_job");
                        Object v;
                        try {
                            v = Json.parse(field(row, job ? "metadata" : "payload"));
                        } catch (RuntimeException e) {
                            throw invalid("invalid imported notification: " + e.getMessage());
                        }
                        Object md = job
                                ? v
                                : v instanceof Map<?, ?> vm ? vm.get("messageMetadata") : null;
                        Map<?, ?> mm = md instanceof Map<?, ?> x ? x : Map.of();
                        String key = job ? "wake_id" : "id";
                        yield field(row, "workspace_id").equals(workspaceId)
                                && sessions.contains(field(row, "agent_id"))
                                && "script_monitor_wake".equals(mm.get("type"))
                                && workspaceId.equals(mm.get("workspaceId"))
                                && (!(mm.get("agentId") instanceof String a) || a.equals(field(row, "agent_id")))
                                && mm.get("monitorId") instanceof String mid
                                && field(row, key).equals("script-monitor:" + mid);
                    }
                    case "agent_message", "agent_usage_cell", "agent_queue" -> sessions.contains(field(row, "agent_id"));
                    case "agent_message_payload" -> sessions.contains(field(row, "agent_id")) && messages.contains(field(row, "message_id"));
                    case "completion_watch" -> field(row, "parent_workspace_id").equals(workspaceId) || field(row, "child_workspace_id").equals(workspaceId);
                    default -> field(row, "workspace_id").equals(workspaceId);
                };
                if (!ok) {
                    throw invalid("archive rows/" + tbl + ".jsonl contains a row outside workspace " + workspaceId + " — import rejected");
                }
            }
        }
    }

    static boolean hasDiscussionReference(Object v) {
        if (v instanceof Map<?, ?> m) {
            return m.containsKey("discussionMessageId") || m.values()
                    .stream()
                    .anyMatch(TransferImport::hasDiscussionReference);
        }
        if (v instanceof List<?> l) {
            return l.stream().anyMatch(TransferImport::hasDiscussionReference);
        }
        return false;
    }

    private static void rewritePath(Map<String, Object> map, String key, Path wsDir) {
        if (!(map.get(key) instanceof String value)) {
            return;
        }
        Path p = Path.of(value);
        if (!p.isAbsolute() || p.getFileName() == null) {
            return;
        }
        map.put(key, wsDir.resolve(p.getFileName()).toString());
    }

    record Transformed(List<Object[]> rows, List<String> interrupted) {}

    /** {@code resolve_imported_selection}. */
    static void resolveImportedSelection(Map<String, Object> map) {
        if (map.get("provider") instanceof String p && !p.isEmpty()) {
            return;
        }
        String model = map.get("model") instanceof String m && !m.isEmpty()
                ? m
                : null;
        String legacy = null;
        String bare = model;
        if (model != null && model.contains(":")) {
            String trimmed = model.replaceFirst("^:+", "");
            int colon = trimmed.indexOf(':');
            if (colon >= 0) {
                legacy = trimmed.substring(0, colon);
                bare = trimmed.substring(colon + 1).isEmpty() ? null : trimmed.substring(colon + 1);
            } else {
                bare = trimmed.isEmpty() ? null : trimmed;
            }
        }
        if (legacy != null) {
            var cfg = SkillCatalog.providerOrLegacyAlias(legacy);
            map.put("provider", cfg == null ? legacy : cfg.get("id"));
            return;
        }
        String effort = map.get("reasoning_effort") instanceof String e && !e.isEmpty()
                ? e
                : null;
        if (bare == null && effort == null) {
            return;
        }
        String lastModel = map.get("last_turn_model") instanceof String m && !m.isEmpty()
                ? m
                : null;
        String lastProvider = map.get("last_turn_provider") instanceof String p && !p.isEmpty()
                ? p
                : null;
        if (lastModel != null && lastModel.contains(":")) {
            String trimmed = lastModel.replaceFirst("^:+", "");
            int colon = trimmed.indexOf(':');
            if (colon >= 0) {
                lastProvider = trimmed.substring(0, colon);
                lastModel = trimmed.substring(colon + 1).isEmpty() ? null : trimmed.substring(colon + 1);
            } else {
                lastModel = trimmed.isEmpty() ? null : trimmed;
            }
        }
        if (lastProvider != null && Objects.equals(lastModel, bare)) {
            var cfg = SkillCatalog.providerOrLegacyAlias(lastProvider);
            map.put("provider", cfg == null ? lastProvider : cfg.get("id"));
            return;
        }
        map.put("model", null);
        map.put("reasoning_effort", null);
    }

    /** {@code transform_rows}. */
    @SuppressWarnings("unchecked")
    static Transformed transform(List<Object[]> rows, String workspaceId, Path targetRoot,
            String now) {
        Path wsDir = targetRoot.resolve(workspaceId);
        var interrupted = new ArrayList<String[]>();
        var out = new ArrayList<Object[]>();
        List<Map<String, Object>> existing = new ArrayList<>();
        for (Object[] t : rows) {
            String tbl = (String) t[0];
            var objects = (List<Map<String, Object>>) t[1];
            switch (tbl) {
                case "draft", "discussion_agent_grant", "discussion_agent_delivery", "discussion_agent_activity" -> {
                    continue;
                }
                case "agent_queue" -> objects.removeIf(row -> {
                    if (!(row.get("payload") instanceof String p)) {
                        return false;
                    }
                    try {
                        return hasDiscussionReference(Json.parse(p));
                    } catch (RuntimeException e) {
                        return false;
                    }
                });
                case "workspace_discussion_conversation" -> objects.forEach(m -> {
                    m.put("first_principal_id", null);
                    m.put("first_client_message_id", null);
                });
                case "workspace_discussion_message", "discussion_participant", "discussion_reaction" -> objects.forEach(m -> {
                    m.put("principal_id", null);
                    if (!tbl.equals("discussion_participant")) {
                        m.put("agent_id", null);
                    }
                    if (tbl.equals("workspace_discussion_message")) {
                        m.put("agent_activity_json", "[]");
                        m.put("principal_mentions_json", "[]");
                    }
                });
                case "interrupted_agent" -> {
                    existing = objects;
                    continue;
                }
                case "workspace" -> objects.forEach(m -> {
                    rewritePath(m, "worktree_path", wsDir);
                    rewritePath(m, "repository_path", wsDir);
                    if (m.get("path") instanceof String v && Path.of(v).isAbsolute()) {
                        m.put("path", wsDir.toString());
                    }
                    for (String k : List.of("browser_client_id", "owner_principal_id", "legacy_author_principal_id", "parent_workspace_id")) {
                        if (m.containsKey(k)) {
                            m.put(k, null);
                        }
                    }
                    if ("Retired".equals(m.get("status"))) {
                        m.put("status", "Archived");
                        m.put("archived", 1L);
                    }
                    if (m.containsKey("retired_at")) {
                        m.put("retired_at", null);
                    }
                });
                case "agent_session" -> objects.forEach(
                        m -> {
                            m.put("acp_session_id", null);
                            m.put("backend_session_id", null);
                            m.put("is_active", 0L);
                            if (m.containsKey("goal_set_by")) {
                                m.put("goal_set_by", null);
                            }
                            for (String r : List.of("sandbox_id", "sandbox_path", "sandbox_branch")) {
                                m.remove(r);
                            }
                            for (String c : List.of("message_count", "assistant_message_count", "conversation_bytes")) {
                                m.put(c, 0L);
                            }
                            resolveImportedSelection(m);
                            String status = field(m, "status");
                            if (IN_FLIGHT.contains(status)) {
                                interrupted.add(new String[] {field(m, "id"), status});
                                m.put("status", "idle");
                                m.put("stop_reason", "workspace was transferred while the agent was responding (previous status: " + status + ")");
                                m.put("stop_reason_timestamp", now);
                            }
                        });
                case "script" -> objects.forEach(m -> {
                    rewritePath(m, "cwd", wsDir);
                    m.put("was_running", 0L);
                    m.put("remote_author", null);
                });
                default -> {
                    // Untouched.
                }
            }
            out.add(new Object[] {tbl, objects});
        }
        var pending = new HashSet<String>();
        for (var r : existing) {
            if ("pending".equals(r.get("resolution")) && r.get("agent_id") instanceof String a) {
                pending.add(a);
            }
        }
        var ids = new ArrayList<>(pending);
        for (String[] in : interrupted) {
            if (in[0].isEmpty() || pending.contains(in[0])) {
                continue;
            }
            pending.add(in[0]);
            var row = new LinkedHashMap<String, Object>();
            row.put("agent_id", in[0]);
            row.put("workspace_id", workspaceId);
            row.put("prev_status", in[1]);
            row.put("interrupted_at", now);
            row.put("resolution", "pending");
            row.put("resolved_at", null);
            boolean replaced = false;
            for (int i = 0; i < existing.size(); i++) {
                if (in[0].equals(existing.get(i).get("agent_id"))) {
                    existing.set(i, row);
                    replaced = true;
                    break;
                }
            }
            if (!replaced) {
                existing.add(row);
            }
            ids.add(in[0]);
        }
        ids.sort(AppBundle::compareBytes);
        out.add(new Object[] {"interrupted_agent", existing});
        return new Transformed(out, ids);
    }

    /**
     * The agents an imported workspace places once its rows land (set by remote
     * machines).
     */
    static volatile Consumer<String> placeImported;

    /**
     * {@code mark_imported_placements} (nodes.md "Imported workspaces"): drop
     * each carried {@code remotePlacement} (it names the source's machines) and
     * {@code backendParentWork}, and mark the agents that need a runner here
     * ({@code importPlacementPending}): on an orchestrator every agent that is
     * not retired, on any other daemon only the agents that had a placement.
     */
    @SuppressWarnings("unchecked")
    static List<String> markPlacements(List<Object[]> rows, boolean orchestrator) {
        var marked = new ArrayList<String>();
        for (var map : table(rows, "agent_session")) {
            Map<String, Object> metadata;
            Object raw = map.get("metadata");
            if (raw instanceof String text) {
                try {
                    if (!(Json.parse(text) instanceof Map<?, ?> m)) {
                        continue;
                    }
                    metadata = new LinkedHashMap<>((Map<String, Object>) m);
                } catch (RuntimeException e) {
                    continue;
                }
            } else if (raw instanceof Map<?, ?> m) {
                metadata = new LinkedHashMap<>((Map<String, Object>) m);
            } else {
                metadata = new LinkedHashMap<>();
            }
            boolean hadPlacement = metadata.remove("remotePlacement") != null;
            boolean changed = hadPlacement;
            changed |= metadata.remove("backendParentWork") != null;
            changed |= metadata.remove("importPlacementPending") != null;
            boolean retired = map.get("retired_at") != null;
            if (!retired && (orchestrator || hadPlacement)) {
                metadata.put("importPlacementPending", "1");
                changed = true;
                if (map.get("id") instanceof String id) {
                    marked.add(id);
                }
            }
            if (changed) {
                map.put("metadata", Json.write(metadata));
            }
        }
        return marked;
    }

    /**
     * {@code reconcile_imported_selections} (part): effort levels and active
     * aliases.
     */
    @SuppressWarnings("unchecked")
    static void reconcileSelections(List<Object[]> rows) {
        for (var map : table(rows, "agent_session")) {
            map.put("effort_levels", null);
            String stored = map.get("provider") instanceof String p && !p.isEmpty()
                    ? p
                    : null;
            String model = map.get("model") instanceof String m && !m.isEmpty()
                    ? m
                    : null;
            String provider = stored;
            String bare = model;
            if (model != null && model.contains(":")) {
                String trimmed = model.replaceFirst("^:+", "");
                int colon = trimmed.indexOf(':');
                if (colon >= 0) {
                    provider = trimmed.substring(0, colon);
                    bare = trimmed.substring(colon + 1).isEmpty() ? null : trimmed.substring(colon + 1);
                } else {
                    bare = trimmed.isEmpty() ? null : trimmed;
                }
            }
            if (provider == null) {
                continue;
            }
            var cfg = SkillCatalog.providerOrLegacyAlias(provider);
            if (cfg == null) {
                continue;
            }
            String id = (String) cfg.get("id");
            boolean alias = !provider.equals(id)
                    || (stored != null && SkillCatalog.providerOrLegacyAlias(stored) instanceof Map<?, ?> sc && !stored.equals(sc.get("id")));
            if (alias) {
                map.put("provider", id);
                map.put("model", bare);
            }
        }
    }

    // ---- rows into the store ---------------------------------------------------------------

    static void bind(PreparedStatement ps, int i, String table,
                     String key, Object value)
            throws SQLException {
        if (value == null) {
            ps.setObject(i, null);
        } else if (value instanceof Boolean b) {
            ps.setLong(i, b ? 1 : 0);
        } else if (value instanceof Long l) {
            ps.setLong(i, l);
        } else if (value instanceof Number n) {
            ps.setDouble(i, n.doubleValue());
        } else if (value instanceof String s) {
            ps.setString(i, s);
        } else if (value instanceof Map<?, ?> m) {
            if (!(m.get("$base64") instanceof String enc)) {
                throw invalid("transfer import: " + table + "." + key + " object value is not a $base64 blob");
            }
            try {
                ps.setBytes(i, Base64.getDecoder().decode(enc));
            } catch (IllegalArgumentException e) {
                throw invalid("transfer import: " + table + "." + key + " invalid base64");
            }
        } else {
            throw invalid("transfer import: " + table + "." + key + " array values are not supported");
        }
    }

    /**
     * {@code transfer_import_rows}: every row in one transaction, in
     * transfer-table order.
     */
    @SuppressWarnings("unchecked")
    int importRows(List<Object[]> rows) {
        for (Object[] t : rows) {
            if (WorkspaceTransfer.TRANSFER_TABLES.stream().noneMatch(x -> x[0].equals(t[0]))) {
                throw invalid("transfer import: table " + t[0] + " is not part of the transfer set");
            }
        }
        var agentIds = new ArrayList<String>();
        table(rows, "agent_session").forEach(r -> {
            if (r.get("id") instanceof String s) {
                agentIds.add(s);
            }
        });
        String agentIdsJson = Json.write(agentIds);
        return store.tx(
                db -> {
                    var schemas = new HashMap<String, Set<String>>();
                    for (String[] t : WorkspaceTransfer.TRANSFER_TABLES) {
                        var cols = new HashSet<String>();
                        store.rows(db, "SELECT name FROM pragma_table_info('" + t[0] + "')").forEach(r -> cols.add((String) r.get("name")));
                        schemas.put(t[0], cols);
                    }
                    var existingWs = new HashSet<String>();
                    store.rows(db, "SELECT id FROM workspace UNION SELECT id FROM deleted_workspace_id").forEach(r -> existingWs.add((String) r.get("id")));
                    reclaim(db, rows);
                    int inserted = 0;
                    for (String[] t : WorkspaceTransfer.TRANSFER_TABLES) {
                        String tbl = t[0];
                        var objects = table(rows, tbl);
                        var schema = schemas.get(tbl);
                        for (var object : objects) {
                            if (List.of("script_monitor", "script_notification_job", "agent_queue_admission").contains(tbl) && object.get("workspace_id") instanceof String w && existingWs.contains(w)) {
                                continue;
                            }
                            String history = null;
                            if (tbl.equals("agent_message") && object.get("metadata") instanceof String raw) {
                                try {
                                    if (Json.parse(raw) instanceof Map<?, ?> md && "script_monitor_wake".equals(md.get("type"))) {
                                        history = raw;
                                    }
                                } catch (RuntimeException ignored) {
                                    // Not JSON: an ordinary value.
                                }
                            }
                            Map<String, Object> map = object;
                            if (tbl.equals("pr_monitor")) {
                                if (!(object.get("pr_number") instanceof Long)) {
                                    throw invalid("transfer import: pr_monitor.pr_number must be an exact signed integer");
                                }
                                map = new LinkedHashMap<>(object);
                                boolean hasTarget = List.of("target_provider", "target_instance_base_url", "target_project_path", "target_kind")
                                        .stream()
                                        .anyMatch(k -> map_get(object, k) != null);
                                map.put("target_provenance", "unresolved");
                                map.put("target_unresolved_reason", hasTarget ? "unverified-import" : "missing-provenance");
                            }
                            var columns = new ArrayList<String>();
                            var values = new ArrayList<Object>();
                            for (var e : map.entrySet()) {
                                String key = e.getKey();
                                if (tbl.equals("agent_session") && WorkspaceTransfer.AGENT_SESSION_PROMPT_COLUMNS.contains(key)) {
                                    continue;
                                }
                                if (!schema.contains(key)) {
                                    throw invalid("transfer import: " + tbl + " has no column " + key);
                                }
                                columns.add("\"" + key + "\"");
                                Object v = e.getValue();
                                if (tbl.equals("workspace_discussion_message") && (key.equals("agent_activity_json") || key.equals("principal_mentions_json"))) {
                                    v = "[]";
                                } else if (history != null && key.equals("metadata")) {
                                    v = null;
                                }
                                values.add(v);
                            }
                            if (columns.isEmpty()) {
                                continue;
                            }
                            String verb = tbl.equals("pull_request_workspace") ? "INSERT OR REPLACE" : "INSERT";
                            String sql = verb
                                    + " INTO \""
                                    + tbl
                                    + "\" ("
                                    + String.join(",", columns)
                                    + ") VALUES ("
                                    + String.join(",", Collections.nCopies(columns.size(), "?"))
                                    + ")";
                            try (PreparedStatement ps = db.prepareStatement(sql)) {
                                int i = 1;
                                var keys = new ArrayList<String>();
                                for (var e : map.entrySet()) {
                                    if (tbl.equals("agent_session") && WorkspaceTransfer.AGENT_SESSION_PROMPT_COLUMNS.contains(e.getKey())) {
                                        continue;
                                    }
                                    keys.add(e.getKey());
                                }
                                for (int k = 0; k < values.size(); k++) {
                                    bind(ps, i++, tbl, keys.get(k),
                                            values.get(k));
                                }
                                ps.executeUpdate();
                            } catch (SQLException e) {
                                throw RpcException.internal("transfer import insert into " + tbl + " failed: " + e.getMessage());
                            }
                            if (tbl.equals("agent_session")) {
                                importSessionPrompt(db, map);
                            }
                            if (history != null) {
                                store.exec(db, "UPDATE agent_message SET metadata=? WHERE id=? AND agent_id=?",
                                        history, object.get("id"), object.get("agent_id"));
                            }
                            inserted++;
                        }
                    }
                    if (!agentIds.isEmpty()) {
                        store.exec(db, "UPDATE agent_message SET usage_model=COALESCE(NULLIF(usage_model,''), COALESCE(NULLIF((SELECT resolved_model FROM agent_session WHERE id=agent_message.agent_id),''), NULLIF((SELECT model FROM agent_session WHERE id=agent_message.agent_id),''), 'unknown')), " + "usage_origin=COALESCE(usage_origin, CASE WHEN role='assistant' THEN 'agent' WHEN role='user' AND CASE WHEN json_valid(metadata) THEN COALESCE(NULLIF(json_extract(metadata,'$.fromAgentId'),''),'') ELSE '' END <> '' THEN 'agent' WHEN role='user' THEN 'human' ELSE 'excluded' END) " + "WHERE agent_id IN (SELECT value FROM json_each(?)) AND (NULLIF(usage_model,'') IS NULL OR usage_origin IS NULL)", agentIdsJson);
                        importUsage(db, agentIdsJson);
                        // An archive cannot vouch that this daemon composed a message (PROTOCOL §5.17
                        // "Lineage sender capability"): imported messages and queued sends lose it.
                        store.exec(db, "UPDATE agent_message SET metadata = json_remove(metadata, '$.senderVerified') WHERE agent_id IN (SELECT value FROM json_each(?)) " + "AND CASE WHEN json_valid(metadata) THEN json_type(metadata, '$.senderVerified') IS NOT NULL ELSE 0 END", agentIdsJson);
                        store.exec(db, "UPDATE agent_queue SET payload = json_remove(payload, '$.messageMetadata.senderVerified') WHERE agent_id IN (SELECT value FROM json_each(?)) " + "AND CASE WHEN json_valid(payload) THEN json_type(payload, '$.messageMetadata.senderVerified') IS NOT NULL ELSE 0 END", agentIdsJson);
                        store.exec(db, "INSERT INTO agent_usage_cell (agent_id, model, human_messages, agent_messages) SELECT agent_id, COALESCE(NULLIF(usage_model,''),'unknown'), " + "SUM(CASE WHEN usage_origin='human' THEN 1 ELSE 0 END), SUM(CASE WHEN role='assistant' OR usage_origin='agent' THEN 1 ELSE 0 END) " + "FROM agent_message WHERE agent_id IN (SELECT value FROM json_each(?)) AND role IN ('user','assistant') GROUP BY agent_id, COALESCE(NULLIF(usage_model,''),'unknown') " + "ON CONFLICT(agent_id, model) DO UPDATE SET human_messages=excluded.human_messages, agent_messages=excluded.agent_messages", agentIdsJson);
                    }
                    return inserted;
                });
    }

    private static Object map_get(Map<String, Object> m, String k) {
        return m.get(k);
    }

    private void importUsage(Connection db, String agentIdsJson) throws SQLException {
        var rows = store.rows(db, "SELECT s.id, COALESCE(NULLIF(s.resolved_model,''), NULLIF(s.model,''), 'unknown') AS model, s.token_usage, s.token_usage_baseline FROM agent_session s " + "WHERE s.id IN (SELECT value FROM json_each(?)) AND NOT EXISTS (SELECT 1 FROM agent_usage_cell c WHERE c.agent_id=s.id)",
                agentIdsJson);
        for (var r : rows) {
            Map<?, ?> snapshot = parseUsage(r.get("token_usage"));
            Map<?, ?> baseline = parseUsage(r.get("token_usage_baseline"));
            if (snapshot == null && baseline == null) {
                continue;
            }
            var costs = new TreeMap<String, Double>();
            for (Map<?, ?> u : Arrays.asList(baseline, snapshot)) {
                if (u != null
                        && u.get("cost") instanceof Map<?, ?> c
                        && c.get("currency") instanceof String cur
                        && c.get("amount") instanceof Number amt) {
                    costs.merge(cur, amt.doubleValue(), Double::sum);
                }
            }
            store.exec(
                    db,
                    "INSERT INTO agent_usage_cell (agent_id, model, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, thought_tokens, costs_json) " + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id, model) DO NOTHING",
                    r.get("id"),
                    r.get("model"),
                    sum(baseline, snapshot, "inputTokens"),
                    sum(baseline, snapshot, "outputTokens"),
                    sum(baseline, snapshot, "cacheReadTokens"),
                    sum(baseline, snapshot, "cacheCreationTokens"),
                    sum(baseline, snapshot, "thoughtTokens"),
                    Json.write(costs));
        }
    }

    private static Map<?, ?> parseUsage(Object raw) {
        if (raw instanceof String s) {
            try {
                return Json.parse(s) instanceof Map<?, ?> m ? m : null;
            } catch (RuntimeException e) {
                return null;
            }
        }
        return null;
    }

    private static long sum(Map<?, ?> a,
                            Map<?, ?> b, String key) {
        long x = a != null && a.get(key) instanceof Number n
                ? n.longValue()
                : 0;
        long y = b != null && b.get(key) instanceof Number n
                ? n.longValue()
                : 0;
        long s = x + y;
        return s < 0 ? Long.MAX_VALUE : s;
    }

    private void importSessionPrompt(Connection db, Map<String, Object> session) throws SQLException {
        Object sp = session.get("system_prompt");
        Object pb = session.get("prompt_breakdown");
        if (sp == null && pb == null) {
            return;
        }
        if (!(session.get("id") instanceof String id)) {
            throw invalid("transfer import: an agent_session row with a stored prompt needs a text id");
        }
        try (PreparedStatement ps = db.prepareStatement("INSERT INTO agent_session_prompt (agent_id, system_prompt, prompt_breakdown) VALUES (?, ?, ?)")) {
            ps.setString(1, id);
            bind(ps, 2, "agent_session_prompt", "system_prompt", sp);
            bind(ps, 3, "agent_session_prompt", "prompt_breakdown", pb);
            ps.executeUpdate();
        }
    }

    /** {@code reclaim_imported_metadata}. */
    private void reclaim(Connection db, List<Object[]> rows) throws SQLException {
        var workspaces = new HashSet<String>();
        table(rows, "workspace").forEach(r -> {
            if (r.get("id") instanceof String s) {
                workspaces.add(s);
            }
        });
        for (String[] tk : new String[][] {{"interrupted_agent", "agent_id"}, {"script", "id"}, {"attachments", "id"}}) {
            for (var row : table(rows, tk[0])) {
                if (!(row.get(tk[1]) instanceof String id) || !(row.get("workspace_id") instanceof String ws) || !workspaces.contains(ws)) {
                    continue;
                }
                if (tk[0].equals("attachments")) {
                    store.exec(db, "DELETE FROM attachment_idempotency_keys WHERE rowid IN (SELECT k.rowid FROM attachment_idempotency_keys k JOIN attachments a ON a.id = k.attachment_id " + "WHERE a.id = ?1 AND a.workspace_id = ?2 AND k.workspace_id = ?2 AND NOT EXISTS (SELECT 1 FROM workspace WHERE id = ?2))",
                            id, ws);
                }
                String guard = tk[0].equals("interrupted_agent") ? " AND NOT EXISTS (SELECT 1 FROM agent_session WHERE id = ?1)" : "";
                store.exec(db, "DELETE FROM " + tk[0] + " WHERE " + tk[1] + " = ?1 AND workspace_id = ?2 AND NOT EXISTS (SELECT 1 FROM workspace WHERE id = ?2)" + guard,
                        id, ws);
            }
        }
    }

    // ---- attachments / assets --------------------------------------------------------------

    /** {@code materialize_imported_attachments}: contained, all-or-nothing. */
    static List<Path> materializeAttachments(Path dir, List<Object[]> rows) {
        List<Path> entries;
        try (var list = Files.list(dir)) {
            entries = list.sorted().toList();
        } catch (NoSuchFileException e) {
            return new ArrayList<>();
        } catch (IOException e) {
            throw RpcException.internal("read staged attachments dir failed: " + FileService.ioText(e));
        }
        var stored = new HashMap<String, String>();
        for (var r : table(rows, "attachments")) {
            if (r.get("id") instanceof String id && r.get("stored_path") instanceof String sp) {
                stored.put(id, sp);
            }
        }
        var wsRows = table(rows, "workspace");
        String root = null;
        if (!wsRows.isEmpty()) {
            for (String k : List.of("worktree_path", "repository_path", "path")) {
                if (wsRows.getFirst().get(k) instanceof String s && !s.isEmpty()) {
                    root = s;
                    break;
                }
            }
        }
        var created = new ArrayList<Path>();
        try {
            for (Path entry : entries) {
                String id = entry.getFileName().toString();
                String sp = stored.get(id);
                if (sp == null) {
                    continue;
                }
                if (root == null) {
                    throw invalid("archive carries attachment " + id + " but the workspace row resolves no filesystem root to place it under");
                }
                String rid = id;
                Supplier<RpcException> escape = () -> invalid("attachment " + rid + " stored_path " + Toml.rustDebug(sp) + " escapes the workspace root — import rejected");
                try {
                    Files.createDirectories(Path.of(root));
                } catch (IOException e) {
                    throw RpcException.internal("create workspace root failed: " + FileService.ioText(e));
                }
                Path dest;
                try {
                    dest = FileService.resolveWithin(root, sp);
                } catch (RuntimeException e) {
                    throw escape.get();
                }
                if (dest.getFileName() == null || dest.getParent() == null) {
                    throw escape.get();
                }
                Path canonRoot;
                try {
                    canonRoot = Path.of(root).toRealPath();
                } catch (IOException e) {
                    throw RpcException.internal("canonicalize workspace root failed: " + FileService.ioText(e));
                }
                Path probe = dest.getParent();
                Path existing = null;
                while (probe != null) {
                    try {
                        existing = probe.toRealPath();
                        break;
                    } catch (IOException e) {
                        probe = probe.getParent();
                    }
                }
                if (existing == null || !existing.startsWith(canonRoot)) {
                    throw escape.get();
                }
                Path parent;
                try {
                    Files.createDirectories(dest.getParent());
                    parent = dest.getParent().toRealPath();
                } catch (IOException e) {
                    throw RpcException.internal("create attachments dir failed: " + FileService.ioText(e));
                }
                if (!parent.startsWith(canonRoot)) {
                    throw escape.get();
                }
                Path target = parent.resolve(dest.getFileName());
                if (Files.isSymbolicLink(target)) {
                    throw escape.get();
                }
                Path marker = parent.resolve(".gitignore");
                if (!Files.exists(marker)) {
                    try {
                        Files.writeString(marker, "*\n");
                    } catch (IOException e) {
                        throw RpcException.internal("write attachments marker failed: " + FileService.ioText(e));
                    }
                    created.add(marker);
                }
                created.add(target);
                try {
                    Files.copy(entry, target, StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException e) {
                    throw RpcException.internal("materialize attachment " + id + " failed: " + FileService.ioText(e));
                }
            }
            return created;
        } catch (RuntimeException e) {
            rollbackAttachments(created);
            throw e;
        }
    }

    static void rollbackAttachments(List<Path> created) {
        for (Path p : created) {
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
        for (Path p : created) {
            try {
                if (p.getParent() != null) {
                    Files.deleteIfExists(p.getParent());
                }
            } catch (IOException ignored) {
                // Not empty.
            }
        }
    }

    private void placeAssets(String workspaceId, Path assetsDir) {
        List<Path> entries;
        try (var list = Files.list(assetsDir)) {
            entries = list.toList();
        } catch (IOException e) {
            return;
        }
        Path dest = assetsRoot.resolve(workspaceId);
        try {
            Files.createDirectories(dest);
        } catch (IOException e) {
            return;
        }
        for (Path p : entries) {
            try {
                Files.copy(p, dest.resolve(p.getFileName()), StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ignored) {
                // intentd logs and continues.
            }
        }
    }

    // ---- the commit body -------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Map<String, Object> commitBody(String importId, Session s, long[] seqs) {
        Path extracted = s.staging.resolve("extracted");
        assembleAndExtract(s.staging, seqs, s.declaredSize, s.declaredSha, extracted);
        Object embedded;
        try {
            embedded = Json.parse(Files.readString(extracted.resolve("manifest.json")));
        } catch (IOException e) {
            throw invalid("archive has no manifest.json: " + FileService.ioText(e));
        } catch (RuntimeException e) {
            throw invalid("archive manifest.json is invalid: " + e.getMessage());
        }
        Map<String, Object> embeddedManifest;
        try {
            embeddedManifest = parseManifest(embedded);
        } catch (RpcException e) {
            throw invalid("archive manifest.json is invalid: " + e.getMessage());
        }
        if (!embeddedManifest.equals(s.manifest)) {
            throw invalid("archive manifest.json does not match the manifest supplied to workspace.import.begin");
        }
        String id = s.workspaceId;
        rejectCollision(id);
        List<Object[]> rows = loadRows(extracted.resolve("rows"));
        validateScope(rows, id);
        TransferAuthorship.prepareImport(rows, (Long) s.manifest.get("formatVersion"));
        Path targetRoot = workspaces.bootRoot();
        Transformed outcome = transform(rows, id, targetRoot, Ids.now());
        reconcileSelections(outcome.rows());
        markPlacements(outcome.rows(), DaemonMode.orchestrator());
        Materialized materialized = null;
        Path bundle = extracted.resolve("git/repo.bundle");
        if (Files.exists(bundle)) {
            Map<String, Object> refs;
            try {
                refs = (Map<String, Object>) Json.parse(Files.readString(extracted.resolve("git/refs.json")));
            } catch (IOException e) {
                throw invalid("archive carries git/repo.bundle but git/refs.json is unreadable: " + FileService.ioText(e));
            } catch (RuntimeException e) {
                throw invalid("archive git/refs.json is invalid: " + e.getMessage());
            }
            var wsRows = table(outcome.rows(), "workspace");
            if (wsRows.isEmpty()) {
                throw invalid("archive carries a git bundle but no workspace row");
            }
            var wsRow = wsRows.getFirst();
            materialized = TransferMaterialize.materialize(
                    bundle,
                    refs,
                    id,
                    wsRow.get("repository_name") instanceof String n ? n : null,
                    wsRow.get("repository_path") instanceof String rp ? rp : null,
                    targetRoot);
            for (var row : wsRows) {
                row.put("repository_path", materialized.checkoutDir().toString());
                row.put("worktree_path", null);
                row.put("checkout_mode", "direct");
                row.put("branch", materialized.workspaceBranch());
                if (!(row.get("base_commit_sha") instanceof String) && materialized.baseSha() != null) {
                    row.put("base_commit_sha", materialized.baseSha());
                }
            }
        }
        List<Path> attachmentPaths;
        try {
            attachmentPaths = materializeAttachments(extracted.resolve("attachments"), outcome.rows());
        } catch (RuntimeException e) {
            if (materialized != null) {
                TransferMaterialize.rollback(materialized, targetRoot.resolve(id));
            }
            throw e;
        }
        int imported;
        try {
            imported = importRows(outcome.rows());
        } catch (RuntimeException e) {
            rollbackAttachments(attachmentPaths);
            if (materialized != null) {
                TransferMaterialize.rollback(materialized, targetRoot.resolve(id));
            }
            throw e;
        }
        placeAssets(id, extracted.resolve("assets"));
        Map<String, Object> rehydrated = agents.rehydrateImported(table(outcome.rows(), "agent_session")
                .stream()
                .map(r -> (String) r.get("id"))
                .toList(),
                id);
        synchronized (imports) {
            imports.remove(importId);
        }
        AppBundle.deleteTree(s.staging);
        var ws = store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
        Map<String, Object> wire = workspaces != null ? workspaces.withMembership(WorkspaceService.plainWire(ws)) : WorkspaceService.plainWire(ws);
        var created = new LinkedHashMap<String, Object>();
        created.put("workspaceId", id);
        created.put("workspace", wire);
        events.publish("workspace:created", id, created);
        if (setup != null) {
            setup.markSkipped(id);
        }
        var place = placeImported;
        if (place != null) {
            // After the commit returns: the home (on an orchestrator) and each marked agent's runner.
            Thread.ofVirtual()
                    .name("import-place-" + id)
                    .start(() -> place.accept(id));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("workspace", wire);
        out.put("importedRows", (long) imported);
        out.put("interruptedAgents", outcome.interrupted());
        out.put("rehydrated", rehydrated);
        return out;
    }
}
