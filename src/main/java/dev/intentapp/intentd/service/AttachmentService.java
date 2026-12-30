package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.Attachment;
import dev.intentapp.intentd.store.Store.KeyBinding;

/**
 * Workspace attachments (PROTOCOL §5.9), ported from intentd's {@code
 * file_ops::place_attachment} and {@code attachment_upload.rs}: placement into
 * {@code .intent/attachments/} under a collision-safe name, the attachment
 * registry, idempotency keys (7-day bindings), and the staged chunked upload.
 * App-package uploads ({@code purpose: "app-package"}) have no workspace
 * and are consumed by {@code app.install { uploadId }}. Not ported yet:
 * placement on a remote home.
 */
public final class AttachmentService {
    static final String ATTACHMENTS_DIR = ".intent/attachments";
    static final int MAX_CHUNK_BYTES = 16 * 1024 * 1024;
    static final long MAX_TOTAL_BYTES = 1024L * 1024 * 1024;
    static final int MAX_SESSIONS_PER_WORKSPACE = 4;
    static final Duration RETENTION = Duration.ofDays(7);
    static final int KEY_MAX_LEN = 128;
    static final String CONFLICTING_PAYLOAD = "idempotencyKey already used with a different payload";

    private final Store store;
    private final FileService files;
    private final WorkspaceService workspaces;

    public AttachmentService(Store store, FileService files, WorkspaceService workspaces) {
        this.store = store;
        this.files = files;
        this.workspaces = workspaces;
        workspaces.onRetire(this::abortWorkspaceUploads);
    }

    public void register(Router router) {
        router.register("file.placeAttachment", (p, c) -> placeAttachment(p));
        router.register("file.getAttachmentInfo", (p, c) -> getAttachmentInfo(p));
        router.register("file.attachmentUpload.begin", (p, c) -> begin(p));
        router.register("file.attachmentUpload.chunk", (p, c) -> chunk(p));
        router.register("file.attachmentUpload.commit", (p, c) -> commit(p));
        router.register("file.attachmentUpload.abort", (p, c) -> abort(p));
    }

    // ---- helpers -----------------------------------------------------------------------------

    private static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    /** {@code opt_str}: a string, else null. */
    private static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    /** {@code opt_str_strict}: absent / null → null; a non-string is an error. */
    private static String optStrStrict(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be a string");
    }

    /** {@code validate_idempotency_key}. */
    static String validateKey(String key) {
        if (key == null) {
            return null;
        }
        if (key.isEmpty() || SetContentRules.trimUnicode(key).length() != key.length()) {
            throw invalid("idempotencyKey must be a non-empty string without surrounding whitespace");
        }
        if (key.codePointCount(0, key.length()) > KEY_MAX_LEN) {
            throw invalid("idempotencyKey exceeds " + KEY_MAX_LEN + " characters");
        }
        return key;
    }

    static String cutoff() {
        return Ids.iso(Instant.now().minus(RETENTION));
    }

    /**
     * {@code attachment_fingerprint}: {@code [fileName, size, sha256|null]} as
     * compact JSON.
     */
    static String fingerprint(String fileName, long size, String sha256) {
        var list = new ArrayList<Object>();
        list.add(fileName);
        list.add(size);
        list.add(sha256 == null ? null : sha256.toLowerCase(Locale.ROOT));
        return Json.write(list);
    }

    static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String sha256Hex(byte[] bytes) {
        return HexFormat.of().formatHex(sha256().digest(bytes));
    }

    /**
     * {@code sanitize_attachment_name}: the last path component, trimmed; null
     * when unusable.
     */
    static String sanitizeName(String fileName) {
        int cut = Math.max(fileName.lastIndexOf('/'), fileName.lastIndexOf('\\'));
        String base = SetContentRules.trimUnicode(fileName.substring(cut + 1));
        return base.isEmpty() || base.equals(".") || base.equals("..")
                ? null
                : base;
    }

    /**
     * {@code split_name}: (stem, extension with dot); a leading dot belongs to
     * the stem.
     */
    static String[] splitName(String name) {
        int first = name.isEmpty() ? 0 : Character.charCount(name.codePointAt(0));
        int dot = name.lastIndexOf('.');
        return dot >= first && dot > 0
                ? new String[] {name.substring(0, dot), name.substring(dot)}
                : new String[] {name, ""};
    }

    /** A payload: decoded bytes, or a host file to copy. */
    private record Source(byte[] bytes, Path copyFrom) {}

    /** {@code check_attachment_source}. */
    private static void checkSource(Path src) {
        try {
            var attrs = Files.readAttributes(src, BasicFileAttributes.class);
            if (attrs.isDirectory()) {
                throw invalid("sourcePath is a directory — only individual files can be attached: " + src);
            }
            if (!attrs.isRegularFile()) {
                throw invalid("sourcePath is not a regular file: " + src);
            }
        } catch (NoSuchFileException | NotDirectoryException e) {
            throw invalid("sourcePath does not exist: " + src);
        } catch (AccessDeniedException e) {
            throw invalid("sourcePath is not readable by the daemon (permission denied): " + src);
        } catch (IOException e) {
            if (FileService.ioText(e).startsWith("Not a directory")) {
                throw invalid("sourcePath does not exist: " + src);
            }
            // Other outcomes fall through to the copy.
        }
    }

    /**
     * {@code place_attachment}: {@code .intent/attachments/<name>}, else
     * {@code <stem>-2<ext>}, … (claimed with create-new), with an ignore-all
     * marker. A failed byte write removes the claimed file (intentd leaves
     * an empty file behind).
     */
    static Map<String, Object> place(String root, String fileName, Source source) {
        String name = sanitizeName(fileName);
        if (name == null) {
            throw invalid("invalid attachment fileName: " + Toml.rustDebug(fileName));
        }
        if (source.copyFrom() != null) {
            checkSource(source.copyFrom());
        }
        Path dir = FileService.resolveWithin(root, ATTACHMENTS_DIR);
        try {
            Files.createDirectories(dir);
            Path marker = dir.resolve(".gitignore");
            if (!Files.exists(marker)) {
                Files.writeString(marker, "*\n");
            }
        } catch (IOException e) {
            throw FileService.io(e);
        }
        Path stagingDir = dir.getParent() != null ? dir.getParent() : dir;
        Path staged = stagingDir.resolve(".att-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                + ".tmp");
        long size;
        try {
            try {
                if (source.bytes() != null) {
                    Files.write(staged, source.bytes());
                    size = source.bytes().length;
                } else {
                    Files.copy(source.copyFrom(), staged, StandardCopyOption.REPLACE_EXISTING);
                    size = Files.size(staged);
                }
            } catch (IOException e) {
                if (source.bytes() != null) {
                    throw FileService.io(e);
                }
                Path src = source.copyFrom();
                if (e instanceof NoSuchFileException || e instanceof NotDirectoryException) {
                    throw invalid("sourcePath does not exist: " + src);
                }
                if (e instanceof AccessDeniedException) {
                    throw invalid("sourcePath is not readable by the daemon (permission denied): " + src);
                }
                throw RpcException.internal("failed to copy sourcePath " + src + ": " + FileService.ioText(e));
            }
            String[] parts = splitName(name);
            String chosen = name;
            int n = 2;
            while (true) {
                Path candidate = dir.resolve(chosen);
                try {
                    Files.createLink(candidate, staged);
                    break;
                } catch (FileAlreadyExistsException e) {
                    chosen = nextAttachmentName(parts, n++);
                } catch (UnsupportedOperationException e) {
                    chosen = claimAndCopyFallback(dir, staged, parts, chosen, n);
                    break;
                } catch (IOException e) {
                    if (isHardLinkUnsupported(e)) {
                        chosen = claimAndCopyFallback(dir, staged, parts, chosen, n);
                        break;
                    }
                    throw FileService.io(e);
                }
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("ok", true);
            m.put("path", ATTACHMENTS_DIR + "/" + chosen);
            m.put("fileName", chosen);
            m.put("size", size);
            return m;
        } finally {
            try {
                Files.deleteIfExists(staged);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    private static String nextAttachmentName(String[] parts, int n) {
        return n > 1000 ? parts[0] + "-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                + parts[1]
                : parts[0] + "-" + n + parts[1];
    }

    private static boolean isHardLinkUnsupported(IOException e) {
        if (e instanceof AccessDeniedException) {
            return true;
        }
        String msg = e.getMessage();
        if (msg == null) {
            return false;
        }
        String lower = msg.toLowerCase(Locale.ROOT);
        return lower.contains("operation not permitted")
                || lower.contains("not supported")
                || lower.contains("cross-device")
                || lower.contains("too many links");
    }

    private static String claimAndCopyFallback(Path dir, Path staged, String[] parts,
            String chosen, int n) {
        String current = chosen;
        int next = n;
        Path full;
        while (true) {
            Path candidate = dir.resolve(current);
            try {
                Files.newOutputStream(candidate, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW).close();
                full = candidate;
                break;
            } catch (FileAlreadyExistsException e) {
                current = nextAttachmentName(parts, next++);
            } catch (IOException e) {
                throw FileService.io(e);
            }
        }
        try {
            Files.copy(staged, full, StandardCopyOption.REPLACE_EXISTING);
            return current;
        } catch (IOException e) {
            try {
                Files.deleteIfExists(full);
            } catch (IOException ignored) {
                // Best effort.
            }
            throw FileService.io(e);
        }
    }

    // ---- registered placement ----------------------------------------------------------------

    /**
     * A keyed placement: key, lookup fingerprint (null skips the lookup),
     * SHA-256 for the bound fingerprint.
     */
    private record Keyed(String key, String lookupFingerprint, String sha256) {}

    /** Per-(workspace, key) in-flight locks. */
    private final Map<String, ReentrantLock> inflight = new ConcurrentHashMap<>();

    private void sweepExpiredKeys(String cutoff) {
        try {
            store.tx(db -> store.sweepExpiredAttachmentKeys(db, cutoff));
        } catch (RuntimeException e) {
            System.err.println("attachment idempotency key sweep failed: " + e.getMessage());
        }
    }

    private static Map<String, Object> replayed(Attachment a) {
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("path", a.storedPath());
        m.put("fileName", a.fileName());
        m.put("size", a.size());
        m.put("attachmentId", a.id());
        m.put("uploadedAt", a.uploadedAt());
        m.put("replayed", true);
        if (a.mimeType() != null) {
            m.put("mimeType", a.mimeType());
        }
        return m;
    }

    private Map<String, Object> placeRegistered(String workspaceId, String fileName, Source source,
            String mimeType, Keyed keyed) {
        if (keyed == null) {
            return placeInner(workspaceId, fileName, source, mimeType, null, null,
                    null);
        }
        String cutoff = cutoff();
        sweepExpiredKeys(cutoff);
        String lockKey = workspaceId + "\0" + keyed.key();
        ReentrantLock lock = inflight.computeIfAbsent(lockKey, k -> new ReentrantLock());
        lock.lock();
        try {
            KeyBinding bound = keyed.lookupFingerprint() == null ? null : store.tx(db -> store.findAttachmentByKey(db, workspaceId, keyed.key(), cutoff)).orElse(null);
            if (bound != null) {
                if (bound.fingerprint().equals(keyed.lookupFingerprint())) {
                    return replayed(bound.attachment());
                }
                throw invalid(CONFLICTING_PAYLOAD);
            }
            return placeInner(workspaceId, fileName, source, mimeType, keyed.key(),
                    keyed.sha256(), cutoff);
        } finally {
            lock.unlock();
            if (!lock.hasQueuedThreads()) {
                inflight.remove(lockKey, lock);
            }
        }
    }

    private Map<String, Object> placeInner(
            String workspaceId,
            String fileName,
            Source source,
            String mimeType,
            String key,
            String sha256,
            String expiredBefore) {
        String root = files.root(workspaceId);
        if (root.isEmpty()) {
            throw RpcException.internal("workspace has no resolved filesystem root");
        }
        RepoConfigFile.ensureDir(Path.of(root));
        Map<String, Object> result = place(root, fileName, source);
        String mime = mimeType != null && !SetContentRules.trimUnicode(mimeType).isEmpty()
                ? mimeType
                : null;
        var record = new Attachment(
                UUID.randomUUID().toString(),
                workspaceId,
                (String) result.get("fileName"),
                mime,
                (Long) result.get("size"),
                Ids.now(),
                (String) result.get("path"));
        boolean inserted;
        try {
            inserted = key == null ? store.tx(db -> {
                store.insertAttachment(db, record);
                return true;
            })
                    : store.tx(db -> store.insertAttachmentWithKey(db, record, key, fingerprint(fileName, record.size(), sha256), expiredBefore));
        } catch (RuntimeException e) {
            deleteQuietly(Path.of(root).resolve(record.storedPath()));
            throw e;
        }
        if (!inserted) {
            deleteQuietly(Path.of(root).resolve(record.storedPath()));
            throw invalid("idempotencyKey " + Toml.rustDebug(key) + " is already bound in this workspace");
        }
        result.put("attachmentId", record.id());
        result.put("uploadedAt", record.uploadedAt());
        if (mime != null) {
            result.put("mimeType", mime);
        }
        return result;
    }

    private static void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException ignored) {
            // Best effort.
        }
    }

    // ---- file.placeAttachment / file.getAttachmentInfo -----------------------------------------

    private Map<String, Object> placeAttachment(Params p) {
        String ws = GitService.requireWorkspace(p);
        String fileName = GitService.requireStr(p, "fileName");
        String data = optStr(p, "data");
        String sourcePath = optStr(p, "sourcePath");
        String mimeType = optStr(p, "mimeType");
        String key = optStrStrict(p, "idempotencyKey");
        files.refuseIfRetired(ws);
        key = validateKey(key);
        Source source;
        if (data != null && sourcePath == null) {
            try {
                source = new Source(AssetService.decodeStandard(SetContentRules.trimUnicode(AssetService.stripDataUrlPrefix(data))), null);
            } catch (IllegalArgumentException e) {
                throw invalid("invalid base64 attachment data: " + e.getMessage());
            }
        } else if (data == null && sourcePath != null) {
            if (!Path.of(sourcePath).isAbsolute()) {
                throw invalid("sourcePath must be absolute: " + sourcePath);
            }
            source = new Source(null, Path.of(sourcePath));
        } else {
            throw invalid("exactly one of data or sourcePath is required");
        }
        Keyed keyed = null;
        if (key != null) {
            if (source.bytes() != null) {
                String sha = sha256Hex(source.bytes());
                keyed = new Keyed(key, fingerprint(fileName, source.bytes().length, sha), sha);
            } else {
                String lookup;
                try {
                    lookup = fingerprint(fileName, Files.size(source.copyFrom()), null);
                } catch (IOException e) {
                    lookup = null;
                }
                keyed = new Keyed(key, lookup, null);
            }
        }
        files.refuseIfRetired(ws);
        return placeRegistered(ws, fileName, source, mimeType, keyed);
    }

    private Map<String, Object> info(Attachment a) {
        String root = files.root(a.workspaceId());
        boolean exists = false;
        if (!root.isEmpty()) {
            try {
                exists = Files.isRegularFile(FileService.resolveWithin(root, a.storedPath()));
            } catch (RpcException e) {
                exists = false;
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("attachmentId", a.id());
        m.put("fileName", a.fileName());
        m.put("size", a.size());
        m.put("uploadedAt", a.uploadedAt());
        m.put("path", a.storedPath());
        m.put("exists", exists);
        if (a.mimeType() != null) {
            m.put("mimeType", a.mimeType());
        }
        return m;
    }

    private Map<String, Object> getAttachmentInfo(Params p) {
        boolean hasId = p.raw().get("attachmentId") != null;
        boolean hasKey = p.raw().get("idempotencyKey") != null;
        if (hasId && !hasKey) {
            String id = GitService.requireStr(p, "attachmentId");
            Attachment a = store.tx(db -> store.findAttachment(db, id)).orElseThrow(() -> RpcException.notFound("not found: unknown attachment id: " + id));
            return info(a);
        }
        if (!hasId && hasKey) {
            String ws = GitService.requireWorkspace(p);
            String key = validateKey(GitService.requireStr(p, "idempotencyKey"));
            String cutoff = cutoff();
            return store.tx(db -> store.findAttachmentByKey(db, ws, key, cutoff))
                        .map(b -> info(b.attachment()))
                        .orElseThrow(() -> invalid("unknown idempotency key: " + key));
        }
        throw RpcException.invalidParams("exactly one of attachmentId or idempotencyKey (with workspaceId) is required");
    }

    // ---- chunked upload ----------------------------------------------------------------------

    private static final class Session {
        final String workspaceId;
        final String fileName;
        final String mimeType;
        final Path stagingDir;
        final long declaredSize;
        final String declaredSha256;
        final Map<Long, Long> chunkSizes = new HashMap<>();
        final String idempotencyKey;
        boolean committing;
        long lastActivity = System.nanoTime();

        Session(
                String workspaceId,
                String fileName,
                String mimeType,
                Path stagingDir,
                long declaredSize,
                String declaredSha256,
                String idempotencyKey) {
            this.workspaceId = workspaceId;
            this.fileName = fileName;
            this.mimeType = mimeType;
            this.stagingDir = stagingDir;
            this.declaredSize = declaredSize;
            this.declaredSha256 = declaredSha256;
            this.idempotencyKey = idempotencyKey;
        }

        String fingerprint() {
            return AttachmentService.fingerprint(fileName, declaredSize, declaredSha256);
        }

        boolean expired(Duration ttl) {
            return !committing && System.nanoTime() - lastActivity >= ttl.toNanos();
        }

        long received() {
            return chunkSizes.values()
                             .stream()
                             .mapToLong(Long::longValue)
                             .sum();
        }
    }

    /** The registry of live uploads; guarded by {@code this}. */
    private final Map<String, Session> uploads = new HashMap<>();

    static Duration idleTtl() {
        String v = System.getenv("INTENTD_ATTACHMENT_UPLOAD_IDLE_TTL_MS");
        if (v != null) {
            try {
                return Duration.ofMillis(Long.parseUnsignedLong(v));
            } catch (NumberFormatException e) {
                // Fall back to the default.
            }
        }
        return Duration.ofMinutes(15);
    }

    private Path stagingRoot() {
        return workspaces.bootRoot().resolve(".attachment-upload-staging");
    }

    private static void removeTree(Path dir) {
        if (dir == null || !Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException ignored) {
            // Best effort.
        }
    }

    private List<Path> drainExpired() {
        Duration ttl = idleTtl();
        var dirs = new ArrayList<Path>();
        uploads.entrySet().removeIf(e -> {
            if (e.getValue().expired(ttl)) {
                dirs.add(e.getValue().stagingDir);
                return true;
            }
            return false;
        });
        return dirs;
    }

    private static String chunkFileName(long seq) {
        return String.format("chunk-%08d", seq);
    }

    private Map<String, Object> begin(Params p) {
        Object purpose = p.raw().get("purpose");
        if (purpose != null && !"attachment".equals(purpose)) {
            if ("app-package".equals(purpose)) {
                return beginPackage(p);
            }
            throw RpcException.invalidParams("purpose must be \"attachment\" or \"app-package\"");
        }
        String ws = GitService.requireWorkspace(p);
        String fileName = GitService.requireStr(p, "fileName");
        long sizeBytes = FileService.requireU64(p, "sizeBytes");
        String sha256 = GitService.requireStr(p, "sha256");
        String mimeType = optStr(p, "mimeType");
        String key = optStrStrict(p, "idempotencyKey");
        files.refuseIfRetired(ws);
        key = validateKey(key);
        if (SetContentRules.trimUnicode(fileName).isEmpty()) {
            throw invalid("fileName must not be empty");
        }
        if (sanitizeName(fileName) == null) {
            throw invalid("invalid attachment fileName: " + Toml.rustDebug(fileName));
        }
        if (sizeBytes == 0) {
            throw invalid("sizeBytes must be positive");
        }
        if (sizeBytes > MAX_TOTAL_BYTES) {
            throw invalid("sizeBytes " + sizeBytes + " exceeds the " + MAX_TOTAL_BYTES + " byte attachment cap");
        }
        String sha = SetContentRules.trimUnicode(sha256).toLowerCase(Locale.ROOT);
        if (sha.length() != 64 || !sha.chars().allMatch(ch -> (ch >= '0' && ch <= '9')
                || (ch >= 'a' && ch <= 'f'))) {
            throw invalid("sha256 must be 64 hex characters");
        }
        if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
            throw RpcException.notFound("not found: unknown workspace: " + ws);
        }
        String fp = fingerprint(fileName, sizeBytes, sha);
        if (key != null) {
            String cutoff = cutoff();
            sweepExpiredKeys(cutoff);
            String k = key;
            var bound = store.tx(db -> store.findAttachmentByKey(db, ws, k, cutoff));
            if (bound.isPresent()) {
                if (!bound.get()
                          .fingerprint()
                          .equals(fp)) {
                    throw invalid(CONFLICTING_PAYLOAD);
                }
                throw invalid("idempotencyKey " + Toml.rustDebug(key) + " already committed; look it up via file.getAttachmentInfo { workspaceId, idempotencyKey }");
            }
        }
        String uploadId = "upload-" + UUID.randomUUID();
        Path stagingDir = stagingRoot().resolve(uploadId);
        List<Path> expired;
        String[] replay = null;
        synchronized (this) {
            expired = drainExpired();
            Entry<String, Session> same = null;
            if (key != null) {
                for (var e : uploads.entrySet()) {
                    if (ws.equals(e.getValue().workspaceId) && key.equals(e.getValue().idempotencyKey)) {
                        same = e;
                        break;
                    }
                }
            }
            long live = uploads.values()
                               .stream()
                               .filter(s -> ws.equals(s.workspaceId))
                               .count();
            if (same != null) {
                if (!same.getValue()
                         .fingerprint()
                         .equals(fp)) {
                    expired.forEach(AttachmentService::removeTree);
                    throw invalid(CONFLICTING_PAYLOAD);
                }
                same.getValue().lastActivity = System.nanoTime();
                replay = new String[] {same.getKey(), same.getValue().stagingDir.toString()};
            } else if (live >= MAX_SESSIONS_PER_WORKSPACE) {
                expired.forEach(AttachmentService::removeTree);
                throw invalid("workspace "
                        + ws
                        + " already has "
                        + live
                        + " attachment uploads in progress (max "
                        + MAX_SESSIONS_PER_WORKSPACE
                        + ") — commit or abort one before beginning another");
            } else {
                uploads.put(
                        uploadId,
                        new Session(ws, fileName, mimeType, stagingDir, sizeBytes, sha,
                                key));
            }
        }
        expired.forEach(AttachmentService::removeTree);
        var m = new LinkedHashMap<String, Object>();
        if (replay != null) {
            try {
                Files.createDirectories(Path.of(replay[1]));
            } catch (IOException e) {
                throw RpcException.internal("create attachment upload staging dir failed: " + FileService.ioText(e));
            }
            m.put("uploadId", replay[0]);
            m.put("maxChunkBytes", (long) MAX_CHUNK_BYTES);
            m.put("replayed", true);
            return m;
        }
        sweepOrphanedStaging();
        try {
            Files.createDirectories(stagingDir);
        } catch (IOException e) {
            synchronized (this) {
                uploads.remove(uploadId);
            }
            throw RpcException.internal("create attachment upload staging dir failed: " + FileService.ioText(e));
        }
        m.put("uploadId", uploadId);
        m.put("maxChunkBytes", (long) MAX_CHUNK_BYTES);
        return m;
    }

    /** Largest app package a begin accepts: the 64 MiB bundle plus zip headers. */
    static final long MAX_PACKAGE_BYTES = 80L * 1024 * 1024;

    /** Live app-package uploads per daemon. */
    static final int APP_PACKAGE_MAX_SESSIONS = 2;

    /**
     * {@code file.attachmentUpload.begin { purpose: "app-package" }} (§5.60
     * "Package upload"): no workspace, the package size cap, at most two
     * live, never an agent.
     */
    private Map<String, Object> beginPackage(Params p) {
        if (p.raw().containsKey("workspaceId")) {
            throw RpcException.invalidParams("an app-package upload has no workspaceId");
        }
        if (p.raw().containsKey("idempotencyKey")) {
            throw RpcException.invalidParams("an app-package upload takes no idempotencyKey");
        }
        String fileName = GitService.requireStr(p, "fileName");
        long sizeBytes = FileService.requireU64(p, "sizeBytes");
        String sha256 = GitService.requireStr(p, "sha256");
        if (CallerAgent.id() != null) {
            throw RpcException.forbidden("user-only");
        }
        if (SetContentRules.trimUnicode(fileName).isEmpty()) {
            throw invalid("fileName must not be empty");
        }
        if (sanitizeName(fileName) == null) {
            throw invalid("invalid app package fileName: " + Toml.rustDebug(fileName));
        }
        if (sizeBytes == 0) {
            throw invalid("sizeBytes must be positive");
        }
        if (Long.compareUnsigned(sizeBytes, MAX_PACKAGE_BYTES) > 0) {
            throw invalid("sizeBytes " + Long.toUnsignedString(sizeBytes) + " exceeds the " + MAX_PACKAGE_BYTES + " byte app package cap");
        }
        String sha = SetContentRules.trimUnicode(sha256).toLowerCase(Locale.ROOT);
        if (sha.length() != 64 || !sha.chars().allMatch(ch -> (ch >= '0' && ch <= '9')
                || (ch >= 'a' && ch <= 'f'))) {
            throw invalid("sha256 must be 64 hex characters");
        }
        String uploadId = "upload-" + UUID.randomUUID();
        Path stagingDir = stagingRoot().resolve(uploadId);
        List<Path> expired;
        long live;
        synchronized (this) {
            expired = drainExpired();
            live = uploads.values()
                          .stream()
                          .filter(x -> x.workspaceId == null)
                          .count();
            if (live < APP_PACKAGE_MAX_SESSIONS) {
                uploads.put(
                        uploadId,
                        new Session(null, fileName, null, stagingDir, sizeBytes, sha,
                                null));
            }
        }
        expired.forEach(AttachmentService::removeTree);
        if (live >= APP_PACKAGE_MAX_SESSIONS) {
            throw invalid(live + " app package uploads are in progress (max " + APP_PACKAGE_MAX_SESSIONS + ") \u2014 install or abort one before beginning another");
        }
        sweepOrphanedStaging();
        try {
            Files.createDirectories(stagingDir);
        } catch (IOException e) {
            synchronized (this) {
                uploads.remove(uploadId);
            }
            throw RpcException.internal("create app package staging dir failed: " + FileService.ioText(e));
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("uploadId", uploadId);
        m.put("maxChunkBytes", (long) MAX_CHUNK_BYTES);
        return m;
    }

    /**
     * An app-package upload is open to the user only: any other caller sees
     * it as unknown ({@code require_upload_member}).
     */
    private synchronized boolean hiddenPackage(String uploadId) {
        Session s = uploads.get(uploadId);
        return s != null && s.workspaceId == null && CallerAgent.id() != null;
    }

    /** A claimed, verified app package: the assembled file. */
    record PackageClaim(String uploadId, Path pkg) {}

    /**
     * {@code app_package_upload_claim}: the commit checks, with the session
     * flagged committing until {@link #releasePackage} or
     * {@link #finishPackage}. Throws the {@code upload-invalid} detail as an
     * {@link IllegalStateException}.
     */
    PackageClaim claimPackage(String uploadId) {
        try {
            reclaimIfExpired(uploadId);
        } catch (RpcException e) {
            throw new IllegalStateException(e.getMessage());
        }
        Session s;
        long[] seqs;
        synchronized (this) {
            s = uploads.get(uploadId);
            if (s == null) {
                throw new IllegalStateException("no app package upload in progress: " + uploadId);
            }
            if (s.workspaceId != null) {
                throw new IllegalStateException("upload " + uploadId + " is not an app-package upload");
            }
            if (s.committing) {
                throw new IllegalStateException("upload " + uploadId + " is busy with another install \u2014 retry when it returns");
            }
            s.lastActivity = System.nanoTime();
            long received = s.received();
            if (received != s.declaredSize) {
                throw new IllegalStateException("upload incomplete: received " + received + " of " + s.declaredSize + " declared bytes");
            }
            seqs = s.chunkSizes.keySet()
                    .stream()
                    .mapToLong(Long::longValue)
                    .sorted()
                    .toArray();
            if (seqs.length == 0 || seqs[0] != 0 || seqs[seqs.length - 1] != seqs.length - 1) {
                throw new IllegalStateException("chunk sequence has gaps: got seqs " + Arrays.toString(seqs) + ", expected contiguous from 0");
            }
            s.committing = true;
        }
        Path assembled = s.stagingDir.resolve("assembled");
        try {
            assemble(s.stagingDir, seqs, s.declaredSize, s.declaredSha256, assembled);
        } catch (RpcException e) {
            releasePackage(uploadId);
            throw new IllegalStateException(e.getMessage());
        }
        return new PackageClaim(uploadId, assembled);
    }

    /** End a claim without installing: the upload stays for a retry or an abort. */
    synchronized void releasePackage(String uploadId) {
        Session s = uploads.get(uploadId);
        if (s != null) {
            s.committing = false;
            s.lastActivity = System.nanoTime();
        }
    }

    /** End the upload after a successful install. */
    void finishPackage(String uploadId) {
        Session s;
        synchronized (this) {
            s = uploads.remove(uploadId);
        }
        if (s != null) {
            removeTree(s.stagingDir);
        }
    }

    /** Remove staging dirs no live session owns (left by a crash or restart). */
    private void sweepOrphanedStaging() {
        List<Path> dirs;
        try (var list = Files.list(stagingRoot())) {
            dirs = list.toList();
        } catch (IOException e) {
            return;
        }
        for (Path dir : dirs) {
            boolean live;
            synchronized (this) {
                live = uploads.containsKey(dir.getFileName().toString());
            }
            if (!live) {
                removeTree(dir);
            }
        }
    }

    /** {@code reclaim_upload_if_expired}. */
    private void reclaimIfExpired(String uploadId) {
        Path dir;
        synchronized (this) {
            Session s = uploads.get(uploadId);
            if (s == null || !s.expired(idleTtl())) {
                return;
            }
            uploads.remove(uploadId);
            dir = s.stagingDir;
        }
        removeTree(dir);
        throw invalid("attachment upload " + uploadId + " expired after " + idleTtl().toSeconds() + "s of inactivity — begin a new upload");
    }

    private synchronized String uploadWorkspace(String uploadId) {
        Session s = uploads.get(uploadId);
        return s == null ? null : s.workspaceId;
    }

    private Map<String, Object> chunk(Params p) {
        String uploadId = GitService.requireStr(p, "uploadId");
        long seq = FileService.requireU64(p, "seq");
        String data = GitService.requireStr(p, "data");
        if (hiddenPackage(uploadId)) {
            throw RpcException.notFound("not found: no attachment upload in progress: " + uploadId);
        }
        String ws = uploadWorkspace(uploadId);
        if (ws != null) {
            files.refuseIfRetired(ws);
        }
        byte[] bytes;
        try {
            bytes = AssetService.decodeStandard(SetContentRules.trimUnicode(data));
        } catch (IllegalArgumentException e) {
            throw invalid("chunk data is not valid base64: " + e.getMessage());
        }
        if (bytes.length == 0) {
            throw invalid("chunk data is empty");
        }
        if (bytes.length > MAX_CHUNK_BYTES) {
            throw invalid("chunk of " + bytes.length + " bytes exceeds the " + MAX_CHUNK_BYTES + " byte cap");
        }
        reclaimIfExpired(uploadId);
        Path dir;
        Long prior;
        long total;
        synchronized (this) {
            Session s = uploads.get(uploadId);
            if (s == null) {
                throw RpcException.notFound("not found: no attachment upload in progress: " + uploadId);
            }
            if (s.committing) {
                throw invalid("upload " + uploadId + " is committing — chunks are no longer accepted");
            }
            s.lastActivity = System.nanoTime();
            prior = s.chunkSizes.get(seq);
            total = s.received()
                    - (prior == null ? 0 : prior)
                    + bytes.length;
            if (total > s.declaredSize) {
                throw invalid("received " + total + " bytes exceed the declared attachment size " + s.declaredSize);
            }
            s.chunkSizes.put(seq, (long) bytes.length);
            dir = s.stagingDir;
        }
        try {
            Files.write(dir.resolve(chunkFileName(seq)), bytes);
        } catch (IOException e) {
            synchronized (this) {
                Session s = uploads.get(uploadId);
                if (s != null) {
                    if (prior == null) {
                        s.chunkSizes.remove(seq);
                    } else {
                        s.chunkSizes.put(seq, prior);
                    }
                }
            }
            throw RpcException.internal("write attachment upload chunk failed: " + FileService.ioText(e));
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("uploadId", uploadId);
        m.put("seq", seq);
        m.put("receivedBytes", total);
        return m;
    }

    private Map<String, Object> abort(Params p) {
        String uploadId = GitService.requireStr(p, "uploadId");
        if (hiddenPackage(uploadId)) {
            var m = new LinkedHashMap<String, Object>();
            m.put("uploadId", uploadId);
            m.put("aborted", false);
            return m;
        }
        Session s;
        synchronized (this) {
            Session live = uploads.get(uploadId);
            if (live != null && live.committing) {
                throw invalid("upload " + uploadId + " is committing — wait for the commit to settle");
            }
            s = uploads.remove(uploadId);
        }
        if (s != null) {
            removeTree(s.stagingDir);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("uploadId", uploadId);
        m.put("aborted", s != null);
        return m;
    }

    /** At retire: drop the workspace's live uploads and their staging. */
    void abortWorkspaceUploads(String workspaceId) {
        var dirs = new ArrayList<Path>();
        synchronized (this) {
            uploads.entrySet().removeIf(e -> {
                if (workspaceId.equals(e.getValue().workspaceId)) {
                    dirs.add(e.getValue().stagingDir);
                    return true;
                }
                return false;
            });
        }
        dirs.forEach(AttachmentService::removeTree);
    }

    private Map<String, Object> commit(Params p) {
        String uploadId = GitService.requireStr(p, "uploadId");
        if (hiddenPackage(uploadId)) {
            throw RpcException.notFound("not found: no attachment upload in progress: " + uploadId);
        }
        String ws = uploadWorkspace(uploadId);
        if (ws != null) {
            files.refuseIfRetired(ws);
        }
        reclaimIfExpired(uploadId);
        Session s;
        long[] seqs;
        synchronized (this) {
            s = uploads.get(uploadId);
            if (s == null) {
                throw RpcException.notFound("not found: no attachment upload in progress: " + uploadId);
            }
            if (s.workspaceId == null) {
                throw invalid("upload " + uploadId + " is an app-package upload: use app.install");
            }
            if (s.committing) {
                throw invalid("upload " + uploadId + " is already committing");
            }
            s.lastActivity = System.nanoTime();
            long received = s.received();
            if (received != s.declaredSize) {
                throw invalid("attachment incomplete: received " + received + " of " + s.declaredSize + " declared bytes");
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
            Path assembled = s.stagingDir.resolve("assembled");
            assemble(s.stagingDir, seqs, s.declaredSize, s.declaredSha256, assembled);
            Keyed keyed = s.idempotencyKey == null ? null : new Keyed(s.idempotencyKey, s.fingerprint(), s.declaredSha256);
            files.refuseIfRetired(s.workspaceId);
            Map<String, Object> result = placeRegistered(s.workspaceId, s.fileName, new Source(null, assembled), s.mimeType, keyed);
            synchronized (this) {
                uploads.remove(uploadId);
            }
            removeTree(s.stagingDir);
            return result;
        } catch (RuntimeException e) {
            synchronized (this) {
                s.committing = false;
                s.lastActivity = System.nanoTime();
            }
            throw e;
        }
    }

    /**
     * {@code assemble_and_verify}: concatenate the chunks in order and check
     * size and SHA-256.
     */
    private static void assemble(Path staging, long[] seqs, long declaredSize,
            String declaredSha, Path assembled) {
        MessageDigest digest = sha256();
        long total = 0;
        try (OutputStream out = Files.newOutputStream(assembled)) {
            for (long seq : seqs) {
                byte[] bytes;
                try {
                    bytes = Files.readAllBytes(staging.resolve(chunkFileName(seq)));
                } catch (NoSuchFileException e) {
                    throw invalid("chunk " + seq + " is still being written — wait for the chunk call to return, then retry the commit");
                } catch (IOException e) {
                    throw RpcException.internal("read staged chunk " + seq + " failed: " + FileService.ioText(e));
                }
                digest.update(bytes);
                total += bytes.length;
                out.write(bytes);
            }
        } catch (IOException e) {
            throw RpcException.internal("assemble attachment failed: " + FileService.ioText(e));
        }
        if (total != declaredSize) {
            throw invalid("assembled attachment is " + total + " bytes, expected " + declaredSize + " — a chunk may still be being written; wait for the chunk call to return, then retry the commit");
        }
        String actual = HexFormat.of().formatHex(digest.digest());
        if (!actual.equals(declaredSha)) {
            throw invalid("attachment checksum mismatch: expected sha256 " + declaredSha + ", got " + actual);
        }
    }
}
