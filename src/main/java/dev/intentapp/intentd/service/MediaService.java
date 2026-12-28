package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.Base64.Decoder;
import java.util.Base64.Encoder;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import dev.intentapp.intentd.config.TokenStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.transport.UdsServer;
import dev.intentapp.intentd.transport.WsServer;

/**
 * Native HTTP {@code Range} binary media streaming ({@code media.mintTicket},
 * {@code GET}/{@code HEAD /media/<ticket>}, and executor {@code /node/media};
 * protocol §1.5, §2.8, §5.9; {@code mediaStream: 1}, intentd #4763).
 */
public final class MediaService implements WsServer.MediaEndpoint, UdsServer.MediaEndpoint {
    public static final long MAX_MEDIA_STREAM_BYTES = 2L * 1024 * 1024 * 1024;
    public static final long MEDIA_TICKET_TTL_SECS = 15L * 60;
    public static final String UNSUPPORTED_MEDIA_TYPE_CODE = "unsupported-media-type";
    public static final String MEDIA_PATH_PREFIX = "/media/";
    public static final int MAX_CONCURRENT_MEDIA_STREAMS = 64;
    public static final int MAX_MEDIA_STREAMS_PER_PRINCIPAL = 16;

    private static final int KEEPALIVE_IDLE_TIMEOUT_MS = 30_000;
    private static final int UDS_HEAD_TIMEOUT_MS = 10_000;
    private static final int MAX_KEEPALIVE_REQUESTS = 256;
    private static final int MAX_HEAD_BYTES = 16 * 1024;
    private static final int DISK_STREAM_CHUNK_BYTES = 64 * 1024;
    private static final int REMOTE_HOME_CHUNK_BYTES = 1024 * 1024;

    private static final Set<String> ALLOWED_MEDIA_MIME_TYPES = Set.of("image/png", "image/jpeg", "image/gif", "image/webp", "video/mp4", "video/webm");

    private static final byte[][] ACTIVE_SIGNATURES = {
        "<svg".getBytes(StandardCharsets.US_ASCII),
        "<!doctype".getBytes(StandardCharsets.US_ASCII),
        "<html".getBytes(StandardCharsets.US_ASCII),
        "<?xml".getBytes(StandardCharsets.US_ASCII),
        "<script".getBytes(StandardCharsets.US_ASCII),
        "<iframe".getBytes(StandardCharsets.US_ASCII),
        "<head".getBytes(StandardCharsets.US_ASCII),
        "<body".getBytes(StandardCharsets.US_ASCII)
    };

    private static final Encoder B64URL_ENC = Base64.getUrlEncoder().withoutPadding();
    private static final Decoder B64URL_DEC = Base64.getUrlDecoder();

    private final Store store;
    private final FileService files;
    private final Path assetsRoot;
    private final TokenStore tokens;
    private final WsServer wsServer;
    private volatile Sharing sharing;
    private volatile Homes homes;

    private final String tenantId = "default";
    private final String activeKeyId = "ephemeral";
    private final byte[] signingKey = new byte[32];

    private final MediaStreamLimiter limiter = new MediaStreamLimiter(MAX_CONCURRENT_MEDIA_STREAMS, MAX_MEDIA_STREAMS_PER_PRINCIPAL);
    private final Set<ActiveStream> activeStreams = ConcurrentHashMap.newKeySet();

    public MediaService(Store store, FileService files, Path assetsRoot,
                        TokenStore tokens, WsServer wsServer) {
        this.store = store;
        this.files = files;
        this.assetsRoot = assetsRoot;
        this.tokens = tokens;
        this.wsServer = wsServer;
        new SecureRandom().nextBytes(signingKey);
    }

    public void useSharing(Sharing sharing) {
        this.sharing = sharing;
    }

    public void useRemoteAgents(RemoteAgents remoteAgents) {
        this.homes = remoteAgents == null ? null : remoteAgents.homes;
    }

    public void register(Router router) {
        router.register("media.mintTicket", this::mintTicket);
    }

    // ---- predicates & ETag helpers ----------------------------------------------------------------

    public static boolean isAllowedMediaMime(String mime) {
        if (mime == null) {
            return false;
        }
        int semi = mime.indexOf(';');
        String base = (semi < 0 ? mime : mime.substring(0, semi)).strip().toLowerCase(Locale.ROOT);
        return ALLOWED_MEDIA_MIME_TYPES.contains(base);
    }

    public static String mediaMimeFromExtension(String path) {
        if (path == null) {
            return null;
        }
        int dot = path.lastIndexOf('.');
        if (dot < 0 || dot + 1 >= path.length()) {
            return null;
        }
        String ext = path.substring(dot + 1).toLowerCase(Locale.ROOT);
        return switch (ext) {
            case "png" -> "image/png";
            case "jpg", "jpeg" -> "image/jpeg";
            case "gif" -> "image/gif";
            case "webp" -> "image/webp";
            case "mp4" -> "video/mp4";
            case "webm" -> "video/webm";
            default -> null;
        };
    }

    public static boolean hasActiveContentSignature(byte[] prefix, int len) {
        if (prefix == null || len <= 0) {
            return false;
        }
        int offset = 0;
        if (len >= 3
                && (prefix[0] & 0xFF) == 0xEF
                && (prefix[1] & 0xFF) == 0xBB
                && (prefix[2] & 0xFF) == 0xBF) {
            offset = 3;
        }
        while (offset < len && isAsciiWhitespace(prefix[offset] & 0xFF)) {
            offset++;
        }
        if (offset >= len) {
            return false;
        }
        int rem = len - offset;
        for (byte[] sig : ACTIVE_SIGNATURES) {
            if (rem < sig.length) {
                continue;
            }
            boolean match = true;
            for (int i = 0; i < sig.length; i++) {
                int a = prefix[offset + i] & 0xFF;
                if (a >= 'A' && a <= 'Z') {
                    a += 32;
                }
                if (a != (sig[i] & 0xFF)) {
                    match = false;
                    break;
                }
            }
            if (match) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAsciiWhitespace(int b) {
        return b == ' '
                || b == '\t'
                || b == '\n'
                || b == '\r'
                || b == 0x0C;
    }

    public static String fileEtag(long mtimeSecs, int mtimeNanos, long size) {
        return "\""
                + Long.toHexString(mtimeSecs)
                + "-"
                + Integer.toHexString(mtimeNanos)
                + "-"
                + Long.toHexString(size)
                + "\"";
    }

    public static String assetEtag(String assetId, long size) {
        return "\"asset-" + assetId + "-" + Long.toHexString(size) + "\"";
    }

    public static String redactMediaPath(String path) {
        return path != null && path.startsWith(MEDIA_PATH_PREFIX)
                ? "/media/<redacted>"
                : path;
    }

    public static String extractMediaTicket(String path) {
        if (path == null || !path.startsWith(MEDIA_PATH_PREFIX)) {
            return null;
        }
        String rest = path.substring(MEDIA_PATH_PREFIX.length());
        if (rest.isEmpty()
                || rest.indexOf('/') >= 0
                || rest.indexOf('\\') >= 0
                || rest.length() > 4096) {
            return null;
        }
        return rest;
    }

    public static String percentDecodeHeader(String input) {
        if (input == null) {
            return null;
        }
        byte[] bytes = input.getBytes(StandardCharsets.ISO_8859_1);
        var out = new ByteArrayOutputStream(bytes.length);
        int i = 0;
        while (i < bytes.length) {
            if (bytes[i] == '%') {
                if (i + 2 >= bytes.length) {
                    return null;
                }
                int hi = Character.digit((char) (bytes[i + 1] & 0xFF), 16);
                int lo = Character.digit((char) (bytes[i + 2] & 0xFF), 16);
                if (hi < 0 || lo < 0) {
                    return null;
                }
                out.write((hi << 4) | lo);
                i += 3;
            } else {
                out.write(bytes[i]);
                i++;
            }
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    // ---- HMAC ticket signing & verification -------------------------------------------------------

    private static byte[] hmacSha256(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private String signTicket(Map<String, Object> payload) {
        byte[] json = Json.write(payload).getBytes(StandardCharsets.UTF_8);
        String encodedPayload = B64URL_ENC.encodeToString(json);
        byte[] mac = hmacSha256(signingKey, encodedPayload.getBytes(StandardCharsets.US_ASCII));
        return encodedPayload + "." + B64URL_ENC.encodeToString(mac);
    }

    private enum VerifyStatus {
        OK,
        MALFORMED,
        UNKNOWN_KEY,
        BAD_SIGNATURE,
        EXPIRED,
        WRONG_TENANT
    }

    private record VerifiedTicket(
            VerifyStatus status,
            String tid,
            String sub,
            String credKind,
            String credTokenHash,
            String wid,
            String sourceKind,
            String sourcePath,
            String sourceGitRootId,
            String sourceAssetId) {}

    @SuppressWarnings("unchecked")
    private VerifiedTicket verifyTicket(String raw, long nowUnix) {
        int dot = raw.indexOf('.');
        if (dot <= 0 || dot + 1 >= raw.length() || raw.indexOf('.', dot + 1) >= 0) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        String encodedPayload = raw.substring(0, dot);
        String encodedMac = raw.substring(dot + 1);
        byte[] macBytes;
        byte[] payloadBytes;
        try {
            macBytes = B64URL_DEC.decode(encodedMac);
            if (macBytes.length != 32) {
                return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                        null, null, null, null);
            }
            payloadBytes = B64URL_DEC.decode(encodedPayload);
        } catch (IllegalArgumentException e) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        Object parsed;
        try {
            parsed = Json.parse(new String(payloadBytes, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!(parsed instanceof Map<?, ?> m)) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!(m.get("v") instanceof Number vn) || vn.longValue() != 1L) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        String kid = m.get("kid") instanceof String s ? s : "";
        String tid = m.get("tid") instanceof String s ? s : "";
        String wid = m.get("wid") instanceof String s ? s : "";
        String jti = m.get("jti") instanceof String s ? s : "";
        String sub = m.get("sub") instanceof String s ? s : "";
        if (kid.isEmpty()
                || tid.isEmpty()
                || wid.isEmpty()
                || jti.isEmpty()) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!(m.get("exp") instanceof Number expNum)) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!(m.get("cred") instanceof Map<?, ?> credMap) || !(credMap.get("kind") instanceof String credKind)) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        String credTokenHash = credMap.get("tokenHash") instanceof String s ? s : null;
        if (!(m.get("source") instanceof Map<?, ?> srcMap) || !(srcMap.get("kind") instanceof String srcKind)) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        String srcPath = srcMap.get("path") instanceof String s ? s : null;
        String srcGitRootId = srcMap.get("gitRootId") instanceof String s ? s : null;
        String srcAssetId = srcMap.get("assetId") instanceof String s ? s : null;
        if ("file".equals(srcKind) && srcPath == null) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if ("asset".equals(srcKind) && srcAssetId == null) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!"file".equals(srcKind) && !"asset".equals(srcKind)) {
            return new VerifiedTicket(VerifyStatus.MALFORMED, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!tenantId.equals(tid)) {
            return new VerifiedTicket(VerifyStatus.WRONG_TENANT, null, null, null, null, null,
                    null, null, null, null);
        }
        if (!activeKeyId.equals(kid)) {
            return new VerifiedTicket(VerifyStatus.UNKNOWN_KEY, null, null, null, null, null,
                    null, null, null, null);
        }
        byte[] expectedMac = hmacSha256(signingKey, encodedPayload.getBytes(StandardCharsets.US_ASCII));
        if (!MessageDigest.isEqual(expectedMac, macBytes)) {
            return new VerifiedTicket(VerifyStatus.BAD_SIGNATURE, null, null, null, null, null,
                    null, null, null, null);
        }
        if (expNum.longValue() <= nowUnix) {
            return new VerifiedTicket(VerifyStatus.EXPIRED, null, null, null, null, null,
                    null, null, null, null);
        }
        return new VerifiedTicket(VerifyStatus.OK, tid, sub, credKind, credTokenHash, wid,
                srcKind, srcPath, srcGitRootId, srcAssetId);
    }

    // ---- HTTP Range parsing -----------------------------------------------------------------------

    record ByteRange(long start, long endInclusive) {
        long length() {
            return endInclusive - start + 1L;
        }
    }

    enum RangeKind {
        SATISFIED,
        UNSATISFIABLE,
        FALLBACK_FULL
    }

    record ParsedRange(RangeKind kind, ByteRange range) {}

    static ParsedRange parseByteRange(String header, long totalSize) {
        String trimmed = header.strip();
        if (!trimmed.startsWith("bytes=")) {
            return new ParsedRange(RangeKind.UNSATISFIABLE, null);
        }
        String spec = trimmed.substring("bytes=".length());
        if (spec.indexOf(',') >= 0) {
            return new ParsedRange(RangeKind.FALLBACK_FULL, null);
        }
        if (totalSize <= 0) {
            return new ParsedRange(RangeKind.UNSATISFIABLE, null);
        }
        int dash = spec.indexOf('-');
        if (dash < 0) {
            return new ParsedRange(RangeKind.UNSATISFIABLE, null);
        }
        String startStr = spec.substring(0, dash).strip();
        String endStr = spec.substring(dash + 1).strip();
        if (startStr.isEmpty() && endStr.isEmpty()) {
            return new ParsedRange(RangeKind.UNSATISFIABLE, null);
        }
        if (startStr.isEmpty()) {
            long suffix = parseU64(endStr);
            if (suffix <= 0) {
                return new ParsedRange(RangeKind.UNSATISFIABLE, null);
            }
            long start = suffix >= totalSize ? 0L : totalSize - suffix;
            return new ParsedRange(RangeKind.SATISFIED, new ByteRange(start, totalSize - 1L));
        }
        long start = parseU64(startStr);
        if (start < 0 || start >= totalSize) {
            return new ParsedRange(RangeKind.UNSATISFIABLE, null);
        }
        long endInclusive;
        if (endStr.isEmpty()) {
            endInclusive = totalSize - 1L;
        } else {
            long end = parseU64(endStr);
            if (end < 0 || end < start) {
                return new ParsedRange(RangeKind.UNSATISFIABLE, null);
            }
            endInclusive = Math.min(end, totalSize - 1L);
        }
        return new ParsedRange(RangeKind.SATISFIED, new ByteRange(start, endInclusive));
    }

    private static long parseU64(String s) {
        if (s == null || s.isEmpty()) {
            return -1L;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    static boolean ifRangeMatches(String ifRange, String etag) {
        if (ifRange == null || ifRange.isBlank()) {
            return true;
        }
        String val = ifRange.strip();
        return val.startsWith("\"") && val.equals(etag);
    }

    // ---- concurrency limiter ----------------------------------------------------------------------

    private static final class MediaStreamLimiter {
        private final Semaphore global;
        private final Map<String, Integer> perPrincipal = new HashMap<>();
        private final int maxPerPrincipal;

        MediaStreamLimiter(int maxGlobal, int maxPerPrincipal) {
            this.global = new Semaphore(maxGlobal);
            this.maxPerPrincipal = maxPerPrincipal;
        }

        AutoCloseable tryAcquire(String principalKey) {
            if (!global.tryAcquire()) {
                return null;
            }
            synchronized (perPrincipal) {
                int held = perPrincipal.getOrDefault(principalKey, 0);
                if (held >= maxPerPrincipal) {
                    global.release();
                    return null;
                }
                perPrincipal.put(principalKey, held + 1);
            }
            var released = new AtomicBoolean(false);
            return () -> {
                if (!released.compareAndSet(false, true)) {
                    return;
                }
                synchronized (perPrincipal) {
                    int next = perPrincipal.getOrDefault(principalKey, 0) - 1;
                    if (next <= 0) {
                        perPrincipal.remove(principalKey);
                    } else {
                        perPrincipal.put(principalKey, next);
                    }
                }
                global.release();
            };
        }
    }

    // ---- active stream tracking for revocation / shutdown -----------------------------------------

    private static final class ActiveStream {
        final String principalId; // null for legacy owner / uds / dev
        final boolean legacyOwner;
        final AtomicBoolean closed = new AtomicBoolean(false);
        final Runnable closer;

        ActiveStream(String principalId, boolean legacyOwner, Runnable closer) {
            this.principalId = principalId;
            this.legacyOwner = legacyOwner;
            this.closer = closer;
        }

        void abort() {
            if (closed.compareAndSet(false, true)) {
                closer.run();
            }
        }
    }

    @Override
    public void closeAll() {
        for (var s : List.copyOf(activeStreams)) {
            s.abort();
        }
    }

    @Override
    public void closeRotatedOwners() {
        for (var s : List.copyOf(activeStreams)) {
            if (s.legacyOwner) {
                s.abort();
            }
        }
    }

    @Override
    public void closePrincipal(String principalId) {
        if (principalId == null) {
            return;
        }
        for (var s : List.copyOf(activeStreams)) {
            if (principalId.equals(s.principalId)) {
                s.abort();
            }
        }
    }

    // ---- media inspection & resolution ------------------------------------------------------------

    private record MediaMeta(String mimeType, long size, String etag,
            boolean immutable) {}

    private record OpenedMedia(MediaMeta meta, Path localFile, String remoteWorkspaceId,
            String remotePath, String remoteGitRootId) {}

    private static final class MediaError extends RuntimeException {
        final int httpStatus;
        final String httpReason;
        final int rpcCode;
        final String dataCode;

        MediaError(int httpStatus, String httpReason, int rpcCode,
                   String message, String dataCode) {
            super(message);
            this.httpStatus = httpStatus;
            this.httpReason = httpReason;
            this.rpcCode = rpcCode;
            this.dataCode = dataCode;
        }

        RpcException toRpc() {
            return new RpcException(rpcCode, getMessage(),
                    dataCode == null ? null : Map.of("code", dataCode));
        }
    }

    private OpenedMedia openMedia(String workspaceId, String sourceKind, String path,
            String gitRootId, String assetId) {
        if (store.tx(db -> store.findWorkspace(db, workspaceId)).isEmpty() && !WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "not found: workspace " + workspaceId, null);
        }
        if ("asset".equals(sourceKind)) {
            return openAsset(workspaceId, assetId);
        }
        return openFile(workspaceId, path, gitRootId);
    }

    @SuppressWarnings("unchecked")
    private OpenedMedia openAsset(String workspaceId, String rawAsset) {
        if (rawAsset == null || rawAsset.isEmpty()) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "invalid params: assetId is required", null);
        }
        String assetId;
        try {
            assetId = AssetService.parseAssetId(rawAsset);
        } catch (RpcException e) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, e.getMessage(), null);
        }
        Path base = assetsRoot.toAbsolutePath().normalize();
        Path dir = base.resolve(workspaceId).normalize();
        Path full = dir.resolve(assetId).normalize();
        if (!base.equals(dir.getParent()) || !dir.equals(full.getParent())) {
            throw new MediaError(404, "Not Found", RpcException.INTERNAL, "Failed to read asset: No such file or directory (os error 2)", null);
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(full, BasicFileAttributes.class);
        } catch (IOException e) {
            throw new MediaError(404, "Not Found", RpcException.INTERNAL, "Failed to read asset: No such file or directory (os error 2)", null);
        }
        if (!attrs.isRegularFile()) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "asset is not a regular file", null);
        }
        long size = attrs.size();
        if (size > MAX_MEDIA_STREAM_BYTES) {
            throw new MediaError(413, "Payload Too Large", RpcException.INVALID_PARAMS,
                    "asset exceeds " + MAX_MEDIA_STREAM_BYTES + " byte streaming limit", null);
        }
        String mime = null;
        Path sidecar = dir.resolve(assetId + ".meta.json");
        if (Files.isRegularFile(sidecar)) {
            try {
                if (Json.parse(Files.readString(sidecar, StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("mimeType") instanceof String mt && !mt.isBlank()) {
                    mime = mt.strip();
                }
            } catch (IOException | RuntimeException ignored) {
                // Fall back to extension.
            }
        }
        if (mime == null) {
            mime = AssetService.mimeFromExtension(assetId);
        }
        if (!isAllowedMediaMime(mime)) {
            throw new MediaError(415, "Unsupported Media Type", RpcException.INVALID_PARAMS,
                    UNSUPPORTED_MEDIA_TYPE_CODE + ": disallowed media MIME type: " + mime, UNSUPPORTED_MEDIA_TYPE_CODE);
        }
        if (size > 0) {
            checkLocalActiveSignature(full);
        }
        return new OpenedMedia(new MediaMeta(mime, size, assetEtag(assetId, size), true),
                full, null, null, null);
    }

    @SuppressWarnings("unchecked")
    private OpenedMedia openFile(String workspaceId, String relPath, String gitRootId) {
        if (relPath == null || relPath.isEmpty()) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "invalid params: path is required", null);
        }
        String mime = mediaMimeFromExtension(relPath);
        if (mime == null) {
            throw new MediaError(415, "Unsupported Media Type", RpcException.INVALID_PARAMS,
                    UNSUPPORTED_MEDIA_TYPE_CODE + ": unsupported file extension for media streaming", UNSUPPORTED_MEDIA_TYPE_CODE);
        }
        // Remote workspace home (orchestrator mode): inspect via homeCall file.stat + file.readChunk.
        Homes h = homes;
        if (DaemonMode.orchestrator() && h != null && h.get(workspaceId) != null) {
            var statParams = new LinkedHashMap<String, Object>();
            statParams.put("workspaceId", workspaceId);
            statParams.put("path", relPath);
            if (gitRootId != null && !gitRootId.isEmpty()) {
                statParams.put("gitRootId", gitRootId);
            }
            Map<String, Object> stat;
            try {
                stat = (Map<String, Object>) h.call(workspaceId, "file.stat", statParams);
            } catch (RpcException e) {
                throw new MediaError(404, "Not Found", e.code(), e.getMessage(),
                        null);
            }
            if (!Boolean.TRUE.equals(stat.get("exists")) || Boolean.TRUE.equals(stat.get("isDirectory"))) {
                throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "path is not a regular file: " + relPath, null);
            }
            long size = stat.get("size") instanceof Number n ? n.longValue() : 0L;
            if (size > MAX_MEDIA_STREAM_BYTES) {
                throw new MediaError(413, "Payload Too Large", RpcException.INVALID_PARAMS,
                        "file exceeds " + MAX_MEDIA_STREAM_BYTES + " byte streaming limit", null);
            }
            if (size > 0) {
                var probeParams = new LinkedHashMap<String, Object>(statParams);
                probeParams.put("offset", 0L);
                probeParams.put("length", Math.min(size, 64L));
                try {
                    var chunk = (Map<String, Object>) h.call(workspaceId, "file.readChunk", probeParams);
                    if (chunk.get("content") instanceof String b64 && !b64.isEmpty()) {
                        byte[] prefix = Base64.getDecoder().decode(b64);
                        if (hasActiveContentSignature(prefix, prefix.length)) {
                            throw new MediaError(415, "Unsupported Media Type", RpcException.INVALID_PARAMS,
                                    UNSUPPORTED_MEDIA_TYPE_CODE + ": active content signature rejected", UNSUPPORTED_MEDIA_TYPE_CODE);
                        }
                    }
                } catch (MediaError me) {
                    throw me;
                } catch (RpcException e) {
                    throw new MediaError(404, "Not Found", e.code(), e.getMessage(),
                            null);
                }
            }
            long mtimeSecs = 0L;
            int mtimeNanos = 0;
            if (stat.get("modifiedAt") instanceof String iso) {
                try {
                    Instant inst = Instant.parse(iso);
                    mtimeSecs = inst.getEpochSecond();
                    mtimeNanos = inst.getNano();
                } catch (RuntimeException ignored) {
                    // Use 0.
                }
            }
            return new OpenedMedia(new MediaMeta(mime, size, fileEtag(mtimeSecs, mtimeNanos, size), false),
                    null, workspaceId, relPath, gitRootId);
        }

        // Local workspace checkout file.
        String root;
        try {
            root = files.readRoot(workspaceId, gitRootId);
        } catch (RpcException e) {
            throw new MediaError(404, "Not Found", e.code(), e.getMessage(),
                    null);
        }
        if (root == null || root.isEmpty()) {
            throw new MediaError(404, "Not Found", RpcException.INTERNAL, "access denied: empty workspace root", null);
        }
        Path full;
        try {
            full = FileService.resolveWithin(root, relPath);
        } catch (RpcException e) {
            throw new MediaError(404, "Not Found", e.code(), e.getMessage(),
                    null);
        }
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(full, BasicFileAttributes.class);
        } catch (IOException e) {
            throw new MediaError(404, "Not Found", RpcException.INTERNAL, "file not found: " + FileService.ioText(e), null);
        }
        if (!attrs.isRegularFile()) {
            throw new MediaError(404, "Not Found", RpcException.INVALID_PARAMS, "path is not a regular file: " + relPath, null);
        }
        long size = attrs.size();
        if (size > MAX_MEDIA_STREAM_BYTES) {
            throw new MediaError(413, "Payload Too Large", RpcException.INVALID_PARAMS,
                    "file exceeds " + MAX_MEDIA_STREAM_BYTES + " byte streaming limit", null);
        }
        if (size > 0) {
            checkLocalActiveSignature(full);
        }
        Instant mtime = attrs.lastModifiedTime().toInstant();
        return new OpenedMedia(
                new MediaMeta(
                        mime,
                        size,
                        fileEtag(mtime.getEpochSecond(), mtime.getNano(), size),
                        false),
                full,
                null,
                null,
                null);
    }

    private static void checkLocalActiveSignature(Path full) {
        byte[] prefix = new byte[64];
        int n;
        try (InputStream in = Files.newInputStream(full)) {
            n = in.read(prefix);
        } catch (IOException e) {
            throw new MediaError(404, "Not Found", RpcException.INTERNAL, "file open failed: " + FileService.ioText(e), null);
        }
        if (n > 0 && hasActiveContentSignature(prefix, n)) {
            throw new MediaError(415, "Unsupported Media Type", RpcException.INVALID_PARAMS,
                    UNSUPPORTED_MEDIA_TYPE_CODE + ": active content signature rejected", UNSUPPORTED_MEDIA_TYPE_CODE);
        }
    }

    // ---- RPC: media.mintTicket --------------------------------------------------------------------

    private Map<String, Object> mintTicket(Params p, Connection c) {
        String workspaceId = p.raw().get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (workspaceId == null) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        if (!(p.raw().get("source") instanceof Map<?, ?> srcRaw)) {
            throw RpcException.invalidParams("missing required field 'source'");
        }
        String kind = srcRaw.get("kind") instanceof String s ? s : null;
        var source = new LinkedHashMap<String, Object>();
        String path = null;
        String gitRootId = null;
        String assetId = null;
        if ("file".equals(kind)) {
            if (!(srcRaw.get("path") instanceof String fp)) {
                throw RpcException.invalidParams("invalid source: missing field 'path'");
            }
            path = fp;
            source.put("kind", "file");
            source.put("path", fp);
            if (srcRaw.get("gitRootId") instanceof String gr && !gr.isEmpty()) {
                gitRootId = gr;
                source.put("gitRootId", gr);
            }
        } else if ("asset".equals(kind)) {
            if (!(srcRaw.get("assetId") instanceof String aid)) {
                throw RpcException.invalidParams("invalid source: missing field 'assetId'");
            }
            assetId = aid;
            source.put("kind", "asset");
            source.put("assetId", aid);
        } else {
            throw RpcException.invalidParams("invalid source: unknown kind");
        }

        OpenedMedia opened;
        try {
            opened = openMedia(workspaceId, kind, path, gitRootId, assetId);
        } catch (MediaError e) {
            throw e.toRpc();
        }

        var cred = new LinkedHashMap<String, Object>();
        String sub;
        String primary = store.primaryPrincipalId();
        if (c == null || c.isLocal()) {
            cred.put("kind", "uds");
            sub = primary != null ? primary : "local";
        } else if (wsServer != null && wsServer.isInsecure()) {
            cred.put("kind", "insecureDev");
            sub = c.principalId() != null
                    ? c.principalId()
                    : (primary != null ? primary : "dev");
        } else if (c.principalId() != null) {
            String bearer = c.bearerToken();
            if (bearer == null || bearer.isEmpty()) {
                throw RpcException.internal("cannot bind principal media ticket without token hash");
            }
            cred.put("kind", "principal");
            cred.put("tokenHash", Sharing.hashSecret(bearer));
            sub = c.principalId();
        } else {
            String bearer = c.bearerToken();
            if (bearer == null || bearer.isEmpty()) {
                throw RpcException.internal("cannot bind legacy media ticket without token hash");
            }
            cred.put("kind", "legacy");
            cred.put("tokenHash", Sharing.hashSecret(bearer));
            sub = primary != null ? primary : "owner";
        }

        long exp = Instant.now().getEpochSecond() + MEDIA_TICKET_TTL_SECS;
        var payload = new LinkedHashMap<String, Object>();
        payload.put("v", 1L);
        payload.put("kid", activeKeyId);
        payload.put("jti", UUID.randomUUID().toString());
        payload.put("tid", tenantId);
        payload.put("sub", sub);
        payload.put("cred", cred);
        payload.put("wid", workspaceId);
        payload.put("source", source);
        payload.put("exp", exp);

        String ticket = signTicket(payload);
        String expiresAt = DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochSecond(exp)
                .atOffset(ZoneOffset.UTC));
        var result = new LinkedHashMap<String, Object>();
        result.put("ticket", ticket);
        result.put("path", MEDIA_PATH_PREFIX + ticket);
        result.put("expiresAt", expiresAt);
        result.put("mimeType", opened.meta().mimeType());
        result.put("size", opened.meta().size());
        result.put("etag", opened.meta().etag());
        return result;
    }

    // ---- HTTP /media/<ticket> serving (WSS and UDS) -----------------------------------------------

    @Override
    public void serveWss(
            Socket socket,
            InputStream in,
            OutputStream out,
            String method,
            String path,
            Map<String, String> headers,
            Predicate<String> originAllowed)
            throws IOException {
        serveLoop(() -> {
            try {
                socket.close();
            } catch (IOException ignored) {
                // Already closed.
            }
        },
                ms -> {
            try {
                socket.setSoTimeout(ms);
            } catch (IOException ignored) {
                // Closing.
            }
        },
                in,
                out, new HttpHead(method, path, headers), false, originAllowed);
    }

    @Override
    public void serveUds(InputStream in, OutputStream out, Runnable closer) throws IOException {
        HttpHead first = readHttpHead(in);
        if (first == null) {
            reject(out, 400, "Bad Request", null);
            return;
        }
        if (!first.path().startsWith(MEDIA_PATH_PREFIX)) {
            reject(out, 404, "Not Found", null);
            return;
        }
        serveLoop(closer, ms -> {}, in, out, first,
                true, origin -> true);
    }

    private record HttpHead(String method, String path, Map<String, String> headers) {
        String header(String name) {
            return headers.get(name);
        }
    }

    private void serveLoop(
            Runnable closer,
            IntConsumer setTimeoutMs,
            InputStream in,
            OutputStream out,
            HttpHead first,
            boolean isUds,
            Predicate<String> originAllowed)
            throws IOException {
        HttpHead current = first;
        for (int reqIdx = 0; reqIdx < MAX_KEEPALIVE_REQUESTS; reqIdx++) {
            String connHdr = current.header("connection");
            boolean wantsKeepAlive = reqIdx + 1 < MAX_KEEPALIVE_REQUESTS && (connHdr == null || !connHdr.equalsIgnoreCase("close"));
            boolean keepAlive = serveOneRequest(closer, out, current, isUds, originAllowed, wantsKeepAlive);
            if (!keepAlive) {
                return;
            }
            setTimeoutMs.accept(KEEPALIVE_IDLE_TIMEOUT_MS);
            HttpHead next;
            try {
                next = readHttpHead(in);
            } catch (SocketTimeoutException e) {
                return;
            }
            if (next == null) {
                return;
            }
            if (!next.path().startsWith(MEDIA_PATH_PREFIX)) {
                reject(out, 404, "Not Found", null);
                return;
            }
            current = next;
        }
    }

    private boolean serveOneRequest(Runnable closer, OutputStream out, HttpHead head,
            boolean isUds, Predicate<String> originAllowed, boolean wantsKeepAlive)
            throws IOException {
        boolean isHead = "HEAD".equalsIgnoreCase(head.method());
        boolean isGet = "GET".equalsIgnoreCase(head.method());
        if (!isGet && !isHead) {
            reject(out, 405, "Method Not Allowed", "Allow: GET, HEAD\r\n");
            return false;
        }
        String origin = head.header("origin");
        if (!isUds && !originAllowed.test(origin)) {
            reject(out, 403, "Forbidden", null);
            return false;
        }
        String rawTicket = extractMediaTicket(head.path());
        if (rawTicket == null) {
            reject(out, 404, "Not Found", null);
            return false;
        }
        VerifiedTicket ticket = verifyTicket(rawTicket, Instant.now().getEpochSecond());
        if (ticket.status() == VerifyStatus.WRONG_TENANT) {
            reject(out, 403, "Forbidden", null);
            return false;
        }
        if (ticket.status() != VerifyStatus.OK) {
            reject(out, 401, "Unauthorized", null);
            return false;
        }

        // Re-validate bound credential on every request.
        boolean legacyOwner = false;
        String boundPrincipal = null;
        boolean insecure = wsServer != null && wsServer.isInsecure();
        switch (ticket.credKind()) {
            case "uds" -> {
                if (!isUds) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
            }
            case "insecureDev" -> {
                if (isUds || !insecure) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
            }
            case "legacy" -> {
                if (isUds || insecure || ticket.credTokenHash() == null) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
                String currentHash = Sharing.hashSecret(tokens.token());
                if (!MessageDigest.isEqual(ticket.credTokenHash().getBytes(StandardCharsets.UTF_8),
                        currentHash.getBytes(StandardCharsets.UTF_8))) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
                legacyOwner = true;
            }
            case "principal" -> {
                if (isUds || insecure || ticket.credTokenHash() == null || sharing == null) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
                String resolved = sharing.resolveCredentialByHash(ticket.credTokenHash());
                if (resolved == null || !resolved.equals(ticket.sub())) {
                    reject(out, 401, "Unauthorized", null);
                    return false;
                }
                if (!sharing.canSeeWorkspace(resolved, ticket.wid())) {
                    reject(out, 403, "Forbidden", null);
                    return false;
                }
                boundPrincipal = resolved;
            }
            default -> {
                reject(out, 401, "Unauthorized", null);
                return false;
            }
        }

        AutoCloseable permit = limiter.tryAcquire(ticket.sub());
        if (permit == null) {
            reject(out, 503, "Service Unavailable", "Retry-After: 5\r\n");
            return false;
        }
        var active = new ActiveStream(boundPrincipal, legacyOwner, closer);
        activeStreams.add(active);
        try {
            OpenedMedia opened;
            try {
                opened = openMedia(ticket.wid(), ticket.sourceKind(), ticket.sourcePath(),
                        ticket.sourceGitRootId(), ticket.sourceAssetId());
            } catch (MediaError e) {
                reject(out, e.httpStatus, e.httpReason, null);
                return false;
            }
            MediaMeta meta = opened.meta();
            if (!isAllowedMediaMime(meta.mimeType())) {
                reject(out, 415, "Unsupported Media Type", null);
                return false;
            }

            String inm = head.header("if-none-match");
            if (inm != null && (inm.strip().equals(meta.etag()) || inm.strip().equals("*"))) {
                String common = formatCommonHeaders(meta, origin, wantsKeepAlive);
                out.write(("HTTP/1.1 304 Not Modified\r\n" + common + "\r\n").getBytes(StandardCharsets.US_ASCII));
                out.flush();
                return wantsKeepAlive;
            }

            ByteRange effectiveRange = null;
            String rangeHdr = head.header("range");
            if (rangeHdr != null && ifRangeMatches(head.header("if-range"), meta.etag())) {
                ParsedRange pr = parseByteRange(rangeHdr, meta.size());
                if (pr.kind() == RangeKind.UNSATISFIABLE) {
                    reject(out, 416, "Range Not Satisfiable", "Accept-Ranges: bytes\r\nContent-Range: bytes */" + meta.size() + "\r\n");
                    return false;
                }
                if (pr.kind() == RangeKind.SATISFIED) {
                    effectiveRange = pr.range();
                }
            }

            long start = effectiveRange == null ? 0L : effectiveRange.start();
            long length = effectiveRange == null ? meta.size() : effectiveRange.length();
            writeMediaHeaders(out, meta, effectiveRange, origin, wantsKeepAlive);
            if (isHead || length == 0L) {
                out.flush();
                return wantsKeepAlive;
            }

            BooleanSupplier aborted = active.closed::get;
            if (opened.localFile() != null) {
                return streamLocalFile(out, opened.localFile(), start, length, aborted,
                        wantsKeepAlive);
            }
            return streamRemoteHomeFile(out, opened.remoteWorkspaceId(), opened.remotePath(),
                    opened.remoteGitRootId(), start, length, aborted, wantsKeepAlive);
        } finally {
            activeStreams.remove(active);
            try {
                permit.close();
            } catch (Exception ignored) {
                // Released.
            }
        }
    }

    private boolean streamLocalFile(OutputStream out, Path file, long start,
            long length, BooleanSupplier aborted, boolean wantsKeepAlive)
            throws IOException {
        byte[] buf = new byte[DISK_STREAM_CHUNK_BYTES];
        long remaining = length;
        try (var raf = new RandomAccessFile(file.toFile(), "r")) {
            if (start > 0) {
                raf.seek(start);
            }
            while (remaining > 0) {
                if (aborted.getAsBoolean()) {
                    return false;
                }
                int want = (int) Math.min(remaining, buf.length);
                int n = raf.read(buf, 0, want);
                if (n <= 0) {
                    // File truncated mid-stream: close connection so client detects short body.
                    return false;
                }
                if (aborted.getAsBoolean()) {
                    return false;
                }
                out.write(buf, 0, n);
                remaining -= n;
            }
        }
        out.flush();
        return wantsKeepAlive;
    }

    @SuppressWarnings("unchecked")
    private boolean streamRemoteHomeFile(
            OutputStream out,
            String workspaceId,
            String relPath,
            String gitRootId,
            long start,
            long length,
            BooleanSupplier aborted,
            boolean wantsKeepAlive)
            throws IOException {
        Homes h = homes;
        if (h == null) {
            return false;
        }
        long offset = start;
        long remaining = length;
        while (remaining > 0) {
            if (aborted.getAsBoolean()) {
                return false;
            }
            long want = Math.min(remaining, REMOTE_HOME_CHUNK_BYTES);
            var params = new LinkedHashMap<String, Object>();
            params.put("workspaceId", workspaceId);
            params.put("path", relPath);
            if (gitRootId != null && !gitRootId.isEmpty()) {
                params.put("gitRootId", gitRootId);
            }
            params.put("offset", offset);
            params.put("length", want);
            Map<String, Object> reply;
            try {
                reply = (Map<String, Object>) h.call(workspaceId, "file.readChunk", params);
            } catch (RpcException e) {
                return false;
            }
            if (!(reply.get("content") instanceof String b64) || b64.isEmpty()) {
                return false;
            }
            byte[] chunk = Base64.getDecoder().decode(b64);
            if (chunk.length == 0) {
                return false;
            }
            int take = (int) Math.min(remaining, chunk.length);
            if (aborted.getAsBoolean()) {
                return false;
            }
            out.write(chunk, 0, take);
            offset += take;
            remaining -= take;
        }
        out.flush();
        return wantsKeepAlive;
    }

    // ---- Executor /node/media HTTP handler --------------------------------------------------------

    /**
     * Serves {@code GET} or {@code HEAD /node/media} on an executor daemon
     * (protocol §1.5, §2.6).
     */
    public static void serveNodeMediaHttp(OutputStream out, String method, Map<String, String> headers,
            Path root, String relPath, BooleanSupplier revoked)
            throws IOException {
        boolean isHead = "HEAD".equalsIgnoreCase(method);
        boolean isGet = "GET".equalsIgnoreCase(method);
        if (!isGet && !isHead) {
            reject(out, 405, "Method Not Allowed", "Allow: GET, HEAD\r\n");
            return;
        }
        String mime = mediaMimeFromExtension(relPath);
        if (mime == null) {
            reject(out, 415, "Unsupported Media Type", null);
            return;
        }
        if (root == null
                || relPath == null
                || relPath.isEmpty()
                || relPath.indexOf('\0') >= 0) {
            reject(out, 404, "Not Found", null);
            return;
        }
        Path canonicalRoot;
        Path canonicalTarget;
        BasicFileAttributes attrs;
        try {
            canonicalRoot = root.toRealPath();
            Path rel = Path.of(relPath);
            if (rel.isAbsolute()) {
                reject(out, 404, "Not Found", null);
                return;
            }
            for (Path part : rel) {
                if ("..".equals(part.toString())) {
                    reject(out, 404, "Not Found", null);
                    return;
                }
            }
            canonicalTarget = canonicalRoot.resolve(rel).toRealPath();
            if (!canonicalTarget.startsWith(canonicalRoot)) {
                reject(out, 404, "Not Found", null);
                return;
            }
            attrs = Files.readAttributes(canonicalTarget, BasicFileAttributes.class);
        } catch (IOException | RuntimeException e) {
            reject(out, 404, "Not Found", null);
            return;
        }
        if (!attrs.isRegularFile()) {
            reject(out, 404, "Not Found", null);
            return;
        }
        long size = attrs.size();
        if (size > MAX_MEDIA_STREAM_BYTES) {
            reject(out, 413, "Payload Too Large", null);
            return;
        }
        if (size > 0) {
            byte[] prefix = new byte[64];
            int n;
            try (InputStream in = Files.newInputStream(canonicalTarget)) {
                n = in.read(prefix);
            } catch (IOException e) {
                reject(out, 404, "Not Found", null);
                return;
            }
            if (n > 0 && hasActiveContentSignature(prefix, n)) {
                reject(out, 415, "Unsupported Media Type", null);
                return;
            }
        }
        Instant mtime = attrs.lastModifiedTime().toInstant();
        String etag = fileEtag(mtime.getEpochSecond(), mtime.getNano(), size);

        ByteRange effectiveRange = null;
        String rangeHdr = headers.get("range");
        if (rangeHdr != null && ifRangeMatches(headers.get("if-range"), etag)) {
            ParsedRange pr = parseByteRange(rangeHdr, size);
            if (pr.kind() == RangeKind.UNSATISFIABLE) {
                reject(out, 416, "Range Not Satisfiable", "Accept-Ranges: bytes\r\nContent-Range: bytes */" + size + "\r\n");
                return;
            }
            if (pr.kind() == RangeKind.SATISFIED) {
                effectiveRange = pr.range();
            }
        }

        String statusLine = effectiveRange == null ? "HTTP/1.1 200 OK" : "HTTP/1.1 206 Partial Content";
        long start = effectiveRange == null ? 0L : effectiveRange.start();
        long length = effectiveRange == null ? size : effectiveRange.length();
        var sb = new StringBuilder();
        sb.append(statusLine).append("\r\n");
        sb.append("Content-Type: ")
          .append(mime)
          .append("\r\n");
        sb.append("Content-Length: ")
          .append(length)
          .append("\r\n");
        sb.append("Accept-Ranges: bytes\r\n");
        sb.append("ETag: ")
          .append(etag)
          .append("\r\n");
        sb.append("X-Content-Type-Options: nosniff\r\n");
        sb.append("Content-Security-Policy: default-src 'none'; sandbox\r\n");
        sb.append("Referrer-Policy: no-referrer\r\n");
        sb.append("Cache-Control: private, no-cache\r\n");
        sb.append("Connection: close\r\n");
        if (effectiveRange != null) {
            sb.append("Content-Range: bytes ")
              .append(effectiveRange.start())
              .append('-')
              .append(effectiveRange.endInclusive())
              .append('/')
              .append(size)
              .append("\r\n");
        }
        sb.append("\r\n");
        out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
        if (isHead || length == 0L) {
            out.flush();
            return;
        }
        byte[] buf = new byte[DISK_STREAM_CHUNK_BYTES];
        long remaining = length;
        try (var raf = new RandomAccessFile(canonicalTarget.toFile(), "r")) {
            if (start > 0) {
                raf.seek(start);
            }
            while (remaining > 0) {
                if (revoked.getAsBoolean()) {
                    return;
                }
                int want = (int) Math.min(remaining, buf.length);
                int n = raf.read(buf, 0, want);
                if (n <= 0 || revoked.getAsBoolean()) {
                    return;
                }
                out.write(buf, 0, n);
                remaining -= n;
            }
        }
        out.flush();
    }

    // ---- HTTP wire helpers ------------------------------------------------------------------------

    private static void writeMediaHeaders(OutputStream out, MediaMeta meta, ByteRange effectiveRange,
            String origin, boolean keepAlive)
            throws IOException {
        String statusLine = effectiveRange == null ? "HTTP/1.1 200 OK" : "HTTP/1.1 206 Partial Content";
        long length = effectiveRange == null ? meta.size() : effectiveRange.length();
        var sb = new StringBuilder();
        sb.append(statusLine).append("\r\n");
        sb.append("Content-Type: ")
          .append(meta.mimeType())
          .append("\r\n");
        sb.append("Content-Length: ")
          .append(length)
          .append("\r\n");
        sb.append(formatCommonHeaders(meta, origin, keepAlive));
        if (effectiveRange != null) {
            sb.append("Content-Range: bytes ")
              .append(effectiveRange.start())
              .append('-')
              .append(effectiveRange.endInclusive())
              .append('/')
              .append(meta.size())
              .append("\r\n");
        }
        sb.append("\r\n");
        out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
    }

    private static String formatCommonHeaders(MediaMeta meta, String origin, boolean keepAlive) {
        String cache = meta.immutable() ? "private, max-age=31536000, immutable" : "private, no-cache";
        String conn = keepAlive ? "keep-alive" : "close";
        var sb = new StringBuilder();
        sb.append("Accept-Ranges: bytes\r\n");
        sb.append("ETag: ")
          .append(meta.etag())
          .append("\r\n");
        sb.append("X-Content-Type-Options: nosniff\r\n");
        sb.append("Content-Security-Policy: default-src 'none'; sandbox\r\n");
        sb.append("Referrer-Policy: no-referrer\r\n");
        sb.append("Cache-Control: ")
          .append(cache)
          .append("\r\n");
        sb.append("Connection: ")
          .append(conn)
          .append("\r\n");
        if (origin != null && !origin.isBlank()) {
            sb.append("Cross-Origin-Resource-Policy: cross-origin\r\n");
            sb.append("Access-Control-Allow-Origin: ")
              .append(origin.strip())
              .append("\r\n");
            sb.append("Vary: Origin\r\n");
        } else {
            sb.append("Cross-Origin-Resource-Policy: same-origin\r\n");
        }
        return sb.toString();
    }

    private static void reject(OutputStream out, int status, String reason,
            String extraHeaders)
            throws IOException {
        var sb = new StringBuilder();
        sb.append("HTTP/1.1 ")
          .append(status)
          .append(' ')
          .append(reason)
          .append("\r\n");
        if (extraHeaders != null && !extraHeaders.isEmpty()) {
            sb.append(extraHeaders);
        }
        sb.append("Content-Length: 0\r\nConnection: close\r\n\r\n");
        out.write(sb.toString().getBytes(StandardCharsets.US_ASCII));
        out.flush();
    }

    private static HttpHead readHttpHead(InputStream in) throws IOException {
        var buf = new ByteArrayOutputStream();
        int matched = 0;
        while (matched < 4) {
            int b = in.read();
            if (b < 0 || buf.size() >= MAX_HEAD_BYTES) {
                return null;
            }
            buf.write(b);
            matched = (b == (matched % 2 == 0 ? '\r' : '\n'))
                    ? matched + 1
                    : (b == '\r' ? 1 : 0);
        }
        String[] lines = buf.toString(StandardCharsets.ISO_8859_1).split("\r\n");
        if (lines.length == 0) {
            return null;
        }
        String[] requestLine = lines[0].split(" ");
        if (requestLine.length != 3 || !requestLine[2].startsWith("HTTP/1.")) {
            return null;
        }
        var headers = new HashMap<String, String>();
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            if (colon > 0) {
                headers.put(
                        lines[i].substring(0, colon)
                                .strip()
                                .toLowerCase(Locale.ROOT),
                        lines[i].substring(colon + 1).strip());
            }
        }
        String target = requestLine[1];
        int q = target.indexOf('?');
        String path = q < 0 ? target : target.substring(0, q);
        return new HttpHead(requestLine[0], path, headers);
    }
}
