package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code note.saveAsset / readAsset / readAssetChunk} (protocol §5.2), ported
 * from intentd's {@code save_asset / read_asset / read_asset_chunk} and {@code
 * note_ops} helpers. Assets live in {@code
 * <data-dir>/assets/<workspaceId>/<assetId>} with a {@code <assetId>.meta.json}
 * sidecar.
 *
 * <p>Deliberate difference: intentd joins the caller's asset id onto the
 * workspace folder without a check, so {@code ../} can reach files outside it.
 * Here an id that is not a plain file name is refused with intentd's read error
 * for a missing file.
 */
public final class AssetService {
    /** {@code SUPPORTED_ASSET_MIME_TYPES}. */
    private static final Map<String, String> EXTENSIONS = new LinkedHashMap<>();

    static {
        EXTENSIONS.put("image/png", ".png");
        EXTENSIONS.put("image/jpeg", ".jpg");
        EXTENSIONS.put("image/jpg", ".jpg");
        EXTENSIONS.put("image/gif", ".gif");
        EXTENSIONS.put("image/webp", ".webp");
        EXTENSIONS.put("image/svg+xml", ".svg");
        EXTENSIONS.put("image/bmp", ".bmp");
        EXTENSIONS.put("image/tiff", ".tiff");
        EXTENSIONS.put("video/mp4", ".mp4");
        EXTENSIONS.put("video/webm", ".webm");
    }

    /**
     * {@code OBJECT_READ_MIN_BYTES} / {@code OBJECT_READ_MAX_BYTES}: the {@code
     * maxBytes} clamp.
     */
    private static final long OBJECT_READ_MIN_BYTES = 4_096;

    private static final long OBJECT_READ_MAX_BYTES = 480_000;

    /** {@code READ_CHUNK_MAX_BYTES}: 16 MiB. */
    private static final long READ_CHUNK_MAX_BYTES = 16L * 1024 * 1024;

    private final Path root;

    public AssetService(Path root) {
        this.root = root;
    }

    public void register(Router router) {
        router.register("note.saveAsset", (p, c) -> save(p));
        router.register("note.readAsset", (p, c) -> read(p));
        router.register("note.readAssetChunk", (p, c) -> readChunk(p));
    }

    private static String requireWorkspace(Params p) {
        if (p.raw().get("workspaceId") instanceof String ws && !ws.isEmpty()) {
            return ws;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * intentd's {@code require_u64}: a non-negative integer, else "Missing
     * required parameter".
     */
    private static long requireU64(Params p, String name) {
        if (p.raw().get(name) instanceof Long l && l >= 0) {
            return l;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    private Map<String, Object> save(Params p) {
        String workspaceId = requireWorkspace(p);
        String data = requireStr(p, "data");
        String mimeType = requireStr(p, "mimeType");
        String originalName = p.raw().get("originalName") instanceof String s ? s : null;
        String extension = EXTENSIONS.get(mimeType);
        if (extension == null) {
            throw RpcException.invalidParams("unsupported asset MIME type: " + mimeType);
        }
        String base64 = stripDataUrlPrefix(data);
        byte[] bytes;
        try {
            bytes = decodeStandard(base64);
        } catch (IllegalArgumentException e) {
            throw SetContentRules.internal("Failed to save asset: " + e.getMessage());
        }
        String assetId = toBase36(System.currentTimeMillis()) + "-" + hash8(base64) + extension;
        Path dir = root.resolve(workspaceId);
        Path path = dir.resolve(assetId);
        try {
            Files.createDirectories(dir);
            Files.write(path, bytes);
            var meta = new LinkedHashMap<String, Object>();
            meta.put("id", assetId);
            meta.put("originalName", originalName != null ? originalName : assetId);
            meta.put("mimeType", mimeType);
            meta.put("size", (long) bytes.length);
            meta.put("createdAt", Ids.now());
            Files.writeString(dir.resolve(assetId + ".meta.json"), prettyFlat(meta));
        } catch (IOException e) {
            throw SetContentRules.internal("Failed to save asset: " + ioMessage(e));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("assetId", assetId);
        result.put("path", path.toAbsolutePath().toString());
        result.put("url", "workspace-asset://" + workspaceId + "/" + assetId);
        return result;
    }

    private Map<String, Object> read(Params p) {
        String workspaceId = requireWorkspace(p);
        String asset = requireStr(p, "asset");
        Long maxBytes = maxBytes(p.raw().get("maxBytes"));
        String assetId = parseAssetId(asset);
        byte[] bytes = readAsset(workspaceId, assetId);
        String data = Base64.getEncoder().encodeToString(bytes);
        var result = new LinkedHashMap<String, Object>();
        result.put("assetId", assetId);
        result.put("mimeType", mimeFromExtension(assetId));
        result.put("data", data);
        result.put("sizeKb", Math.round(data.length() / 1024.0));
        // intentd's bound_asset: with maxBytes, an asset that does not fit is sent with empty data.
        if (maxBytes != null) {
            boolean truncated = data.length() + 2 > maxBytes;
            if (truncated) {
                result.put("data", "");
            }
            result.put("truncated", truncated);
            result.put("totalBytes", (long) bytes.length);
        }
        return result;
    }

    private Map<String, Object> readChunk(Params p) {
        String workspaceId = requireWorkspace(p);
        String asset = requireStr(p, "asset");
        long offset = requireU64(p, "offset");
        long length = requireU64(p, "length");
        if (length == 0) {
            throw RpcException.invalidParams("length must be positive");
        }
        if (length > READ_CHUNK_MAX_BYTES) {
            throw RpcException.invalidParams("length of " + length + " bytes exceeds the " + READ_CHUNK_MAX_BYTES + " byte cap");
        }
        String assetId = parseAssetId(asset);
        byte[] bytes = readAsset(workspaceId, assetId);
        int start = (int) Math.min(offset, bytes.length);
        int len = (int) Math.min(length, bytes.length - start);
        var result = new LinkedHashMap<String, Object>();
        result.put("content", Base64.getEncoder().encodeToString(Arrays.copyOfRange(bytes, start, start + len)));
        result.put("bytesRead", (long) len);
        result.put("size", (long) bytes.length);
        result.put("assetId", assetId);
        result.put("mimeType", mimeFromExtension(assetId));
        return result;
    }

    private byte[] readAsset(String workspaceId, String assetId) {
        Path dir = root.resolve(workspaceId).normalize();
        Path path = dir.resolve(assetId).normalize();
        if (!root.normalize().equals(dir.getParent()) || !dir.equals(path.getParent())) {
            throw SetContentRules.internal("Failed to read asset: No such file or directory (os error 2)");
        }
        try {
            return Files.readAllBytes(path);
        } catch (IOException e) {
            throw SetContentRules.internal("Failed to read asset: " + ioMessage(e));
        }
    }

    /** Rust's {@code io::Error} display for the common cases. */
    private static String ioMessage(IOException e) {
        if (e instanceof NoSuchFileException) {
            return "No such file or directory (os error 2)";
        }
        if (e instanceof AccessDeniedException) {
            return "Permission denied (os error 13)";
        }
        return e.getMessage();
    }

    /**
     * intentd's {@code max_bytes_param}: a positive integer clamped into
     * [4,096, 480,000].
     */
    static Long maxBytes(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Long l && l > 0) {
            return Math.clamp(l, OBJECT_READ_MIN_BYTES, OBJECT_READ_MAX_BYTES);
        }
        throw RpcException.invalidParams("maxBytes must be a positive integer");
    }

    /**
     * {@code parse_asset_id}: a bare id, or the id part of {@code
     * workspace-asset://<ws>/<id>}.
     */
    static String parseAssetId(String asset) {
        if (!asset.startsWith("workspace-asset://")) {
            return asset;
        }
        String after = asset.substring("workspace-asset://".length());
        int slash = after.indexOf('/');
        if (slash > 0 && slash + 1 < after.length()) {
            return after.substring(slash + 1);
        }
        throw SetContentRules.internal("Invalid workspace-asset URL format: " + asset);
    }

    /**
     * {@code mime_from_extension}: by the id's last extension, defaulting to
     * {@code image/png}.
     */
    static String mimeFromExtension(String assetId) {
        int dot = assetId.lastIndexOf('.');
        String ext = dot < 0 ? "" : assetId.substring(dot + 1).toLowerCase(Locale.ROOT);
        return switch (ext) {
            case "", "png" -> "image/png";
            case "jpg", "jpeg" -> "image/jpeg";
            case "gif" -> "image/gif";
            case "webp" -> "image/webp";
            case "svg" -> "image/svg+xml";
            case "bmp" -> "image/bmp";
            case "tiff", "tif" -> "image/tiff";
            case "ico" -> "image/x-icon";
            case "avif" -> "image/avif";
            case "mp4" -> "video/mp4";
            case "webm" -> "video/webm";
            case "mov" -> "video/quicktime";
            case "mkv" -> "video/x-matroska";
            case "mp3" -> "audio/mpeg";
            case "wav" -> "audio/wav";
            case "ogg" -> "audio/ogg";
            case "m4a" -> "audio/mp4";
            case "flac" -> "audio/flac";
            case "pdf" -> "application/pdf";
            case "md", "markdown" -> "text/markdown";
            case "txt", "log" -> "text/plain";
            case "csv" -> "text/csv";
            case "tsv" -> "text/tab-separated-values";
            case "html", "htm" -> "text/html";
            case "json" -> "application/json";
            case "xml" -> "application/xml";
            case "doc" -> "application/msword";
            case "docx" -> "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
            case "xls" -> "application/vnd.ms-excel";
            case "xlsx" -> "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
            case "ppt" -> "application/vnd.ms-powerpoint";
            case "pptx" -> "application/vnd.openxmlformats-officedocument.presentationml.presentation";
            case "rtf" -> "application/rtf";
            case "epub" -> "application/epub+zip";
            case "zip" -> "application/zip";
            case "gz", "tgz" -> "application/gzip";
            case "tar" -> "application/x-tar";
            case "7z" -> "application/x-7z-compressed";
            case "wasm" -> "application/wasm";
            default -> "application/octet-stream";
        };
    }

    /**
     * {@code strip_data_url_prefix}: {@code data:<mime>;base64,} is removed
     * when the mime has no {@code ;}.
     */
    static String stripDataUrlPrefix(String data) {
        if (data.startsWith("data:")) {
            String rest = data.substring(5);
            int marker = rest.indexOf(";base64,");
            if (marker >= 0 && !rest.substring(0, marker).contains(";")) {
                return rest.substring(marker + ";base64,".length());
            }
        }
        return data;
    }

    static String toBase36(long n) {
        return Long.toString(n, 36);
    }

    /**
     * serde_json's {@code to_string_pretty} for a flat object of strings and
     * numbers.
     */
    private static String prettyFlat(Map<String, Object> m) {
        var out = new StringBuilder("{\n");
        int i = 0;
        for (var e : m.entrySet()) {
            out.append("  ")
               .append(Json.write(e.getKey()))
               .append(": ")
               .append(Json.write(e.getValue()));
            out.append(++i < m.size() ? ",\n" : "\n");
        }
        return out.append('}').toString();
    }

    // ---- base64 0.23 STANDARD decoding, with its error messages ------------------------------

    private static int morsel(int b) {
        if (b >= 'A' && b <= 'Z') {
            return b - 'A';
        }
        if (b >= 'a' && b <= 'z') {
            return b - 'a' + 26;
        }
        if (b >= '0' && b <= '9') {
            return b - '0' + 52;
        }
        return b == '+'
                ? 62
                : b == '/' ? 63 : -1;
    }

    private static IllegalArgumentException invalidByte(int index, int b) {
        return new IllegalArgumentException("Invalid symbol " + b + ", offset " + index + ".");
    }

    /**
     * The {@code base64} crate's {@code STANDARD.decode}: canonical padding
     * required, no trailing bits, and its error order (a stray last byte of a
     * 4n+1 input first, then complete quads in order, then the final quad).
     */
    static byte[] decodeStandard(String text) {
        byte[] in = text.getBytes(StandardCharsets.UTF_8);
        int len = in.length;
        int rem = len % 4;
        if (rem == 1) {
            int last = in[len - 1] & 0xFF;
            if (last != '=' && morsel(last) < 0) {
                throw invalidByte(len - 1, last);
            }
        }
        int quads = Math.max(0, len - rem - (rem == 0 ? 4 : 0));
        var out = new ByteArrayOutputStream(len / 4 * 3 + 3);
        for (int i = 0; i < quads; i += 4) {
            int n = 0;
            for (int k = 0; k < 4; k++) {
                int b = in[i + k] & 0xFF;
                int m = morsel(b);
                if (m < 0) {
                    throw invalidByte(i + k, b);
                }
                n = (n << 6) | m;
            }
            out.write(n >> 16);
            out.write(n >> 8);
            out.write(n);
        }
        // decode_suffix over the last 0-4 bytes.
        int[] morsels = new int[4];
        int count = 0;
        int padding = 0;
        int firstPadding = 0;
        int lastSymbol = 0;
        int lastValue = 0;
        for (int k = quads; k < len; k++) {
            int b = in[k] & 0xFF;
            int leftover = k - quads;
            if (b == '=') {
                if (leftover < 2) {
                    throw invalidByte(k, b);
                }
                if (padding == 0) {
                    firstPadding = leftover;
                }
                padding++;
                continue;
            }
            if (padding > 0) {
                throw invalidByte(quads + firstPadding, '=');
            }
            int m = morsel(b);
            lastSymbol = b;
            lastValue = m < 0 ? 0xFF : m;
            if (m < 0) {
                throw invalidByte(k, b);
            }
            morsels[count++] = m;
        }
        if (len > 0 && count < 2) {
            throw new IllegalArgumentException("Invalid input length: " + (quads + count));
        }
        if ((padding + count) % 4 != 0) {
            throw new IllegalArgumentException("Invalid padding");
        }
        int bytesToAppend = count * 6 / 8;
        long num = ((long) morsels[0] << 26)
                | ((long) morsels[1] << 20)
                | ((long) morsels[2] << 14)
                | ((long) morsels[3] << 8);
        long mask = 0xFFFFFFFFL >>> (bytesToAppend * 8);
        if ((num & mask) != 0) {
            // Rust: "{:#4x} ('{}') at offset {}, decoded as {:#010b}"; symbols are >= 0x2b, so two hex digits.
            String bits = String.format(Locale.ROOT, "%8s", Integer.toBinaryString(lastValue)).replace(' ', '0');
            throw new IllegalArgumentException(String.format(Locale.ROOT, "Invalid last symbol 0x%02x ('%c') at offset %d, decoded as 0b%s.",
                    lastSymbol, (char) lastSymbol, quads + count - 1, bits));
        }
        for (int k = 0; k < bytesToAppend; k++) {
            out.write((int) (num >>> 24));
            num = (num << 8) & 0xFFFFFFFFL;
        }
        return out.toByteArray();
    }

    // ---- std DefaultHasher (SipHash-1-3, zero keys) over a str ----------------------------------

    /**
     * The first 8 hex digits of Rust's {@code DefaultHasher} hash of {@code s}:
     * SipHash-1-3 with zero keys over the UTF-8 bytes followed by {@code 0xFF}
     * ({@code str}'s {@code Hash} terminator).
     */
    static String hash8(String s) {
        byte[] data = s.getBytes(StandardCharsets.UTF_8);
        byte[] msg = Arrays.copyOf(data, data.length + 1);
        msg[data.length] = (byte) 0xFF;
        long v0 = 0x736f6d6570736575L;
        long v1 = 0x646f72616e646f6dL;
        long v2 = 0x6c7967656e657261L;
        long v3 = 0x7465646279746573L;
        int full = msg.length / 8 * 8;
        long[] v = {v0, v1, v2, v3};
        for (int i = 0; i < full; i += 8) {
            long m = littleEndian(msg, i, 8);
            v[3] ^= m;
            sipRound(v);
            v[0] ^= m;
        }
        long last = ((long) msg.length & 0xFF) << 56;
        last |= littleEndian(msg, full, msg.length - full);
        v[3] ^= last;
        sipRound(v);
        v[0] ^= last;
        v[2] ^= 0xFF;
        sipRound(v);
        sipRound(v);
        sipRound(v);
        long hash = v[0] ^ v[1] ^ v[2] ^ v[3];
        return String.format(Locale.ROOT, "%016x", hash).substring(0, 8);
    }

    private static long littleEndian(byte[] b, int from, int n) {
        long out = 0;
        for (int k = 0; k < n; k++) {
            out |= (b[from + k] & 0xFFL) << (8 * k);
        }
        return out;
    }

    private static void sipRound(long[] v) {
        v[0] += v[1];
        v[1] = Long.rotateLeft(v[1], 13);
        v[1] ^= v[0];
        v[0] = Long.rotateLeft(v[0], 32);
        v[2] += v[3];
        v[3] = Long.rotateLeft(v[3], 16);
        v[3] ^= v[2];
        v[0] += v[3];
        v[3] = Long.rotateLeft(v[3], 21);
        v[3] ^= v[0];
        v[2] += v[1];
        v[1] = Long.rotateLeft(v[1], 17);
        v[1] ^= v[2];
        v[2] = Long.rotateLeft(v[2], 32);
    }
}
