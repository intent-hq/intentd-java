package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * {@code ws.file.getAttachment} for a remote agent (intentd {@code
 * file_ops::attachment_data}, {@code write_attachment_copy}, {@code
 * AttachmentPieces} and the executor's {@code file_get_attachment}): the
 * backend answers the node link's {@code file.attachmentData} with the bytes
 * of a registered attachment of the agent's workspace (whole up to 5 MiB, or
 * one piece of at most 4 MiB from an offset, with the whole file's sha256 at
 * offset 0), and the machine writes them into the agent's checkout under the
 * same destination rules as a local copy, keeping a pieced copy only when its
 * size and sha256 match.
 */
final class RemoteAttachments {
    static final long MAX_LINK_ATTACHMENT_BYTES = 5L * 1024 * 1024;
    static final long MAX_LINK_ATTACHMENT_CHUNK_BYTES = 4L * 1024 * 1024;
    static final String ATTACHMENTS_DIR = ".intent/attachments";

    private RemoteAttachments() {}

    /**
     * A {@code file.attachmentData} range: offset and length, or null for the
     * whole file.
     */
    record Range(long offset, long length) {}

    /**
     * {@code attachment_range}: both or neither of {@code offset} / {@code
     * length}.
     */
    static Range range(Map<?, ?> args) {
        Object offset = args.get("offset");
        Object length = args.get("length");
        if (offset == null && length == null) {
            return null;
        }
        if (offset instanceof Long o
                && o >= 0
                && length instanceof Long l
                && l > 0) {
            return new Range(o, l);
        }
        throw RpcException.invalidParams(RemoteRouting.ATTACHMENT_DATA_METHOD + " needs `offset` and `length` together, as integers with `length` at least 1");
    }

    /**
     * {@code remote_attachment_data}: the bytes of {@code attachmentId} for an
     * agent of {@code workspaceId}; another workspace's attachment reads as an
     * unknown id.
     */
    static Map<String, Object> data(Store store, String workspaceId, String attachmentId,
            Range range) {
        var record = store.tx(db -> store.findAttachment(db, attachmentId))
                          .filter(r -> r.workspaceId().equals(workspaceId))
                          .orElseThrow(() -> RpcException.notFound("unknown attachment id: " + attachmentId));
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        Path root = w == null ? null : GitService.worktreePath(w);
        if (root == null) {
            throw RpcException.internal("workspace has no resolved filesystem root");
        }
        Path src = FileService.resolveWithin(root.toString(), record.storedPath());
        RpcException gone = RpcException.internal("attachment file was deleted from the workspace store: \""
                + record.fileName()
                + "\" (uploaded "
                + record.uploadedAt()
                + ") no longer exists on disk. Continue without this file — do not retry the download.");
        long size;
        try {
            if (!Files.isRegularFile(src)) {
                throw gone;
            }
            size = Files.size(src);
        } catch (IOException e) {
            throw gone;
        }
        checkSize(size);
        byte[] bytes;
        String sha256 = null;
        try {
            if (range != null) {
                if (range.offset() > size) {
                    throw RpcException.invalidParams("attachment-range-invalid: offset "
                            + range.offset()
                            + " is past the end of \""
                            + record.fileName()
                            + "\" ("
                            + size
                            + " bytes)");
                }
                if (range.offset() == 0) {
                    try (InputStream in = Files.newInputStream(src)) {
                        sha256 = sha256(in);
                    }
                }
                try (var file = new RandomAccessFile(src.toFile(), "r")) {
                    file.seek(range.offset());
                    int want = (int) Math.min(Math.min(range.length(), MAX_LINK_ATTACHMENT_CHUNK_BYTES), size - range.offset());
                    bytes = new byte[want];
                    file.readFully(bytes);
                }
            } else {
                if (size > MAX_LINK_ATTACHMENT_BYTES) {
                    throw RpcException.invalidParams("attachment-too-large-for-link: \""
                            + record.fileName()
                            + "\" is "
                            + size
                            + " bytes; a remote agent can copy attachments of at most "
                            + MAX_LINK_ATTACHMENT_BYTES
                            + " bytes. Continue without this file, or ask the user to share it another way.");
                }
                bytes = Files.readAllBytes(src);
            }
        } catch (IOException e) {
            throw gone;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("fileName", record.fileName());
        out.put("size",
                range != null ? size : (long) bytes.length);
        out.put("uploadedAt", record.uploadedAt());
        out.put("data", Base64.getEncoder().encodeToString(bytes));
        if (range != null) {
            out.put("offset", range.offset());
            if (sha256 != null) {
                out.put("sha256", sha256);
            }
        }
        if (record.mimeType() != null) {
            out.put("mimeType", record.mimeType());
        }
        return out;
    }

    /** {@code check_attachment_size}. */
    static void checkSize(long size) {
        if (size > AgentBindings.ATTACHMENT_COPY_MAX_BYTES) {
            throw RpcException.invalidParams("attachment-exceeds-cap: " + size + " bytes; limit " + AgentBindings.ATTACHMENT_COPY_MAX_BYTES);
        }
    }

    static String sha256(InputStream in) throws IOException {
        MessageDigest md = digest();
        byte[] buf = new byte[64 * 1024];
        int n;
        while ((n = in.read(buf)) > 0) {
            md.update(buf, 0, n);
        }
        return HexFormat.of().formatHex(md.digest());
    }

    static MessageDigest digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- on the machine -------------------------------------------------------------------------

    /** One answer from the backend ({@code AttachmentData::parse}). */
    record Piece(
            String fileName,
            String mimeType,
            String uploadedAt,
            byte[] bytes,
            long size,
            Long offset,
            String sha256) {
        static Piece parse(Object answer) {
            if (!(answer instanceof Map<?, ?> m) || !(m.get("data") instanceof String data) || !(m.get("fileName") instanceof String name)) {
                throw RpcException.internal("head sent a malformed attachment");
            }
            byte[] bytes;
            try {
                bytes = Base64.getDecoder().decode(data);
            } catch (IllegalArgumentException e) {
                throw RpcException.internal("head sent a malformed attachment");
            }
            Long offset = null;
            if (m.containsKey("offset")) {
                if (!(m.get("offset") instanceof Long o) || o < 0) {
                    throw RpcException.internal("head sent a malformed attachment");
                }
                offset = o;
            }
            long size = m.get("size") instanceof Long s && s >= 0
                    ? s
                    : bytes.length;
            return new Piece(
                    name,
                    m.get("mimeType") instanceof String mt ? mt : null,
                    m.get("uploadedAt") instanceof String u ? u : "",
                    bytes,
                    size,
                    offset,
                    m.get("sha256") instanceof String sh ? sh : null);
        }
    }

    interface Fetch {
        Object piece(long offset);
    }

    /**
     * {@code file_get_attachment} on the machine: the bytes come from the
     * backend, the copy lands in the agent's checkout.
     */
    static Map<String, Object> copy(Path checkout, String destDir, Fetch fetch) {
        String root = checkout.toString();
        FileService.resolveWithin(root, destDir == null ? ATTACHMENTS_DIR : destDir);
        Piece first = Piece.parse(fetch.piece(0));
        checkSize(first.size());
        try {
            if (first.offset() == null) {
                return writeWhole(root, destDir, first);
            }
            return writePieces(root, destDir, first, fetch);
        } catch (IOException e) {
            throw RpcException.internal("failed to copy attachment \"" + first.fileName() + "\": " + FileService.ioText(e));
        }
    }

    /**
     * {@code attachment_destination}: the relative and full path of the copy,
     * the folder git-ignored.
     */
    private static Object[] destination(String root, String destDir, String fileName) throws IOException {
        String dir = destDir == null ? ATTACHMENTS_DIR : destDir;
        Path dirFull = FileService.resolveWithin(root, dir);
        Files.createDirectories(dirFull);
        Path marker = dirFull.resolve(".gitignore");
        if (!Files.exists(marker)) {
            Files.writeString(marker, "*\n");
        }
        String rel = dir.replaceAll("/+$", "") + "/" + fileName;
        return new Object[] {rel, FileService.resolveWithin(root, rel)};
    }

    private static Map<String, Object> result(String rel, Piece p, long size) {
        var out = new LinkedHashMap<String, Object>();
        out.put("path", rel);
        out.put("fileName", p.fileName());
        out.put("size", size);
        out.put("uploadedAt", p.uploadedAt());
        if (p.mimeType() != null) {
            out.put("mimeType", p.mimeType());
        }
        return out;
    }

    private static Map<String, Object> writeWhole(String root, String destDir, Piece p) throws IOException {
        Object[] d = destination(root, destDir, p.fileName());
        Path dest = (Path) d[1];
        boolean identical = Files.isRegularFile(dest) && Arrays.equals(Files.readAllBytes(dest), p.bytes());
        if (!identical) {
            try {
                Files.write(dest, p.bytes());
            } catch (IOException e) {
                Files.deleteIfExists(dest);
                throw e;
            }
        }
        return result((String) d[0], p, p.bytes().length);
    }

    private static Map<String, Object> writePieces(String root, String destDir, Piece first,
            Fetch fetch)
            throws IOException {
        if (first.sha256() == null) {
            throw RpcException.internal("head sent a malformed attachment piece");
        }
        Object[] d = destination(root, destDir, first.fileName());
        Path dest = (Path) d[1];
        Path part = dest.resolveSibling("." + UUID.randomUUID()
                .toString()
                .replace("-", "")
                + ".part");
        MessageDigest md = digest();
        long written = 0;
        boolean kept = false;
        try (OutputStream out = Files.newOutputStream(part, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            Piece piece = first;
            while (true) {
                if (piece.offset() == null || piece.offset() != written || piece.size() != first.size()) {
                    throw RpcException.internal("head sent a malformed attachment piece");
                }
                boolean done = piece.bytes().length == 0;
                out.write(piece.bytes());
                md.update(piece.bytes());
                written += piece.bytes().length;
                if (done || written >= first.size()) {
                    break;
                }
                piece = Piece.parse(fetch.piece(written));
            }
            out.flush();
        } catch (RuntimeException | IOException e) {
            Files.deleteIfExists(part);
            throw e;
        }
        try {
            String digest = HexFormat.of().formatHex(md.digest());
            if (written != first.size() || !digest.equalsIgnoreCase(first.sha256())) {
                throw RpcException.invalidParams("attachment-copy-mismatch: \""
                        + first.fileName()
                        + "\" arrived as "
                        + written
                        + " bytes with sha256 "
                        + digest
                        + ", but the backend has "
                        + first.size()
                        + " bytes with sha256 "
                        + first.sha256()
                        + ". Try again, or continue without this file.");
            }
            boolean identical = false;
            if (Files.isRegularFile(dest) && Files.size(dest) == first.size()) {
                try (InputStream in = Files.newInputStream(dest)) {
                    identical = sha256(in).equals(digest);
                }
            }
            if (!identical) {
                Files.move(part, dest, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                kept = true;
            }
            return result((String) d[0], first, first.size());
        } finally {
            if (!kept) {
                Files.deleteIfExists(part);
            }
        }
    }
}
