package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.Attachment;

/**
 * Message attachments (PROTOCOL §5.5; intentd agent_ops.rs {@code
 * validate_image_blocks}, {@code validate_file_blocks}, {@code
 * user_message_blocks}, {@code resolve_image_block_refs}; agent_manager.rs
 * {@code append_attachment_blocks}): an image is inline {@code data} + {@code
 * mimeType} or an attachment-registry {@code attachmentId} reference; a file is
 * always a reference. The stored user row keeps text, image and file blocks
 * (references stay references); the prompt gets each image as an ACP image
 * block (references read from the attachment store, 30 MiB in total) and each
 * file as a text notice telling the agent to fetch it with {@code
 * ws.file.getAttachment}.
 */
public final class Attachments {
    private Attachments() {}

    static final long IMAGE_REF_MAX_BYTES = 30L * 1024 * 1024;
    private static final long HOME_FALLBACK_CHUNK_BYTES = 1024L * 1024;
    private static volatile Homes homes;

    public static void useRemoteAgents(RemoteAgents remoteAgents) {
        homes = remoteAgents == null ? null : remoteAgents.homes;
    }

    private static boolean nonBlank(Object v) {
        return v instanceof String s && !s.isBlank();
    }

    /** {@code validate_file_blocks} then {@code validate_image_blocks}. */
    static void validate(String method, Object imageBlocks, Object fileBlocks) {
        if (fileBlocks instanceof List<?> files) {
            for (int i = 0; i < files.size(); i++) {
                if (!(files.get(i) instanceof Map<?, ?> f)) {
                    continue;
                }
                if (f.containsKey("data")) {
                    throw RpcException.invalidParams(method + ": fileBlocks[" + i + "] carries inline `data`; inline file data is no longer accepted — upload the file and reference it by `attachmentId`");
                }
                if (!nonBlank(f.get("attachmentId"))) {
                    throw RpcException.invalidParams(method + ": fileBlocks[" + i + "] must carry a non-empty `attachmentId`; inline file data is no longer accepted");
                }
            }
        }
        if (imageBlocks instanceof List<?> images) {
            for (int i = 0; i < images.size(); i++) {
                if (!(images.get(i) instanceof Map<?, ?> img)) {
                    continue;
                }
                boolean hasData = img.get("data") instanceof String;
                if (hasData == nonBlank(img.get("attachmentId"))) {
                    throw RpcException.invalidParams(method + ": imageBlocks[" + i + "] must carry exactly one of `data` or `attachmentId`");
                }
            }
        }
    }

    /**
     * {@code user_message_blocks}: the text, then the image and file blocks;
     * malformed entries are skipped.
     */
    static List<Map<String, Object>> userBlocks(String content, Object imageBlocks, Object fileBlocks) {
        var blocks = new ArrayList<Map<String, Object>>();
        var text = new LinkedHashMap<String, Object>();
        text.put("type", "text");
        text.put("text", content);
        blocks.add(text);
        if (imageBlocks instanceof List<?> images) {
            for (Object o : images) {
                if (!(o instanceof Map<?, ?> img)) {
                    continue;
                }
                Object data = img.get("data") instanceof String d ? d : null;
                Object mime = img.get("mimeType") instanceof String m ? m : null;
                if (data == null && nonBlank(img.get("attachmentId"))) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "image");
                    b.put("attachmentId", img.get("attachmentId"));
                    if (mime != null) {
                        b.put("mimeType", mime);
                    }
                    blocks.add(b);
                    continue;
                }
                if (data != null && mime != null) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "image");
                    b.put("data", data);
                    b.put("mimeType", mime);
                    blocks.add(b);
                }
            }
        }
        if (fileBlocks instanceof List<?> files) {
            for (Object o : files) {
                if (!(o instanceof Map<?, ?> f)) {
                    continue;
                }
                if (nonBlank(f.get("attachmentId")) && f.get("fileName") instanceof String name) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "file");
                    b.put("attachmentId", f.get("attachmentId"));
                    b.put("fileName", name);
                    if (f.get("mimeType") instanceof String m) {
                        b.put("mimeType", m);
                    }
                    if (f.get("size") instanceof Number n) {
                        b.put("size", n.longValue());
                    }
                    blocks.add(b);
                } else if (f.get("data") instanceof String data && f.get("mimeType") instanceof String m && f.get("fileName") instanceof String name) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "file");
                    b.put("data", data);
                    b.put("mimeType", m);
                    b.put("fileName", name);
                    blocks.add(b);
                }
            }
        }
        return blocks;
    }

    /** {@code attachment_reference_notice}. */
    static String referenceNotice(String name, String mime, Long size,
            String id) {
        return "[Attachment: \""
                + name
                + "\""
                + (mime == null ? "" : ", type " + mime)
                + (size == null ? "" : ", " + size + " bytes")
                + " — attachmentId: "
                + id
                + ". The file is NOT inlined in this message. Call ws.file.getAttachment(\""
                + id
                + "\") to copy it into your working directory, then read it from the returned path.]";
    }

    /**
     * {@code append_attachment_blocks} with {@code resolve_image_block_refs}:
     * the prompt's image blocks (references read and base64-encoded) and file
     * notices. A reference that cannot be read fails the send.
     */
    static List<Object> promptBlocks(Store store, Object imageBlocks, Object fileBlocks) {
        var out = new ArrayList<Object>();
        long total = 0;
        if (imageBlocks instanceof List<?> images) {
            for (int i = 0; i < images.size(); i++) {
                if (!(images.get(i) instanceof Map<?, ?> img)) {
                    continue;
                }
                String data = img.get("data") instanceof String d ? d : null;
                String mime = img.get("mimeType") instanceof String m ? m : null;
                if (data == null && nonBlank(img.get("attachmentId"))) {
                    String id = (String) img.get("attachmentId");
                    int index = i;
                    Function<String, RpcException> invalid = reason -> RpcException.invalidParams("imageBlocks["
                            + index
                            + "] attachment "
                            + id
                            + ": "
                            + reason
                            + ". Reattach the image and retry.");
                    var record = store.tx(db -> store.findAttachment(db, id)).orElseThrow(() -> invalid.apply("cannot load attachment record: not found"));
                    byte[] bytes = readImageAttachmentBytes(store, record, invalid);
                    if (bytes.length > IMAGE_REF_MAX_BYTES) {
                        throw invalid.apply("attachment exceeds the " + IMAGE_REF_MAX_BYTES + " byte cap for image references");
                    }
                    if (total + bytes.length > IMAGE_REF_MAX_BYTES) {
                        throw invalid.apply("image references exceed the " + IMAGE_REF_MAX_BYTES + " byte aggregate cap");
                    }
                    total += bytes.length;
                    data = Base64.getEncoder().encodeToString(bytes);
                    if (mime == null) {
                        mime = record.mimeType() != null ? record.mimeType() : mimeFromName(record.fileName());
                    }
                }
                if (data != null && mime != null) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "image");
                    b.put("data", data);
                    b.put("mimeType", mime);
                    out.add(b);
                }
            }
        }
        if (fileBlocks instanceof List<?> files) {
            for (Object o : files) {
                if (o instanceof Map<?, ?> f && nonBlank(f.get("attachmentId")) && f.get("fileName") instanceof String name) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", "text");
                    b.put(
                            "text",
                            referenceNotice(
                                    name,
                                    f.get("mimeType") instanceof String m ? m : null,
                                    f.get("size") instanceof Number n ? n.longValue() : null,
                                    (String) f.get("attachmentId")));
                    out.add(b);
                }
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static byte[] readImageAttachmentBytes(Store store, Attachment record, Function<String, RpcException> invalid) {
        var w = store.tx(db -> store.findWorkspace(db, record.workspaceId())).orElse(null);
        Path root = w == null ? null : GitService.worktreePath(w);
        if (root != null && root.isAbsolute()) {
            Path path;
            try {
                path = FileService.resolveWithin(root.toString(), record.storedPath());
            } catch (RpcException e) {
                throw invalid.apply("stored path is unsafe: " + e.getMessage());
            }
            if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
                    throw invalid.apply("attachment must be a regular file");
                }
                try (InputStream in = Files.newInputStream(path)) {
                    return in.readNBytes((int) Math.min(Integer.MAX_VALUE - 8, IMAGE_REF_MAX_BYTES + 1));
                } catch (IOException e) {
                    throw invalid.apply("cannot read attachment file: " + e.getMessage());
                }
            }
        }
        Homes h = homes;
        if (DaemonMode.orchestrator() && h != null && h.get(record.workspaceId()) != null) {
            return readAttachmentFromHome(h, record, invalid);
        }
        if (root == null || !root.isAbsolute()) {
            throw invalid.apply("attachment workspace has no safe resolved root");
        }
        throw invalid.apply("cannot access attachment file: No such file or directory");
    }

    @SuppressWarnings("unchecked")
    private static byte[] readAttachmentFromHome(Homes h, Attachment record, Function<String, RpcException> invalid) {
        var buf = new ByteArrayOutputStream();
        long offset = 0L;
        Long expectedSize = null;
        while (true) {
            var params = new LinkedHashMap<String, Object>();
            params.put("workspaceId", record.workspaceId());
            params.put("path", record.storedPath());
            params.put("offset", offset);
            params.put("length", HOME_FALLBACK_CHUNK_BYTES);
            Map<String, Object> reply;
            try {
                reply = (Map<String, Object>) h.call(record.workspaceId(), "file.readChunk", params);
            } catch (RpcException e) {
                throw invalid.apply("cannot read attachment file from workspace home: " + e.getMessage());
            }
            long reportedSize = reply.get("size") instanceof Number n ? n.longValue() : -1L;
            if (reportedSize < 0) {
                throw invalid.apply("workspace home returned invalid attachment size");
            }
            if (reportedSize > IMAGE_REF_MAX_BYTES) {
                throw invalid.apply("attachment exceeds the " + IMAGE_REF_MAX_BYTES + " byte cap for image references");
            }
            if (expectedSize == null) {
                expectedSize = reportedSize;
            } else if (expectedSize != reportedSize) {
                throw invalid.apply("attachment size changed while reading from workspace home");
            }
            if (expectedSize == 0L) {
                return new byte[0];
            }
            String b64 = reply.get("content") instanceof String s ? s : "";
            byte[] chunk = b64.isEmpty() ? new byte[0] : Base64.getDecoder().decode(b64);
            if (chunk.length == 0) {
                throw invalid.apply("attachment truncated while reading from workspace home");
            }
            buf.write(chunk, 0, chunk.length);
            offset += chunk.length;
            if (offset > IMAGE_REF_MAX_BYTES) {
                throw invalid.apply("attachment exceeds the " + IMAGE_REF_MAX_BYTES + " byte cap for image references");
            }
            if (offset >= expectedSize) {
                return buf.toByteArray();
            }
        }
    }

    /** {@code mime_from_extension}: the common image types, else octet-stream. */
    static String mimeFromName(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".png")) {
            return "image/png";
        }
        if (lower.endsWith(".jpg") || lower.endsWith(".jpeg")) {
            return "image/jpeg";
        }
        if (lower.endsWith(".gif")) {
            return "image/gif";
        }
        if (lower.endsWith(".webp")) {
            return "image/webp";
        }
        if (lower.endsWith(".svg")) {
            return "image/svg+xml";
        }
        return "application/octet-stream";
    }

    /**
     * Image and file blocks of a stored user row, as {@code [imageBlocks,
     * fileBlocks]} (either may be null).
     */
    static Object[] fromRow(List<?> content) {
        var images = new ArrayList<Object>();
        var files = new ArrayList<Object>();
        for (Object o : content) {
            if (o instanceof Map<?, ?> b) {
                if ("image".equals(b.get("type"))) {
                    images.add(b);
                } else if ("file".equals(b.get("type"))) {
                    files.add(b);
                }
            }
        }
        return new Object[] {images.isEmpty() ? null : images,
                files.isEmpty() ? null : files};
    }
}
