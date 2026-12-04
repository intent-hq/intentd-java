package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import dev.intentapp.intentd.json.Json;

/**
 * intent-store's {@code message_payload.rs}: a {@code tool_use.input} or
 * {@code tool_result.output} body over 4096 bytes moves to
 * {@code agent_message_payload} (zlib when smaller) and the stored block keeps
 * the slim preview plus {@code *Truncated}/{@code *Bytes} flags; full reads
 * splice the body back.
 */
final class MessagePayloads {
    private MessagePayloads() {}

    /** {@code PAYLOAD_INLINE_MAX_BYTES}. */
    static final long INLINE_MAX = 4096;

    static final String KIND_INPUT = "tool_use_input";
    static final String KIND_OUTPUT = "tool_result_output";
    static final String KIND_THUMBNAILS = "thumbnails";

    record Row(long blockOrdinal, String kind, String encoding,
               byte[] body) {}

    record Heavy(String field, String kind, String truncatedFlag,
                 String bytesFlag) {}

    static Heavy heavy(Object blockType) {
        return switch (blockType instanceof String s ? s : "") {
            case "tool_use" -> new Heavy("input", KIND_INPUT, "inputTruncated", "inputBytes");
            case "tool_result" -> new Heavy("output", KIND_OUTPUT, "outputTruncated", "outputBytes");
            default -> null;
        };
    }

    /**
     * {@code extract_payloads}: slims {@code content} (a deep copy is made by
     * the caller) in place and returns the side rows.
     */
    static List<Row> extract(List<Object> content) {
        var rows = new ArrayList<Row>();
        for (int i = 0; i < content.size(); i++) {
            if (!(content.get(i) instanceof Map<?, ?> block)) {
                continue;
            }
            Heavy f = heavy(block.get("type"));
            if (f == null) {
                continue;
            }
            Object body = ToolBlocks.slimHeavyBody(block, f.field(), f.truncatedFlag(),
                    f.bytesFlag(), INLINE_MAX);
            if (body == null) {
                continue;
            }
            byte[] json = Json.write(body).getBytes(StandardCharsets.UTF_8);
            byte[] zipped = deflate(json);
            rows.add(zipped.length > 0 && zipped.length < json.length
                    ? new Row(i, f.kind(), "zlib", zipped)
                    : new Row(i, f.kind(), "none", json));
        }
        return rows;
    }

    static boolean needsExtraction(List<?> content) {
        for (Object b : content) {
            if (b instanceof Map<?, ?> block) {
                Heavy f = heavy(block.get("type"));
                if (f != null
                        && !Boolean.TRUE.equals(block.get(f.truncatedFlag()))
                        && block.containsKey(f.field())
                        && AgentPreview.slimBodySize(block.get(f.field())) > INLINE_MAX) {
                    return true;
                }
            }
        }
        return false;
    }

    static byte[] deflate(byte[] in) {
        var d = new Deflater(Deflater.DEFAULT_COMPRESSION);
        d.setInput(in);
        d.finish();
        var out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        while (!d.finished()) {
            out.write(buf, 0, d.deflate(buf));
        }
        d.end();
        return out.toByteArray();
    }

    /** {@code decode_body}; null when the row cannot be decoded. */
    static Object decode(String encoding, byte[] body) {
        try {
            byte[] raw = switch (encoding) {
                case "none" -> body;
                case "zlib" -> {
                    var inf = new Inflater();
                    inf.setInput(body);
                    var out = new ByteArrayOutputStream();
                    byte[] buf = new byte[8192];
                    while (!inf.finished()) {
                        int n = inf.inflate(buf);
                        if (n == 0 && (inf.needsInput() || inf.needsDictionary())) {
                            inf.end();
                            yield null;
                        }
                        out.write(buf, 0, n);
                    }
                    inf.end();
                    yield out.toByteArray();
                }
                default -> null;
            };
            return raw == null ? null : new Decoded(SerdeJson.parse(new String(raw, StandardCharsets.UTF_8)));
        } catch (DataFormatException | RuntimeException e) {
            return null;
        }
    }

    /**
     * A decoded body (wrapping so a JSON {@code null} body is distinct from a
     * failure).
     */
    record Decoded(Object value) {}

    static final String KIND_INPUT_REPLAY = "tool_use_input_replay";
    static final String KIND_OUTPUT_REPLAY = "tool_result_output_replay";

    /**
     * {@code ReplayPreview::from_body}: the replay-shaped preview of a full
     * body, {@code {text, originalChars}} ({@code text} middle-truncated to
     * {@code replayChars}).
     */
    static Map<String, Object> replayPreview(Object body, int replayChars) {
        String full = HistoryXml.safeStringify(body);
        String[] cut = InterruptedAgents.truncateMarked(full, replayChars);
        var m = new LinkedHashMap<String, Object>();
        m.put("text", cut[0]);
        m.put("originalChars", (long) full.codePointCount(0, full.length()));
        return m;
    }

    /** {@code encode_body}: zlib when smaller, else plain JSON. */
    static Object[] encode(Object value) {
        byte[] json = Json.write(value).getBytes(StandardCharsets.UTF_8);
        byte[] zipped = deflate(json);
        return zipped.length > 0 && zipped.length < json.length
                ? new Object[] {"zlib", zipped}
                : new Object[] {"none", json};
    }

    /**
     * {@code splice_replay_preview} without re-truncation: the heavy field
     * becomes the stored preview.
     */
    @SuppressWarnings("unchecked")
    static void spliceReplay(List<Object> content, long ordinal, String kind,
            Object preview) {
        boolean input = KIND_INPUT_REPLAY.equals(kind);
        String expected = input ? "tool_use" : KIND_OUTPUT_REPLAY.equals(kind) ? "tool_result" : null;
        if (expected == null
                || ordinal < 0
                || ordinal >= content.size()
                || !(preview instanceof Map<?, ?> p)
                || !(p.get("text") instanceof String text)) {
            return;
        }
        if (content.get((int) ordinal) instanceof Map<?, ?> b && expected.equals(b.get("type"))) {
            var block = (Map<String, Object>) b;
            block.put(input ? "input" : "output", text);
            block.put(input ? "inputReplayOriginalChars" : "outputReplayOriginalChars", p.get("originalChars"));
            block.remove(input ? "inputTruncated" : "outputTruncated");
            block.remove(input ? "inputBytes" : "outputBytes");
        }
    }

    /**
     * {@code splice_payload}: restore one body into its block, dropping the
     * flags.
     */
    @SuppressWarnings("unchecked")
    static void splice(List<Object> content, long ordinal, String kind,
                       Object body) {
        String expected = KIND_INPUT.equals(kind)
                ? "tool_use"
                : KIND_OUTPUT.equals(kind) ? "tool_result" : null;
        if (expected == null || ordinal < 0 || ordinal >= content.size()) {
            return;
        }
        if (content.get((int) ordinal) instanceof Map<?, ?> b && expected.equals(b.get("type"))) {
            var block = (Map<String, Object>) b;
            Heavy f = heavy(expected);
            block.put(f.field(), body);
            CatalogPage.swapRemove(block, f.truncatedFlag());
            CatalogPage.swapRemove(block, f.bytesFlag());
        }
    }
}
