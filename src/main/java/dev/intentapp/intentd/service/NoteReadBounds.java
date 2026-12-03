package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store.NoteRow;

/**
 * Port of intentd's note read bounds ({@code intent_core::note_read_bounds} and
 * {@code model::note_bounded_row} / {@code truncated_content_len}): truncated
 * note reads ({@code noteTruncatedRead: 1}) and bounded reads ({@code
 * boundedReads: 1}) for {@code note.get} and {@code note.list}. Sizes are the
 * UTF-8 bytes of the compact JSON a row serializes to, which the {@link Json}
 * writer produces exactly as serde_json does for these rows.
 */
final class NoteReadBounds {
    /** {@code NOTE_READ_BUDGET_BYTES}: a reply's rows stay within this many bytes. */
    static final int BUDGET = 480_000;

    static final int NOTE_LIST_DEFAULT_LIMIT = 200;
    static final int NOTE_LIST_MAX_LIMIT = 500;

    private NoteReadBounds() {}

    static long jsonLen(Object value) {
        return Json.write(value).getBytes(StandardCharsets.UTF_8).length;
    }

    private static boolean isCharBoundary(byte[] b, int i) {
        return i == 0 || i == b.length || (b[i] & 0xC0) != 0x80;
    }

    /**
     * {@code truncated_content_len}: the byte length to keep so the content
     * fits {@code limit}, or -1 when it already fits. Prefers the last line
     * feed (kept); else the last character boundary, stepping back over a
     * {@code \r} that a {@code \n} follows.
     */
    static int truncatedContentLen(byte[] bytes, long limit) {
        if (bytes.length <= limit) {
            return -1;
        }
        int lim = (int) limit;
        for (int i = lim - 1; i >= 0; i--) {
            if (bytes[i] == '\n') {
                return i + 1;
            }
        }
        int end = lim;
        while (end > 0 && !isCharBoundary(bytes, end)) {
            end--;
        }
        if (end > 0 && bytes[end - 1] == '\r' && bytes[end] == '\n') {
            end--;
        }
        return end;
    }

    /**
     * {@code note_bounded_row}: the row with {@code content} cut to {@code
     * maxContentBytes}, plus the markers when cut.
     */
    static Map<String, Object> boundedRow(NoteRow note, long maxContentBytes) {
        byte[] bytes = note.content().getBytes(StandardCharsets.UTF_8);
        int cut = truncatedContentLen(bytes, maxContentBytes);
        Map<String, Object> row = NoteService.toWire(cut < 0 ? note : withContent(note, new String(bytes, 0, cut, StandardCharsets.UTF_8)));
        if (cut >= 0) {
            row.put("contentTruncated", true);
            row.put("contentBytes", (long) bytes.length);
        }
        return row;
    }

    static NoteRow withContent(NoteRow n, String content) {
        return new NoteRow(
                n.id(),
                n.workspaceId(),
                n.title(),
                content,
                n.contentType(),
                n.tags(),
                n.isPinned(),
                n.isArchived(),
                n.isDefault(),
                n.parentId(),
                n.visibility(),
                n.taskJson(),
                n.rev(),
                n.createdAt(),
                n.updatedAt());
    }

    /**
     * {@code note_row_within}: a full row whose serialized size is at most
     * {@code room}, cutting {@code content}.
     */
    static Map<String, Object> rowWithin(NoteRow note, long room) {
        long cap = room;
        while (true) {
            Map<String, Object> row = boundedRow(note, cap);
            long len = jsonLen(row);
            if (cap == 0 || len <= room) {
                return row;
            }
            cap = Math.max(0, cap - Math.max(len - room, 1));
        }
    }

    /**
     * {@code note_get_row}: the note from byte {@code contentOffset}, cut by
     * {@code maxContentBytes} (when given) and to fit {@code budget}. A row
     * that is not the whole note carries {@code contentTruncated}, {@code
     * contentBytes}, {@code contentOffset} and {@code nextContentOffset}.
     */
    static Map<String, Object> noteGetRow(NoteRow note, Long maxContentBytes, long contentOffset,
            long budget) {
        byte[] bytes = note.content().getBytes(StandardCharsets.UTF_8);
        int full = bytes.length;
        if (contentOffset > 0 && (contentOffset >= full || !isCharBoundary(bytes, (int) contentOffset))) {
            throw RpcException.invalidParams("contentOffset (" + contentOffset + ") is not a character boundary inside the note content (" + full + " bytes)");
        }
        int offset = (int) contentOffset;
        String restContent = new String(bytes, offset, full - offset, StandardCharsets.UTF_8);
        NoteRow rest = withContent(note, restContent);
        Map<String, Object> first = maxContentBytes != null ? boundedRow(rest, maxContentBytes) : NoteService.toWire(rest);
        Map<String, Object> row = jsonLen(first) <= budget ? first : rowWithin(rest, budget);
        int served = ((String) row.get("content")).getBytes(StandardCharsets.UTF_8).length;
        if (served == 0 && !restContent.isEmpty()) {
            // Always make progress: serve at least one character.
            String firstChar = restContent.substring(0, restContent.offsetByCodePoints(0, 1));
            served = firstChar.getBytes(StandardCharsets.UTF_8).length;
            row.put("content", firstChar);
        }
        boolean whole = offset == 0 && served == full;
        if (whole) {
            swapRemove(row, "contentTruncated");
            swapRemove(row, "contentBytes");
        } else {
            int end = offset + served;
            row.put("contentTruncated", true);
            row.put("contentBytes", (long) full);
            row.put("contentOffset", (long) offset);
            row.put("nextContentOffset", end < full ? (Long) (long) end : null);
        }
        return row;
    }

    /**
     * {@code note_default_read_is_cut}: a default read cuts this note, so
     * whole-content writes must carry {@code baseContentBytes}.
     */
    static boolean defaultReadIsCut(NoteRow note) {
        return jsonLen(NoteService.toWire(note)) + 16 > BUDGET;
    }

    /**
     * serde_json's {@code Map::remove} under {@code preserve_order}: a swap
     * remove, which moves the last key into the removed key's place. intentd
     * builds slim rows this way, so the key order follows.
     */
    static void swapRemove(Map<String, Object> map, String key) {
        if (!map.containsKey(key)) {
            return;
        }
        var entries = new ArrayList<>(map.entrySet()
                .stream()
                .map(
                        e -> Map.entry(e.getKey(), e.getValue() == null ? NULL : e.getValue()))
                .toList());
        int i = 0;
        while (!entries.get(i)
                       .getKey()
                       .equals(key)) {
            i++;
        }
        var last = entries.removeLast();
        if (i < entries.size()) {
            entries.set(i, last);
        }
        map.clear();
        for (var e : entries) {
            map.put(e.getKey(),
                    e.getValue() == NULL ? null : e.getValue());
        }
    }

    private static final Object NULL = new Object();

    // ---- paging ------------------------------------------------------------------------------

    /**
     * {@code page_token}: {@code {"v":1,"scope","key","id"}}, the keyset cursor
     * of the last row served.
     */
    static String pageToken(String scope, String key, String id) {
        var m = new LinkedHashMap<String, Object>();
        m.put("v", 1L);
        m.put("scope", scope);
        m.put("key", key);
        m.put("id", id);
        return Json.write(m);
    }

    /** {@code parse_page_token}: {key, id}, or {@code -32602 invalid nextToken}. */
    static String[] parsePageToken(String token, String scope) {
        Object parsed;
        try {
            parsed = Json.parse(token);
        } catch (ParseException e) {
            throw RpcException.invalidParams("invalid nextToken");
        }
        if (parsed instanceof Map<?, ?> m
                && m.get("v") instanceof Long v
                && v == 1
                && m.get("scope") instanceof String s
                && s.equals(scope)
                && m.get("key") instanceof String key
                && m.get("id") instanceof String id
                && !id.isEmpty()) {
            return new String[] {key, id};
        }
        throw RpcException.invalidParams("invalid nextToken");
    }

    /**
     * A served page: the rows, and the index of the last served item when rows
     * remain, else -1.
     */
    record Page(List<Object> rows, int last) {}

    /**
     * {@code take_page}: rows until {@code limit} or {@code budget} bytes; a
     * first row over the budget is replaced by {@code shrink(item, room)}. At
     * least one row is served when items remain.
     */
    static <T> Page takePage(List<T> items, int limit, long budget,
            Function<T, Object> render, BiFunction<T, Long, Object> shrink) {
        var rows = new ArrayList<Object>();
        long used = 2;
        for (int idx = 0; idx < items.size(); idx++) {
            if (rows.size() >= limit) {
                return new Page(rows, idx - 1);
            }
            T item = items.get(idx);
            Object row = render.apply(item);
            long cost = jsonLen(row) + 1;
            if (used + cost > budget) {
                if (!rows.isEmpty()) {
                    return new Page(rows, idx - 1);
                }
                row = shrink.apply(item, Math.max(0, budget - (used + 1)));
                cost = jsonLen(row) + 1;
            }
            used += cost;
            rows.add(row);
        }
        return new Page(rows, -1);
    }

    /**
     * intentd's {@code opt_positive_usize}: absent or null, else a positive
     * integer (an integral float below 2^53 counts).
     */
    static Long optPositive(Object value, String name) {
        if (value == null) {
            return null;
        }
        if (value instanceof Long l && l >= 1) {
            return l;
        }
        if (value instanceof Double d
                && d == Math.rint(d)
                && d >= 1
                && d < 9_007_199_254_740_992.0) {
            return (long) (double) d;
        }
        throw RpcException.invalidParams(name + " must be a positive integer");
    }
}
