package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.merge.NoteMerge;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.SetContentRules.Outcome;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.NoteVersionRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * {@code note.list / get / create / update / delete} (protocol §5.2). Wire
 * shapes follow intentd's {@code intent_core::model::Note}. Version history
 * ({@code note.listVersions / getVersion / restoreVersion}) keeps one full
 * snapshot per content write, newest 50. {@code note.setContent} merges a stale
 * write onto the current text (see {@link dev.intentapp.intentd.merge}). Not
 * ported: {@code @@@task} conversion, comments, truncated and paged reads.
 */
public final class NoteService {
    private static final int PREVIEW_CHARS = 500;

    private final Store store;
    private final WorkspaceService workspaces;
    private final EventBus events;

    public NoteService(Store store, WorkspaceService workspaces, EventBus events) {
        this.store = store;
        this.workspaces = workspaces;
        this.events = events;
    }

    public void register(Router router) {
        router.register("note.list", (p, c) -> list(p));
        router.register("note.get", (p, c) -> get(p));
        router.register("note.create", (p, c) -> create(p));
        router.register("note.update", (p, c) -> update(p));
        router.register("note.delete", (p, c) -> delete(p));
        router.register("note.listVersions", (p, c) -> listVersions(p));
        router.register("note.getVersion", (p, c) -> getVersion(p));
        router.register("note.restoreVersion", (p, c) -> restoreVersion(p));
        router.register("note.setContent", (p, c) -> setContent(p));
    }

    /**
     * Bounded {@code note.list} (intentd's {@code note_list_page}): notes in
     * {@code (createdAt, id)} order after the {@code nextToken} cursor, at most
     * {@code limit} rows (default 200, max 500) and {@link
     * NoteReadBounds#BUDGET} bytes; a full first row over the budget is served
     * cut.
     */
    private Map<String, Object> list(Params p) {
        if (!(p.raw().get("workspaceId") instanceof String workspaceId) || workspaceId.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        Object projection = p.raw().get("projection");
        if (projection != null && !"slim".equals(projection) && !"full".equals(projection)) {
            throw RpcException.invalidParams("projection must be \"slim\" or \"full\"");
        }
        boolean slim = "slim".equals(projection);
        Long limit = NoteReadBounds.optPositive(p.raw().get("limit"), "limit");
        Object tokenRaw = p.raw().get("nextToken");
        if (tokenRaw != null && !(tokenRaw instanceof String s && !s.isEmpty())) {
            throw RpcException.invalidParams("nextToken must be a non-empty string");
        }
        int pageLimit = (int) Math.clamp(limit == null ? NoteReadBounds.NOTE_LIST_DEFAULT_LIMIT : limit, 1, NoteReadBounds.NOTE_LIST_MAX_LIMIT);
        workspaces.require(workspaceId);
        String scope = "note.list:" + workspaceId;
        var notes = new ArrayList<>(store.tx(db -> store.listNotes(db, workspaceId)));
        notes.sort(Comparator.comparing(NoteRow::createdAt).thenComparing(NoteRow::id));
        if (tokenRaw instanceof String token) {
            String[] cursor = NoteReadBounds.parsePageToken(token, scope);
            notes.removeIf(n -> {
                int c = n.createdAt().compareTo(cursor[0]);
                return c < 0 || (c == 0 && n.id().compareTo(cursor[1]) <= 0);
            });
        }
        var page = NoteReadBounds.takePage(
                notes,
                pageLimit,
                NoteReadBounds.BUDGET,
                n -> slim ? toSlimWire(n) : toWire(n),
                (n, room) -> slim ? toSlimWire(n) : NoteReadBounds.rowWithin(n, room));
        var result = new LinkedHashMap<String, Object>();
        result.put("notes", page.rows());
        NoteRow last = page.last() < 0 ? null : notes.get(page.last());
        result.put("nextToken", last == null ? null : NoteReadBounds.pageToken(scope, last.createdAt(), last.id()));
        return result;
    }

    /**
     * Bounded {@code note.get} (intentd's {@code note_get_row}): {@code
     * maxContentBytes} cuts the content (truncated reads); a row over the read
     * budget is cut to fit; {@code contentOffset} reads on from a cut row's
     * {@code nextContentOffset}.
     */
    private Map<String, Object> get(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        Long maxContentBytes = NoteReadBounds.optPositive(p.raw().get("maxContentBytes"), "maxContentBytes");
        Long offset = NoteReadBounds.optPositive(p.raw().get("contentOffset"), "contentOffset");
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> RpcException.notFound("Note not found"));
        return Map.of(
                "note",
                NoteReadBounds.noteGetRow(note, maxContentBytes, offset == null ? 0 : offset,
                        NoteReadBounds.BUDGET));
    }

    /**
     * intentd's {@code require_base_for_cut_note}: a whole-content write to a
     * note whose default read is cut must carry {@code baseContentBytes}, so a
     * client that saw only the cut prefix cannot replace the full text.
     */
    private void requireBaseForCutNote(String workspaceId, String noteId, Long baseContentBytes) {
        if (baseContentBytes != null) {
            return;
        }
        var note = store.tx(db -> store.findNote(db, workspaceId, noteId));
        if (note.isEmpty() || !NoteReadBounds.defaultReadIsCut(note.get())) {
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "content-base-required");
        data.put("contentBytes",
                (long) note.get()
                           .content()
                           .getBytes(StandardCharsets.UTF_8)
                           .length);
        throw new RpcException(RpcException.INVALID_PARAMS, "baseContentBytes is required to replace the content of a note larger than the read budget", data);
    }

    private NoteRow require(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        return store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> RpcException.notFound("Note not found: " + noteId));
    }

    private Map<String, Object> create(Params p) {
        String workspaceId = p.requireString("workspaceId");
        workspaces.require(workspaceId);
        String title = p.requireString("title");
        String content = p.optString("content");
        if (content == null) {
            content = "";
        }
        rejectLineNumbered(content, "content");
        // intentd's new_note_content.
        content = SetContentRules.trimNoteEdges(content);
        List<String> tags = p.optStringList("tags");
        String parentId = p.optString("parentId");
        String now = Ids.now();
        var row = new NoteRow(
                Ids.random("note-", 8),
                workspaceId,
                title,
                content,
                "markdown",
                tags == null ? List.of() : tags,
                false,
                false,
                false,
                parentId,
                "workspace",
                null,
                0,
                now,
                now);
        store.tx(db -> {
            if (parentId != null && store.findNote(db, workspaceId, parentId).isEmpty()) {
                throw RpcException.notFound("Parent note not found: " + parentId);
            }
            store.insertNote(db, row);
            store.appendNoteVersion(db, row, now, VersionAuthor.USER);
            return null;
        });
        publishChange("note:created", row, "create");
        var result = new LinkedHashMap<String, Object>();
        result.put("note", toWire(row));
        result.put("convertedCount", 0);
        result.put("createdTaskNoteIds", List.of());
        result.put("createdTasks", List.of());
        result.put("warnings", List.of());
        return result;
    }

    private Map<String, Object> update(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        String content = p.optString("content");
        String title = p.optString("title");
        List<String> tags = p.optStringList("tags");
        Long expected = lenientInt(p.raw().get("expectedVersion"));
        Long baseContentBytes = baseContentBytes(p.raw().get("baseContentBytes"));
        if (content == null && title == null && tags == null) {
            throw RpcException.invalidParams("note.update needs content, title, or tags");
        }
        if (content != null) {
            requireBaseForCutNote(workspaceId, noteId, baseContentBytes);
            rejectLineNumbered(content, "content");
        }
        NoteRow updated = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("Note not found: " + noteId));
                    if (expected != null && expected != cur.rev()) {
                        throw RpcException.conflict(toWire(cur));
                    }
                    // The content arm's base is the stored text; checked after the version check.
                    if (content != null && baseContentBytes != null) {
                        SetContentRules.checkContentBase(baseContentBytes, Outcome.EXACT, null, cur.content());
                    }
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            content == null && title != null
                                    ? title
                                    : cur.title(),
                            content != null ? content : cur.content(),
                            cur.contentType(),
                            content == null && tags != null
                                    ? tags
                                    : cur.tags(),
                            cur.isPinned(),
                            cur.isArchived(),
                            cur.isDefault(),
                            cur.parentId(),
                            cur.visibility(),
                            cur.taskJson(),
                            cur.rev() + 1,
                            cur.createdAt(),
                            Ids.now());
                    store.updateNote(db, next);
                    if (content != null) {
                        store.appendNoteVersion(db, next, next.updatedAt(), VersionAuthor.USER);
                    }
                    return next;
                });
        publishChange("note:updated", updated, "update");
        return Map.of("note", toWire(updated));
    }

    private Map<String, Object> delete(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        Long expected = p.optLong("expectedVersion");
        NoteRow deleted = store.tx(db -> {
            NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("Note not found: " + noteId));
            if (cur.isDefault()) {
                throw RpcException.invalidParams("The spec note cannot be deleted");
            }
            if (expected != null && expected != cur.rev()) {
                throw RpcException.conflict(toWire(cur));
            }
            store.deleteNote(db, workspaceId, cur.id());
            return cur;
        });
        publishChange("note:deleted", deleted, "delete");
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", deleted.id());
        result.put("deleted", true);
        return result;
    }

    private List<Object> listVersions(Params p) {
        NoteRow note = require(p);
        var out = new ArrayList<Object>();
        for (var v : store.tx(db -> store.listNoteVersions(db, note.workspaceId(), note.id()))) {
            Map<String, Object> m = versionHead(v);
            m.put("contentLength", v.contentLength());
            out.add(m);
        }
        return out;
    }

    private Map<String, Object> getVersion(Params p) {
        NoteRow note = require(p);
        long v = requireInt(p, "v");
        var version = store.tx(db -> store.findNoteVersion(db, note.workspaceId(), note.id(), v)).orElseThrow(() -> versionNotFound(note, v));
        Map<String, Object> m = versionHead(version);
        m.put("content", version.content());
        return m;
    }

    /**
     * Resets title and content to version {@code v}, bumps {@code rev} and
     * appends a new version.
     */
    private Map<String, Object> restoreVersion(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        long v = requireInt(p, "v");
        long[] newV = new long[1];
        NoteRow restored = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("Note not found: " + noteId));
                    var version = store.findNoteVersion(db, workspaceId, cur.id(), v).orElseThrow(() -> versionNotFound(cur, v));
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            version.title(),
                            version.content(),
                            cur.contentType(),
                            cur.tags(),
                            cur.isPinned(),
                            cur.isArchived(),
                            cur.isDefault(),
                            cur.parentId(),
                            cur.visibility(),
                            cur.taskJson(),
                            cur.rev() + 1,
                            cur.createdAt(),
                            Ids.now());
                    store.updateNote(db, next);
                    newV[0] = store.appendNoteVersion(db, next, next.updatedAt(), VersionAuthor.USER);
                    return next;
                });
        publishChange("note:updated", restored, "update");
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", restored.id());
        result.put("restoredFrom", v);
        result.put("v", newV[0]);
        result.put("note", toWire(restored));
        return result;
    }

    /**
     * {@code note.setContent} (client save: no edge trim). An {@code
     * expectedVersion} below the stored rev three-way-merges the writer's
     * change onto the current text from the snapshot at that rev, or lands
     * as-is when none survives; above the stored rev it is {@code -32005}.
     * intentd retries up to 5 times when a concurrent write moves the rev
     * between its read and its gated persist; here the read, merge and write
     * share one store transaction, so nothing can land in between. Not ported:
     * the {@code baseContentBytes} requirement for notes larger than the read
     * budget (truncated reads are not ported), {@code @@@task} conversion and
     * comment re-anchoring.
     */
    private Map<String, Object> setContent(Params p) {
        String workspaceId = p.requireString("workspaceId");
        String noteId = p.requireString("noteId");
        if (!(p.raw().get("content") instanceof String content)) {
            throw RpcException.invalidParams("Missing required parameter: content");
        }
        Object confirmRaw = p.raw().get("confirmReplacement");
        boolean confirm = confirmRaw instanceof Boolean b ? b : "true".equals(confirmRaw);
        Long expected = lenientInt(p.raw().get("expectedVersion"));
        Long baseContentBytes = baseContentBytes(p.raw().get("baseContentBytes"));
        requireBaseForCutNote(workspaceId, noteId, baseContentBytes);
        rejectLineNumbered(content, "content");
        String incoming = SetContentRules.normalize(content);
        NoteRow[] rows = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    if (expected != null && expected > cur.rev()) {
                        throw RpcException.conflict(toWire(cur));
                    }
                    String text = incoming;
                    String base = null;
                    var outcome = Outcome.EXACT;
                    if (expected != null && expected < cur.rev()) {
                        var snapshot = store.findNoteVersionContentByRev(db, workspaceId, cur.id(), expected);
                        if (snapshot.isPresent()) {
                            base = snapshot.get();
                            var merged = NoteMerge.threeWayMerge(base, cur.content(), incoming);
                            text = merged.conflictingSpans() > 0 ? NoteMerge.repairCheckboxMarkers(merged.text(), merged.conflictRanges()).text() : merged.text();
                            outcome = Outcome.MERGED;
                        } else {
                            outcome = Outcome.LWW_NO_BASE;
                        }
                    }
                    if (baseContentBytes != null) {
                        SetContentRules.checkContentBase(baseContentBytes, outcome, base, cur.content());
                    }
                    SetContentRules.checkReduction(base != null ? base : cur.content(), content,
                            confirm);
                    SetContentRules.validate(text);
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            cur.title(),
                            text,
                            cur.contentType(),
                            cur.tags(),
                            cur.isPinned(),
                            cur.isArchived(),
                            cur.isDefault(),
                            cur.parentId(),
                            cur.visibility(),
                            cur.taskJson(),
                            cur.rev() + 1,
                            cur.createdAt(),
                            Ids.now());
                    store.updateNote(db, next);
                    store.appendNoteVersion(db, next, next.updatedAt(), VersionAuthor.USER);
                    return new NoteRow[] {cur, next};
                });
        NoteRow before = rows[0];
        NoteRow after = rows[1];
        publishChange("note:updated", after, "update");
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", after.id());
        result.put("title", after.title());
        result.put("previousTitle", before.title());
        result.put("updatedAt", after.updatedAt());
        result.put("oldContent", before.content());
        result.put("newContent", after.content());
        result.put("convertedCount", 0);
        result.put("createdTaskNoteIds", List.of());
        result.put("createdTasks", List.of());
        result.put("warnings", List.of());
        result.put("rev", after.rev());
        return result;
    }

    /**
     * intentd's {@code opt_int}: an integer, a float truncated toward zero, or
     * absent.
     */
    private static Long lenientInt(Object value) {
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Double d) {
            return (long) (double) d;
        }
        return null;
    }

    /**
     * intentd's {@code parse_base_content_bytes}: absent or null, else a
     * non-negative integer below 2^53 as a float.
     */
    private static Long baseContentBytes(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Long l && l >= 0) {
            return l;
        }
        if (value instanceof Double d
                && d == Math.rint(d)
                && d >= 0
                && d < 9_007_199_254_740_992.0) {
            return (long) (double) d;
        }
        throw RpcException.invalidParams("baseContentBytes must be a non-negative integer");
    }

    private static Map<String, Object> versionHead(NoteVersionRow v) {
        var author = new LinkedHashMap<String, Object>();
        author.put("id", v.authorId());
        author.put("name", v.authorName());
        author.put("type", v.authorType());
        var m = new LinkedHashMap<String, Object>();
        m.put("type", "snapshot");
        m.put("v", v.v());
        m.put("date", v.date());
        m.put("author", author);
        m.put("title", v.title());
        return m;
    }

    private static RpcException versionNotFound(NoteRow note, long v) {
        return RpcException.notFound("note version " + note.id() + "@" + v);
    }

    /**
     * intentd's {@code require_int_param}: anything but an integer literal
     * (even {@code 2.0}) counts as missing.
     */
    private static long requireInt(Params p, String name) {
        Object value = p.raw().get(name);
        if (value instanceof Long l) {
            return l;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /** The intentd {@code note_change_event} payload. */
    private void publishChange(String type, NoteRow note, String action) {
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", note.id());
        data.put("title", note.title());
        data.put("action", action);
        events.publish(type, note.workspaceId(), data);
    }

    /** intentd's {@code TASK_METADATA_TRAILER}. */
    private static final String TASK_METADATA_TRAILER = "\n\n--- Task Metadata ---\n";

    /**
     * intentd's {@code reject_numbered_read_presentation} (the param name is
     * not in the message).
     */
    private static void rejectLineNumbered(String content, String param) {
        if (isNumberedReadPresentation(content)) {
            throw RpcException.invalidParams("Content looks like the line-numbered display returned by note.read (lines prefixed with `   N | `). Writing it back would corrupt the note's Markdown, so it was rejected and the note is unchanged. Use the `rawContent` field from note.read (or remove the `   N | ` prefixes) and retry; wrap intentionally numbered text in a code fence.");
        }
    }

    /**
     * intentd's {@code is_numbered_read_presentation}: the first two lines
     * carry consecutive {@code note.read} numbers, or the content is only the
     * task-metadata trailer.
     */
    private static boolean isNumberedReadPresentation(String content) {
        int trailer = content.indexOf(TASK_METADATA_TRAILER);
        String body = trailer < 0 ? content : content.substring(0, trailer);
        if (trailer >= 0 && body.isEmpty()) {
            return true;
        }
        int nl = body.indexOf('\n');
        if (nl < 0) {
            return false;
        }
        int nl2 = body.indexOf('\n', nl + 1);
        Long first = numberedReadLine(body.substring(0, nl));
        // u64::checked_add: the largest number has no successor.
        if (first == null || first == -1L) {
            return false;
        }
        Long second = numberedReadLine(nl2 < 0 ? body.substring(nl + 1) : body.substring(nl + 1, nl2));
        return second != null && second == first + 1;
    }

    /**
     * intentd's {@code numbered_read_line}: the number of a {@code note.read}
     * display line (an unsigned 64-bit value), or null. The number column is 4
     * wide until the digits outgrow it.
     */
    private static Long numberedReadLine(String line) {
        int pad = 0;
        while (pad < line.length() && line.charAt(pad) == ' ') {
            pad++;
        }
        int end = pad;
        while (end < line.length() && line.charAt(end) >= '0' && line.charAt(end) <= '9') {
            end++;
        }
        int digits = end - pad;
        if (digits == 0 || pad + digits != Math.max(4, digits)) {
            return null;
        }
        String after = line.substring(end);
        if (!after.startsWith(" | ") && !after.equals(" |")) {
            return null;
        }
        try {
            return Long.parseUnsignedLong(line.substring(pad, end));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Map<String, Object> toWire(NoteRow n) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", n.id());
        m.put("workspaceId", n.workspaceId());
        m.put("title", n.title());
        m.put("content", n.content());
        m.put("contentType", n.contentType());
        m.put("tags", n.tags());
        m.put("isPinned", n.isPinned());
        m.put("isArchived", n.isArchived());
        m.put("isDefault", n.isDefault());
        m.put("parentId", n.parentId());
        m.put("visibility", n.visibility());
        if (n.taskJson() != null) {
            m.put("metadata", Map.of("task", Json.parse(n.taskJson())));
        }
        m.put("createdAt", n.createdAt());
        m.put("rev", n.rev());
        m.put("updatedAt", n.updatedAt());
        return m;
    }

    static Map<String, Object> toSlimWire(NoteRow n) {
        var m = toWire(n);
        String content = n.content();
        // intentd removes "content" with serde_json's swap remove: updatedAt takes its place.
        NoteReadBounds.swapRemove(m, "content");
        int scalars = content.codePointCount(0, content.length());
        int end = scalars <= PREVIEW_CHARS ? content.length() : content.offsetByCodePoints(0, PREVIEW_CHARS);
        m.put("contentPreview", content.substring(0, end));
        m.put("contentLength", scalars);
        return m;
    }
}
