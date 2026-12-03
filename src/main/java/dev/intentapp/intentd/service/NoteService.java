package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.NoteVersionRow;

/**
 * {@code note.list / get / create / update / delete} (protocol §5.2). Wire
 * shapes follow intentd's {@code intent_core::model::Note}. Version history
 * ({@code note.listVersions / getVersion / restoreVersion}) keeps one full
 * snapshot per content write, newest 50. Not ported: {@code note.setContent} and
 * its three-way merge, {@code @@@task} conversion, truncated and paged reads.
 */
public final class NoteService {
    private static final int PREVIEW_CHARS = 500;
    private static final Pattern NUMBER_COLUMN = Pattern.compile("^ *(\\d+) \\|(?: .*)?$");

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
        router.register("note.get",
                (p, c) -> Map.of("note", toWire(require(p))));
        router.register("note.create", (p, c) -> create(p));
        router.register("note.update", (p, c) -> update(p));
        router.register("note.delete", (p, c) -> delete(p));
        router.register("note.listVersions", (p, c) -> listVersions(p));
        router.register("note.getVersion", (p, c) -> getVersion(p));
        router.register("note.restoreVersion", (p, c) -> restoreVersion(p));
    }

    private Map<String, Object> list(Params p) {
        String workspaceId = p.requireString("workspaceId");
        workspaces.require(workspaceId);
        String projection = p.optString("projection");
        if (projection != null && !projection.equals("slim") && !projection.equals("full")) {
            throw RpcException.invalidParams("projection must be \"slim\" or \"full\"");
        }
        boolean slim = "slim".equals(projection);
        var notes = new ArrayList<Object>();
        for (NoteRow n : store.tx(db -> store.listNotes(db, workspaceId))) {
            notes.add(slim ? toSlimWire(n) : toWire(n));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("notes", notes);
        result.put("nextToken", null);
        return result;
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
            store.appendNoteVersion(db, row, now);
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
        Long expected = p.optLong("expectedVersion");
        if (content == null && title == null && tags == null) {
            throw RpcException.invalidParams("note.update needs content, title, or tags");
        }
        if (content != null) {
            rejectLineNumbered(content, "content");
        }
        NoteRow updated = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("Note not found: " + noteId));
                    if (expected != null && expected != cur.rev()) {
                        throw RpcException.conflict(toWire(cur));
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
                        store.appendNoteVersion(db, next, next.updatedAt());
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
                    newV[0] = store.appendNoteVersion(db, next, next.updatedAt());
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

    private static void rejectLineNumbered(String content, String param) {
        if (looksLineNumbered(content)) {
            throw RpcException.invalidParams(param + " looks like the line-numbered note.read display; " + "send rawContent instead");
        }
    }

    /**
     * The leading two lines use the {@code note.read} display shape with
     * consecutive numbers.
     */
    private static boolean looksLineNumbered(String content) {
        String[] lines = content.split("\n", 3);
        if (lines.length < 2) {
            return false;
        }
        long first = displayNumber(lines[0]);
        return first >= 0 && displayNumber(lines[1]) == first + 1;
    }

    /**
     * The number of a {@code note.read} display line, or -1. Its column is
     * exactly 4 wide until it outgrows it.
     */
    private static long displayNumber(String line) {
        var m = NUMBER_COLUMN.matcher(line);
        if (!m.matches()) {
            return -1;
        }
        int column = line.indexOf(" |");
        String digits = m.group(1);
        boolean fits = column == 4 || (digits.length() > 4 && column == digits.length());
        return fits ? Long.parseLong(digits) : -1;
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
        String content = (String) m.remove("content");
        int scalars = content.codePointCount(0, content.length());
        int end = scalars <= PREVIEW_CHARS ? content.length() : content.offsetByCodePoints(0, PREVIEW_CHARS);
        m.put("contentPreview", content.substring(0, end));
        m.put("contentLength", scalars);
        return m;
    }
}
