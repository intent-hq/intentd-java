package dev.intentapp.intentd.service;

import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Stream;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.merge.NoteMerge;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.NoteTasks.Row;
import dev.intentapp.intentd.service.SetContentRules.Outcome;
import dev.intentapp.intentd.service.TaskWriteService.Converted;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.NoteVersionRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * {@code note.list / get / create / update / delete} (protocol §5.2). Wire
 * shapes follow intentd's {@code intent_core::model::Note}. Version history
 * ({@code note.listVersions / getVersion / restoreVersion}) keeps one full
 * snapshot per content write, newest 50. {@code note.setContent} merges a stale
 * write onto the current text (see {@link dev.intentapp.intentd.merge}). Every
 * content write converts {@code @@@task} blocks afterwards ({@link
 * TaskWriteService#autoConvert}).
 */
public final class NoteService {
    private static final int PREVIEW_CHARS = 500;

    private final Store store;
    private final WorkspaceService workspaces;
    private final EventBus events;
    private TaskWriteService tasks;

    public NoteService(Store store, WorkspaceService workspaces, EventBus events) {
        this.store = store;
        this.workspaces = workspaces;
        this.events = events;
    }

    /**
     * Called by {@link TaskWriteService}: content writes convert task blocks
     * through it.
     */
    void useTaskWrites(TaskWriteService tasks) {
        this.tasks = tasks;
    }

    /**
     * {@code auto_convert_task_blocks_after_write}; nothing before tasks are
     * wired.
     */
    private Converted autoConvert(NoteRow written) {
        return tasks == null ? Converted.NONE : tasks.autoConvert(written.workspaceId(), written.id(), written.content());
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
        router.register("note.add", (p, c) -> add(p));
        router.register("note.edit", (p, c) -> edit(p));
        router.register("note.editLines", (p, c) -> editLines(p));
        router.register("note.updateMetadata", (p, c) -> updateMetadata(p));
        router.register("note.move", (p, c) -> moveNote(p));
        router.register("note.listTasks", (p, c) -> listTasks(p));
        router.register("note.subscribe", this::subscribe);
        router.register("note.unsubscribe", this::unsubscribe);
        router.register("note.lineAttribution.load", (p, c) -> loadAttribution(p));
        router.register("note.lineAttribution.computeNow", (p, c) -> computeAttributionNow(p));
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
        ensureSpec(workspaceId);
        var page = notePage(workspaceId, slim, null, pageLimit, (String) tokenRaw);
        var result = new LinkedHashMap<String, Object>();
        result.put("notes", page.getKey());
        result.put("nextToken", page.getValue());
        return result;
    }

    /**
     * intentd's {@code note_list_page}: {rows, nextToken} of the workspace's
     * notes in {@code (createdAt, id)} order after {@code token}, shared by
     * {@code note.list} and the {@code note.subscribe} snapshot (the same token
     * scope).
     */
    private Entry<List<Object>, String> notePage(String workspaceId, boolean slim, Long maxContentBytes,
            int limit, String token) {
        String scope = "note.list:" + workspaceId;
        var listed = store.tx(db -> store.listNotes(db, workspaceId));
        Map<String, String> statuses = statusById(listed);
        var notes = new ArrayList<NoteRow>();
        for (NoteRow n : listed) {
            notes.add(projectUnmet(n, statuses));
        }
        notes.sort(Comparator.comparing(NoteRow::createdAt).thenComparing(NoteRow::id));
        if (token != null) {
            String[] cursor = NoteReadBounds.parsePageToken(token, scope);
            notes.removeIf(n -> {
                int c = n.createdAt().compareTo(cursor[0]);
                return c < 0 || (c == 0 && n.id().compareTo(cursor[1]) <= 0);
            });
        }
        var page = NoteReadBounds.takePage(notes, limit, NoteReadBounds.BUDGET, n -> noteRow(n, slim, maxContentBytes),
                (n, room) -> slim ? toSlimWire(n) : NoteReadBounds.rowWithin(n, room));
        NoteRow last = page.last() < 0 ? null : notes.get(page.last());
        var rows = new ArrayList<>(page.rows());
        return new SimpleEntry<>(rows, last == null ? null : NoteReadBounds.pageToken(scope, last.createdAt(), last.id()));
    }

    /**
     * intentd's {@code note_row} for a list or channel row: slim, cut by {@code
     * maxContentBytes}, or full.
     */
    private static Map<String, Object> noteRow(NoteRow n, boolean slim, Long maxContentBytes) {
        if (slim) {
            return toSlimWire(n);
        }
        return maxContentBytes != null ? NoteReadBounds.boundedRow(n, maxContentBytes) : toWire(n);
    }

    // ---- note.subscribe / note.unsubscribe (§6.9) ---------------------------------------------

    static String subscriptionPush(
            String subscriptionId,
            String kind,
            long seq,
            String key,
            Object value,
            boolean withNextToken,
            String nextToken) {
        var params = new LinkedHashMap<String, Object>();
        params.put("subscriptionId", subscriptionId);
        params.put("kind", kind);
        params.put("seq", seq);
        params.put(key, value);
        if (withNextToken) {
            params.put("nextToken", nextToken);
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("jsonrpc", "2.0");
        frame.put("method", "subscription.push");
        frame.put("params", params);
        return Json.write(frame);
    }

    /**
     * {@code note.subscribe}: acks {@code { subscriptionId }}, then pushes the
     * seq-0 snapshot (the first {@code note.list} page in the subscription's
     * projection, cut by {@code maxContentBytes}, with {@code nextToken}), then
     * one delta per note event, re-reading the note ({@code note:created} →
     * {@code added}, {@code note:updated} → {@code updated}, {@code
     * note:deleted} → {@code removedIds}). Events from subscribe time on are
     * delivered after the snapshot.
     */
    private Map<String, Object> subscribe(Params p, Connection connection) {
        if (!(p.raw().get("workspaceId") instanceof String workspaceId) || workspaceId.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        String replaceGroup = optStr(p, "replaceGroup");
        Object projection = p.raw().get("projection");
        if (projection != null && !"slim".equals(projection) && !"full".equals(projection)) {
            throw RpcException.invalidParams("projection must be \"slim\" or \"full\"");
        }
        boolean slim = "slim".equals(projection);
        Long maxContentBytes = NoteReadBounds.optPositive(p.raw().get("maxContentBytes"), "maxContentBytes");
        // intentd's snapshot_limit_param: an unsigned integer (not a float) of at least 1, capped at 500.
        Object limitRaw = p.raw().get("limit");
        int limit = NoteReadBounds.NOTE_LIST_DEFAULT_LIMIT;
        if (limitRaw != null) {
            if (!(limitRaw instanceof Long l) || l < 1) {
                throw RpcException.invalidParams("limit must be a positive integer");
            }
            limit = (int) Math.min(l, NoteReadBounds.NOTE_LIST_MAX_LIMIT);
        }
        int snapshotLimit = limit;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var subscription = events.subscribeChannel(
                connection,
                List.of("note:created", "note:updated", "note:deleted"),
                workspaceId,
                replaceGroup,
                () -> {
                    var page = notePage(workspaceId, slim, maxContentBytes, snapshotLimit, null);
                    return subscriptionPush(id[0], "snapshot", 0, "snapshot", page.getKey(),
                            true, page.getValue());
                },
                event -> {
                    @SuppressWarnings("unchecked")
                    var data = (Map<String, Object>) event.get("data");
                    if (!(data.get("noteId") instanceof String noteId)) {
                        return null;
                    }
                    Map<String, Object> delta;
                    if ("note:deleted".equals(event.get("type"))) {
                        delta = Map.of("removedIds", List.of(noteId));
                    } else {
                        var note = store.tx(db -> store.findNote(db, workspaceId, noteId));
                        if (note.isEmpty()) {
                            return null;
                        }
                        String key = "note:created".equals(event.get("type")) ? "added" : "updated";
                        delta = Map.of(key, List.of(noteRow(projectUnmet(note.get(), workspaceId), slim, maxContentBytes)));
                    }
                    return subscriptionPush(id[0], "delta", seq.getAndIncrement(), "delta", delta,
                            false, null);
                });
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", subscription.id());
    }

    private Map<String, Object> unsubscribe(Params p, Connection connection) {
        if (!(p.raw().get("subscriptionId") instanceof String id) || id.isEmpty()) {
            throw RpcException.invalidParams("subscriptionId is required");
        }
        return Map.of("success", events.unsubscribe(connection, id));
    }

    /**
     * Bounded {@code note.get} (intentd's {@code note_get_row}): {@code
     * maxContentBytes} cuts the content (truncated reads); a row over the read
     * budget is cut to fit; {@code contentOffset} reads on from a cut row's
     * {@code nextContentOffset}.
     */
    /**
     * intentd's {@code WorkspaceApi::get_note} for the agent bindings: the
     * whole note (no read budget) with {@code unmetDependsOn} projected;
     * a missing note is the store's "not found: note {id}".
     */
    Map<String, Object> fullNote(String workspaceId, String noteId) {
        workspaces.require(workspaceId);
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> new IllegalArgumentException("not found: note " + noteId));
        return toWire(projectUnmet(note, workspaceId));
    }

    private Map<String, Object> get(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = p.requireString("noteId");
        Long maxContentBytes = NoteReadBounds.optPositive(p.raw().get("maxContentBytes"), "maxContentBytes");
        Long offset = NoteReadBounds.optPositive(p.raw().get("contentOffset"), "contentOffset");
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> RpcException.notFound("Note not found"));
        note = projectUnmet(note, workspaceId);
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
        String workspaceId = requireWorkspace(p);
        String noteId = p.requireString("noteId");
        return store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> noteNotFound(noteId));
    }

    private Map<String, Object> create(Params p) {
        String workspaceId = requireWorkspace(p);
        workspaces.require(workspaceId);
        String title = requireStr(p, "title");
        String content = optStr(p, "content");
        if (content == null) {
            content = "";
        }
        rejectLineNumbered(content, "content");
        // intentd's new_note_content.
        content = SetContentRules.trimNoteEdges(content);
        List<String> tags = optTags(p);
        String parentId = optStr(p, "parentId");
        String idempotencyKey = optStr(p, "idempotencyKey");
        String now = Ids.now();
        var row = new NoteRow(
                // intentd mints NoteId as a UUIDv4.
                UUID.randomUUID().toString(),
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
        var preliminary = new LinkedHashMap<String, Object>();
        preliminary.put("note", toWire(row));
        Converted.NONE.putTail(preliminary);
        // intentd's with_idempotency: a replay of (workspaceId, idempotencyKey) returns the stored
        // result and runs nothing. intentd does not check that parentId exists.
        String replay = store.tx(db -> {
            if (idempotencyKey != null) {
                var stored = store.findIdempotent(db, workspaceId, idempotencyKey);
                if (stored.isPresent()) {
                    return stored.get();
                }
            }
            store.insertNote(db, row);
            store.appendNoteVersion(db, row, now, CallerAgent.author(store, db));
            if (idempotencyKey != null) {
                store.insertIdempotent(db, workspaceId, idempotencyKey, "note.create", Json.write(preliminary),
                        now);
            }
            return null;
        });
        if (replay != null) {
            @SuppressWarnings("unchecked")
            var stored = (Map<String, Object>) Json.parse(replay);
            return stored;
        }
        // Not intentd: it announces note:created after the conversion, so subscribers saw the
        // conversion's note:updated for a note they had not been told exists.
        publishChange("note:created", row, "create");
        scheduleAttribution(row);
        var converted = autoConvert(row);
        var result = new LinkedHashMap<String, Object>();
        result.put("note", toWire(converted.note() != null ? converted.note() : row));
        converted.putTail(result);
        if (idempotencyKey != null && converted.note() != null) {
            store.tx(db -> {
                store.updateIdempotent(db, workspaceId, idempotencyKey, Json.write(result));
                return null;
            });
        }
        return result;
    }

    private Map<String, Object> update(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = p.requireString("noteId");
        String content = p.optString("content");
        String title = p.optString("title");
        List<String> tags = optTags(p);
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
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> noteNotFound(noteId));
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
                            content != null ? CommentService.reanchor(store, db, workspaceId, cur.id(), content) : cur.content(),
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
                        store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
                    }
                    return next;
                });
        NoteRow served = updated;
        if (content != null) {
            scheduleAttribution(updated);
            var converted = autoConvert(updated);
            if (converted.note() != null) {
                served = converted.note();
            }
        }
        publishChange("note:updated", served, "update");
        return Map.of("note", toWire(served));
    }

    private Map<String, Object> delete(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = p.requireString("noteId");
        Long expected = p.optLong("expectedVersion");
        NoteRow deleted = store.tx(db -> {
            NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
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
        String workspaceId = requireWorkspace(p);
        String noteId = p.requireString("noteId");
        long v = requireInt(p, "v");
        long[] newV = new long[1];
        NoteRow restored = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> noteNotFound(noteId));
                    var version = store.findNoteVersion(db, workspaceId, cur.id(), v).orElseThrow(() -> versionNotFound(cur, v));
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            version.title(),
                            CommentService.reanchor(store, db, workspaceId, cur.id(),
                                    version.content()),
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
                    newV[0] = store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
                    return next;
                });
        publishChange("note:updated", restored, "update");
        scheduleAttribution(restored);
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
     * share one store transaction, so nothing can land in between.
     */
    private Map<String, Object> setContent(Params p) {
        String workspaceId = requireWorkspace(p);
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
                    text = CommentService.reanchor(store, db, workspaceId, cur.id(), text);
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
                    store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
                    return new NoteRow[] {cur, next};
                });
        NoteRow before = rows[0];
        NoteRow written = rows[1];
        scheduleAttribution(written);
        var converted = autoConvert(written);
        NoteRow after = converted.note() != null ? converted.note() : written;
        publishChange("note:updated", after, "update");
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", after.id());
        result.put("title", after.title());
        result.put("previousTitle", before.title());
        result.put("updatedAt", after.updatedAt());
        result.put("oldContent", before.content());
        result.put("newContent", after.content());
        converted.putTail(result);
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

    /**
     * intentd's {@code fetch_note} miss: {@code -32602} not-found "not found:
     * note <id>".
     */
    private static RpcException noteNotFound(String noteId) {
        return RpcException.notFound("not found: note " + noteId);
    }

    private static RpcException versionNotFound(NoteRow note, long v) {
        return RpcException.notFound("not found: note version " + note.id() + "@" + v);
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

    /** intentd's {@code task_status_by_id}: task note id → status word. */
    static Map<String, String> statusById(List<NoteRow> notes) {
        var out = new HashMap<String, String>();
        for (NoteRow n : notes) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t != null) {
                out.put(n.id(), t.status());
            }
        }
        return out;
    }

    /**
     * intentd's {@code project_unmet_depends_on}: a task with {@code dependsOn}
     * reads its computed unmet subset.
     */
    static NoteRow projectUnmet(NoteRow n, Map<String, String> statuses) {
        TaskMeta t = TaskMeta.parse(n.taskJson());
        if (t == null || t.dependsOn().isEmpty()) {
            return n;
        }
        return withTaskJson(n, Json.write(t.withUnmet(t.unmet(statuses)).toWire()));
    }

    /**
     * {@link #projectUnmet} for one note, reading the workspace's task statuses
     * only when needed.
     */
    private NoteRow projectUnmet(NoteRow n, String workspaceId) {
        TaskMeta t = TaskMeta.parse(n.taskJson());
        if (t == null || t.dependsOn().isEmpty()) {
            return n;
        }
        return projectUnmet(n, statusById(store.tx(db -> store.listNotes(db, workspaceId))));
    }

    static NoteRow withTaskJson(NoteRow n, String taskJson) {
        return new NoteRow(
                n.id(),
                n.workspaceId(),
                n.title(),
                n.content(),
                n.contentType(),
                n.tags(),
                n.isPinned(),
                n.isArchived(),
                n.isDefault(),
                n.parentId(),
                n.visibility(),
                taskJson,
                n.rev(),
                n.createdAt(),
                n.updatedAt());
    }

    /**
     * intentd's {@code ensure_spec_note} on {@code note.list}: a workspace
     * without its {@code spec} note gets the pinned seed back, with a
     * system-authored version and {@code note:created}.
     */
    private void ensureSpec(String workspaceId) {
        String now = Ids.now();
        var seed = new NoteRow(
                "spec",
                workspaceId,
                "Spec",
                "",
                "markdown",
                List.of("spec"),
                true,
                false,
                true,
                null,
                "workspace",
                null,
                0,
                now,
                now);
        boolean inserted = store.tx(db -> {
            if (store.findNote(db, workspaceId, "spec")
                     .filter(n -> n.id().equals("spec"))
                     .isPresent()) {
                return false;
            }
            store.insertNote(db, seed);
            store.appendNoteVersion(db, seed, now, VersionAuthor.SYSTEM);
            return true;
        });
        if (inserted) {
            publishChange("note:created", seed, "create");
        }
    }

    /** intentd's {@code require_ws_note}: a non-empty string. */
    private static String requireWorkspace(Params p) {
        if (p.raw().get("workspaceId") instanceof String ws && !ws.isEmpty()) {
            return ws;
        }
        throw RpcException.invalidParams("workspaceId is required");
    }

    /**
     * intentd's {@code require_str_param}: a string, else "Missing required
     * parameter".
     */
    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /**
     * intentd's {@code opt_tags}: an array keeps its trimmed, non-empty strings
     * (other items are dropped); a string is split on commas; anything else is
     * absent.
     */
    private static List<String> optTags(Params p) {
        Object raw = p.raw().get("tags");
        Stream<String> items;
        if (raw instanceof List<?> list) {
            items = list.stream()
                        .filter(String.class::isInstance)
                        .map(String.class::cast);
        } else if (raw instanceof String s) {
            items = Stream.of(s.split(",", -1));
        } else {
            return null;
        }
        return items.map(SetContentRules::trimUnicode)
                    .filter(t -> !t.isEmpty())
                    .toList();
    }

    /**
     * {@code note.updateMetadata}: a title and/or tags write with no version
     * snapshot; the spec's title cannot change ({@code skipped} when nothing
     * else does). Bumps {@code rev} and emits {@code note:updated}.
     */
    private Map<String, Object> updateMetadata(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String title = optStr(p, "title");
        List<String> tags = optTags(p);
        Long expected = lenientInt(p.raw().get("expectedVersion"));
        if (title == null && tags == null) {
            throw SetContentRules.internal("At least one of title or tags must be provided");
        }
        NoteRow written = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    // The spec may be renamed (intentd a96ae9186): callers find it by its fixed id.
                    String newTitle = title != null ? title : cur.title();
                    boolean changed = title != null || tags != null;
                    if (!changed) {
                        return null;
                    }
                    if (expected != null && expected != cur.rev()) {
                        throw RpcException.conflict(toWire(cur));
                    }
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            newTitle,
                            cur.content(),
                            cur.contentType(),
                            tags != null ? tags : cur.tags(),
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
                    return next;
                });
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        if (written == null) {
            result.put("noteId", noteId);
            result.put("skipped", true);
            result.put("reason", "spec title cannot be modified");
            return result;
        }
        publishChange("note:updated", written, "update");
        result.put("noteId", written.id());
        result.put("title", written.title());
        result.put("tags", written.tags());
        result.put("updatedAt", written.updatedAt());
        result.put("rev", written.rev());
        return result;
    }

    /**
     * {@code note.move} (#4516): reparent a note under another same-workspace
     * note (or top-level when {@code parentId} is null), validating acyclicity
     * and task {@code dependsOn} ancestor/descendant invariants atomically.
     */
    private Map<String, Object> moveNote(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        if (!p.raw().containsKey("parentId")) {
            throw RpcException.invalidParams("Missing required parameter: parentId");
        }
        Object rawParent = p.raw().get("parentId");
        String targetParent;
        if (rawParent == null) {
            targetParent = null;
        } else if (rawParent instanceof String s && !s.trim().isEmpty()) {
            targetParent = s;
        } else {
            throw RpcException.invalidParams("parentId must be a non-empty note ID or null");
        }
        Long expected = lenientInt(p.raw().get("expectedVersion"));
        record MoveOutcome(NoteRow row, String previousParentId, boolean changed) {}
        MoveOutcome outcome = store.tx(
                db -> {
                    List<NoteRow> notes = store.listNotes(db, workspaceId);
                    NoteRow cur = null;
                    for (NoteRow n : notes) {
                        if (noteId.equals(n.id())) {
                            cur = n;
                            break;
                        }
                    }
                    if (cur == null) {
                        throw RpcException.notFound("Note not found: " + noteId);
                    }
                    if (targetParent != null) {
                        validateNoteMoveInvariants(noteId, targetParent, notes);
                    }
                    if (expected != null && expected != cur.rev()) {
                        throw RpcException.conflict(toWire(cur));
                    }
                    String prevParent = cur.parentId();
                    if (Objects.equals(prevParent, targetParent)) {
                        return new MoveOutcome(cur, prevParent, false);
                    }
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            cur.title(),
                            cur.content(),
                            cur.contentType(),
                            cur.tags(),
                            cur.isPinned(),
                            cur.isArchived(),
                            cur.isDefault(),
                            targetParent,
                            cur.visibility(),
                            cur.taskJson(),
                            cur.rev() + 1,
                            cur.createdAt(),
                            Ids.now());
                    store.updateNote(db, next);
                    return new MoveOutcome(next, prevParent, true);
                });
        if (outcome.changed()) {
            publishChange("note:updated", outcome.row(), "update");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", outcome.row().id());
        result.put("parentId", outcome.row().parentId());
        result.put("previousParentId", outcome.previousParentId());
        result.put("updatedAt", outcome.row().updatedAt());
        result.put("rev", outcome.row().rev());
        return result;
    }

    private static void validateNoteMoveInvariants(String noteId, String targetParent, List<NoteRow> notes) {
        boolean foundTarget = false;
        var parentOf = new HashMap<String, String>();
        var childrenOf = new HashMap<String, List<String>>();
        for (NoteRow n : notes) {
            if (targetParent.equals(n.id())) {
                foundTarget = true;
            }
            if (n.parentId() != null) {
                parentOf.put(n.id(), n.parentId());
                childrenOf.computeIfAbsent(n.parentId(), k -> new ArrayList<>()).add(n.id());
            }
        }
        if (!foundTarget) {
            throw RpcException.invalidParams("Parent note not found: " + targetParent);
        }
        Set<String> newAncestors = new HashSet<>();
        String cur = targetParent;
        while (cur != null && newAncestors.add(cur)) {
            if (cur.equals(noteId)) {
                throw RpcException.invalidParams("Cannot move note " + noteId + " under its own descendant " + targetParent + ": would create a cycle");
            }
            cur = parentOf.get(cur);
        }
        Set<String> movedSubtree = new HashSet<>();
        var stack = new ArrayDeque<String>();
        stack.push(noteId);
        while (!stack.isEmpty()) {
            String id = stack.pop();
            if (movedSubtree.add(id)) {
                var kids = childrenOf.get(id);
                if (kids != null) {
                    kids.forEach(stack::push);
                }
            }
        }
        for (NoteRow n : notes) {
            if (n.taskJson() == null) {
                continue;
            }
            TaskMeta task = TaskMeta.parse(n.taskJson());
            if (task == null || task.dependsOn().isEmpty()) {
                continue;
            }
            if (movedSubtree.contains(n.id())) {
                for (String dep : task.dependsOn()) {
                    if (newAncestors.contains(dep)) {
                        throw RpcException.invalidParams("Cannot move note: task " + n.id() + " dependsOn new ancestor " + dep);
                    }
                }
            }
            if (newAncestors.contains(n.id())) {
                for (String dep : task.dependsOn()) {
                    if (movedSubtree.contains(dep)) {
                        throw RpcException.invalidParams("Cannot move note: ancestor task " + n.id() + " dependsOn moved note " + dep);
                    }
                }
            }
        }
    }

    /**
     * {@code note.listTasks}: one bounded page of the note's checkbox rows (see
     * {@link NoteTasks}).
     */
    private Map<String, Object> listTasks(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        Long limit = NoteReadBounds.optPositive(p.raw().get("limit"), "limit");
        Object token = p.raw().get("nextToken");
        if (token != null && !(token instanceof String s && !s.isEmpty())) {
            throw RpcException.invalidParams("nextToken must be a non-empty string");
        }
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
        int pageLimit = (int) Math.clamp(limit == null ? NoteTasks.DEFAULT_LIMIT : limit, 1, NoteTasks.MAX_LIMIT);
        List<Row> rows = NoteTasks.parse(note.content());
        if (rows.stream().anyMatch(r -> r.taskNoteId() != null)) {
            // Mirror each linked task note's relations onto its row.
            List<NoteRow> all = store.tx(db -> store.listNotes(db, workspaceId));
            Map<String, String> statuses = statusById(all);
            var tasks = new HashMap<String, TaskMeta>();
            for (NoteRow n : all) {
                TaskMeta t = TaskMeta.parse(n.taskJson());
                if (t != null) {
                    tasks.putIfAbsent(n.id(), t);
                }
            }
            rows = rows.stream()
                       .map(r ->
                               r.taskNoteId() != null && tasks.containsKey(r.taskNoteId())
                                       ? r.withRelations(tasks.get(r.taskNoteId()), statuses)
                                       : r)
                       .toList();
        }
        return NoteTasks.page(rows, workspaceId, noteId, pageLimit, (String) token,
                NoteReadBounds.BUDGET);
    }

    /** intentd's {@code opt_str}: a string, else absent. */
    private static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    /** A surgical transform's new text plus what the result reports about it. */
    record Applied<T>(String text, T info) {}

    /** The stored row before and after a surgical write, and the transform's info. */
    record Written<T>(NoteRow before, NoteRow after, T info,
                      Converted converted) {}

    /**
     * The write of {@code note.add / edit / editLines} (intentd's {@code
     * persist_merged_content} with the surgical policy): the transform runs on
     * the stored text, the result is edge-trimmed and stored with a
     * user-authored version, and {@code note:updated} follows. Read and write
     * share one transaction, so the merge loop intentd runs against concurrent
     * writes is not needed.
     */
    <T> Written<T> surgicalWrite(String workspaceId, String noteId,
            Function<String, Applied<T>> transform) {
        Written<T> written = store.tx(
                db -> {
                    NoteRow cur = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    Applied<T> applied = transform.apply(cur.content());
                    var next = new NoteRow(
                            cur.id(),
                            cur.workspaceId(),
                            cur.title(),
                            CommentService.reanchor(store, db, workspaceId, cur.id(),
                                    SetContentRules.trimNoteEdges(applied.text())),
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
                    store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
                    return new Written<>(cur, next, applied.info(), Converted.NONE);
                });
        scheduleAttribution(written.after());
        var converted = autoConvert(written.after());
        NoteRow after = converted.note() != null ? converted.note() : written.after();
        publishChange("note:updated", after, "update");
        return new Written<>(written.before(), after, written.info(), converted);
    }

    /**
     * The {@code oldContent} ... {@code warnings} tail every surgical result
     * shares.
     */
    private static void putContentTail(Map<String, Object> result, Written<?> w) {
        result.put("oldContent", w.before().content());
        result.put("newContent", w.after().content());
        w.converted().putTail(result);
    }

    private static int codePoints(String s) {
        return s.codePointCount(0, s.length());
    }

    /**
     * {@code note.add} (intentd's {@code apply_add}): append, prepend, or
     * insert after a heading's section.
     */
    private Map<String, Object> add(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String content = requireStr(p, "content");
        String heading = optStr(p, "heading");
        String position = optStr(p, "position");
        rejectLineNumbered(content, "content");
        Written<String> w = surgicalWrite(workspaceId, noteId, old -> applyAdd(old, content, heading, position));
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", w.after().id());
        result.put("addedLength", codePoints(content));
        result.put("totalLength", codePoints(w.after().content()));
        result.put("position", w.info());
        putContentTail(result, w);
        return result;
    }

    static Applied<String> applyAdd(String old, String content, String heading,
            String position) {
        String section = heading != null ? heading + "\n\n" + content : content;
        String pos = position == null ? "" : position;
        if (pos.isEmpty() || pos.equals("end")) {
            return new Applied<>(old + "\n\n" + section, "at end");
        }
        if (pos.equals("start")) {
            return new Applied<>(section + "\n\n" + old, "at start");
        }
        if (pos.startsWith("after:")) {
            String afterHeading = SetContentRules.trimUnicode(pos.substring("after:".length()));
            int headingIndex = old.indexOf(afterHeading);
            if (headingIndex < 0) {
                throw SetContentRules.internal("Heading not found: \"" + afterHeading + "\". Use position=\"end\" or specify an existing heading.");
            }
            int lineEnd = old.indexOf('\n', headingIndex);
            int insertPoint = lineEnd < 0 ? old.length() : lineEnd;
            int next = findNextHeading(old, insertPoint);
            int insertAt = next < 0 ? old.length() : next;
            return new Applied<>(old.substring(0, insertAt) + "\n\n" + section + old.substring(insertAt), "after \"" + afterHeading + "\"");
        }
        throw SetContentRules.internal("Invalid position: \"" + pos + "\". Use \"end\", \"start\", or \"after:HEADING\".");
    }

    /**
     * {@code find_next_heading} from {@code from}: the index of a line feed
     * that starts a 1-6 {@code #} heading line.
     */
    private static int findNextHeading(String s, int from) {
        for (int i = from; i < s.length(); i++) {
            if (s.charAt(i) != '\n') {
                continue;
            }
            int j = i + 1;
            int hashes = 0;
            while (j < s.length() && s.charAt(j) == '#' && hashes < 6) {
                hashes++;
                j++;
            }
            if (hashes >= 1 && j < s.length() && " \t\n\r\u000b\f".indexOf(s.charAt(j)) >= 0) {
                return i;
            }
        }
        return -1;
    }

    /**
     * {@code note.edit} (intentd's {@code apply_edit}): replaces the first
     * exact match of {@code old}; failing that, the first match in the text
     * with comment-anchor markers removed, with the markers inside it carried
     * into the replacement ({@link Anchors#markerStrippedEdit}).
     */
    private Map<String, Object> edit(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String oldText = requireStr(p, "old");
        String newText = requireStr(p, "new");
        if (oldText.isEmpty()) {
            throw SetContentRules.internal("old is required and cannot be empty");
        }
        rejectLineNumbered(newText, "new");
        Written<long[]> w = surgicalWrite(workspaceId, noteId,
                old -> {
                    if (old.isEmpty()) {
                        return new Applied<>(newText, new long[] {-1, 1});
                    }
                    int idx = old.indexOf(oldText);
                    if (idx < 0) {
                        Object[] stripped = Anchors.markerStrippedEdit(old, oldText, newText);
                        if (stripped != null) {
                            int from = (int) stripped[0];
                            int to = (int) stripped[1];
                            return new Applied<>(old.substring(0, from) + stripped[2] + old.substring(to), new long[] {old.codePointCount(0, from), 0});
                        }
                        String searched = oldText.substring(0, oldText.offsetByCodePoints(0, Math.min(200, codePoints(oldText))));
                        throw SetContentRules.internal("Text not found in note. Make sure old matches exactly (including whitespace and line breaks).\n\nNote content length: "
                                + codePoints(old)
                                + " chars.\n\nSearched for:\n"
                                + searched
                                + (codePoints(oldText) > 200 ? "..." : ""));
                    }
                    return new Applied<>(old.substring(0, idx) + newText + old.substring(idx + oldText.length()),
                            new long[] {old.codePointCount(0, idx), 0});
                });
        boolean wasEmpty = w.info()[1] == 1;
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", w.after().id());
        result.put("oldTextLength", wasEmpty ? 0 : codePoints(oldText));
        result.put("newTextLength", codePoints(newText));
        result.put("matchPosition", w.info()[0]);
        putContentTail(result, w);
        return result;
    }

    /**
     * {@code note.editLines} (intentd's {@code apply_edit_lines}): replaces
     * lines {@code start..end} (1-based, inclusive).
     */
    private Map<String, Object> editLines(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        for (String name : new String[] {"start", "end"}) {
            if (p.raw().get(name) == null) {
                throw RpcException.invalidParams("Missing required parameter: " + name);
            }
        }
        String content = requireStr(p, "content");
        // Non-numeric values become 0 so the "must be a positive integer" message follows, as in intentd.
        long start = intLoose(p.raw().get("start"));
        long end = intLoose(p.raw().get("end"));
        rejectLineNumbered(content, "content");
        Written<Void> w = surgicalWrite(workspaceId, noteId, old -> new Applied<>(applyEditLines(old, start, end, content), null));
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", w.after().id());
        result.put("startLine", start);
        result.put("endLine", end);
        result.put("totalLinesBefore",
                w.before()
                 .content()
                 .split("\n", -1)
                 .length);
        result.put("totalLinesAfter",
                w.after()
                 .content()
                 .split("\n", -1)
                 .length);
        putContentTail(result, w);
        return result;
    }

    static String applyEditLines(String old, long start, long end,
            String content) {
        if (start < 1) {
            throw SetContentRules.internal("start must be a positive integer");
        }
        if (end < 1) {
            throw SetContentRules.internal("end must be a positive integer");
        }
        if (start > end) {
            throw SetContentRules.internal("start cannot be greater than end");
        }
        if (old.isEmpty()) {
            return content;
        }
        String[] lines = old.split("\n", -1);
        long total = lines.length;
        if (start > total) {
            throw SetContentRules.internal("start (" + start + ") exceeds total lines in note (" + total + ")");
        }
        if (end > total) {
            throw SetContentRules.internal("end (" + end + ") exceeds total lines in note (" + total + ")");
        }
        var out = new ArrayList<String>(List.of(lines).subList(0, (int) start - 1));
        if (!content.isEmpty()) {
            out.addAll(List.of(content.split("\n", -1)));
        }
        out.addAll(List.of(lines).subList((int) end, lines.length));
        return String.join("\n", out);
    }

    /**
     * intentd's {@code parse_int_loose}: an integer, a float truncated, a
     * string's leading integer, else 0.
     */
    static long intLoose(Object value) {
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Double d) {
            return (long) (double) d;
        }
        if (value instanceof String s) {
            String t = SetContentRules.trimUnicodeStart(s);
            int i = 0;
            if (i < t.length() && (t.charAt(i) == '+' || t.charAt(i) == '-')) {
                i++;
            }
            int digits = i;
            while (i < t.length() && t.charAt(i) >= '0' && t.charAt(i) <= '9') {
                i++;
            }
            if (i == digits) {
                return 0;
            }
            try {
                return Long.parseLong(t.substring(0, i));
            } catch (NumberFormatException e) {
                return 0;
            }
        }
        return 0;
    }

    // ---- line attribution (§5.2.1) ----------------------------------------------------------

    /**
     * intentd's {@code LINE_ATTRIBUTION_DEBOUNCE} (5 s); {@code
     * INTENTD_LINE_ATTRIBUTION_DEBOUNCE_MS} shortens it for tests.
     */
    private static final long ATTRIBUTION_DEBOUNCE_MS = Long.getLong("intentd.lineAttributionDebounceMs", envLong("INTENTD_LINE_ATTRIBUTION_DEBOUNCE_MS", 5_000));

    private static long envLong(String name, long fallback) {
        try {
            String v = System.getenv(name);
            return v == null ? fallback : Long.parseLong(v);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private final ScheduledExecutorService attributionTimers = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual()
            .name("line-attribution")
            .factory());

    private final Map<String, ScheduledFuture<?>> attributionPending = new ConcurrentHashMap<>();

    /**
     * intentd's {@code schedule_line_attribution_recompute}: every content
     * write schedules a recompute after the debounce; a newer write cancels the
     * pending one, so a burst coalesces into one persist and one {@code
     * line-attribution:updated}.
     */
    void scheduleAttribution(NoteRow note) {
        String key = note.workspaceId() + "\u0000" + note.id();
        ScheduledFuture<?> next = attributionTimers.schedule(() -> {
            try {
                // A note deleted since the write has nothing to attribute.
                if (store.tx(db -> store.findNote(db, note.workspaceId(), note.id())).isPresent()) {
                    computeAttribution(note.workspaceId(), note.id());
                }
            } catch (RuntimeException e) {
                System.getLogger("intentd.notes").log(Level.WARNING, "line-attribution recompute failed for " + note.id() + ": " + e.getMessage());
            }
        },
                ATTRIBUTION_DEBOUNCE_MS, TimeUnit.MILLISECONDS);
        ScheduledFuture<?> prev = attributionPending.put(key, next);
        if (prev != null) {
            prev.cancel(false);
        }
    }

    /**
     * intentd's {@code iso_to_epoch_ms}: milliseconds since the epoch, 0 when
     * unparsable.
     */
    private static long isoToEpochMs(String iso) {
        try {
            return Instant.parse(iso).toEpochMilli();
        } catch (DateTimeParseException e) {
            return 0;
        }
    }

    /**
     * intentd's {@code compute_and_persist_line_attribution}: attributes every
     * line, stores the row and emits the transient {@code
     * line-attribution:updated}. Returns the {@code LineAttributionData}.
     */
    private Map<String, Object> computeAttribution(String workspaceId, String noteId) {
        Map<String, Object> data = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> noteNotFound(noteId));
                    var versions = store.listNoteVersionsFull(db, workspaceId, note.id());
                    NoteVersionRow[] attributed = LineAttribution.attribute(note.content(), versions);
                    // A BTreeMap<String, _> in intentd: keys in string order ("1", "10", "2").
                    var attributions = new TreeMap<String, Object>();
                    for (int i = 0; i < attributed.length; i++) {
                        NoteVersionRow v = attributed[i];
                        if (v == null) {
                            continue;
                        }
                        var author = new LinkedHashMap<String, Object>();
                        author.put("id", v.authorId());
                        author.put("name", v.authorName());
                        author.put("type", v.authorType());
                        var info = new LinkedHashMap<String, Object>();
                        info.put("timestamp", isoToEpochMs(v.date()));
                        info.put("author", author);
                        attributions.put(Integer.toString(i + 1), info);
                    }
                    var d = new LinkedHashMap<String, Object>();
                    d.put("noteId", note.id());
                    d.put("workspaceId", note.workspaceId());
                    d.put("computedAt", Ids.now());
                    d.put("attributions", attributions);
                    store.upsertLineAttribution(db, note.workspaceId(), note.id(),
                            (String) d.get("computedAt"), Json.write(attributions));
                    return d;
                });
        var event = new LinkedHashMap<String, Object>();
        event.put("workspaceId", data.get("workspaceId"));
        event.put("noteId", data.get("noteId"));
        event.put("attributions", data.get("attributions"));
        events.publish("line-attribution:updated", (String) data.get("workspaceId"), event);
        return data;
    }

    private Map<String, Object> computeAttributionNow(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        computeAttribution(workspaceId, noteId);
        return Map.of("ok", true);
    }

    /**
     * {@code note.lineAttribution.load} with intentd's {@code
     * line_attribution_page}: attributed lines from {@code startLine}, at most
     * {@code maxLines}, within the read budget; JSON {@code null} before the
     * first computation.
     */
    private Object loadAttribution(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        Long startLine = NoteReadBounds.optPositive(p.raw().get("startLine"), "startLine");
        Long maxLines = NoteReadBounds.optPositive(p.raw().get("maxLines"), "maxLines");
        var row = store.tx(db -> {
            NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> noteNotFound(noteId));
            return store.findLineAttribution(db, workspaceId, note.id()).map(r -> new String[] {note.id(), note.workspaceId(), r[0], r[1]});
        });
        if (row.isEmpty()) {
            return Router.JSON_NULL;
        }
        @SuppressWarnings("unchecked")
        var stored = (Map<String, Object>) Json.parse(row.get()[3]);
        long start = Math.max(1, startLine == null ? 1 : startLine);
        long max = Math.max(1, maxLines == null ? Long.MAX_VALUE : maxLines);
        var entries = new ArrayList<Entry<Long, Entry<String, Object>>>();
        for (var e : stored.entrySet()) {
            if (e.getKey().matches("\\+?[0-9]+")) {
                try {
                    entries.add(Map.entry(Long.parseLong(e.getKey()), e));
                } catch (NumberFormatException ignored) {
                    // Not a usize in intentd either: dropped.
                }
            }
        }
        entries.sort(Entry.comparingByKey());
        var kept = new TreeMap<String, Object>();
        long used = 2;
        Long nextStartLine = null;
        for (var e : entries) {
            if (e.getKey() < start) {
                continue;
            }
            long cost = NoteReadBounds.jsonLen(e.getValue().getKey()) + 1 + NoteReadBounds.jsonLen(e.getValue().getValue()) + 1;
            if (kept.size() >= max || (!kept.isEmpty() && used + cost > NoteReadBounds.BUDGET)) {
                nextStartLine = e.getKey();
                break;
            }
            used += cost;
            kept.put(e.getValue().getKey(),
                    e.getValue().getValue());
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", row.get()[0]);
        data.put("workspaceId", row.get()[1]);
        data.put("computedAt", row.get()[2]);
        data.put("attributions", kept);
        if (kept.size() < stored.size()) {
            data.put("truncated", true);
            data.put("nextStartLine", nextStartLine);
        }
        return data;
    }

    /** The intentd {@code note_change_event} payload. */
    void publishChange(String type, NoteRow note, String action) {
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
    static void rejectNumbered(String content) {
        rejectLineNumbered(content, "content");
    }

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
            m.put("metadata", Map.of("task", TaskMeta.parse(n.taskJson()).toWire()));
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
