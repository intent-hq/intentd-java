package dev.intentapp.intentd.service;

import java.math.BigInteger;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Anchors.Anchored;
import dev.intentapp.intentd.service.Anchors.Plan;
import dev.intentapp.intentd.service.Anchors.Span;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.CommentRow;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * Comments (protocol §5.3) and the comment channel (§6.9), ported from
 * intentd's {@code comment_*} services, {@code comment_list_page} and {@code
 * comment_delta}. {@code comment.add} anchors the comment in the note text with
 * markers ({@link Anchors}); every later content write re-anchors through
 * {@link #reanchor}. Wire callers are local, so authors are taken as given
 * (intentd attributes only multiplayer principals). Unlike intentd, {@code
 * comment.getThread} and {@code comment.resolveThread} read only the
 * workspace's comments, and the channel also re-reads a thread on {@code
 * comment:resolved}.
 */
public final class CommentService {
    static final int LIST_DEFAULT_LIMIT = 100;
    static final int LIST_MAX_LIMIT = 500;
    private static final List<String> TYPES = List.of("comment", "suggestion", "change-request", "question", "session");

    private final Store store;
    private final EventBus events;
    private final NoteService notes;

    public CommentService(Store store, EventBus events, NoteService notes) {
        this.store = store;
        this.events = events;
        this.notes = notes;
    }

    public void register(Router router) {
        router.register("comment.add", (p, c) -> add(p));
        router.register("comment.list", (p, c) -> list(p));
        router.register("comment.getThread", (p, c) -> getThread(p));
        router.register("comment.respond", (p, c) -> respond(p));
        router.register("comment.delete", (p, c) -> delete(p));
        router.register("comment.resolveThread", (p, c) -> resolveThread(p));
        router.register("comment.subscribe", this::subscribe);
        router.register("comment.unsubscribe", (p, c) -> {
            if (!(p.raw().get("subscriptionId") instanceof String id) || id.isEmpty()) {
                throw RpcException.invalidParams("subscriptionId is required");
            }
            return Map.of("success", events.unsubscribe(c, id));
        });
    }

    // ---- params ------------------------------------------------------------------------------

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

    private static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    /** {@code fetch_note_peer}. */
    private static NoteRow requireNote(Store store, java.sql.Connection db, String workspaceId,
            String noteId)
            throws SQLException {
        return store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
    }

    /** {@code authorType}: absent or {@code agent} → agent, {@code user} → user. */
    private static String authorType(String raw) {
        if (raw == null || raw.equals("agent")) {
            return "agent";
        }
        if (raw.equals("user")) {
            return "user";
        }
        throw RpcException.invalidParams("Invalid 'authorType': " + raw + ". Must be 'user' or 'agent'.");
    }

    /** {@code parse_comment_type}: an unknown type is a plain comment. */
    private static String kind(String raw) {
        return raw != null && TYPES.contains(raw)
                ? raw
                : "comment";
    }

    // ---- wire shapes -------------------------------------------------------------------------

    /** {@code CommentWire::from_comment} in serde's field order. */
    static Map<String, Object> toWire(CommentRow c) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", c.id());
        m.put("threadId", c.threadId());
        if (c.noteId() != null) {
            m.put("noteId", c.noteId());
        }
        m.put("type", c.kind());
        m.put("content", c.content());
        m.put("author", c.author());
        m.put("authorType", c.authorType());
        m.put("status", c.status());
        if (c.parentId() != null) {
            m.put("parentId", c.parentId());
        }
        Object anchor = c.anchorJson() == null ? null : Json.parse(c.anchorJson());
        if (anchor != null) {
            m.put("anchor", anchor);
        }
        if (c.anchorText() != null) {
            m.put("anchorText", c.anchorText());
        }
        String before = c.extraString("anchorBefore");
        String after = c.extraString("anchorAfter");
        if (before != null || after != null) {
            var ctx = new LinkedHashMap<String, Object>();
            ctx.put("before", before == null ? "" : before);
            ctx.put("after", after == null ? "" : after);
            m.put("anchorContext", ctx);
        }
        String original = c.extraString("suggestionOriginal");
        String proposed = c.extraString("suggestionProposed");
        if (original != null && proposed != null) {
            var diff = new LinkedHashMap<String, Object>();
            diff.put("original", original);
            diff.put("proposed", proposed);
            m.put("suggestionDiff", diff);
        }
        if (c.extra().containsKey("isOrphaned") && c.extra().get("isOrphaned") instanceof Boolean b) {
            m.put("isOrphaned", b);
        }
        m.put("createdAt", c.createdAt());
        m.put("updatedAt", c.updatedAt());
        return m;
    }

    /** One thread of {@code comment.list}, with its sort key. */
    private record Thread(String threadId, String lastActivity, Map<String, Object> row,
                          List<Map<String, Object>> comments, int count, String latestAuthorType) {}

    /**
     * {@code comment_list}'s grouping: threads in first-comment order, each
     * summarized as {@code CommentThreadSummary}.
     */
    private static List<Thread> threads(String noteId, List<CommentRow> comments, boolean includeComments) {
        var order = new ArrayList<String>();
        var groups = new HashMap<String, List<CommentRow>>();
        for (CommentRow c : comments) {
            groups.computeIfAbsent(c.threadId(),
                    k -> {
                        order.add(k);
                        return new ArrayList<>();
                    })
                  .add(c);
        }
        var out = new ArrayList<Thread>();
        for (String tid : order) {
            var group = new ArrayList<>(groups.get(tid));
            group.sort(Comparator.comparing(CommentRow::createdAt));
            CommentRow root = group.stream()
                                   .filter(c -> c.parentId() == null)
                                   .findFirst()
                                   .orElse(group.get(0));
            CommentRow latest = group.get(0);
            for (CommentRow c : group) {
                if (c.updatedAt().compareTo(latest.updatedAt()) >= 0) {
                    latest = c;
                }
            }
            String status = group.stream().anyMatch(c -> c.status().equals("open"))
                    ? "open"
                    : group.stream().allMatch(c -> c.status().equals("resolved")) ? "resolved" : "pending";
            String lastActivity = latest.updatedAt();
            var row = new LinkedHashMap<String, Object>();
            row.put("threadId", tid);
            row.put("noteId", noteId);
            row.put("targetedText", root.anchorText());
            row.put("anchorId", anchorId(root));
            row.put("status", status);
            row.put("createdAt", root.createdAt());
            row.put("lastActivity", lastActivity);
            row.put("latestCommentAuthor", latest.author());
            row.put("latestCommentAuthorType", latest.authorType());
            row.put("latestCommentAt", latest.updatedAt());
            row.put("commentCount", (long) group.size());
            List<Map<String, Object>> wires = null;
            if (includeComments) {
                wires = group.stream()
                             .map(CommentService::toWire)
                             .toList();
                row.put("comments", wires);
            }
            out.add(new Thread(tid, lastActivity, row, wires, group.size(),
                    latest.authorType()));
        }
        return out;
    }

    /** {@code derive_mark_id}. */
    private static String anchorId(CommentRow root) {
        if (root.anchorJson() == null || !(Json.parse(root.anchorJson()) instanceof Map<?, ?> a)) {
            return null;
        }
        if ("point".equals(a.get("type"))) {
            return a.get("pointId") instanceof String s ? s : null;
        }
        if (a.get("startId") instanceof String start && a.get("endId") instanceof String end) {
            return start + ":start|" + end + ":end";
        }
        return null;
    }

    private static OffsetDateTime parseIso(String s) {
        try {
            return OffsetDateTime.parse(s);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /** {@code comment_list}: grouped, filtered, newest activity first. */
    private List<Thread> listThreads(String workspaceId, String noteId, String since,
            String authorType, String status, boolean includeComments) {
        OffsetDateTime sinceAt = null;
        if (since != null) {
            sinceAt = parseIso(since);
            if (sinceAt == null) {
                throw RpcException.invalidParams("Invalid 'since' timestamp: " + since + ". Must be ISO 8601 format.");
            }
        }
        if (authorType != null && !authorType.equals("user") && !authorType.equals("agent")) {
            throw RpcException.invalidParams("Invalid 'authorType': " + authorType + ". Must be 'user' or 'agent'.");
        }
        if (status != null && !List.of("open", "resolved", "pending").contains(status)) {
            throw RpcException.invalidParams("Invalid 'status': " + status + ". Must be 'open', 'resolved', or 'pending'.");
        }
        List<CommentRow> comments = store.tx(db -> {
            requireNote(store, db, workspaceId, noteId);
            return store.listComments(db, workspaceId, noteId);
        });
        var out = new ArrayList<>(threads(noteId, comments, includeComments));
        if (sinceAt != null) {
            final OffsetDateTime at = sinceAt;
            out.removeIf(t -> {
                OffsetDateTime la = parseIso(t.lastActivity());
                return la == null || !la.isAfter(at);
            });
        }
        if (authorType != null) {
            out.removeIf(t -> !t.latestAuthorType().equals(authorType));
        }
        if (status != null) {
            out.removeIf(t -> !t.row()
                                .get("status")
                                .equals(status));
        }
        out.sort(Comparator.comparing(Thread::lastActivity).reversed());
        return out;
    }

    // ---- comment.list paging (comment_list_page) ---------------------------------------------

    /**
     * {@code activity_key}: zero-padded nanoseconds since the epoch, or the
     * text after {@code ~} when it does not parse.
     */
    static String activityKey(String at) {
        OffsetDateTime t = parseIso(at);
        if (t == null) {
            return "~" + at;
        }
        BigInteger nanos = BigInteger.valueOf(t.toEpochSecond())
                .multiply(BigInteger.valueOf(1_000_000_000L))
                .add(BigInteger.valueOf(t.getNano()))
                .add(BigInteger.TEN.pow(37));
        String digits = nanos.toString();
        return "0".repeat(Math.max(0, 39 - digits.length())) + digits;
    }

    /**
     * The walk position: the round's window {@code (lo, hi]} and the last
     * thread served.
     */
    private record Cursor(String lo, String hi, String at,
                          String atId) {
        boolean contains(Thread t) {
            String la = activityKey(t.lastActivity());
            if (la.compareTo(hi) > 0 || (lo != null && la.compareTo(lo) <= 0)) {
                return false;
            }
            return at == null
                    || la.compareTo(at) < 0
                    || (la.equals(at) && t.threadId().compareTo(atId) > 0);
        }

        String token(String scope) {
            var key = new LinkedHashMap<String, Object>();
            key.put("lo", lo);
            key.put("hi", hi);
            key.put("at", at);
            return NoteReadBounds.pageToken(scope, Json.write(key),
                    at == null ? "*" : atId);
        }
    }

    /**
     * {@code comment_list_page}: one bounded page in activity rounds, so a
     * thread replied to mid-walk is served again rather than skipped.
     */
    static Entry<List<Object>, String> page(List<Thread> all, String workspaceId, String noteId,
            int limit, String token) {
        String scope = "comment.list:" + workspaceId + ":" + noteId;
        var threads = new ArrayList<>(all);
        threads.sort(Comparator.comparing((Thread t) -> activityKey(t.lastActivity()))
                .reversed()
                .thenComparing(Thread::threadId));
        String newest = threads.isEmpty() ? null : activityKey(threads.get(0).lastActivity());
        Cursor cursor;
        if (token == null) {
            cursor = new Cursor(null, newest == null ? "" : newest, null,
                    null);
        } else {
            String[] parsed = NoteReadBounds.parsePageToken(token, scope);
            Object key;
            try {
                key = Json.parse(parsed[0]);
            } catch (ParseException e) {
                throw RpcException.invalidParams("invalid nextToken");
            }
            if (!(key instanceof Map<?, ?> k)
                    || !(k.get("hi") instanceof String hi)
                    || !nullOrString(k.get("lo"))
                    || !nullOrString(k.get("at"))) {
                throw RpcException.invalidParams("invalid nextToken");
            }
            String at = (String) k.get("at");
            cursor = new Cursor((String) k.get("lo"), hi, at,
                    at == null ? null : parsed[1]);
        }
        List<Thread> window;
        while (true) {
            final Cursor c = cursor;
            window = threads.stream()
                            .filter(c::contains)
                            .toList();
            if (window.isEmpty() && newest != null && newest.compareTo(cursor.hi()) > 0) {
                cursor = new Cursor(cursor.hi(), newest, null, null);
                continue;
            }
            break;
        }
        var page = NoteReadBounds.takePage(
                window,
                limit,
                NoteReadBounds.BUDGET,
                Thread::row,
                (t, room) -> {
                    var row = new LinkedHashMap<>(t.row());
                    row.remove("comments");
                    if (t.comments() != null) {
                        long used = NoteReadBounds.jsonLen(row)
                                + NoteReadBounds.jsonLen("comments")
                                + 3
                                + NoteReadBounds.jsonLen("commentsTruncated")
                                + 8;
                        var kept = new ArrayList<Object>();
                        for (Map<String, Object> comment : t.comments()) {
                            long cost = NoteReadBounds.jsonLen(comment) + 1;
                            if (used + cost > room) {
                                break;
                            }
                            used += cost;
                            kept.add(comment);
                        }
                        row.put("comments", kept);
                        row.put("commentsTruncated", true);
                    }
                    return row;
                });
        Cursor next = null;
        if (page.last() >= 0) {
            Thread last = window.get(page.last());
            next = new Cursor(cursor.lo(), cursor.hi(), activityKey(last.lastActivity()),
                    last.threadId());
        } else if (newest != null && newest.compareTo(cursor.hi()) > 0) {
            next = new Cursor(cursor.hi(), newest, null, null);
        }
        return Map.entry(new ArrayList<>(page.rows()),
                next == null ? "" : next.token(scope));
    }

    private static boolean nullOrString(Object v) {
        return v == null || v instanceof String;
    }

    // ---- methods -----------------------------------------------------------------------------

    /**
     * intentd's {@code WorkspaceApi::comment_list} for the agent bindings:
     * every thread in first-comment order, unpaged.
     */
    Map<String, Object> fullList(String workspaceId, String noteId, String since,
            String authorType, String status, boolean includeComments) {
        List<Thread> threads = listThreads(workspaceId, noteId, since, authorType, status, includeComments);
        var result = new LinkedHashMap<String, Object>();
        result.put("threads",
                new ArrayList<Object>(threads.stream()
                        .map(Thread::row)
                        .toList()));
        result.put("totalThreads", (long) threads.size());
        result.put("totalComments",
                threads.stream()
                       .mapToLong(Thread::count)
                       .sum());
        return result;
    }

    private Map<String, Object> list(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String since = optStr(p, "since");
        String authorType = optStr(p, "authorType");
        String status = optStr(p, "status");
        Object ic = p.raw().get("includeComments");
        boolean includeComments = Boolean.TRUE.equals(ic) || "true".equals(ic);
        Long limit = NoteReadBounds.optPositive(p.raw().get("limit"), "limit");
        Object token = p.raw().get("nextToken");
        if (token != null && !(token instanceof String s && !s.isEmpty())) {
            throw RpcException.invalidParams("nextToken must be a non-empty string");
        }
        List<Thread> threads = listThreads(workspaceId, noteId, since, authorType, status, includeComments);
        var page = page(threads, workspaceId, noteId, (int) Math.clamp(limit == null ? LIST_DEFAULT_LIMIT : limit, 1, LIST_MAX_LIMIT),
                (String) token);
        var result = new LinkedHashMap<String, Object>();
        result.put("threads", page.getKey());
        result.put("totalThreads", (long) threads.size());
        result.put("totalComments",
                threads.stream()
                       .mapToLong(Thread::count)
                       .sum());
        result.put("nextToken", page.getValue().isEmpty() ? null : page.getValue());
        return result;
    }

    /** A thread named by {@code threadId}, or by the thread of {@code commentId}. */
    private static String targetThread(List<CommentRow> all, String threadId, String commentId) {
        if (threadId != null) {
            return threadId;
        }
        return all.stream()
                  .filter(c -> c.id().equals(commentId))
                  .findFirst()
                  .map(CommentRow::threadId)
                  .orElseThrow(() -> SetContentRules.internal("Comment not found: " + commentId));
    }

    private Map<String, Object> add(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String context = requireStr(p, "searchContext");
        String target = requireStr(p, "commentTarget");
        String text = requireStr(p, "comment");
        String kind = optStr(p, "type");
        String author = optStr(p, "author");
        String authorTypeRaw = optStr(p, "authorType");
        String key = p.raw().get("idempotencyKey") instanceof String k && !k.isEmpty()
                ? k
                : null;
        String suppliedId = optStr(p, "commentId");
        record Added(NoteRow note, Map<String, Object> result, boolean replay) {}
        Added added = store.tx(
                db -> {
                    if (key != null) {
                        var stored = store.findIdempotent(db, workspaceId, key);
                        if (stored.isPresent()) {
                            @SuppressWarnings("unchecked")
                            var replay = (Map<String, Object>) Json.parse(stored.get());
                            return new Added(null, replay, true);
                        }
                    }
                    if (SetContentRules.trimUnicode(text).isEmpty()) {
                        throw RpcException.invalidParams("Comment text is required and must be non-empty");
                    }
                    if (SetContentRules.trimUnicode(context).isEmpty()) {
                        throw RpcException.invalidParams("searchContext is required and must be non-empty");
                    }
                    if (SetContentRules.trimUnicode(target).isEmpty()) {
                        throw RpcException.invalidParams("commentTarget is required and must be non-empty");
                    }
                    String authorType = authorType(authorTypeRaw);
                    if (suppliedId != null && !Anchors.isCanonicalUuid(suppliedId)) {
                        throw RpcException.invalidParams("Invalid 'commentId': " + suppliedId + ". Must be a canonical hyphenated UUID.");
                    }
                    String id = suppliedId != null ? suppliedId : UUID.randomUUID().toString();
                    String commentAuthor = author != null
                            ? author
                            : authorType.equals("user") ? "User" : "Agent";
                    var versionAuthor = authorType.equals("user") ? VersionAuthor.USER : new VersionAuthor(commentAuthor, commentAuthor, "agent");
                    NoteRow note = requireNote(store, db, workspaceId, noteId);
                    var live = new HashSet<String>();
                    for (CommentRow c : store.listComments(db, workspaceId, noteId)) {
                        if (!c.orphaned()) {
                            live.add(c.id());
                        }
                    }
                    String content = Anchors.scrubPhantoms(note.content(), live);
                    Span span = Anchors.findAndAnchor(content, context, target);
                    String raw = content.substring(span.from(), span.to());
                    String anchoredText = Anchors.stripMarkerText(raw);
                    String cleanPrefix = Anchors.stripMarkerText(content.substring(0, span.from()));
                    String before = Anchors.contextBefore(cleanPrefix, cleanPrefix.length());
                    String after = Anchors.contextAfter(Anchors.stripMarkerText(content.substring(span.to())), 0);
                    String rewritten = content.substring(0, span.from())
                            + Anchors.startMarker(id)
                            + raw
                            + Anchors.endMarker(id)
                            + content.substring(span.to());
                    String now = Ids.now();
                    var next = new NoteRow(
                            note.id(),
                            note.workspaceId(),
                            note.title(),
                            rewritten,
                            note.contentType(),
                            note.tags(),
                            note.isPinned(),
                            note.isArchived(),
                            note.isDefault(),
                            note.parentId(),
                            note.visibility(),
                            note.taskJson(),
                            note.rev() + 1,
                            note.createdAt(),
                            now);
                    var anchor = new LinkedHashMap<String, Object>();
                    anchor.put("type", "range");
                    anchor.put("startId", id);
                    anchor.put("endId", id);
                    var extra = new LinkedHashMap<String, Object>();
                    if (!before.isEmpty()) {
                        extra.put("anchorBefore", before);
                    }
                    if (!after.isEmpty()) {
                        extra.put("anchorAfter", after);
                    }
                    var row = new CommentRow(
                            id,
                            id,
                            noteId,
                            workspaceId,
                            kind(kind),
                            text,
                            commentAuthor,
                            authorType,
                            "open",
                            null,
                            Json.write(anchor),
                            anchoredText,
                            extra,
                            now,
                            now);
                    if (!store.insertComment(db, row)) {
                        throw suppliedId != null ? RpcException.invalidParams("Invalid 'commentId': " + id + ". A comment with this id already exists.") : SetContentRules.internal("comment id collision: " + id);
                    }
                    store.updateNote(db, next);
                    store.appendNoteVersion(db, next, now, versionAuthor);
                    var location = new LinkedHashMap<String, Object>();
                    location.put("line", (long) span.line());
                    location.put("anchoredText", anchoredText);
                    var result = new LinkedHashMap<String, Object>();
                    result.put("success", true);
                    result.put("message", "Comment successfully anchored to \"" + anchoredText + "\"");
                    result.put("commentId", id);
                    result.put("anchored", true);
                    result.put("noteRev", next.rev());
                    result.put("location", location);
                    if (key != null) {
                        store.insertIdempotent(db, workspaceId, key, "comment.add", Json.write(result),
                                now);
                    }
                    return new Added(next, result, false);
                });
        if (!added.replay()) {
            notes.scheduleAttribution(added.note());
            notes.publishChange("note:updated", added.note(), "update");
            publishAdded(workspaceId, noteId,
                    (String) added.result().get("commentId"));
        }
        return added.result();
    }

    private void publishAdded(String workspaceId, String noteId, String commentId) {
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", noteId);
        data.put("commentId", commentId);
        events.publish("comment:added", workspaceId, data);
    }

    private Map<String, Object> getThread(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String threadId = optStr(p, "threadId");
        String commentId = optStr(p, "commentId");
        if (threadId == null && commentId == null) {
            throw RpcException.invalidParams("Either threadId or commentId must be provided");
        }
        List<CommentRow> all = store.tx(db -> {
            requireNote(store, db, workspaceId, noteId);
            return store.listComments(db, workspaceId, noteId);
        });
        String target = targetThread(all, threadId, commentId);
        var group = new ArrayList<>(all.stream()
                .filter(c -> c.threadId().equals(target))
                .toList());
        if (group.isEmpty()) {
            throw SetContentRules.internal("Thread not found: " + target);
        }
        group.sort(Comparator.comparing(CommentRow::createdAt));
        CommentRow root = group.stream()
                               .filter(c -> c.parentId() == null)
                               .findFirst()
                               .orElse(group.get(0));
        boolean resolved = group.stream().allMatch(c -> List.of("resolved", "accepted", "rejected").contains(c.status()));
        var result = new LinkedHashMap<String, Object>();
        result.put("threadId", target);
        result.put("noteId", noteId);
        result.put("rootComment", toWire(root));
        result.put("replies",
                group.stream()
                     .filter(c -> c.parentId() != null)
                     .map(CommentService::toWire)
                     .toList());
        result.put("totalComments", (long) group.size());
        result.put("status", resolved ? "resolved" : "open");
        return result;
    }

    private Map<String, Object> respond(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String text = requireStr(p, "comment");
        String threadId = optStr(p, "threadId");
        String commentId = optStr(p, "commentId");
        String kindRaw = optStr(p, "type");
        String author = optStr(p, "author");
        String authorTypeRaw = optStr(p, "authorType");
        String original = optStr(p, "suggestionOriginal");
        String proposed = optStr(p, "suggestionProposed");
        if (threadId == null && commentId == null) {
            throw RpcException.invalidParams("Either threadId or commentId must be provided");
        }
        if (SetContentRules.trimUnicode(text).isEmpty()) {
            throw RpcException.invalidParams("Comment text is required and must be non-empty");
        }
        String authorType = authorType(authorTypeRaw);
        String kind = kind(kindRaw);
        if (kind.equals("suggestion") && (original == null || proposed == null)) {
            throw RpcException.invalidParams("For type='suggestion', both suggestionOriginal and suggestionProposed are required");
        }
        record Replied(CommentRow reply, String thread, int total) {}
        Replied r = store.tx(
                db -> {
                    requireNote(store, db, workspaceId, noteId);
                    List<CommentRow> all = store.listComments(db, workspaceId, noteId);
                    String target = targetThread(all, threadId, commentId);
                    var group = new ArrayList<>(all.stream()
                            .filter(c -> c.threadId().equals(target))
                            .toList());
                    if (group.isEmpty()) {
                        throw SetContentRules.internal("Thread not found: " + target);
                    }
                    group.sort(Comparator.comparing(CommentRow::createdAt).reversed());
                    CommentRow parent = commentId != null && threadId == null
                            ? all.stream()
                                 .filter(c -> c.id().equals(commentId))
                                 .findFirst()
                                 .orElseThrow()
                            : group.get(0);
                    var extra = new LinkedHashMap<String, Object>();
                    if (kind.equals("suggestion")) {
                        extra.put("suggestionOriginal", original);
                        extra.put("suggestionProposed", proposed);
                    }
                    String now = Ids.now();
                    var reply = new CommentRow(
                            UUID.randomUUID().toString(),
                            target,
                            noteId,
                            workspaceId,
                            kind,
                            text,
                            author != null
                                    ? author
                                    : authorType.equals("user") ? "User" : "Agent",
                            authorType,
                            "open",
                            parent.id(),
                            "null",
                            null,
                            extra,
                            now,
                            now);
                    store.insertComment(db, reply);
                    return new Replied(reply, target, group.size() + 1);
                });
        publishAdded(workspaceId, noteId,
                r.reply().id());
        var thread = new LinkedHashMap<String, Object>();
        thread.put("threadId", r.thread());
        thread.put("totalComments", (long) r.total());
        var result = new LinkedHashMap<String, Object>();
        result.put("success", true);
        result.put("message", "Reply added successfully");
        result.put("comment", toWire(r.reply()));
        result.put("thread", thread);
        return result;
    }

    private Map<String, Object> delete(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String commentId = requireStr(p, "commentId");
        String threadId = store.tx(db -> store.deleteComment(db, workspaceId, noteId, commentId)).orElseThrow(() -> SetContentRules.internal("Failed to delete comment"));
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", noteId);
        data.put("commentId", commentId);
        data.put("threadId", threadId);
        events.publish("comment:deleted", workspaceId, data);
        var result = new LinkedHashMap<String, Object>();
        result.put("success", true);
        result.put("message", "Comment " + commentId + " deleted from note " + noteId);
        return result;
    }

    private Map<String, Object> resolveThread(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String threadId = optStr(p, "threadId");
        String commentId = optStr(p, "commentId");
        boolean resolved = !(p.raw().get("resolved") instanceof Boolean b) || b;
        if (threadId == null && commentId == null) {
            throw RpcException.invalidParams("Either threadId or commentId must be provided");
        }
        record Resolved(String thread, long count) {}
        Resolved r = store.tx(
                db -> {
                    requireNote(store, db, workspaceId, noteId);
                    List<CommentRow> all = store.listComments(db, workspaceId, noteId);
                    String target = targetThread(all, threadId, commentId);
                    long count = all.stream()
                                    .filter(c -> c.threadId().equals(target))
                                    .count();
                    if (count == 0) {
                        throw SetContentRules.internal("Thread not found: " + target);
                    }
                    store.setThreadStatus(db, workspaceId, target, resolved ? "resolved" : "open",
                            Ids.now());
                    return new Resolved(target, count);
                });
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", noteId);
        data.put("threadId", r.thread());
        data.put("resolved", resolved);
        events.publish("comment:resolved", workspaceId, data);
        var result = new LinkedHashMap<String, Object>();
        result.put("success", true);
        result.put("threadId", r.thread());
        result.put("noteId", noteId);
        result.put("resolved", resolved);
        result.put("status", resolved ? "resolved" : "open");
        result.put("commentCount", r.count());
        return result;
    }

    // ---- re-anchoring (called by every content write) ----------------------------------------

    /**
     * {@code reanchor_note_comments} inside a content write's transaction:
     * returns the content to store, and flags the comments whose anchor is
     * gone as orphaned.
     */
    static String reanchor(Store store, java.sql.Connection db, String workspaceId,
                           String noteId, String content)
            throws SQLException {
        List<CommentRow> comments = store.listComments(db, workspaceId, noteId);
        if (comments.isEmpty() && !content.contains(Anchors.MARKER_PREFIX)) {
            return content;
        }
        var anchored = comments.stream()
                               .map(
                                       c -> new Anchored(c.id(), c.parentId() != null, c.orphaned(), c.extraString("anchorBefore"), c.extraString("anchorAfter")))
                               .toList();
        Plan plan = Anchors.reanchor(anchored, content);
        String now = Ids.now();
        for (String id : plan.orphaned()) {
            store.markCommentOrphaned(db, workspaceId, noteId, id, now);
        }
        return plan.content();
    }

    // ---- comment.subscribe (§6.9) ------------------------------------------------------------

    private Map<String, Object> subscribe(Params p, Connection connection) {
        if (!(p.raw().get("workspaceId") instanceof String workspaceId) || workspaceId.isEmpty()) {
            throw RpcException.invalidParams("workspaceId is required");
        }
        if (!(p.raw().get("noteId") instanceof String noteId) || noteId.isEmpty()) {
            throw RpcException.invalidParams("noteId is required");
        }
        String replaceGroup = optStr(p, "replaceGroup");
        Object limitRaw = p.raw().get("limit");
        int limit = LIST_DEFAULT_LIMIT;
        if (limitRaw != null) {
            if (!(limitRaw instanceof Long l) || l < 1) {
                throw RpcException.invalidParams("limit must be a positive integer");
            }
            limit = (int) Math.min(l, LIST_MAX_LIMIT);
        }
        int snapshotLimit = limit;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var subscription = events.subscribeChannel(
                connection,
                List.of("comment:added", "comment:deleted", "comment:resolved"),
                workspaceId,
                replaceGroup,
                () -> {
                    Entry<List<Object>, String> page;
                    try {
                        page = page(listThreads(workspaceId, noteId, null, null, null, true), workspaceId, noteId, snapshotLimit, null);
                    } catch (RpcException e) {
                        page = Map.entry(List.of(), "");
                    }
                    return NoteService.subscriptionPush(
                            id[0],
                            "snapshot",
                            0,
                            "snapshot",
                            page.getKey(),
                            true,
                            page.getValue().isEmpty() ? null : page.getValue());
                },
                event -> {
                    Map<String, Object> delta = delta(workspaceId, noteId, event);
                    return delta == null ? null : NoteService.subscriptionPush(id[0], "delta", seq.getAndIncrement(), "delta", delta,
                            false, null);
                });
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", subscription.id());
    }

    /**
     * {@code comment_delta}, plus {@code comment:resolved}: the affected thread
     * re-read as {@code updated}, or {@code removedIds} when it is gone.
     */
    private Map<String, Object> delta(String workspaceId, String noteId, Map<String, Object> event) {
        @SuppressWarnings("unchecked")
        var data = (Map<String, Object>) event.get("data");
        if (!noteId.equals(data.get("noteId"))) {
            return null;
        }
        List<Thread> threads;
        try {
            threads = listThreads(workspaceId, noteId, null, null, null, true);
        } catch (RpcException e) {
            return null;
        }
        String type = (String) event.get("type");
        if (type.equals("comment:added")) {
            if (!(data.get("commentId") instanceof String commentId)) {
                return null;
            }
            return threads.stream()
                          .filter(t -> t.comments()
                                        .stream()
                                        .anyMatch(c -> commentId.equals(c.get("id"))))
                          .findFirst()
                          .map(t -> Map.<String, Object>of("updated", List.of(t.row())))
                          .orElse(null);
        }
        if (!(data.get("threadId") instanceof String threadId)) {
            return null;
        }
        return threads.stream()
                      .filter(t -> t.threadId().equals(threadId))
                      .findFirst()
                      .map(t -> Map.<String, Object>of("updated", List.of(t.row())))
                      .orElse(Map.of("removedIds", List.of(threadId)));
    }
}
