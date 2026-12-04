package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;

/**
 * Task reads (protocol §5.4): {@code task.list}, {@code task.get}, {@code
 * task.getMyTask}, ported from intentd's {@code list_workspace_tasks_keyed},
 * {@code note_to_workspace_task}, {@code task_list_page} and {@code
 * get_my_task}. A task is a note with {@code metadata.task}.
 */
public final class TaskService {
    static final int TASK_LIST_DEFAULT_LIMIT = 200;
    static final int TASK_LIST_MAX_LIMIT = 1_000;

    private final Store store;
    private final EventBus events;

    public TaskService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    public void register(Router router) {
        router.register("task.subscribe", this::subscribe);
        router.register("task.unsubscribe", (p, c) -> {
            if (!(p.raw().get("subscriptionId") instanceof String id) || id.isEmpty()) {
                throw RpcException.invalidParams("subscriptionId is required");
            }
            return Map.of("success", events.unsubscribe(c, id));
        });
        router.register("task.list", (p, c) -> list(p));
        router.register("task.get", (p, c) -> get(p));
        router.register("task.getMyTask", (p, c) -> getMyTask(p));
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
     * intentd's {@code parse_task_status_strict}: a {@code TaskStatus} word,
     * else {@code -32603}.
     */
    static String parseStatusStrict(String s) {
        if (!TaskMeta.STATUS_WORDS.contains(s)) {
            throw SetContentRules.internal("Invalid status: " + s + ". Must be one of: " + String.join(", ", TaskMeta.STATUS_WORDS));
        }
        return s;
    }

    /**
     * intentd's {@code extract_spec_task_ids}: every {@code
     * (intent://local/task/<id>)} link target.
     */
    static Set<String> specTaskIds(String content) {
        final String marker = "(intent://local/task/";
        var ids = new HashSet<String>();
        int from = 0;
        while (true) {
            int pos = content.indexOf(marker, from);
            if (pos < 0) {
                break;
            }
            int start = pos + marker.length();
            int end = content.indexOf(')', start);
            if (end < 0) {
                break;
            }
            if (end > start) {
                ids.add(content.substring(start, end));
            }
            from = end + 1;
        }
        return ids;
    }

    /** {@code WorkspaceTask} in serde's field order. */
    static Map<String, Object> workspaceTask(NoteRow note, TaskMeta task, Map<String, String> statusById,
            boolean specLinked) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", note.id());
        m.put("title", note.title().isEmpty() ? "Untitled task" : note.title());
        m.put("status", task.status());
        m.put("updatedAt", note.updatedAt());
        m.put("specLinked", specLinked);
        if (note.parentId() != null) {
            m.put("parentId", note.parentId());
        }
        if (!task.dependsOn().isEmpty()) {
            m.put("dependsOn", task.dependsOn());
        }
        if (!task.conflictsWith().isEmpty()) {
            m.put("conflictsWith", task.conflictsWith());
        }
        List<String> unmet = task.unmet(statusById);
        if (!unmet.isEmpty()) {
            m.put("unmetDependsOn", unmet);
        }
        return m;
    }

    /** A listed task and its {@code createdAt} paging key. */
    private record Listed(String createdAt, String id, Map<String, Object> row) {}

    /**
     * {@code task.list}: {@code { tasks, stats }}, or one page plus {@code
     * nextToken} with {@code limit} / {@code nextToken}.
     */
    /**
     * The unpaged {@code task.list} ({@code { tasks, stats }}) for the task
     * projection.
     */
    Map<String, Object> listAll(Params p) {
        return list(p);
    }

    private Map<String, Object> list(Params p) {
        String workspaceId = requireWorkspace(p);
        String status = p.raw().get("status") instanceof String s ? s : null;
        boolean paged = p.raw().get("limit") != null || p.raw().get("nextToken") != null;
        Long limit = null;
        String token = null;
        if (paged) {
            limit = NoteReadBounds.optPositive(p.raw().get("limit"), "limit");
            Object t = p.raw().get("nextToken");
            if (t != null && !(t instanceof String s && !s.isEmpty())) {
                throw RpcException.invalidParams("nextToken must be a non-empty string");
            }
            token = (String) t;
        }
        String filter = status == null ? null : parseStatusStrict(status);
        var notes = new ArrayList<>(store.tx(db -> store.listNotes(db, workspaceId)));
        notes.sort(Comparator.comparing(NoteRow::createdAt));
        Set<String> linked = Set.of();
        Map<String, String> statusById = NoteService.statusById(notes);
        var children = new ArrayList<String[]>();
        var tasks = new ArrayList<Listed>();
        for (NoteRow n : notes) {
            if (n.id().equals("spec")) {
                linked = specTaskIds(n.content());
                continue;
            }
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t == null) {
                continue;
            }
            if ("spec".equals(n.parentId())) {
                children.add(new String[] {n.id(), t.status()});
            }
            if (filter == null || filter.equals(t.status())) {
                tasks.add(new Listed(n.createdAt(), n.id(), null));
            }
        }
        var rows = new ArrayList<Listed>();
        for (Listed l : tasks) {
            NoteRow n = notes.stream()
                             .filter(x -> x.id().equals(l.id()))
                             .findFirst()
                             .orElseThrow();
            rows.add(
                    new Listed(l.createdAt(), l.id(),
                            workspaceTask(n, TaskMeta.parse(n.taskJson()), statusById, linked.contains(n.id()))));
        }
        var stats = new LinkedHashMap<String, Object>();
        long total = 0;
        long completed = 0;
        long inProgress = 0;
        for (String[] child : children) {
            if (!linked.isEmpty() && !linked.contains(child[0])) {
                continue;
            }
            switch (child[1]) {
                case "cancelled" -> {}
                case "complete" -> {
                    total++;
                    completed++;
                }
                case "in_progress", "review_required" -> {
                    total++;
                    inProgress++;
                }
                default -> total++;
            }
        }
        stats.put("total", total);
        stats.put("completed", completed);
        stats.put("inProgress", inProgress);
        var result = new LinkedHashMap<String, Object>();
        if (!paged) {
            result.put("tasks",
                    rows.stream()
                        .map(Listed::row)
                        .toList());
            result.put("stats", stats);
            return result;
        }
        var page = page(rows, workspaceId, (int) Math.clamp(limit == null ? TASK_LIST_DEFAULT_LIMIT : limit, 1, TASK_LIST_MAX_LIMIT), token);
        result.put("tasks", page.getKey());
        result.put("stats", stats);
        result.put("nextToken", page.getValue());
        return result;
    }

    /**
     * {@code task_list_page}: rows in {@code (createdAt, id)} order, stamped
     * with {@code workspaceId}; an oversized first row has its title cut.
     */
    private static Entry<List<Object>, String> page(List<Listed> rows, String workspaceId, int limit,
            String token) {
        String scope = "task.list:" + workspaceId;
        var sorted = new ArrayList<>(rows);
        sorted.sort(Comparator.comparing(Listed::createdAt).thenComparing(Listed::id));
        if (token != null) {
            String[] cursor = NoteReadBounds.parsePageToken(token, scope);
            sorted.removeIf(l -> {
                int c = l.createdAt().compareTo(cursor[0]);
                return c < 0 || (c == 0 && l.id().compareTo(cursor[1]) <= 0);
            });
        }
        var page = NoteReadBounds.takePage(
                sorted,
                limit,
                NoteReadBounds.BUDGET,
                l -> stamp(l.row(), workspaceId),
                (l, room) -> {
                    var task = new LinkedHashMap<>(l.row());
                    long r = Math.max(0, room - (NoteReadBounds.jsonLen(workspaceId) - 2 + 16));
                    String title = (String) task.get("title");
                    long over = Math.max(0, NoteReadBounds.jsonLen(task) - r);
                    byte[] bytes = title.getBytes(StandardCharsets.UTF_8);
                    int keep = (int) Math.max(0, bytes.length - over);
                    while (keep > 0 && keep < bytes.length && (bytes[keep] & 0xC0) == 0x80) {
                        keep--;
                    }
                    title = new String(bytes, 0, keep, StandardCharsets.UTF_8);
                    task.put("title", title);
                    while (NoteReadBounds.jsonLen(task) > r && !title.isEmpty()) {
                        title = title.substring(0, title.offsetByCodePoints(title.length(), -1));
                        task.put("title", title);
                    }
                    return stamp(task, workspaceId);
                });
        Listed last = page.last() < 0 ? null : sorted.get(page.last());
        return new SimpleEntry<>(new ArrayList<>(page.rows()),
                last == null ? null : NoteReadBounds.pageToken(scope, last.createdAt(), last.id()));
    }

    private static Map<String, Object> stamp(Map<String, Object> task, String workspaceId) {
        var m = new LinkedHashMap<>(task);
        m.put("workspaceId", workspaceId);
        return m;
    }

    private Map<String, Object> get(Params p) {
        String workspaceId = requireWorkspace(p);
        String taskNoteId = requireStr(p, "taskNoteId");
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, taskNoteId)).orElseThrow(() -> RpcException.notFound("Task not found"));
        TaskMeta task = TaskMeta.parse(note.taskJson());
        if (task == null) {
            throw SetContentRules.internal("Note is not a task");
        }
        var notes = store.tx(db -> store.listNotes(db, workspaceId));
        Map<String, String> statusById = task.dependsOn().isEmpty() ? Map.of() : NoteService.statusById(notes);
        boolean specLinked = notes.stream()
                .filter(n -> n.id().equals("spec"))
                .findFirst()
                .map(n -> specTaskIds(n.content()).contains(note.id()))
                .orElse(false);
        return Map.of("task", workspaceTask(note, task, statusById, specLinked));
    }

    /**
     * {@code task.getMyTask}: the task note with its metadata, subtasks, agents
     * and unmet deps.
     */
    private Map<String, Object> getMyTask(Params p) {
        String workspaceId = requireWorkspace(p);
        String taskNoteId = requireStr(p, "taskNoteId");
        NoteRow note = store.tx(db -> store.findNote(db, workspaceId, taskNoteId)).orElseThrow(() -> RpcException.notFound("not found: task note " + taskNoteId));
        TaskMeta task = TaskMeta.parse(note.taskJson());
        if (task == null) {
            throw SetContentRules.internal("Note is not a task");
        }
        var all = store.tx(db -> store.listNotes(db, workspaceId));
        var subtasks = new ArrayList<Object>();
        for (NoteRow n : all) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (note.id().equals(n.parentId()) && t != null) {
                var s = new LinkedHashMap<String, Object>();
                s.put("id", n.id());
                s.put("title", n.title());
                s.put("status", t.status());
                subtasks.add(s);
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("noteId", note.id());
        result.put("title", note.title());
        result.put("content", note.content());
        result.put("status", task.status());
        result.put("taskMetadata", task.withUnmet(List.of()).toWire());
        result.put("parentId", note.parentId());
        result.put("subtasks", subtasks);
        result.put("assignedAgents", task.assignedAgentIds());
        result.put("rev", note.rev());
        List<String> unmet = task.unmet(NoteService.statusById(all));
        if (!unmet.isEmpty()) {
            result.put("unmetDependsOn", unmet);
        }
        return result;
    }

    // ---- task.subscribe (§6.9) ---------------------------------------------------------------

    /**
     * A task note as the task channel serves it: the note wire shape plus
     * {@code specLinked}.
     */
    private static Map<String, Object> stamp(Map<String, Object> row, Set<String> linked, String id) {
        var m = new LinkedHashMap<>(row);
        m.put("specLinked", linked.contains(id));
        return m;
    }

    private static Set<String> linkedOf(List<NoteRow> notes) {
        return notes.stream()
                    .filter(n -> n.id().equals("spec"))
                    .findFirst()
                    .map(n -> specTaskIds(n.content()))
                    .orElse(Set.of());
    }

    /**
     * {@code task.subscribe}: ack, the seq-0 snapshot (the first 200 task notes
     * in {@code (createdAt, id)} order, note-shaped with {@code specLinked},
     * plus {@code nextToken} for {@code task.list}), then intentd's {@code
     * task_delta}: a re-read task as {@code added} / {@code updated}, a demoted
     * or deleted one as {@code removedIds}, and on a spec change the tasks
     * whose {@code specLinked} flipped.
     */
    private Map<String, Object> subscribe(Params p, Connection connection) {
        String workspaceId = requireWorkspace(p);
        String replaceGroup = p.raw().get("replaceGroup") instanceof String g ? g : null;
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        var linked = new HashSet<String>();
        var subscription = events.subscribeChannel(
                connection,
                List.of("note:created", "note:updated", "note:deleted", "task:status-changed"),
                workspaceId,
                replaceGroup,
                () -> {
                    List<NoteRow> notes = store.tx(db -> store.listNotes(db, workspaceId));
                    Map<String, String> statuses = NoteService.statusById(notes);
                    linked.clear();
                    linked.addAll(linkedOf(notes));
                    var tasks = new ArrayList<NoteRow>();
                    for (NoteRow n : notes) {
                        if (n.taskJson() != null) {
                            tasks.add(NoteService.projectUnmet(n, statuses));
                        }
                    }
                    tasks.sort(Comparator.comparing(NoteRow::createdAt).thenComparing(NoteRow::id));
                    var page = NoteReadBounds.takePage(
                            tasks,
                            TASK_LIST_DEFAULT_LIMIT,
                            NoteReadBounds.BUDGET,
                            n -> stamp(NoteService.toWire(n), linked, n.id()),
                            (n, room) ->
                                    stamp(NoteReadBounds.rowWithin(n, Math.max(0, room - 20)), linked, n.id()));
                    NoteRow last = page.last() < 0 ? null : tasks.get(page.last());
                    return NoteService.subscriptionPush(
                            id[0],
                            "snapshot",
                            0,
                            "snapshot",
                            page.rows(),
                            true,
                            last == null ? null : NoteReadBounds.pageToken("task.list:" + workspaceId, last.createdAt(), last.id()));
                },
                event -> {
                    Map<String, Object> delta = delta(workspaceId, event, linked);
                    return delta == null ? null : NoteService.subscriptionPush(id[0], "delta", seq.getAndIncrement(), "delta", delta,
                            false, null);
                });
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", subscription.id());
    }

    /** intentd's {@code task_delta} with its tracked spec link set. */
    private Map<String, Object> delta(String workspaceId, Map<String, Object> event, Set<String> linked) {
        @SuppressWarnings("unchecked")
        var data = (Map<String, Object>) event.get("data");
        if (!(data.get("noteId") instanceof String noteId)) {
            return null;
        }
        String type = (String) event.get("type");
        List<NoteRow> notes = store.tx(db -> store.listNotes(db, workspaceId));
        Map<String, String> statuses = NoteService.statusById(notes);
        if (noteId.equals("spec") && (type.equals("note:updated") || type.equals("note:deleted"))) {
            Set<String> now = linkedOf(notes);
            var flipped = new HashSet<String>(linked);
            flipped.addAll(now);
            var both = new HashSet<String>(linked);
            both.retainAll(now);
            flipped.removeAll(both);
            var updated = new ArrayList<Object>();
            for (NoteRow n : notes) {
                if (n.taskJson() != null && flipped.contains(n.id())) {
                    updated.add(stamp(NoteService.toWire(NoteService.projectUnmet(n, statuses)),
                            now, n.id()));
                }
            }
            linked.clear();
            linked.addAll(now);
            return updated.isEmpty() ? null : Map.of("updated", updated);
        }
        if (type.equals("note:deleted")) {
            return Map.of("removedIds", List.of(noteId));
        }
        NoteRow note = notes.stream()
                            .filter(n -> n.id().equals(noteId))
                            .findFirst()
                            .orElse(null);
        if (note == null) {
            return null;
        }
        if (note.taskJson() == null) {
            return type.equals("note:created") ? null : Map.of("removedIds", List.of(noteId));
        }
        if (linkedOf(notes).contains(noteId)) {
            linked.add(noteId);
        } else {
            linked.remove(noteId);
        }
        return Map.of(type.equals("note:created") ? "added" : "updated",
                List.of(stamp(NoteService.toWire(NoteService.projectUnmet(note, statuses)), linked, noteId)));
    }
}
