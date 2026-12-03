package dev.intentapp.intentd.service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CheckboxLines.LineUpdate;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * Task status and relation writes (protocol §5.4), ported from intentd: {@code
 * task.markAsTask}, {@code task.setRelations}, {@code task.updateNoteStatus},
 * {@code task.createPrerequisite}, the checkbox writes {@code
 * task.updateStatus} / {@code task.update}, with the ready set ({@code
 * compute_ready_task_ids}), the task events and linked-checkbox
 * materialization. Callers over the wire carry no agent, so events use the
 * system actor and intentd's agent-only guards (the terminal-status guard,
 * completion tracking) never apply. Not ported: the workspace {@code
 * displayStatus} recompute.
 */
public final class TaskWriteService {
    private final Store store;
    private final EventBus events;
    private final NoteService notes;

    public TaskWriteService(Store store, EventBus events, NoteService notes) {
        this.store = store;
        this.events = events;
        this.notes = notes;
    }

    public void register(Router router) {
        router.register("task.markAsTask", (p, c) -> markAsTask(p));
        router.register("task.setRelations", (p, c) -> setRelations(p));
        router.register("task.updateNoteStatus", (p, c) -> updateNoteStatus(p));
        router.register("task.createPrerequisite", (p, c) -> createPrerequisite(p));
        router.register("task.updateStatus", (p, c) -> updateStatus(p));
        router.register("task.update", (p, c) -> update(p));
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

    /**
     * intentd's {@code opt_str_array}: an array keeps its strings; anything
     * else is absent.
     */
    private static List<String> optStrArray(Params p, String name) {
        if (!(p.raw().get(name) instanceof List<?> list)) {
            return null;
        }
        return list.stream()
                   .filter(String.class::isInstance)
                   .map(String.class::cast)
                   .toList();
    }

    /**
     * intentd's {@code normalize_acceptance_criteria}: an array of strings, a
     * JSON-array string, or one string.
     */
    private static List<String> acceptanceCriteria(Params p) {
        Object v = p.raw().get("acceptanceCriteria");
        if (v instanceof List<?> list) {
            return list.stream()
                       .filter(String.class::isInstance)
                       .map(String.class::cast)
                       .toList();
        }
        if (v instanceof String s) {
            try {
                if (Json.parse(s) instanceof List<?> parsed && parsed.stream().allMatch(String.class::isInstance)) {
                    return parsed.stream()
                                 .map(String.class::cast)
                                 .toList();
                }
            } catch (ParseException ignored) {
                // Not JSON: one criterion.
            }
            return List.of(s);
        }
        return List.of();
    }

    /** {@code normalize_relation_ids}: drop repeats, keep first-seen order. */
    private static List<String> dedup(List<String> ids) {
        return ids == null ? null : List.copyOf(new LinkedHashSet<>(ids));
    }

    // ---- task model helpers --------------------------------------------------------------------

    /**
     * intentd's {@code apply_status_transition}: startedAt on the first
     * in_progress; completedAt while complete.
     */
    static TaskMeta transition(TaskMeta t, String status, String now) {
        String startedAt = t.startedAt();
        String completedAt = t.completedAt();
        if (status.equals("in_progress") && startedAt == null) {
            startedAt = now;
        }
        if (status.equals("complete") && completedAt == null) {
            completedAt = now;
        }
        if (!status.equals("complete") && completedAt != null) {
            completedAt = null;
        }
        return new TaskMeta(
                status,
                t.assignedAgentIds(),
                t.acceptanceCriteria(),
                t.estimatedEffort(),
                t.actualEffort(),
                t.blockedReason(),
                startedAt,
                completedAt,
                t.peerOrder(),
                t.dependsOn(),
                t.conflictsWith(),
                List.of());
    }

    static TaskMeta withRelations(TaskMeta t, List<String> dependsOn, List<String> conflictsWith) {
        return new TaskMeta(
                t.status(),
                t.assignedAgentIds(),
                t.acceptanceCriteria(),
                t.estimatedEffort(),
                t.actualEffort(),
                t.blockedReason(),
                t.startedAt(),
                t.completedAt(),
                t.peerOrder(),
                dependsOn != null ? dependsOn : t.dependsOn(),
                conflictsWith != null ? conflictsWith : t.conflictsWith(),
                List.of());
    }

    /** intentd's {@code validate_relation_ids}. */
    static void validateRelationIds(String selfId, List<String> ids, List<NoteRow> all,
            String field) {
        for (String id : ids) {
            if (id.equals(selfId)) {
                throw SetContentRules.internal(field + " cannot reference the task itself (" + id + ")");
            }
            boolean isTask = all.stream().anyMatch(n -> n.id().equals(id) && n.taskJson() != null);
            if (!isTask) {
                throw SetContentRules.internal(field + " references " + id + " which is not a task note in this workspace");
            }
        }
    }

    /**
     * intentd's {@code find_dependency_cycle}: the DFS path back to {@code
     * source}, or null.
     */
    static List<String> findDependencyCycle(String source, List<String> newDeps, List<NoteRow> all) {
        Map<String, List<String>> graph = new HashMap<>();
        for (NoteRow n : all) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t != null) {
                graph.put(n.id(), t.dependsOn());
            }
        }
        graph.put(source, newDeps);
        Set<String> visited = new HashSet<>();
        visited.add(source);
        var stack = new ArrayDeque<int[]>();
        var nodes = new ArrayList<String>();
        var path = new ArrayList<String>();
        nodes.add(source);
        stack.push(new int[] {0, 0});
        path.add(source);
        while (!stack.isEmpty()) {
            int[] top = stack.peek();
            String node = nodes.get(top[0]);
            List<String> edges = graph.get(node);
            String next = edges != null && top[1] < edges.size()
                    ? edges.get(top[1])
                    : null;
            if (next != null) {
                top[1]++;
                if (next.equals(source)) {
                    path.add(next);
                    return path;
                }
                if (visited.add(next)) {
                    nodes.add(next);
                    stack.push(new int[] {nodes.size() - 1, 0});
                    path.add(next);
                }
            } else {
                stack.pop();
                path.removeLast();
            }
        }
        return null;
    }

    /** intentd's {@code ensure_no_tree_relative_dependency}. */
    static void ensureNoTreeRelative(String source, List<String> newDeps, List<NoteRow> all) {
        Map<String, String> parentOf = new HashMap<>();
        for (NoteRow n : all) {
            if (n.parentId() != null) {
                parentOf.put(n.id(), n.parentId());
            }
        }
        Function<String, Set<String>> ancestors = start -> {
            var seen = new HashSet<String>();
            String cur = start;
            String p;
            while ((p = parentOf.get(cur)) != null && seen.add(p)) {
                cur = p;
            }
            return seen;
        };
        Set<String> sourceAncestors = ancestors.apply(source);
        for (String dep : newDeps) {
            if (sourceAncestors.contains(dep)) {
                throw SetContentRules.internal("dependsOn cannot reference a tree ancestor: " + dep + " is an ancestor of " + source);
            }
            if (ancestors.apply(dep).contains(source)) {
                throw SetContentRules.internal("dependsOn cannot reference a tree descendant: " + dep + " is a descendant of " + source);
            }
        }
    }

    private static void validateDeps(String noteId, List<String> deps, List<String> conflicts,
            List<NoteRow> all) {
        if (deps != null) {
            validateRelationIds(noteId, deps, all, "dependsOn");
            List<String> cycle = findDependencyCycle(noteId, deps, all);
            if (cycle != null) {
                throw SetContentRules.internal("dependsOn would create a cycle: " + String.join(" -> ", cycle));
            }
            ensureNoTreeRelative(noteId, deps, all);
        }
        if (conflicts != null) {
            validateRelationIds(noteId, conflicts, all, "conflictsWith");
        }
    }

    /**
     * intentd's {@code compute_ready_task_ids}: non-terminal tasks reachable
     * from the root level, peers ordered by {@code peerOrder} then {@code
     * createdAt}, children before their parent, kept when every task child is
     * complete and no dependency is unmet.
     */
    static List<String> readyTaskIds(List<NoteRow> all) {
        Map<String, List<NoteRow>> children = new HashMap<>();
        for (NoteRow n : all) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t != null && !t.status().equals("complete") && !t.status().equals("cancelled")) {
                children.computeIfAbsent(n.parentId() == null ? "\u0000root" : n.parentId(),
                        k -> new ArrayList<>())
                        .add(n);
            }
        }
        if (children.isEmpty()) {
            return List.of();
        }
        Comparator<NoteRow> order = Comparator.<NoteRow>comparingLong(n -> {
            Long po = TaskMeta.parse(n.taskJson()).peerOrder();
            return po == null ? 0 : po;
        })
                .thenComparing(NoteRow::createdAt);
        children.values().forEach(level -> level.sort(order));
        var flattened = new ArrayList<NoteRow>();
        traverse("\u0000root", children, flattened);
        Map<String, List<NoteRow>> allChildren = new HashMap<>();
        for (NoteRow n : all) {
            if (n.taskJson() != null && n.parentId() != null) {
                allChildren.computeIfAbsent(n.parentId(), k -> new ArrayList<>()).add(n);
            }
        }
        Map<String, String> statusById = NoteService.statusById(all);
        var out = new ArrayList<String>();
        for (NoteRow n : flattened) {
            List<NoteRow> kids = allChildren.get(n.id());
            boolean kidsDone = kids == null || kids.stream().allMatch(c -> "complete".equals(TaskMeta.parse(c.taskJson()).status()));
            if (kidsDone && TaskMeta.parse(n.taskJson())
                    .unmet(statusById)
                    .isEmpty()) {
                out.add(n.id());
            }
        }
        return out;
    }

    private static void traverse(String parent, Map<String, List<NoteRow>> children, List<NoteRow> out) {
        List<NoteRow> level = children.get(parent);
        if (level == null) {
            return;
        }
        for (NoteRow child : level) {
            traverse(child.id(), children, out);
            out.add(child);
        }
    }

    // ---- events ----------------------------------------------------------------------------

    void publishTaskCreated(NoteRow note, String status, String createdAt) {
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", note.id());
        data.put("noteTitle", note.title());
        data.put("status", status);
        data.put("createdAt", createdAt);
        events.publish("task:created", note.workspaceId(), data);
    }

    void publishStatusChanged(NoteRow note, String previous, String next,
            String changedAt) {
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", note.id());
        data.put("noteTitle", note.title());
        data.put("previousStatus", previous);
        data.put("newStatus", next);
        data.put("changedAt", changedAt);
        events.publish("task:status-changed", note.workspaceId(), data);
    }

    void publishReadyTasks(String workspaceId, List<NoteRow> all, Map<String, Object> triggeredBy) {
        var data = new LinkedHashMap<String, Object>();
        data.put("readyTaskIds", readyTaskIds(all));
        data.put("triggeredBy", triggeredBy);
        data.put("computedAt", Ids.now());
        events.publish("task:ready-tasks-changed", workspaceId, data);
    }

    static Map<String, Object> statusTrigger(String noteId, String previous, String next) {
        var m = new LinkedHashMap<String, Object>();
        m.put("noteId", noteId);
        m.put("previousStatus", previous);
        m.put("newStatus", next);
        return m;
    }

    static Map<String, Object> reasonTrigger(String noteId, String reason) {
        var m = new LinkedHashMap<String, Object>();
        m.put("noteId", noteId);
        m.put("reason", reason);
        return m;
    }

    /**
     * {@code publish_dependent_note_updates}: re-announce tasks whose {@code
     * dependsOn} names the changed task.
     */
    void publishDependentUpdates(String changedId, List<NoteRow> all) {
        for (NoteRow n : all) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (!n.id().equals(changedId) && t != null && t.dependsOn().contains(changedId)) {
                notes.publishChange("note:updated", n, "update");
            }
        }
    }

    /**
     * intentd's {@code materialize_linked_checkboxes}: every note line that
     * links {@code (intent://local/task/<id>)} gets the checkbox of the task's
     * status; each rewritten note is stored with a system-authored version, a
     * recompute and one {@code note:updated}.
     */
    void materializeLinkedCheckboxes(String workspaceId, String taskId, List<NoteRow> all) {
        String needle = "(intent://local/task/" + taskId + ")";
        for (NoteRow candidate : all) {
            if (!candidate.content().contains(needle)) {
                continue;
            }
            NoteRow written = store.tx(
                    db -> {
                        NoteRow note = store.findNote(db, workspaceId, candidate.id()).orElse(null);
                        NoteRow task = store.findNote(db, workspaceId, taskId).orElse(null);
                        TaskMeta meta = task == null ? null : TaskMeta.parse(task.taskJson());
                        if (note == null || meta == null) {
                            return null;
                        }
                        String content = setLinkedCheckbox(note.content(), taskId, checkboxFor(meta.status()));
                        if (content == null) {
                            return null;
                        }
                        var next = new NoteRow(
                                note.id(),
                                note.workspaceId(),
                                note.title(),
                                content,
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
                                Ids.now());
                        store.updateNote(db, next);
                        store.appendNoteVersion(db, next, next.updatedAt(), VersionAuthor.SYSTEM);
                        return next;
                    });
            if (written != null) {
                notes.scheduleAttribution(written);
                notes.publishChange("note:updated", written, "update");
            }
        }
    }

    /** {@code checkbox_for_task_status}. */
    static String checkboxFor(String status) {
        return switch (status) {
            case "complete" -> "[x]";
            case "in_progress" -> "[/]";
            default -> "[ ]";
        };
    }

    /**
     * {@code set_linked_checkbox}: rewrite the markers of lines linking {@code
     * taskId}; null when nothing changes.
     */
    static String setLinkedCheckbox(String content, String taskId, String checkbox) {
        char target = checkbox.charAt(1);
        boolean changed = false;
        String[] lines = content.split("\n", -1);
        for (int i = 0; i < lines.length; i++) {
            int[] span = checkboxSpan(lines[i]);
            if (span == null) {
                continue;
            }
            char cb = (char) span[2];
            if (Character.toLowerCase(cb) == Character.toLowerCase(target)) {
                continue;
            }
            String[] link = NoteTasks.findTaskLinkPublic(lines[i].substring(span[1]));
            if (link != null && link[1].equals(taskId)) {
                changed = true;
                lines[i] = lines[i].substring(0, span[0]) + checkbox + lines[i].substring(span[1]);
            }
        }
        return changed ? String.join("\n", lines) : null;
    }

    /**
     * {@code checkbox_span}: {box start, index after the box, marker char}, or
     * null.
     */
    static int[] checkboxSpan(String line) {
        int i = 0;
        int n = line.length();
        while (i < n && " \t\n\r\u000b\f".indexOf(line.charAt(i)) >= 0) {
            i++;
        }
        if (i >= n || (line.charAt(i) != '-' && line.charAt(i) != '*')) {
            return null;
        }
        i++;
        while (i < n && " \t\n\r\u000b\f".indexOf(line.charAt(i)) >= 0) {
            i++;
        }
        if (i >= n || line.charAt(i) != '[') {
            return null;
        }
        int boxStart = i++;
        if (i >= n || " xX/".indexOf(line.charAt(i)) < 0) {
            return null;
        }
        char cb = line.charAt(i++);
        if (i >= n || line.charAt(i) != ']') {
            return null;
        }
        return new int[] {boxStart, i + 1, cb};
    }

    private List<NoteRow> all(String workspaceId) {
        return store.tx(db -> store.listNotes(db, workspaceId));
    }

    // ---- methods ---------------------------------------------------------------------------

    private Map<String, Object> markAsTask(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String status = requireStr(p, "status");
        List<String> criteria = acceptanceCriteria(p);
        String effort = optStr(p, "effort");
        List<String> dependsOn = dedup(optStrArray(p, "dependsOn"));
        List<String> conflictsWith = dedup(optStrArray(p, "conflictsWith"));
        if (!TaskMeta.STATUS_WORDS.contains(status)) {
            throw SetContentRules.internal("Invalid status: " + status);
        }
        String now = Ids.now();
        record Marked(NoteRow note, String previous, boolean dependsOnChanged) {}
        Marked m = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    if (dependsOn != null || conflictsWith != null) {
                        validateDeps(note.id(), dependsOn, conflictsWith, store.listNotes(db, workspaceId));
                    }
                    TaskMeta existing = TaskMeta.parse(note.taskJson());
                    String previous = existing == null ? null : existing.status();
                    boolean depsChanged = existing != null && dependsOn != null && !existing.dependsOn().equals(dependsOn);
                    TaskMeta next;
                    if (existing != null && !existing.status().equals(status)) {
                        next = withRelations(transition(existing, status, now), dependsOn, conflictsWith);
                    } else {
                        var fresh = new TaskMeta(
                                status,
                                List.of(),
                                criteria,
                                effort,
                                null,
                                null,
                                null,
                                null,
                                null,
                                dependsOn != null
                                        ? dependsOn
                                        : existing != null ? existing.dependsOn() : List.of(),
                                conflictsWith != null
                                        ? conflictsWith
                                        : existing != null ? existing.conflictsWith() : List.of(),
                                List.of());
                        next = transition(fresh, status, now);
                    }
                    var row = NoteService.withTaskJson(note, next.storedJson());
                    row = new NoteRow(
                            row.id(),
                            row.workspaceId(),
                            row.title(),
                            row.content(),
                            row.contentType(),
                            row.tags(),
                            row.isPinned(),
                            row.isArchived(),
                            row.isDefault(),
                            row.parentId(),
                            row.visibility(),
                            row.taskJson(),
                            row.rev() + 1,
                            row.createdAt(),
                            now);
                    store.updateNoteMetadata(db, row);
                    return new Marked(row, previous, depsChanged);
                });
        NoteRow note = m.note();
        notes.publishChange("note:updated", note, "update");
        List<NoteRow> all = all(workspaceId);
        materializeLinkedCheckboxes(workspaceId, note.id(), all);
        if (m.previous() == null) {
            publishTaskCreated(note, status, note.updatedAt());
        } else if (!m.previous().equals(status)) {
            publishStatusChanged(note, m.previous(), status, now);
            List<NoteRow> after = all(workspaceId);
            publishReadyTasks(workspaceId, after,
                    statusTrigger(note.id(), m.previous(), status));
            if (m.previous().equals("complete") != status.equals("complete")) {
                publishDependentUpdates(note.id(), after);
            }
        } else if (m.dependsOnChanged()) {
            publishReadyTasks(workspaceId, all(workspaceId), reasonTrigger(note.id(), "relations-changed"));
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", note.id());
        result.put("status", status);
        return result;
    }

    private Map<String, Object> setRelations(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        List<String> dependsOn = dedup(optStrArray(p, "dependsOn"));
        List<String> conflictsWith = dedup(optStrArray(p, "conflictsWith"));
        record Rel(NoteRow note, TaskMeta task, boolean changed,
                   boolean depsChanged) {}
        Rel s = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    TaskMeta task = TaskMeta.parse(note.taskJson());
                    if (task == null) {
                        throw SetContentRules.internal("Note is not a task");
                    }
                    validateDeps(note.id(), dependsOn, conflictsWith, store.listNotes(db, workspaceId));
                    boolean depsChanged = dependsOn != null && !task.dependsOn().equals(dependsOn);
                    boolean changed = depsChanged || (conflictsWith != null && !task.conflictsWith().equals(conflictsWith));
                    TaskMeta next = withRelations(task, dependsOn, conflictsWith);
                    if (!changed) {
                        return new Rel(note, next, false, false);
                    }
                    var row = NoteService.withTaskJson(note, next.storedJson());
                    row = new NoteRow(
                            row.id(),
                            row.workspaceId(),
                            row.title(),
                            row.content(),
                            row.contentType(),
                            row.tags(),
                            row.isPinned(),
                            row.isArchived(),
                            row.isDefault(),
                            row.parentId(),
                            row.visibility(),
                            row.taskJson(),
                            row.rev() + 1,
                            row.createdAt(),
                            Ids.now());
                    store.updateNoteMetadata(db, row);
                    return new Rel(row, next, true, depsChanged);
                });
        if (s.changed()) {
            notes.publishChange("note:updated", s.note(), "update");
            if (s.depsChanged()) {
                publishReadyTasks(workspaceId, all(workspaceId),
                        reasonTrigger(s.note().id(), "relations-changed"));
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", s.note().id());
        result.put("dependsOn", s.task().dependsOn());
        result.put("conflictsWith", s.task().conflictsWith());
        return result;
    }

    private Map<String, Object> updateNoteStatus(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String status = requireStr(p, "status");
        Object ev = p.raw().get("expectedVersion");
        Long expected = ev instanceof Long l
                ? l
                : ev instanceof Double d ? (Long) (long) (double) d : null;
        TaskService.parseStatusStrict(status);
        return setNoteStatus(workspaceId, noteId, status, expected);
    }

    /**
     * intentd's {@code set_task_note_status_guarded} without an agent caller:
     * the status write, then (when it changed) {@code task:status-changed},
     * {@code task:ready-tasks-changed}, dependent re-announcements, and
     * linked-checkbox materialization. The returned note keeps its pre-write
     * {@code rev}, as intentd's does.
     */
    Map<String, Object> setNoteStatus(String workspaceId, String noteId, String status,
            Long expected) {
        String now = Ids.now();
        record Updated(NoteRow before, NoteRow wire, String previous) {}
        Updated u = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("not found: note " + noteId));
                    TaskMeta task = TaskMeta.parse(note.taskJson());
                    if (task == null) {
                        throw SetContentRules.internal("Note is not a task. Use markAsTask() first.");
                    }
                    if (expected != null && expected != note.rev()) {
                        throw RpcException.conflict(NoteService.toWire(note));
                    }
                    TaskMeta next = transition(task, status, now);
                    NoteRow wire = new NoteRow(
                            note.id(),
                            note.workspaceId(),
                            note.title(),
                            note.content(),
                            note.contentType(),
                            note.tags(),
                            note.isPinned(),
                            note.isArchived(),
                            note.isDefault(),
                            note.parentId(),
                            note.visibility(),
                            next.storedJson(),
                            note.rev(),
                            note.createdAt(),
                            now);
                    store.updateNoteMetadata(
                            db,
                            new NoteRow(
                                    wire.id(),
                                    wire.workspaceId(),
                                    wire.title(),
                                    wire.content(),
                                    wire.contentType(),
                                    wire.tags(),
                                    wire.isPinned(),
                                    wire.isArchived(),
                                    wire.isDefault(),
                                    wire.parentId(),
                                    wire.visibility(),
                                    wire.taskJson(),
                                    note.rev() + 1,
                                    wire.createdAt(),
                                    wire.updatedAt()));
                    return new Updated(note, wire, task.status());
                });
        List<NoteRow> all = all(workspaceId);
        if (!u.previous().equals(status)) {
            publishStatusChanged(u.wire(), u.previous(), status, now);
            publishReadyTasks(
                    workspaceId,
                    all,
                    statusTrigger(u.wire().id(),
                            u.previous(), status));
            if (u.previous().equals("complete") != status.equals("complete")) {
                publishDependentUpdates(u.wire().id(), all);
            }
        }
        materializeLinkedCheckboxes(workspaceId, u.wire().id(),
                all);
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", u.wire().id());
        result.put("status", status);
        result.put("note", NoteService.toWire(u.wire()));
        return result;
    }

    // ---- checkbox writes ---------------------------------------------------------------------

    /**
     * intentd's {@code redirected_task_status}: the task status a checkbox word
     * on a linked line moves the task to, or null when it already projects
     * that word ({@code todo} reopens only {@code complete} / {@code
     * in_progress}).
     */
    static String redirectedStatus(String word, String current) {
        String next = switch (word) {
            case "done" -> "complete";
            case "in-progress" -> "in_progress";
            default -> current.equals("complete") || current.equals("in_progress")
                    ? "not_started"
                    : null;
        };
        return next == null || next.equals(current)
                ? null
                : next;
    }

    /**
     * {@code note} with new content, the next rev and a fresh {@code
     * updatedAt}.
     */
    private static NoteRow withContent(NoteRow note, String content) {
        return new NoteRow(
                note.id(),
                note.workspaceId(),
                note.title(),
                content,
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
                Ids.now());
    }

    /**
     * intentd's {@code resolve_linked_task}: the metadata of task note {@code
     * id}, or null.
     */
    private TaskMeta linkedTask(Connection db, String workspaceId, String id) throws SQLException {
        return id == null ? null : store.findNote(db, workspaceId, id)
                .map(n -> TaskMeta.parse(n.taskJson()))
                .orElse(null);
    }

    /**
     * {@code task.updateStatus}: set the checkbox of the line(s) matching
     * {@code taskText}. A line that links a task note redirects the write to
     * that task's status, and materialization then rewrites the line. Edge
     * whitespace is kept ({@code LineStable}).
     */
    private Map<String, Object> updateStatus(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String taskText = requireStr(p, "taskText");
        String status = requireStr(p, "status");
        if (taskText.isEmpty()) {
            throw SetContentRules.internal("Task text is required to identify the task");
        }
        String checkbox = CheckboxLines.checkboxFor(status);
        if (checkbox == null) {
            throw SetContentRules.internal("Status must be 'done', 'todo', or 'in-progress'");
        }
        String normalized = SetContentRules.trimUnicode(taskText);
        record Outcome(NoteRow note, String taskId, String taskStatus) {}
        Outcome o = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    String linkedId = CheckboxLines.linkedTaskForText(note.content(), normalized);
                    TaskMeta linked = linkedTask(db, workspaceId, linkedId);
                    if (linked != null) {
                        return new Outcome(note, linkedId, linked.status());
                    }
                    NoteRow next = withContent(note, CheckboxLines.applyStatus(note.content(), normalized, checkbox));
                    store.updateNote(db, next);
                    store.appendNoteVersion(db, next, next.updatedAt(), VersionAuthor.USER);
                    return new Outcome(next, null, null);
                });
        if (o.taskId() != null) {
            String next = redirectedStatus(status, o.taskStatus());
            if (next != null) {
                setNoteStatus(workspaceId, o.taskId(), next, null);
            } else {
                materializeLinkedCheckboxes(workspaceId, o.taskId(), all(workspaceId));
            }
        } else {
            notes.scheduleAttribution(o.note());
            notes.publishChange("note:updated", o.note(), "update");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", o.note().id());
        result.put("taskText", normalized);
        result.put("status", status);
        return result;
    }

    /**
     * {@code task.update}: rewrite checkbox line {@code line} (text and/or
     * status, guarded by {@code expected}). On a line that links a task note
     * the marker projects that task's status: a status word is redirected to
     * the task, and the parent is written only for a text edit or to heal a
     * drifted marker. Read and write share one transaction, so intentd's
     * re-derive loop is not needed.
     */
    private Map<String, Object> update(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        Object lineRaw = p.raw().get("line");
        if (lineRaw == null) {
            throw RpcException.invalidParams("Missing required parameter: line");
        }
        long line = NoteService.intLoose(lineRaw);
        String text = optStr(p, "text");
        String status = optStr(p, "status");
        String expected = optStr(p, "expected");
        if (text == null && status == null) {
            throw SetContentRules.internal("Either text or status (or both) must be provided");
        }
        if (line < 1) {
            throw SetContentRules.internal("Line number must be a positive integer");
        }
        if (status != null && CheckboxLines.checkboxFor(status) == null) {
            throw SetContentRules.internal("Status must be 'todo', 'in-progress', or 'done'");
        }
        record Derived(NoteRow note, LineUpdate update, String taskId,
                       String next, boolean wrote) {}
        Derived d = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    // The link is read from the post-edit line: `text` may retarget it.
                    var postEdit = CheckboxLines.applyLineUpdate(note.content(), line, text, null, expected);
                    String linkedId = CheckboxLines.linkedTaskAtLine(postEdit.content(), line);
                    TaskMeta task = linkedTask(db, workspaceId, linkedId);
                    String next = null;
                    String lineStatus = status;
                    if (task != null) {
                        next = status == null ? null : redirectedStatus(status, task.status());
                        lineStatus = CheckboxLines.statusWordFor(next != null ? next : task.status());
                    }
                    var update = CheckboxLines.applyLineUpdate(note.content(), line, text, lineStatus, expected);
                    boolean write = task == null
                            || text != null
                            || (next == null && !update.content().equals(note.content()));
                    if (!write) {
                        return new Derived(note, update, task == null ? null : linkedId,
                                next, false);
                    }
                    NoteRow written = withContent(note, update.content());
                    store.updateNote(db, written);
                    store.appendNoteVersion(db, written, written.updatedAt(), VersionAuthor.USER);
                    return new Derived(written, update, task == null ? null : linkedId,
                            next, true);
                });
        if (d.wrote()) {
            notes.publishChange("note:updated", d.note(), "update");
        }
        if (d.taskId() != null && d.next() != null) {
            setNoteStatus(workspaceId, d.taskId(), d.next(), null);
        }
        if (d.wrote()) {
            notes.scheduleAttribution(d.note());
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", d.note().id());
        result.put("lineNumber", line);
        result.put("previousText", d.update().previousText());
        result.put("newText", d.update().newText());
        result.put("status", d.update().statusWord());
        return result;
    }

    private Map<String, Object> createPrerequisite(Params p) {
        String workspaceId = requireWorkspace(p);
        String dependentNoteId = requireStr(p, "dependentNoteId");
        String title = requireStr(p, "title");
        String content = optStr(p, "content");
        String status = optStr(p, "status");
        if (content != null) {
            NoteService.rejectNumbered(content);
        }
        if (store.tx(db -> store.findNote(db, workspaceId, dependentNoteId)).isEmpty()) {
            throw SetContentRules.internal("Dependent note not found: " + dependentNoteId);
        }
        String taskStatus = TaskService.parseStatusStrict(status == null ? "not_started" : status);
        NoteRow child = createChildTask(
                workspaceId,
                dependentNoteId,
                title,
                content == null ? "" : content,
                taskStatus,
                null,
                null);
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("prerequisiteNoteId", child.id());
        result.put("dependentNoteId", dependentNoteId);
        result.put("title", child.title());
        return result;
    }

    /**
     * intentd's {@code create_child_task_note}: a task note born under {@code
     * parentId}, with note:created and task:created.
     */
    NoteRow createChildTask(
            String workspaceId,
            String parentId,
            String titleRaw,
            String content,
            String status,
            Long peerOrder,
            String effort) {
        String now = Ids.now();
        TaskMeta fresh = transition(
                new TaskMeta(
                        status,
                        List.of(),
                        List.of(),
                        effort,
                        null,
                        null,
                        null,
                        null,
                        peerOrder,
                        List.of(),
                        List.of(),
                        List.of()),
                status,
                now);
        var note = new NoteRow(
                UUID.randomUUID().toString(),
                workspaceId,
                MarkdownText.stripFormatting(titleRaw),
                content,
                "markdown",
                List.of(),
                false,
                false,
                false,
                parentId,
                "workspace",
                fresh.storedJson(),
                0,
                now,
                now);
        store.tx(db -> {
            store.insertNote(db, note);
            store.appendNoteVersion(db, note, now, VersionAuthor.USER);
            return null;
        });
        notes.publishChange("note:created", note, "create");
        publishTaskCreated(note, status, note.createdAt());
        return note;
    }
}
