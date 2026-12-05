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
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.ToIntFunction;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CheckboxLines.LineUpdate;
import dev.intentapp.intentd.service.TaskBlocks.Block;
import dev.intentapp.intentd.service.TaskBlocks.Extracted;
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
        notes.useTaskWrites(this);
    }

    public void register(Router router) {
        router.register("task.markAsTask", (p, c) -> markAsTask(p));
        router.register("task.setRelations", (p, c) -> setRelations(p));
        router.register("task.updateNoteStatus", (p, c) -> updateNoteStatus(p));
        router.register("task.createPrerequisite", (p, c) -> createPrerequisite(p));
        router.register("task.updateStatus", (p, c) -> updateStatus(p));
        router.register("task.update", (p, c) -> update(p));
        router.register("task.convertBlocks", (p, c) -> convertBlocks(p));
        router.register("task.assignAgent", (p, c) -> assignAgent(p));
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
     * complete and no dependency is unmet. Unlike intentd, a task whose parent
     * is not a task note (a child of the spec, or of any plain note) starts
     * the walk too; intentd starts only at {@code parent_id = None}, so such
     * tasks were never ready.
     */
    static List<String> readyTaskIds(List<NoteRow> all) {
        Set<String> taskIds = new HashSet<>();
        for (NoteRow n : all) {
            if (TaskMeta.parse(n.taskJson()) != null) {
                taskIds.add(n.id());
            }
        }
        Map<String, List<NoteRow>> children = new HashMap<>();
        for (NoteRow n : all) {
            TaskMeta t = TaskMeta.parse(n.taskJson());
            if (t != null && !t.status().equals("complete") && !t.status().equals("cancelled")) {
                boolean topLevel = n.parentId() == null || !taskIds.contains(n.parentId());
                children.computeIfAbsent(topLevel ? "\u0000root" : n.parentId(),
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
        String agent = CallerAgent.id();
        if (agent == null) {
            events.publish("task:status-changed", note.workspaceId(), data);
            return;
        }
        // intentd's LC-1 provenance: an agent's change carries agentId and the agent actor.
        data.put("agentId", agent);
        String name = store.tx(db -> CallerAgent.name(store, db, agent));
        events.publishAs("task:status-changed", note.workspaceId(), CallerAgent.actor(agent, name), null,
                data);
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
        boolean hasCriteria = p.raw().get("acceptanceCriteria") != null;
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
                    } else if (existing != null) {
                        // Not intentd: it rebuilds the metadata from the params here, losing the
                        // agents, actual effort, blocked reason, peer order and startedAt.
                        next = new TaskMeta(
                                existing.status(),
                                existing.assignedAgentIds(),
                                hasCriteria ? criteria : existing.acceptanceCriteria(),
                                effort != null ? effort : existing.estimatedEffort(),
                                existing.actualEffort(),
                                existing.blockedReason(),
                                existing.startedAt(),
                                existing.completedAt(),
                                existing.peerOrder(),
                                dependsOn != null ? dependsOn : existing.dependsOn(),
                                conflictsWith != null ? conflictsWith : existing.conflictsWith(),
                                List.of());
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
        return setRelations(workspaceId, noteId, dedup(optStrArray(p, "dependsOn")), dedup(optStrArray(p, "conflictsWith")));
    }

    /**
     * intentd's {@code task_set_relations}: a null list is left as it is; an
     * empty one clears.
     */
    Map<String, Object> setRelations(String workspaceId, String noteId, List<String> dependsOn,
            List<String> conflictsWith) {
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
     * linked-checkbox materialization. The returned note carries the new
     * {@code rev} (intentd returns the pre-write one, a bug: the client's next
     * {@code expectedVersion} would be refused).
     */
    Map<String, Object> setNoteStatus(String workspaceId, String noteId, String status,
            Long expected) {
        String now = Ids.now();
        record Updated(NoteRow before, NoteRow wire, String previous,
                       boolean guarded) {}
        String caller = CallerAgent.id();
        Updated u = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> RpcException.notFound("not found: note " + noteId));
                    TaskMeta task = TaskMeta.parse(note.taskJson());
                    if (task == null) {
                        throw SetContentRules.internal("Note is not a task. Use markAsTask() first.");
                    }
                    if (terminalGuardBlocks(db, task, note.id(), status, caller)) {
                        return new Updated(note, note, task.status(), true);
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
                            note.rev() + 1,
                            note.createdAt(),
                            now);
                    store.updateNoteMetadata(db, wire);
                    return new Updated(note, wire, task.status(), false);
                });
        if (u.guarded()) {
            materializeLinkedCheckboxes(workspaceId, u.wire().id(),
                    all(workspaceId));
            String word = u.previous().equals("cancelled") ? "cancelled" : "complete";
            var result = new LinkedHashMap<String, Object>();
            result.put("ok", true);
            result.put("noteId", u.wire().id());
            result.put("status", u.previous());
            result.put("note", NoteService.toWire(u.wire()));
            result.put("advisory", "Task is " + word + "; a task's own linked agent cannot reopen it. " + "Ask the coordinator or user to reopen the task if more work is needed.");
            return result;
        }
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

    /**
     * intentd's {@code terminal_guard_blocks}: a complete or cancelled task
     * cannot be moved to another status by its own linked agent (an assignee,
     * or the session whose {@code task_note_id} names the task).
     */
    private boolean terminalGuardBlocks(Connection db, TaskMeta task, String noteId,
            String next, String caller)
            throws SQLException {
        if (task.status().equals(next) || !(task.status().equals("complete") || task.status().equals("cancelled"))) {
            return false;
        }
        if (caller == null) {
            return false;
        }
        if (task.assignedAgentIds().contains(caller)) {
            return true;
        }
        var rows = store.rows(db, "SELECT task_note_id FROM agent_session WHERE id = ?", caller);
        return !rows.isEmpty() && noteId.equals(rows.getFirst().get("task_note_id"));
    }

    // ---- task.assignAgent --------------------------------------------------------------------

    /** intentd's {@code is_valid_agent_id}: {@code agent-} plus a hyphenated UUID. */
    static boolean isAgentId(String s) {
        if (!s.startsWith("agent-") || s.length() != 42) {
            return false;
        }
        for (int i = 0; i < 36; i++) {
            char c = s.charAt(6 + i);
            boolean hyphen = i == 8
                    || i == 13
                    || i == 18
                    || i == 23;
            boolean ok = hyphen
                    ? c == '-'
                    : (c >= '0' && c <= '9')
                            || (c >= 'a' && c <= 'f')
                            || (c >= 'A' && c <= 'F');
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    static String invalidAgentIdMessage(String agentId, String noteId) {
        return "Invalid agentId format: \""
                + agentId
                + "\". Agent IDs must be in format \"agent-{uuid}\" "
                + "(e.g., \"agent-b0a8044a-5eac-4b52-8456-15d3b784decb\"). To create a new agent and assign it to "
                + "this task, use create_agent with taskNoteId=\""
                + noteId
                + "\" instead.";
    }

    /**
     * intentd's {@code is_session_fatal_error}: a provider safety block or the
     * deterministic {@code invalidArgument} prompt rejection. The identical-failure
     * streak half of {@code session_poisoned} is {@link #failureStreak}.
     */
    /**
     * The runtime's in-memory identical-failure streak per agent, set by
     * {@link AgentRuntime}; zero until then.
     */
    static volatile ToIntFunction<String> failureStreak = id -> 0;

    static boolean sessionFatal(String stopReason) {
        String lower = stopReason.toLowerCase(Locale.ROOT);
        boolean block = lower.contains("blocked") && lower.contains("for safety reasons");
        boolean rejection = lower.contains("session/prompt failed") && lower.contains("400 bad request") && lower.contains("\"apistatus\":\"invalidargument\"");
        return block || lower.contains("please start a new session") || lower.contains("start a new session to continue") || rejection;
    }

    /**
     * The newest live assignee ({@code scan_assigned_agents().live_session}):
     * a session that exists, is not retired, not deleted and not poisoned.
     */
    static Map<String, Object> liveAssignee(Store store, Connection db, List<String> assigned) throws SQLException {
        for (int i = assigned.size() - 1; i >= 0; i--) {
            var rows = store.rows(db, "SELECT id, name, status, retired_at, stop_reason FROM agent_session WHERE id = ?",
                    assigned.get(i));
            if (rows.isEmpty()) {
                continue;
            }
            var row = rows.getFirst();
            if (row.get("retired_at") != null || "deleted".equals(row.get("status"))) {
                continue;
            }
            if ("error".equals(row.get("status"))
                    && (row.get("stop_reason") instanceof String reason && sessionFatal(reason) || failureStreak.applyAsInt(assigned.get(i)) >= AgentRuntime.POISONED_FAILURE_STREAK_THRESHOLD)) {
                continue;
            }
            return row;
        }
        return null;
    }

    /**
     * {@code task.assignAgent} (intentd's {@code assign_agent}): add the agent
     * to the task's assignees and move a {@code not_started} task to {@code
     * in_progress}. A second live assignee needs {@code force: true}; a
     * retired agent is refused.
     */
    private Map<String, Object> assignAgent(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String agentId = requireStr(p, "agentId");
        boolean force = Boolean.TRUE.equals(p.raw().get("force"));
        if (!isAgentId(agentId)) {
            throw SetContentRules.internal(invalidAgentIdMessage(agentId, noteId));
        }
        String now = Ids.now();
        record Assigned(NoteRow wire, String previous, boolean statusChanged) {}
        Assigned a = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    TaskMeta task = TaskMeta.parse(note.taskJson());
                    if (task == null) {
                        throw SetContentRules.internal("Note " + noteId + " is not a task");
                    }
                    var session = store.rows(db, "SELECT retired_at FROM agent_session WHERE id = ?", agentId);
                    if (!session.isEmpty() && session.getFirst().get("retired_at") != null) {
                        throw RpcException.invalidParams("invalid params: agent " + agentId + " is retired; restore it with agent.restore before assigning");
                    }
                    boolean already = task.assignedAgentIds().contains(agentId);
                    boolean updateStatus = task.status().equals("not_started");
                    if (already && !updateStatus) {
                        return null;
                    }
                    if (!already
                            && !force
                            && !task.status().equals("complete")
                            && !task.status().equals("cancelled")) {
                        var live = liveAssignee(store, db, task.assignedAgentIds());
                        if (live != null) {
                            throw RpcException.invalidParams("invalid params: Task is already being worked by agent "
                                    + live.get("id")
                                    + " (\""
                                    + live.get("name")
                                    + "\"). Use agent.sendToTask or "
                                    + "agent.wakeOrCreate to reach the existing agent, or pass force: true to "
                                    + "intentionally assign a second agent.");
                        }
                    }
                    var ids = new ArrayList<>(task.assignedAgentIds());
                    if (!already) {
                        ids.add(agentId);
                    }
                    TaskMeta next = new TaskMeta(
                            task.status(),
                            ids,
                            task.acceptanceCriteria(),
                            task.estimatedEffort(),
                            task.actualEffort(),
                            task.blockedReason(),
                            task.startedAt(),
                            task.completedAt(),
                            task.peerOrder(),
                            task.dependsOn(),
                            task.conflictsWith(),
                            task.unmetDependsOn());
                    if (updateStatus) {
                        next = transition(next, "in_progress", now);
                    }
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
                            note.rev() + 1,
                            note.createdAt(),
                            now);
                    store.updateNoteMetadata(db, wire);
                    return new Assigned(wire, task.status(), updateStatus);
                });
        if (a != null) {
            notes.publishChange("note:updated", a.wire(), "update");
            List<NoteRow> all = all(workspaceId);
            materializeLinkedCheckboxes(workspaceId, a.wire().id(),
                    all);
            if (a.statusChanged()) {
                publishStatusChanged(a.wire(), a.previous(), "in_progress", now);
                publishReadyTasks(
                        workspaceId,
                        all(workspaceId),
                        statusTrigger(a.wire().id(),
                                a.previous(), "in_progress"));
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("noteId", noteId);
        result.put("agentId", agentId);
        return result;
    }

    // ---- @@@task conversion ------------------------------------------------------------------

    /**
     * A conversion's outcome; {@code note} is the parent as stored after it
     * (null when nothing was converted).
     */
    record Converted(int count, List<String> createdNoteIds, List<Map<String, Object>> createdTasks,
                     List<String> warnings, NoteRow note) {
        static final Converted NONE = new Converted(0, List.of(), List.of(),
                List.of(), null);

        /** The {@code convertedCount} ... {@code warnings} tail of a write result. */
        void putTail(Map<String, Object> result) {
            result.put("convertedCount", count);
            result.put("createdTaskNoteIds", createdNoteIds);
            result.put("createdTasks", createdTasks);
            result.put("warnings", warnings);
        }
    }

    private Map<String, Object> convertBlocks(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        Converted c = convertBlocks(workspaceId, noteId);
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("convertedCount", c.count());
        result.put("createdNoteIds", c.createdNoteIds());
        result.put("createdTasks", c.createdTasks());
        result.put("warnings", c.warnings());
        return result;
    }

    /**
     * intentd's {@code auto_convert_task_blocks_after_write}: after a content
     * write that left a {@code @@@task} block, convert it; never fails the
     * write.
     */
    Converted autoConvert(String workspaceId, String noteId, String content) {
        if (!TaskBlocks.hasBlocks(content)) {
            return Converted.NONE;
        }
        try {
            return convertBlocks(workspaceId, noteId);
        } catch (RuntimeException e) {
            System.err.println("auto-conversion of task blocks in note " + noteId + " failed: " + e.getMessage());
            return Converted.NONE;
        }
    }

    /**
     * intentd's {@code convert_task_blocks_op}: each valid block becomes a child
     * task note (an existing child with the same title is reused) and its
     * fence a linked checkbox; parent and children are stored in one
     * transaction. Then the children's events, header warnings, relation
     * seeding through {@link #setRelations(String, String, List, List)}, and
     * the parent's {@code note:updated}.
     */
    Converted convertBlocks(String workspaceId, String noteId) {
        record Plan(
                NoteRow note,
                List<Block> blocks,
                List<String> warnings,
                List<NoteRow> created,
                List<Map<String, Object>> entries,
                List<String> blockIds,
                boolean wrote) {}
        Plan plan = store.tx(
                db -> {
                    NoteRow note = store.findNote(db, workspaceId, noteId).orElseThrow(() -> SetContentRules.internal("Note not found: " + noteId));
                    var warnings = new ArrayList<String>();
                    if (note.content().isEmpty()) {
                        return new Plan(note, List.of(), warnings, List.of(),
                                List.of(), List.of(), false);
                    }
                    var ex = TaskBlocks.hasBlocks(note.content()) ? TaskBlocks.extract(note.content()) : new Extracted(List.of(), note.content());
                    var byTitle = new HashMap<String, String>();
                    for (NoteRow n : store.listNotes(db, workspaceId)) {
                        if (note.id().equals(n.parentId())) {
                            byTitle.put(SetContentRules.trimUnicode(n.title()).toLowerCase(Locale.ROOT),
                                    n.id());
                        }
                    }
                    String working = ex.contentWithoutBlocks();
                    var created = new ArrayList<NoteRow>();
                    var entries = new ArrayList<Map<String, Object>>();
                    var blockIds = new ArrayList<String>();
                    long peerOrder = 100;
                    for (int i = 0; i < ex.blocks().size(); i++) {
                        Block b = ex.blocks().get(i);
                        String body = b.content().isEmpty() ? "# " + b.title() + "\n\nCreated as a prerequisite task." : "# " + b.title() + "\n\n" + b.content();
                        String normalized = SetContentRules.trimUnicode(b.title()).toLowerCase(Locale.ROOT);
                        String id = byTitle.get(normalized);
                        if (id != null) {
                            if (b.effort() != null) {
                                warnings.add("task block " + b.label() + ": effort= ignored — a task note with this title already exists and its estimate is preserved");
                            }
                        } else {
                            NoteRow child = buildChildTask(workspaceId, note.id(), b.title(), body,
                                    "not_started", peerOrder, b.effort());
                            id = child.id();
                            byTitle.put(normalized, id);
                            created.add(child);
                            var entry = new LinkedHashMap<String, Object>();
                            if (b.key() != null) {
                                entry.put("key", b.key());
                            }
                            entry.put("title", b.title());
                            entry.put("noteId", id);
                            entries.add(entry);
                        }
                        working = working.replace("<!-- task-block-placeholder-" + i + " -->", "- [ ] [" + b.title() + "](intent://local/task/" + id + ")");
                        blockIds.add(id);
                        peerOrder += 100;
                    }
                    if (working.equals(note.content()) && created.isEmpty()) {
                        for (Block b : ex.blocks()) {
                            for (String issue : b.issues()) {
                                warnings.add("task block " + b.label() + ": " + issue);
                            }
                        }
                        return new Plan(note, ex.blocks(), warnings, List.of(),
                                List.of(), List.of(), false);
                    }
                    NoteRow next = withContent(note, CommentService.reanchor(store, db, workspaceId, note.id(), working));
                    store.updateNote(db, next);
                    store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
                    for (NoteRow child : created) {
                        store.insertNote(db, child);
                        store.appendNoteVersion(db, child, child.updatedAt(), CallerAgent.author(store, db));
                    }
                    return new Plan(next, ex.blocks(), warnings, created, entries,
                            blockIds, true);
                });
        if (!plan.wrote()) {
            return new Converted(0, List.of(), List.of(),
                    List.copyOf(plan.warnings()), null);
        }
        var warnings = new ArrayList<>(plan.warnings());
        for (NoteRow child : plan.created()) {
            publishChildCreated(child, "not_started");
        }
        for (Block b : plan.blocks()) {
            for (String issue : b.issues()) {
                warnings.add("task block " + b.label() + ": " + issue);
            }
        }
        seedBlockRelations(workspaceId, plan.blocks(), plan.blockIds(), warnings);
        notes.scheduleAttribution(plan.note());
        notes.publishChange("note:updated", plan.note(), "update");
        NoteRow stored = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElse(plan.note());
        return new Converted(
                plan.created().size(),
                plan.created()
                    .stream()
                    .map(NoteRow::id)
                    .toList(),
                List.copyOf(plan.entries()),
                List.copyOf(warnings),
                stored);
    }

    /**
     * The relation half of {@code convert_task_blocks_op}: each block's {@code
     * dependsOn} / {@code conflictsWith} values resolve to a sibling key, a
     * sibling title, or a task note id; each edge is checked alone and a bad
     * one is skipped with a warning.
     */
    private void seedBlockRelations(String workspaceId, List<Block> blocks, List<String> blockIds,
            List<String> warnings) {
        var idByKey = new HashMap<String, String>();
        var idByTitle = new HashMap<String, String>();
        var ambiguousKeys = new HashSet<String>();
        var ambiguousTitles = new HashSet<String>();
        for (int i = 0; i < blocks.size(); i++) {
            Block b = blocks.get(i);
            if (b.key() != null && idByKey.putIfAbsent(b.key(), blockIds.get(i)) != null) {
                ambiguousKeys.add(b.key());
            }
            String title = SetContentRules.trimUnicode(b.title());
            if (idByTitle.putIfAbsent(title, blockIds.get(i)) != null) {
                ambiguousTitles.add(title);
            }
        }
        for (int i = 0; i < blocks.size(); i++) {
            Block b = blocks.get(i);
            if (b.dependsOn().isEmpty() && b.conflictsWith().isEmpty()) {
                continue;
            }
            String self = blockIds.get(i);
            String label = b.label();
            List<NoteRow> all = all(workspaceId);
            var deps = new ArrayList<String>();
            for (String value : b.dependsOn()) {
                String dep = resolveBlockRelation(value, idByKey, ambiguousKeys, idByTitle, ambiguousTitles, all,
                        "dependsOn", label, warnings);
                if (dep == null) {
                    continue;
                }
                try {
                    validateRelationIds(self, List.of(dep), all, "dependsOn");
                    List<String> cycle = findDependencyCycle(self, List.of(dep), all);
                    if (cycle != null) {
                        throw SetContentRules.internal("dependsOn would create a cycle: " + String.join(" -> ", cycle));
                    }
                    ensureNoTreeRelative(self, List.of(dep), all);
                    deps.add(dep);
                } catch (RpcException e) {
                    warnings.add("task block "
                            + label
                            + ": dependsOn reference \""
                            + value
                            + "\" rejected: "
                            + e.getMessage()
                            + "; edge skipped");
                }
            }
            var conflicts = new ArrayList<String>();
            for (String value : b.conflictsWith()) {
                String conflict = resolveBlockRelation(value, idByKey, ambiguousKeys, idByTitle, ambiguousTitles, all,
                        "conflictsWith", label, warnings);
                if (conflict == null) {
                    continue;
                }
                try {
                    validateRelationIds(self, List.of(conflict), all, "conflictsWith");
                    conflicts.add(conflict);
                } catch (RpcException e) {
                    warnings.add("task block "
                            + label
                            + ": conflictsWith reference \""
                            + value
                            + "\" rejected: "
                            + e.getMessage()
                            + "; edge skipped");
                }
            }
            if (deps.isEmpty() && conflicts.isEmpty()) {
                continue;
            }
            try {
                setRelations(workspaceId, self, deps.isEmpty() ? null : deps,
                        conflicts.isEmpty() ? null : conflicts);
            } catch (RpcException e) {
                warnings.add("task block " + label + ": failed to seed relations: " + e.detail());
            }
        }
    }

    /** intentd's {@code resolve_block_relation_value}. */
    private static String resolveBlockRelation(
            String value,
            Map<String, String> idByKey,
            Set<String> ambiguousKeys,
            Map<String, String> idByTitle,
            Set<String> ambiguousTitles,
            List<NoteRow> all,
            String field,
            String label,
            List<String> warnings) {
        if (ambiguousKeys.contains(value)) {
            warnings.add("task block "
                    + label
                    + ": "
                    + field
                    + " reference \""
                    + value
                    + "\" is ambiguous — multiple sibling blocks declare key="
                    + value
                    + "; edge skipped");
            return null;
        }
        if (idByKey.containsKey(value)) {
            return idByKey.get(value);
        }
        String title = SetContentRules.trimUnicode(value);
        if (ambiguousTitles.contains(title)) {
            warnings.add("task block "
                    + label
                    + ": "
                    + field
                    + " reference \""
                    + value
                    + "\" is ambiguous — multiple sibling blocks share that title; edge skipped");
            return null;
        }
        if (idByTitle.containsKey(title)) {
            return idByTitle.get(title);
        }
        for (NoteRow n : all) {
            if (n.id().equals(value) && n.taskJson() != null) {
                return n.id();
            }
        }
        warnings.add("task block "
                + label
                + ": "
                + field
                + " reference \""
                + value
                + "\" does not match a sibling block key, a sibling block title, or an existing task note id; edge skipped");
        return null;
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
                    NoteRow next = withContent(
                            note,
                            CommentService.reanchor(store, db, workspaceId, note.id(),
                                    CheckboxLines.applyStatus(note.content(), normalized, checkbox)));
                    store.updateNote(db, next);
                    store.appendNoteVersion(db, next, next.updatedAt(), CallerAgent.author(store, db));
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
                    NoteRow written = withContent(
                            note,
                            CommentService.reanchor(store, db, workspaceId, note.id(),
                                    update.content()));
                    store.updateNote(db, written);
                    store.appendNoteVersion(db, written, written.updatedAt(), CallerAgent.author(store, db));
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
        NoteRow note = buildChildTask(workspaceId, parentId, titleRaw, content, status, peerOrder,
                effort);
        store.tx(db -> {
            store.insertNote(db, note);
            store.appendNoteVersion(db, note, note.createdAt(), CallerAgent.author(store, db));
            return null;
        });
        publishChildCreated(note, status);
        return note;
    }

    /**
     * {@code emit_child_task_created}: {@code note:created}, then {@code
     * task:created}.
     */
    private void publishChildCreated(NoteRow note, String status) {
        notes.publishChange("note:created", note, "create");
        publishTaskCreated(note, status, note.createdAt());
    }

    /**
     * intentd's {@code build_child_task_note}: a task note under {@code
     * parentId} at rev 0, not yet stored.
     */
    static NoteRow buildChildTask(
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
        return new NoteRow(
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
    }
}
