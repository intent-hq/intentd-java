package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.event.EventBus.NoteEventHook;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;

/**
 * Narrow committed task projections (PROTOCOL 06-events "Payload-bearing task
 * updates"; intentd events/bus/task_push.rs {@code
 * publish_note_and_task_changes}). Note and task events ({@code note:created},
 * {@code note:updated}, {@code note:deleted}, {@code task:created}, {@code
 * task:status-changed}) carry {@code data.note}, the committed note without
 * its content ({@code metadata} always present, empty for a plain note). When
 * the change can affect the workspace's tasks, the event is followed by {@code
 * task:updated { workspaceId, tasks, removedIds }} (complete changed rows) and,
 * when the statistics changed, {@code workspace:task-stats-changed {
 * workspaceId, taskStats }}, diffed against a per-workspace baseline. Port
 * difference: the baseline is in memory, so the first projection of a
 * workspace after a start lists every task and no statistics change.
 */
public final class TaskPush implements NoteEventHook {
    static final Set<String> TYPES = Set.of("note:created", "note:updated", "note:deleted", "task:created", "task:status-changed");

    private final Store store;
    private final TaskService tasks;
    private final Map<String, Map<String, Object>> baselines = new ConcurrentHashMap<>();

    public TaskPush(Store store, TaskService tasks) {
        this.store = store;
        this.tasks = tasks;
    }

    @Override
    public boolean handles(String type) {
        return TYPES.contains(type);
    }

    @Override
    public void forget(String workspaceId) {
        baselines.remove(workspaceId);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void publish(String type, String workspaceId, Map<String, Object> data,
                        Runnable source, EventBus bus) {
        store.locked(() -> project(type, workspaceId, data, source, bus));
    }

    @SuppressWarnings("unchecked")
    private void project(String type, String workspaceId, Map<String, Object> data,
                         Runnable source, EventBus bus) {
        {
            boolean isTask = false;
            String noteId = data.get("noteId") instanceof String id ? id : null;
            if (!type.equals("note:deleted") && noteId != null) {
                NoteRow row = store.tx(db -> store.findNote(db, workspaceId, noteId)).orElse(null);
                if (row != null) {
                    isTask = row.taskJson() != null;
                    var note = NoteService.toWire(row);
                    NoteReadBounds.swapRemove(note, "content");
                    note.put("metadata",
                            row.taskJson() == null ? new LinkedHashMap<String, Object>() : new LinkedHashMap<String, Object>(Map.of("task", new LinkedHashMap<>(TaskMeta.parse(row.taskJson()).toWire()))));
                    data.put("note", note);
                }
            }
            Map<String, Object> previous = baselines.get(workspaceId);
            Map<String, Object> current = affects(noteId, type, isTask, previous) ? currentTasks(workspaceId) : null;
            if (current != null
                    && noteId != null
                    && data.get("note") instanceof Map<?, ?> note
                    && note.get("metadata") instanceof Map<?, ?> md
                    && md.get("task") instanceof Map<?, ?> task) {
                for (Object o : (List<Object>) current.get("tasks")) {
                    if (o instanceof Map<?, ?> row && noteId.equals(row.get("id"))) {
                        ((Map<String, Object>) task).put("unmetDependsOn", row.get("unmetDependsOn") instanceof List<?> l ? l : List.of());
                    }
                }
            }
            source.run();
            if (current == null) {
                return;
            }
            var oldRows = new HashMap<Object, Object>();
            if (previous != null) {
                for (Object o : (List<Object>) previous.get("tasks")) {
                    if (o instanceof Map<?, ?> row) {
                        oldRows.put(row.get("id"), row);
                    }
                }
            }
            var currentIds = new HashSet<Object>();
            var changed = new ArrayList<Object>();
            for (Object o : (List<Object>) current.get("tasks")) {
                if (o instanceof Map<?, ?> row) {
                    currentIds.add(row.get("id"));
                    if (!Objects.equals(oldRows.get(row.get("id")), row)) {
                        changed.add(row);
                    }
                }
            }
            var removed = new ArrayList<Object>();
            for (Object id : oldRows.keySet()) {
                if (!currentIds.contains(id)) {
                    removed.add(id);
                }
            }
            if (!changed.isEmpty() || !removed.isEmpty()) {
                var upd = new LinkedHashMap<String, Object>();
                upd.put("workspaceId", workspaceId);
                upd.put("tasks", changed);
                upd.put("removedIds", removed);
                bus.publish("task:updated", workspaceId, upd);
            }
            if (previous != null && !Objects.equals(previous.get("stats"), current.get("stats"))) {
                var stats = new LinkedHashMap<String, Object>();
                stats.put("workspaceId", workspaceId);
                stats.put("taskStats", current.get("stats"));
                bus.publish("workspace:task-stats-changed", workspaceId, stats);
            }
            baselines.put(workspaceId, current);
        }
    }

    /**
     * {@code affects_tasks}: a task note, the spec, or a note of the previous
     * projection.
     */
    @SuppressWarnings("unchecked")
    private boolean affects(String noteId, String type, boolean isTask,
                            Map<String, Object> previous) {
        if (isTask || "spec".equals(noteId)) {
            return true;
        }
        if (previous == null || noteId == null) {
            return false;
        }
        for (Object o : (List<Object>) previous.get("tasks")) {
            if (o instanceof Map<?, ?> row
                    && (noteId.equals(row.get("id")) || (type.equals("note:deleted") && noteId.equals(row.get("parentId"))))) {
                return true;
            }
        }
        return false;
    }

    private Map<String, Object> currentTasks(String workspaceId) {
        try {
            return tasks.listAll(new Params(new LinkedHashMap<>(Map.of("workspaceId", workspaceId))));
        } catch (RuntimeException e) {
            return null;
        }
    }
}
