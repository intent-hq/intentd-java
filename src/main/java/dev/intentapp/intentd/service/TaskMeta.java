package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * intentd's {@code TaskMetadata} (a note's {@code metadata.task}), kept in
 * {@code note.task_json}. {@link #toWire} writes the struct's field order with
 * empty fields left out, as serde does, so stored JSON key order never shows on
 * the wire. {@code unmetDependsOn} is computed for reads and never stored
 * ({@link #storedJson}).
 */
record TaskMeta(
        String status,
        List<String> assignedAgentIds,
        List<String> acceptanceCriteria,
        String estimatedEffort,
        String actualEffort,
        String blockedReason,
        String startedAt,
        String completedAt,
        Long peerOrder,
        List<String> dependsOn,
        List<String> conflictsWith,
        List<String> unmetDependsOn) {

    /**
     * intentd's {@code TASK_STATUS_WORDS}, the {@code TaskStatus} snake_case
     * values.
     */
    static final List<String> STATUS_WORDS = List.of("not_started", "waiting", "discussion_needed", "blocked", "in_progress", "review_required",
            "complete", "cancelled");

    static TaskMeta of(String status) {
        return new TaskMeta(
                status,
                List.of(),
                List.of(),
                null,
                null,
                null,
                null,
                null,
                null,
                List.of(),
                List.of(),
                List.of());
    }

    /** Parses {@code task_json}; null when absent. */
    static TaskMeta parse(String taskJson) {
        if (taskJson == null) {
            return null;
        }
        @SuppressWarnings("unchecked")
        var m = (Map<String, Object>) Json.parse(taskJson);
        return new TaskMeta(
                (String) m.get("status"),
                strings(m.get("assignedAgentIds")),
                strings(m.get("acceptanceCriteria")),
                (String) m.get("estimatedEffort"),
                (String) m.get("actualEffort"),
                (String) m.get("blockedReason"),
                (String) m.get("startedAt"),
                (String) m.get("completedAt"),
                m.get("peerOrder") instanceof Long l ? l : null,
                strings(m.get("dependsOn")),
                strings(m.get("conflictsWith")),
                strings(m.get("unmetDependsOn")));
    }

    private static List<String> strings(Object v) {
        if (!(v instanceof List<?> list)) {
            return List.of();
        }
        var out = new ArrayList<String>(list.size());
        for (Object o : list) {
            out.add((String) o);
        }
        return List.copyOf(out);
    }

    /**
     * serde's form of the struct: field order, empty lists and absent options
     * left out.
     */
    Map<String, Object> toWire() {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", status);
        putList(m, "assignedAgentIds", assignedAgentIds);
        putList(m, "acceptanceCriteria", acceptanceCriteria);
        putNonNull(m, "estimatedEffort", estimatedEffort);
        putNonNull(m, "actualEffort", actualEffort);
        putNonNull(m, "blockedReason", blockedReason);
        putNonNull(m, "startedAt", startedAt);
        putNonNull(m, "completedAt", completedAt);
        putNonNull(m, "peerOrder", peerOrder);
        putList(m, "dependsOn", dependsOn);
        putList(m, "conflictsWith", conflictsWith);
        putList(m, "unmetDependsOn", unmetDependsOn);
        return m;
    }

    /**
     * The stored {@code task_json}: no computed {@code unmetDependsOn} (intentd
     * strips it on encode).
     */
    String storedJson() {
        return Json.write(withUnmet(List.of()).toWire());
    }

    TaskMeta withUnmet(List<String> unmet) {
        return new TaskMeta(
                status,
                assignedAgentIds,
                acceptanceCriteria,
                estimatedEffort,
                actualEffort,
                blockedReason,
                startedAt,
                completedAt,
                peerOrder,
                dependsOn,
                conflictsWith,
                List.copyOf(unmet));
    }

    private static void putList(Map<String, Object> m, String key, List<String> v) {
        if (v != null && !v.isEmpty()) {
            m.put(key, v);
        }
    }

    private static void putNonNull(Map<String, Object> m, String key, Object v) {
        if (v != null) {
            m.put(key, v);
        }
    }

    /**
     * intentd's {@code unmet_depends_on_ids}: deps whose task note is not
     * complete (missing counts as unmet).
     */
    List<String> unmet(Map<String, String> statusById) {
        var out = new ArrayList<String>();
        for (String id : dependsOn) {
            if (!"complete".equals(statusById.get(id))) {
                out.add(id);
            }
        }
        return out;
    }
}
