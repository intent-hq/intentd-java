package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer.Bindings;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;

/**
 * The daemon side of an agent's {@code workspace_api} frames (intent-acp
 * {@code bindings::dispatch_binding}): routes {@code ns.method} to the
 * services and reshapes results like the Rust bindings. Namespaces not ported
 * yet answer like intentd's unknown method.
 */
final class AgentBindings implements Bindings {
    private final AgentRuntime runtime;
    private final Session session;

    AgentBindings(AgentRuntime runtime, Session session) {
        this.runtime = runtime;
        this.session = session;
    }

    @Override
    public Object dispatch(String method, Object args) {
        Map<?, ?> a = args instanceof Map<?, ?> m ? m : Map.of();
        int dot = method.indexOf('.');
        String ns = dot < 0 ? method : method.substring(0, dot);
        String rest = dot < 0 ? "" : method.substring(dot + 1);
        return switch (ns) {
            case "note" -> note(rest, a);
            case "task" -> task(rest, a);
            case "comment" -> comment(rest, a);
            case "event" -> agentVisible(event(rest, a));
            case "agent" -> {
                Object out = agent(rest, a);
                Object copy = out == null ? null : Json.parse(Json.write(out));
                stripAgentHiddenFields(copy);
                yield copy;
            }
            default -> throw new HostError("host: unknown method `" + method + "`");
        };
    }

    // ---- helpers (bindings/mod.rs) ---------------------------------------------------------------

    /** {@code map_err}: an RPC error as intent_core's Error display. */
    static String errorText(RpcException e) {
        if (e.code() == RpcException.INTERNAL && "Internal error".equals(e.getMessage())) {
            return "internal error: " + e.detail();
        }
        return e.getMessage();
    }

    private Object rpc(String method, Map<String, Object> params) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
    }

    /**
     * A note call: intentd's binding sees the store's {@code NotFound("note
     * {id}")}, rendered "not found: note {id}", where the RPC says "Note not
     * found".
     */
    private Object noteRpc(String method, Map<String, Object> params) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            if (e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"))) {
                throw new HostError("not found: note " + params.get("noteId"));
            }
            throw new HostError(errorText(e));
        }
    }

    static String reqStr(Map<?, ?> a, String key,
                         String message) {
        if (a.get(key) instanceof String s) {
            return s;
        }
        throw new HostError(message != null ? message : key + " is required");
    }

    static String optStr(Map<?, ?> a, String key) {
        return a.get(key) instanceof String s ? s : null;
    }

    static List<String> optVecStr(Map<?, ?> a, String key) {
        if (a.get(key) instanceof List<?> l) {
            var out = new ArrayList<String>();
            for (Object o : l) {
                if (o instanceof String s) {
                    out.add(s);
                }
            }
            return out;
        }
        if (a.get(key) instanceof String s) {
            var out = new ArrayList<String>();
            for (String t : s.split(",", -1)) {
                String tt = SkillService.rustTrim(t);
                if (!tt.isEmpty()) {
                    out.add(tt);
                }
            }
            return out;
        }
        return null;
    }

    static Long reqI64(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                throw new HostError(key + " must be an integer");
            }
        }
        throw new HostError(key + " is required");
    }

    /** {@code markdown_link}. */
    static String markdownLink(String label, String url) {
        var out = new StringBuilder("[");
        label.codePoints().forEach(c -> {
            if (c == '[' || c == ']' || c == '\\') {
                out.append('\\');
            }
            out.appendCodePoint(c);
        });
        return out.append("](")
                  .append(url)
                  .append(')')
                  .toString();
    }

    static String[] noteLinks(String ws, String noteId, String title) {
        String link = "intent://local/" + ws + "/note/" + noteId;
        String label = SkillService.rustTrim(title).isEmpty() ? "Untitled" : title;
        return new String[] {link, markdownLink(label, link)};
    }

    static String[] taskLinks(String ws, String taskNoteId, String text) {
        String link = "intent://local/" + ws + "/task/" + taskNoteId;
        String label = SkillService.rustTrim(text).isEmpty() ? "Untitled" : text;
        return new String[] {link, markdownLink(label, link)};
    }

    private Map<String, Object> wsParams() {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", session.workspaceId);
        return p;
    }

    // ---- ws.note.* (bindings/note.rs) ------------------------------------------------------------

    static final int MAX_MUTATION_ECHO_BYTES = 1024 * 1024;

    @SuppressWarnings("unchecked")
    static Object boundMutationEcho(Object result) {
        if (result instanceof Map<?, ?> m) {
            var obj = (Map<String, Object>) m;
            long echoed = 0;
            for (String k : List.of("oldContent", "newContent")) {
                if (obj.get(k) instanceof String s) {
                    echoed += s.getBytes(StandardCharsets.UTF_8).length;
                }
            }
            if (echoed > MAX_MUTATION_ECHO_BYTES) {
                obj.remove("oldContent");
                obj.remove("newContent");
                obj.put("contentOmitted", true);
            }
        }
        return result;
    }

    private Object note(String method, Map<?, ?> a) {
        return switch (method) {
            case "read" -> noteRead(a);
            case "create" -> noteCreate(a);
            case "list" -> noteList(a);
            case "listTasks" -> noteListTasks(a);
            case "setContent" -> boundMutationEcho(noteSetContent(a));
            case "add" -> boundMutationEcho(noteAdd(a));
            case "edit" -> boundMutationEcho(noteEdit(a));
            case "editLines" -> boundMutationEcho(noteEditLines(a));
            case "updateMetadata" -> noteUpdateMetadata(a);
            case "delete" -> {
                var p = wsParams();
                p.put("noteId", reqStr(a, "id", "Note ID is required"));
                yield noteRpc("note.delete", p);
            }
            default -> throw new HostError("host: unknown method `note." + method + "`");
        };
    }

    static Long optPositiveLine(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        Long parsed = null;
        if (v instanceof Long l) {
            parsed = l;
        } else if (v instanceof String s) {
            try {
                parsed = Long.parseLong(SkillService.rustTrim(s));
            } catch (NumberFormatException e) {
                parsed = null;
            }
        }
        if (parsed == null || parsed < 1) {
            throw new HostError(key + " must be a positive integer");
        }
        return parsed;
    }

    @SuppressWarnings("unchecked")
    private Object noteRead(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        Long start = optPositiveLine(a, "startLine");
        Long max = optPositiveLine(a, "maxLines");
        boolean windowed = start != null || max != null;
        long first = start == null ? 1 : start;
        Map<String, Object> note;
        try {
            note = CallerAgent.runAs(session.id, () -> runtime.notes.fullNote(session.workspaceId, id));
        } catch (IllegalArgumentException e) {
            throw new HostError(e.getMessage());
        } catch (RpcException e) {
            throw new HostError(errorText(e));
        }
        String content = note.get("content") instanceof String c ? c : "";
        String[] lines = content.split("\n", -1);
        int total = content.isEmpty() ? 0 : lines.length;
        var rendered = new StringBuilder();
        String raw;
        long[] page = null;
        if (windowed) {
            if (first > Math.max(total, 1)) {
                throw new HostError("startLine (" + first + ") exceeds total lines in note (" + total + ")");
            }
            long end = first - 1;
            var rawSb = new StringBuilder();
            if (total > 0) {
                long take = max == null ? Long.MAX_VALUE : max;
                long i = 0;
                for (long idx = first - 1;
                     idx < lines.length && i < take;
                     idx++, i++) {
                    long number = idx + 1;
                    if (number > first) {
                        rawSb.append('\n');
                    }
                    rawSb.append(lines[(int) idx]);
                    if (i > 0) {
                        rendered.append('\n');
                    }
                    rendered.append(String.format("%4d | %s", number, lines[(int) idx]));
                    end = number;
                }
            }
            page = new long[] {first, end};
            raw = rawSb.toString();
        } else {
            if (total > 0) {
                for (int i = 0; i < lines.length; i++) {
                    if (i > 0) {
                        rendered.append('\n');
                    }
                    rendered.append(String.format("%4d | %s", i + 1, lines[i]));
                }
            }
            raw = content;
        }
        Map<String, Object> meta = note.get("metadata") instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Map<String, Object> task = meta != null && meta.get("task") instanceof Map<?, ?> t
                ? (Map<String, Object>) t
                : null;
        if (task != null) {
            rendered.append("\n\n--- Task Metadata ---\n");
            rendered.append("Status: ").append(task.get("status"));
            if (task.get("acceptanceCriteria") instanceof List<?> ac && !ac.isEmpty()) {
                rendered.append("\nAcceptance Criteria:\n");
                var items = new ArrayList<String>();
                for (Object c : ac) {
                    items.add("  - " + c);
                }
                rendered.append(String.join("\n", items));
            }
            if (task.get("assignedAgentIds") instanceof List<?> ids && !ids.isEmpty()) {
                var strs = new ArrayList<String>();
                for (Object o : ids) {
                    strs.add(String.valueOf(o));
                }
                rendered.append("\nAssigned Agents: ").append(String.join(", ", strs));
            }
            if (task.get("estimatedEffort") instanceof String e) {
                rendered.append("\nEstimated Effort: ").append(e);
            }
            if (task.get("blockedReason") instanceof String r) {
                rendered.append("\nBlocked Reason: ").append(r);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("id", note.get("id"));
        out.put("title", note.get("title"));
        out.put("tags", note.get("tags"));
        out.put("content", rendered.toString());
        out.put("rawContent", raw);
        out.put("totalLines", (long) total);
        out.put("imageCount", 0L);
        out.put("images", new ArrayList<>());
        if (page != null) {
            out.put("startLine", page[0]);
            out.put("endLine", page[1]);
            out.put("truncated", page[0] > 1 || page[1] < total);
            out.put("rev", note.get("rev"));
            out.put("updatedAt", note.get("updatedAt"));
        }
        if (task != null) {
            out.put("isTask", true);
            out.put("taskStatus", task.get("status"));
            out.put("taskMetadata", task);
            out.put("dependencies", new ArrayList<>());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteCreate(Map<?, ?> a) {
        String title = reqStr(a, "title", "Title and content are required");
        String content = reqStr(a, "content", "Title and content are required");
        var p = wsParams();
        p.put("title", title);
        p.put("content", content);
        List<String> tags = optVecStr(a, "tags");
        if (tags != null) {
            p.put("tags", new ArrayList<Object>(tags));
        }
        String key = optStr(a, "idempotencyKey");
        p.put("idempotencyKey",
                key != null && !SkillService.rustTrim(key).isEmpty()
                        ? key
                        : UUID.randomUUID().toString());
        var r = (Map<String, Object>) rpc("note.create", p);
        Map<String, Object> note = r.get("note") instanceof Map<?, ?> n ? (Map<String, Object>) n : r;
        String noteId = String.valueOf(note.get("id"));
        String noteTitle = note.get("title") instanceof String t ? t : title;
        String[] links = noteLinks(session.workspaceId, noteId, noteTitle);
        var out = new LinkedHashMap<String, Object>();
        out.put("id", noteId);
        out.put("title", noteTitle);
        out.put("tags", note.get("tags"));
        out.put("link", links[0]);
        out.put("markdownLink", links[1]);
        out.put("convertedCount", r.getOrDefault("convertedCount", 0L));
        out.put("createdTaskNoteIds", r.getOrDefault("createdTaskNoteIds", new ArrayList<>()));
        out.put("createdTasks", r.getOrDefault("createdTasks", new ArrayList<>()));
        out.put("warnings", r.getOrDefault("warnings", new ArrayList<>()));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteList(Map<?, ?> a) {
        // intentd's list_notes returns every note; the RPC is paged.
        var notes = new ArrayList<Object>();
        String token = null;
        do {
            var p = wsParams();
            p.put("projection", "slim");
            p.put("limit", 500L);
            if (token != null) {
                p.put("nextToken", token);
            }
            var page = (Map<String, Object>) rpc("note.list", p);
            if (page.get("notes") instanceof List<?> l) {
                notes.addAll(l);
            }
            token = page.get("nextToken") instanceof String t && !t.isEmpty()
                    ? t
                    : null;
        } while (token != null);
        String tag = optStr(a, "tag");
        var out = new ArrayList<Object>();
        for (Object o : notes) {
            var n = (Map<String, Object>) o;
            List<?> tags = n.get("tags") instanceof List<?> t ? t : List.of();
            if (tag != null && !tags.contains(tag)) {
                continue;
            }
            String[] links = noteLinks(session.workspaceId, String.valueOf(n.get("id")),
                    n.get("title") instanceof String t ? t : "");
            var row = new LinkedHashMap<String, Object>();
            row.put("id", n.get("id"));
            row.put("title", n.get("title"));
            row.put("tags", n.get("tags"));
            row.put("createdAt", n.get("createdAt"));
            row.put("updatedAt", n.get("updatedAt"));
            row.put("link", links[0]);
            row.put("markdownLink", links[1]);
            out.add(row);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object noteListTasks(Map<?, ?> a) {
        var p = wsParams();
        p.put("noteId", reqStr(a, "id", "Note ID is required"));
        Object raw = noteRpc("note.listTasks", p);
        List<Object> rows = raw instanceof Map<?, ?> m && m.get("tasks") instanceof List<?> l
                ? (List<Object>) l
                : raw instanceof List<?> l2 ? (List<Object>) l2 : List.of();
        var out = new ArrayList<Object>();
        for (Object o : rows) {
            var row = new LinkedHashMap<String, Object>((Map<String, Object>) o);
            if (row.get("taskNoteId") instanceof String tid && !SkillService.rustTrim(tid).isEmpty()) {
                String[] links = taskLinks(session.workspaceId, tid, row.get("text") instanceof String t ? t : "");
                row.put("link", links[0]);
                row.put("markdownLink", links[1]);
            }
            out.add(row);
        }
        return out;
    }

    private Object noteSetContent(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        if (!(a.get("content") instanceof String content)) {
            throw new HostError("Content is required. Use updateMetadata to change only title/tags.");
        }
        boolean confirm = Boolean.TRUE.equals(a.get("confirmReplacement")) || "true".equals(a.get("confirmReplacement"));
        var p = wsParams();
        p.put("noteId", id);
        p.put("content", content);
        p.put("confirmReplacement", confirm);
        return noteRpc("note.setContent", p);
    }

    private Object noteAdd(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        String content = reqStr(a, "content", "Content is required");
        var p = wsParams();
        p.put("noteId", id);
        p.put("content", content);
        if (optStr(a, "heading") != null) {
            p.put("heading", optStr(a, "heading"));
        }
        if (optStr(a, "position") != null) {
            p.put("position", optStr(a, "position"));
        }
        return noteRpc("note.add", p);
    }

    private Object noteEdit(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        if (!(a.get("old") instanceof String old) || old.isEmpty()) {
            throw new HostError("old is required and cannot be empty");
        }
        if (!(a.get("new") instanceof String nw)) {
            throw new HostError("new is required");
        }
        var p = wsParams();
        p.put("noteId", id);
        p.put("old", old);
        p.put("new", nw);
        return noteRpc("note.edit", p);
    }

    private Object noteEditLines(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        long start;
        long end;
        try {
            start = reqI64(a, "start");
        } catch (HostError e) {
            throw new HostError("start must be a positive integer");
        }
        try {
            end = reqI64(a, "end");
        } catch (HostError e) {
            throw new HostError("end must be a positive integer");
        }
        if (start < 1) {
            throw new HostError("start must be a positive integer");
        }
        if (end < 1) {
            throw new HostError("end must be a positive integer");
        }
        if (start > end) {
            throw new HostError("start cannot be greater than end");
        }
        if (!(a.get("content") instanceof String content)) {
            throw new HostError("content is required");
        }
        var p = wsParams();
        p.put("noteId", id);
        p.put("start", start);
        p.put("end", end);
        p.put("content", content);
        return noteRpc("note.editLines", p);
    }

    private Object noteUpdateMetadata(Map<?, ?> a) {
        String id = reqStr(a, "id", "Note ID is required");
        String title = optStr(a, "title");
        List<String> tags = optVecStr(a, "tags");
        if (title == null && tags == null) {
            throw new HostError("At least one of title or tags must be provided");
        }
        var p = wsParams();
        p.put("noteId", id);
        if (title != null) {
            p.put("title", title);
        }
        if (tags != null) {
            p.put("tags", new ArrayList<Object>(tags));
        }
        return noteRpc("note.updateMetadata", p);
    }

    // ---- ws.task.* (bindings/task.rs) ------------------------------------------------------------

    static final List<String> VALID_TASK_STATUSES = List.of("not_started", "waiting", "discussion_needed", "blocked", "in_progress", "review_required",
            "complete", "cancelled");

    private static String invalidStatus(String status) {
        return "Invalid status: " + status + ". Must be one of: " + String.join(", ", VALID_TASK_STATUSES);
    }

    /** A task RPC: its result is the service result, as in intentd's bindings. */
    private Object taskRpc(String method, Map<String, Object> params) {
        return rpc(method, params);
    }

    private Object task(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "updateStatus" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                p.put("taskText", reqStr(a, "taskText", "Task text is required to identify the task"));
                String status = reqStr(a, "status", "Status must be 'done', 'todo', or 'in-progress'");
                if (!List.of("done", "todo", "in-progress").contains(status)) {
                    throw new HostError("Status must be 'done', 'todo', or 'in-progress'");
                }
                p.put("status", status);
                return taskRpc("task.updateStatus", p);
            }
            case "updateNoteStatus" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String status = reqStr(a, "status", null);
                if (!VALID_TASK_STATUSES.contains(status)) {
                    throw new HostError(invalidStatus(status));
                }
                p.put("status", status);
                return taskRpc("task.updateNoteStatus", p);
            }
            case "update" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                long line;
                try {
                    line = reqI64(a, "line");
                } catch (HostError e) {
                    throw new HostError("Line number is required");
                }
                if (line < 1) {
                    throw new HostError("Line number must be a positive integer");
                }
                String text = optStr(a, "text");
                String status = optStr(a, "status");
                String expected = optStr(a, "expected");
                if (text == null && status == null) {
                    throw new HostError("Either text or status (or both) must be provided");
                }
                if (status != null && !List.of("todo", "in-progress", "done").contains(status)) {
                    throw new HostError("Status must be 'todo', 'in-progress', or 'done'");
                }
                p.put("line", line);
                putOpt(p, "text", text);
                putOpt(p, "status", status);
                putOpt(p, "expected", expected);
                return taskRpc("task.update", p);
            }
            case "getMyTask" -> {
                p.put("taskNoteId", reqStr(a, "taskNoteId", null));
                return taskRpc("task.getMyTask", p);
            }
            case "markAsTask" -> {
                p.put("noteId", reqStr(a, "noteId", null));
                String status = reqStr(a, "status", null);
                if (!VALID_TASK_STATUSES.contains(status)) {
                    throw new HostError(invalidStatus(status));
                }
                p.put("status", status);
                List<String> criteria = optVecStr(a, "acceptanceCriteria");
                p.put("acceptanceCriteria", new ArrayList<Object>(criteria == null ? List.of() : criteria));
                putOpt(p, "effort", optStr(a, "effort"));
                putList(p, "dependsOn", optVecStr(a, "dependsOn"));
                putList(p, "conflictsWith", optVecStr(a, "conflictsWith"));
                return taskRpc("task.markAsTask", p);
            }
            case "setRelations" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                putList(p, "dependsOn", optVecStr(a, "dependsOn"));
                putList(p, "conflictsWith", optVecStr(a, "conflictsWith"));
                return taskRpc("task.setRelations", p);
            }
            case "convertBlocks" -> {
                p.put("noteId", reqStr(a, "noteId", null));
                return taskRpc("task.convertBlocks", p);
            }
            case "createPrerequisite" -> {
                p.put("dependentNoteId", reqStr(a, "dependentNoteId", null));
                p.put("title", reqStr(a, "title", null));
                putOpt(p, "content", optStr(a, "content"));
                putOpt(p, "status", optStr(a, "status"));
                Object raw = taskRpc("task.createPrerequisite", p);
                if (raw instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    var out = new LinkedHashMap<String, Object>((Map<String, Object>) m);
                    String[] links = taskLinks(session.workspaceId, String.valueOf(out.get("prerequisiteNoteId")),
                            out.get("title") instanceof String t ? t : "");
                    out.put("link", links[0]);
                    out.put("markdownLink", links[1]);
                    return out;
                }
                return raw;
            }
            case "assignAgent" -> {
                String noteId = reqStr(a, "noteId", null);
                String agentId = reqStr(a, "agentId", null);
                if (!TaskWriteService.isAgentId(agentId)) {
                    throw new HostError(TaskWriteService.invalidAgentIdMessage(agentId, noteId));
                }
                p.put("noteId", noteId);
                p.put("agentId", agentId);
                if (a.get("force") instanceof Boolean b) {
                    p.put("force", b);
                }
                return taskRpc("task.assignAgent", p);
            }
            default -> throw new HostError("host: unknown method `task." + method + "`");
        }
    }

    private static void putOpt(Map<String, Object> p, String key, String value) {
        if (value != null) {
            p.put(key, value);
        }
    }

    private static void putList(Map<String, Object> p, String key, List<String> value) {
        if (value != null) {
            p.put(key, new ArrayList<Object>(value));
        }
    }

    // ---- ws.comment.* (bindings/comment.rs) ------------------------------------------------------

    private static String nonBlank(Map<?, ?> a, String key,
            String message) {
        String v = reqStr(a, key, message);
        if (SkillService.rustTrim(v).isEmpty()) {
            throw new HostError(message);
        }
        return v;
    }

    private Object comment(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "add" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String text = nonBlank(a, "comment", "Comment text is required and must be non-empty");
                String context = nonBlank(a, "searchContext", "searchContext is required and must be non-empty");
                String target = nonBlank(a, "commentTarget", "commentTarget is required and must be non-empty");
                p.put("searchContext", context);
                p.put("commentTarget", target);
                p.put("comment", text);
                putOpt(p, "type", optStr(a, "type"));
                putOpt(p, "author", optStr(a, "author"));
                putOpt(p, "authorType", optStr(a, "authorType"));
                String key = optStr(a, "idempotencyKey");
                p.put("idempotencyKey",
                        key != null && !SkillService.rustTrim(key).isEmpty()
                                ? key
                                : UUID.randomUUID().toString());
                return rpc("comment.add", p);
            }
            case "list" -> {
                String noteId = reqStr(a, "noteId", "Note ID is required");
                String since = optStr(a, "since");
                String authorType = optStr(a, "authorType");
                String status = optStr(a, "status");
                boolean include = a.get("includeComments") instanceof Boolean b && b;
                if (authorType != null && !authorType.equals("user") && !authorType.equals("agent")) {
                    throw new HostError("Invalid 'authorType': " + authorType + ". Must be 'user' or 'agent'.");
                }
                if (status != null && !List.of("open", "resolved", "pending").contains(status)) {
                    throw new HostError("Invalid 'status': " + status + ". Must be 'open', 'resolved', or 'pending'.");
                }
                try {
                    return CallerAgent.runAs(session.id, () -> runtime.comments.fullList(session.workspaceId, noteId, since, authorType, status, include));
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "getThread" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String thread = optStr(a, "threadId");
                String commentId = optStr(a, "commentId");
                if (thread == null && commentId == null) {
                    throw new HostError("Either threadId or commentId must be provided");
                }
                putOpt(p, "threadId", thread);
                putOpt(p, "commentId", commentId);
                return rpc("comment.getThread", p);
            }
            case "respond" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                String thread = optStr(a, "threadId");
                String commentId = optStr(a, "commentId");
                if (thread == null && commentId == null) {
                    throw new HostError("Either threadId or commentId must be provided");
                }
                String text = nonBlank(a, "comment", "Comment text is required and must be non-empty");
                String kind = optStr(a, "type");
                String original = optStr(a, "suggestionOriginal");
                String proposed = optStr(a, "suggestionProposed");
                if ("suggestion".equals(kind) && (original == null || proposed == null)) {
                    throw new HostError("For type='suggestion', both suggestionOriginal and suggestionProposed are required");
                }
                putOpt(p, "threadId", thread);
                putOpt(p, "commentId", commentId);
                p.put("comment", text);
                putOpt(p, "type", kind);
                putOpt(p, "author", optStr(a, "author"));
                putOpt(p, "authorType", optStr(a, "authorType"));
                putOpt(p, "suggestionOriginal", original);
                putOpt(p, "suggestionProposed", proposed);
                return rpc("comment.respond", p);
            }
            case "delete" -> {
                p.put("noteId", reqStr(a, "noteId", "Note ID is required"));
                p.put("commentId", reqStr(a, "commentId", "Comment ID is required"));
                return rpc("comment.delete", p);
            }
            default -> throw new HostError("host: unknown method `comment." + method + "`");
        }
    }

    // ---- ws.event.* (bindings/event.rs) ----------------------------------------------------------

    static final List<String> AGENT_HIDDEN_FIELDS = List.of("notificationsMuted");

    /**
     * What an agent may see of a result: intent_core's {@code
     * redact_self_queue_events} for the caller, then {@code
     * strip_agent_hidden_fields}. Works on a deep copy.
     */
    Object agentVisible(Object result) {
        Object copy = result == null ? null : Json.parse(Json.write(result));
        redactSelfQueueEvents(copy, session.id);
        stripAgentHiddenFields(copy);
        return copy;
    }

    @SuppressWarnings("unchecked")
    static void redactSelfQueueEvents(Object value, String agentId) {
        if (value instanceof List<?> rows) {
            for (Object row : rows) {
                redactSelfQueueEvents(row, agentId);
            }
            return;
        }
        if (!(value instanceof Map<?, ?> m)) {
            return;
        }
        var obj = (Map<String, Object>) m;
        Object type = obj.get("type") != null ? obj.get("type") : obj.get("eventType");
        boolean queueEvent = type instanceof String t && t.startsWith("agent:queue:");
        Object target = null;
        if (obj.get("data") instanceof Map<?, ?> d && d.get("agentId") instanceof String id) {
            target = id;
        } else if (obj.get("sessionId") instanceof String sid) {
            target = sid;
        } else if (obj.get("actor") instanceof Map<?, ?> actor && actor.get("id") instanceof String aid) {
            target = aid;
        }
        if (queueEvent && agentId.equals(target)) {
            Long count = null;
            if (obj.get("data") instanceof Map<?, ?> d) {
                if (d.get("queueLength") instanceof Long n && n >= 0) {
                    count = n;
                } else {
                    Object q = d.get("queue") != null ? d.get("queue") : d.get("queuedMessages");
                    if (q instanceof List<?> list) {
                        count = (long) list.size();
                    }
                }
            }
            var projected = new LinkedHashMap<String, Object>();
            projected.put("agentId", agentId);
            if (count != null) {
                projected.put("queueLength", count);
            }
            obj.put("data", projected);
            obj.remove("metadata");
            return;
        }
        for (Object child : obj.values()) {
            redactSelfQueueEvents(child, agentId);
        }
    }

    static void stripAgentHiddenFields(Object value) {
        if (value instanceof Map<?, ?> m) {
            for (String key : AGENT_HIDDEN_FIELDS) {
                m.remove(key);
            }
            for (Object child : m.values()) {
                stripAgentHiddenFields(child);
            }
        } else if (value instanceof List<?> l) {
            for (Object child : l) {
                stripAgentHiddenFields(child);
            }
        }
    }

    private Object event(String method, Map<?, ?> a) {
        var p = wsParams();
        Long minutes = a.get("minutesAgo") instanceof Long m ? m : null;
        switch (method) {
            case "agentActivity" -> {
                String agentId = optStr(a, "agentId");
                if (agentId != null) {
                    p.put("actorType", "agent");
                    p.put("actorId", agentId);
                    p.put("minutesAgo",
                            minutes == null || minutes == 0
                                    ? 30L
                                    : minutes);
                    return rpc("event.query", p);
                }
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                return rpc("event.agentActivity", p);
            }
            case "workspaceSummary" -> {
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                return rpc("event.workspaceSummary", p);
            }
            case "query" -> {
                putOpt(p, "eventType", optStr(a, "eventType"));
                putOpt(p, "actorType", optStr(a, "actorType"));
                putOpt(p, "actorId", optStr(a, "actorId"));
                putOpt(p, "path", optStr(a, "path"));
                if (minutes != null) {
                    p.put("minutesAgo", minutes);
                }
                if (a.get("limit") instanceof Long l) {
                    p.put("limit", l);
                }
                if (a.get("paginate") instanceof Boolean b) {
                    p.put("paginate", b);
                }
                putOpt(p, "nextToken", optStr(a, "pageToken"));
                return rpc("event.query", p);
            }
            case "subscribe" -> {
                List<String> types = optVecStr(a, "eventTypes");
                if (types == null || types.isEmpty()) {
                    throw new HostError("eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" " + "or specific types like \"file:changed\". Agent events are not subscribable — use " + "ws.agent.watch(agentId) instead.");
                }
                Boolean excludeSelf = a.get("excludeSelf") instanceof Boolean b ? b : null;
                Long window = a.get("batchWindow") instanceof Long l ? l : null;
                try {
                    return runtime.subscriptions.subscribe(session.workspaceId, session.id, types, excludeSelf, window);
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
            }
            case "unsubscribe" -> {
                String id = reqStr(a, "subscriptionId", "subscriptionId is required");
                if (id.isEmpty()) {
                    throw new HostError("internal error: subscriptionId is required");
                }
                if (!runtime.subscriptions.unsubscribe(id)) {
                    throw new HostError("internal error: Subscription not found");
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("subscriptionId", id);
                return out;
            }
            default -> throw new HostError("host: unknown method `event." + method + "`");
        }
    }

    // ---- ws.agent.* (bindings/agent.rs) ----------------------------------------------------------

    static final String SELF_QUEUE_DELIVERY_MESSAGE = "Your queued messages will be delivered after the current turn. " + "Their contents cannot be read early; queueLength reports the pending count.";
    static final int STATUS_QUEUE_PREVIEW_MAX_CHARS = 200;

    /**
     * An agent RPC: a not-found agent is the store's "not found: agent session
     * {id}".
     */
    private Object agentRpc(String method, Map<String, Object> params, String agentId) {
        try {
            return CallerAgent.runAs(session.id, () -> runtime.router.call(method, params, null));
        } catch (RpcException e) {
            if (e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"))) {
                throw new HostError("not found: agent session " + agentId);
            }
            throw new HostError(errorText(e));
        }
    }

    /** {@code agent_links}. */
    static String[] agentLinks(String ws, String agentId, String name) {
        String link = "intent://local/" + ws + "/agent/" + agentId;
        String label = SkillService.rustTrim(name).isEmpty() ? "Agent" : name;
        return new String[] {link, markdownLink(label, link)};
    }

    /** {@code insert_agent_links}. */
    @SuppressWarnings("unchecked")
    static void insertAgentLinks(String ws, Object row) {
        if (!(row instanceof Map<?, ?> m)) {
            return;
        }
        var obj = (Map<String, Object>) m;
        Map<?, ?> nested = obj.get("agent") instanceof Map<?, ?> n ? n : null;
        Object id = obj.get("agentId") != null
                ? obj.get("agentId")
                : obj.get("id") != null
                        ? obj.get("id")
                        : nested != null ? nested.get("id") : null;
        if (!(id instanceof String agentId) || SkillService.rustTrim(agentId).isEmpty()) {
            return;
        }
        Object name = obj.get("agentName") != null
                ? obj.get("agentName")
                : obj.get("name") != null
                        ? obj.get("name")
                        : nested != null ? nested.get("name") : null;
        String[] links = agentLinks(ws, agentId, name instanceof String s ? s : "");
        obj.put("link", links[0]);
        obj.put("markdownLink", links[1]);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requireActiveTarget(String agentId) {
        var p = wsParams();
        p.put("agentId", agentId);
        var r = (Map<String, Object>) agentRpc("agent.get", p, agentId);
        var agent = (Map<String, Object>) Json.parse(Json.write(r.get("agent")));
        if (agent.get("retiredAt") != null) {
            throw new HostError("agent " + agentId + " is retired");
        }
        return agent;
    }

    /**
     * {@code present_queue}: delivery order, compact entries, renumbered
     * positions.
     */
    @SuppressWarnings("unchecked")
    static List<Object> presentQueue(List<Object> raw) {
        var entries = new ArrayList<Map<String, Object>>();
        for (Object o : raw) {
            entries.add((Map<String, Object>) o);
        }
        entries.sort(Comparator.comparingInt(e -> {
            boolean editing = Boolean.TRUE.equals(e.get("editing"));
            boolean interrupt = Boolean.TRUE.equals(e.get("interruptPriority"));
            return editing ? 2 : interrupt ? 0 : 1;
        }));
        var out = new ArrayList<Object>();
        for (int i = 0; i < entries.size(); i++) {
            var e = entries.get(i);
            var row = new LinkedHashMap<String, Object>();
            for (String k : List.of("id", "content", "queuedAt", "turnId", "author")) {
                if (e.containsKey(k)) {
                    row.put(k, e.get(k));
                }
            }
            row.put("position", (long) i);
            for (String k : List.of("interruptPriority", "editing", "requeuedAfterFailure")) {
                if (Boolean.TRUE.equals(e.get(k))) {
                    row.put(k, true);
                }
            }
            if (e.get("messageMetadata") instanceof Map<?, ?> md && md.get("fromAgentId") instanceof String from) {
                row.put("fromAgentId", from);
                if (md.get("fromAgentName") instanceof String name) {
                    row.put("fromAgentName", name);
                }
            }
            out.add(row);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object[] fetchQueueWithCount(String agentId) {
        var p = wsParams();
        p.put("agentId", agentId);
        var v = (Map<String, Object>) agentRpc("agent.getQueue", p, agentId);
        List<Object> raw = v.get("queue") instanceof List<?> l ? new ArrayList<>((List<Object>) l) : new ArrayList<>();
        long count = v.get("queueLength") instanceof Long n && n >= 0
                ? n
                : raw.size();
        return new Object[] {presentQueue((List<Object>) Json.parse(Json.write(raw))), count};
    }

    static Object truncateEntryContent(Object entry) {
        if (entry instanceof Map<?, ?> m && m.get("content") instanceof String c && c.codePointCount(0, c.length()) > STATUS_QUEUE_PREVIEW_MAX_CHARS) {
            @SuppressWarnings("unchecked")
            var obj = (Map<String, Object>) m;
            obj.put("content", c.substring(0, c.offsetByCodePoints(0, STATUS_QUEUE_PREVIEW_MAX_CHARS)) + "…");
        }
        return entry;
    }

    private static String optStrStrict(Map<?, ?> a, String key) {
        Object v = a.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            return s;
        }
        throw new HostError(key + " must be a string, got: " + Json.write(v));
    }

    @SuppressWarnings("unchecked")
    private Object agent(String method, Map<?, ?> a) {
        switch (method) {
            case "list" -> {
                String scope = optStrStrict(a, "scope");
                if (scope != null && !scope.equals("top-level") && !scope.equals("subagents")) {
                    throw new HostError("invalid scope \"" + scope + "\": valid values are \"top-level\" (agents with no " + "parent) and \"subagents\" (agents with a parent)");
                }
                String parent = optStrStrict(a, "parentAgentId");
                if ("top-level".equals(scope) && parent != null) {
                    throw new HostError("parentAgentId cannot be combined with scope \"top-level\": top-level agents have " + "no parent. Drop one of the two filters (parentAgentId alone already returns only that " + "agent's sub-agents).");
                }
                boolean includeCompleted = a.get("includeCompleted") instanceof Boolean b && b;
                var r = (Map<String, Object>) rpc("agent.list", wsParams());
                var out = new ArrayList<Object>();
                for (Object o : (List<Object>) r.get("agents")) {
                    var row = (Map<String, Object>) o;
                    String status = String.valueOf(row.get("status"));
                    Object rowParent = row.get("parentAgentId");
                    boolean terminal = status.equals("completed") || status.equals("error") || status.equals("deleted");
                    if (terminal && !includeCompleted) {
                        continue;
                    }
                    if ("top-level".equals(scope) && rowParent != null) {
                        continue;
                    }
                    if ("subagents".equals(scope) && rowParent == null) {
                        continue;
                    }
                    if (parent != null && !parent.equals(rowParent)) {
                        continue;
                    }
                    var copy = (Map<String, Object>) Json.parse(Json.write(row));
                    insertAgentLinks(session.workspaceId, copy);
                    out.add(copy);
                }
                return out;
            }
            case "status" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                var out = requireActiveTarget(id);
                Object[] q = fetchQueueWithCount(id);
                boolean self = id.equals(session.id);
                var queue = new ArrayList<Object>();
                if (!self) {
                    for (Object e : (List<Object>) q[0]) {
                        queue.add(truncateEntryContent(e));
                    }
                }
                out.put("queueLength", q[1]);
                out.put("queue", queue);
                if (self) {
                    out.put("queueNotice", SELF_QUEUE_DELIVERY_MESSAGE);
                }
                insertAgentLinks(session.workspaceId, out);
                return out;
            }
            case "getQueue" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                Object[] q = fetchQueueWithCount(id);
                var out = new LinkedHashMap<String, Object>();
                if (id.equals(session.id)) {
                    out.put("ok", false);
                    out.put("refused", true);
                    out.put("agentId", id);
                    out.put("error", SELF_QUEUE_DELIVERY_MESSAGE);
                    out.put("queueLength", q[1]);
                    out.put("queue", new ArrayList<>());
                    return out;
                }
                var queue = (List<Object>) q[0];
                out.put("ok", true);
                out.put("agentId", id);
                out.put("queueLength", (long) queue.size());
                out.put("queue", queue);
                return out;
            }
            case "summary" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                return agentRpc("agent.summary", p, id);
            }
            case "readConversation" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                if (a.get("lastN") instanceof Long n) {
                    p.put("limit", n);
                }
                putOpt(p, "nextToken", optStr(a, "pageToken"));
                p.put("projection", "slim");
                p.put("includeInProgress", true);
                return agentRpc("agent.getConversation", p, id);
            }
            case "getMessageBlock" -> {
                String id = reqStr(a, "agentId", "agentId is required");
                requireActiveTarget(id);
                var p = wsParams();
                p.put("agentId", id);
                p.put("messageId", reqStr(a, "messageId", "messageId is required"));
                p.put("blockId", reqStr(a, "blockId", "blockId is required"));
                Object off = a.get("offset");
                if (off != null) {
                    if (!(off instanceof Long n) || n < 0) {
                        throw new HostError("offset must be a non-negative integer");
                    }
                    p.put("offset", n);
                }
                Object mb = a.get("maxBytes");
                if (mb != null) {
                    if (!(mb instanceof Long n) || n < 1) {
                        throw new HostError("maxBytes must be a positive integer");
                    }
                    p.put("maxBytes", n);
                }
                return agentRpc("agent.getMessageBlock", p, id);
            }
            case "subscribe" -> {
                List<String> types = optVecStr(a, "eventTypes");
                if (types == null || types.isEmpty()) {
                    throw new HostError("eventTypes is required. Specify category wildcards like \"file:*\", \"task:*\" " + "or specific types like \"file:changed\". Agent events are not subscribable — use " + "ws.agent.watch(agentId) instead.");
                }
                Boolean excludeSelf = a.get("excludeSelf") instanceof Boolean b ? b : null;
                Long window = a.get("batchWindow") instanceof Long l ? l : null;
                Map<String, Object> v;
                try {
                    v = runtime.subscriptions.subscribe(session.workspaceId, session.id, types, excludeSelf, window);
                } catch (RpcException e) {
                    throw new HostError(errorText(e));
                }
                v.putIfAbsent("ok", true);
                return v;
            }
            case "unsubscribe" -> {
                String id = reqStr(a, "subscriptionId", "subscriptionId is required");
                if (!runtime.subscriptions.unsubscribe(id)) {
                    throw new HostError("internal error: Subscription not found");
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("ok", true);
                out.put("subscriptionId", id);
                return out;
            }
            default -> throw new HostError("host: unknown method `agent." + method + "`");
        }
    }

    // ---- frame context ---------------------------------------------------------------------------

    @Override
    public boolean callerRetired() {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT retired_at FROM agent_session WHERE id = ?", session.id));
        return !rows.isEmpty() && rows.getFirst().get("retired_at") != null;
    }

    @Override
    public Object setting(String path) {
        return runtime.setting.apply(path);
    }

    @Override
    public String workspacePath() {
        var rows = runtime.store.tx(db -> runtime.store.rows(db, "SELECT path, worktree_path, repository_path FROM workspace WHERE id = ?", session.workspaceId));
        if (rows.isEmpty()) {
            return null;
        }
        for (String col : List.of("path", "worktree_path", "repository_path")) {
            if (rows.getFirst().get(col) instanceof String p && !p.isEmpty()) {
                return p;
            }
        }
        return null;
    }

    @Override
    public boolean plainFolder() {
        var w = runtime.store.tx(db -> runtime.store.findWorkspace(db, session.workspaceId)).orElse(null);
        return w != null && w.flag("plain_folder");
    }
}
