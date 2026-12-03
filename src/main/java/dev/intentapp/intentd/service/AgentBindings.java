package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.js.JsEngine.HostError;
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
