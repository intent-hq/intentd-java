package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.NoteService.Applied;

/**
 * {@code primitive.addReference / addCli / addPatch} (protocol §5.2), ported
 * from intentd's {@code primitive_ops} and {@code append_primitive}: a
 * pretty-printed JSON block in a {@code ```ws-block:<type>} fence appended to
 * the note, stored like {@code note.add} (edges trimmed, user-authored
 * version, {@code note:updated}). Unlike intentd, the write also schedules the
 * line-attribution recompute, as every other content write does. {@code
 * primitive.addAgentAction} needs agents and is not ported yet.
 */
public final class PrimitiveService {
    private static final String CREATED_BY = "agent";

    private final NoteService notes;

    public PrimitiveService(NoteService notes) {
        this.notes = notes;
    }

    public void register(Router router) {
        router.register("primitive.addReference", (p, c) -> addReference(p));
        router.register("primitive.addCli", (p, c) -> addCli(p));
        router.register("primitive.addPatch", (p, c) -> addPatch(p));
        router.register(
                "primitive.addAgentAction",
                (p, c) -> addAgentAction(requireWorkspace(p), requireStr(p, "noteId"), requireStr(p, "agentId"),
                        requireStr(p, "goal"), requireStr(p, "description")));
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

    private static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    private static Map<String, Object> head(String id, String type) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("version", 1L);
        m.put("type", type);
        m.put("createdAt", Ids.now());
        m.put("createdBy", CREATED_BY);
        return m;
    }

    private Map<String, Object> addReference(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String semanticId = requireStr(p, "semanticId");
        String description = requireStr(p, "description");
        String snapshot = optStr(p, "snapshot");
        String id = UUID.randomUUID().toString();
        var m = head(id, "reference");
        var target = new LinkedHashMap<String, Object>();
        target.put("kind", semanticId.contains("#symbol:") ? "symbol" : "file_range");
        target.put("semanticId", semanticId);
        m.put("target", target);
        m.put("description", description);
        if (snapshot != null) {
            var snap = new LinkedHashMap<String, Object>();
            snap.put("code", snapshot);
            snap.put("filePath", semanticId.split("#", -1)[0]);
            snap.put("language", "typescript");
            m.put("snapshot", snap);
        }
        return append(workspaceId, noteId, m, "reference", id);
    }

    private Map<String, Object> addCli(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String command = requireStr(p, "command");
        String description = requireStr(p, "description");
        String cwd = optStr(p, "workingDirectory");
        String id = UUID.randomUUID().toString();
        var m = head(id, "cli");
        m.put("command", command);
        m.put("description", description);
        m.put("cwd",
                cwd == null || cwd.isEmpty()
                        ? "./"
                        : cwd);
        m.put("display", Map.of("showCommandPrefix", "$"));
        return append(workspaceId, noteId, m, "cli", id);
    }

    private Map<String, Object> addPatch(Params p) {
        String workspaceId = requireWorkspace(p);
        String noteId = requireStr(p, "noteId");
        String filePath = requireStr(p, "filePath");
        String diff = requireStr(p, "diff");
        String description = requireStr(p, "description");
        String id = UUID.randomUUID().toString();
        var m = head(id, "patch");
        m.put("description", description);
        var patch = new LinkedHashMap<String, Object>();
        patch.put("filePath", filePath);
        patch.put("diff", diff);
        m.put("patches", List.of(patch));
        return append(workspaceId, noteId, m, "patch", id);
    }

    /**
     * {@code primitive_add_agent_action} (MCP-only): an agent-action block
     * naming an agent, its goal and a description.
     */
    Map<String, Object> addAgentAction(String workspaceId, String noteId, String agentId,
            String goal, String description) {
        String id = UUID.randomUUID().toString();
        var m = head(id, "agent_action");
        m.put("agentId", agentId);
        m.put("goal", goal);
        m.put("description", description);
        m.put("inputs", List.of());
        return append(workspaceId, noteId, m, "agent_action", id);
    }

    /** {@code append_primitive}. */
    private Map<String, Object> append(String workspaceId, String noteId, Map<String, Object> primitive,
            String blockType, String id) {
        String block = "```ws-block:" + blockType + "\n" + Json.writePretty(primitive) + "\n```\n";
        var w = notes.surgicalWrite(workspaceId, noteId, old -> new Applied<>(old + "\n\n" + block, null));
        var result = new LinkedHashMap<String, Object>();
        result.put("ok", true);
        result.put("primitiveId", id);
        result.put("noteId", noteId);
        result.put("content", w.after().content());
        return result;
    }
}
