package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.VersionAuthor;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code workspace.create / get / list}: the minimum needed to scope notes. No
 * worktree or git.
 */
public final class WorkspaceService {
    private final Store store;
    private final EventBus events;

    public WorkspaceService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    public void register(Router router) {
        router.register("workspace.create", (p, c) -> create(p));
        router.register("workspace.get",
                (p, c) ->
                        Map.of("workspace", toWire(require(p.requireString("workspaceId")))));
        router.register("workspace.list", (p, c) -> list(p));
    }

    private Map<String, Object> create(Params p) {
        String title = p.requireString("title").strip();
        if (title.isEmpty()) {
            throw RpcException.invalidParams("title must not be empty");
        }
        List<String> tags = p.optStringList("tags");
        String now = Ids.now();
        WorkspaceRow row = store.tx(
                db -> {
                    String base = p.has("id") ? p.requireString("id") : Ids.slug(title);
                    String id = base;
                    for (int n = 2; store.findWorkspace(db, id).isPresent(); n++) {
                        if (p.has("id")) {
                            throw RpcException.invalidParams("workspace id already exists: " + base);
                        }
                        id = base + "-" + n;
                    }
                    var w = new WorkspaceRow(
                            id,
                            title,
                            p.has("branch") ? p.requireString("branch") : id,
                            "active",
                            null,
                            false,
                            tags == null ? List.of() : tags,
                            now,
                            now);
                    store.insertWorkspace(db, w);
                    var spec = new NoteRow(
                            // intentd's workspace spec has the literal id "spec".
                            "spec",
                            id,
                            "Spec",
                            "",
                            "markdown",
                            List.of("spec"),
                            // intentd's ensure_spec_note seeds the spec pinned.
                            true,
                            false,
                            true,
                            null,
                            "workspace",
                            null,
                            0,
                            now,
                            now);
                    store.insertNote(db, spec);
                    // intentd seeds the spec with its first version (insert_note_with_version_if_absent).
                    store.appendNoteVersion(db, spec, now, VersionAuthor.SYSTEM);
                    return w;
                });
        Map<String, Object> workspace = toWire(row);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", row.id());
        data.put("workspace", workspace);
        events.publish("workspace:created", row.id(), data);
        // ensure_spec_note announces the seeded spec after the workspace.
        var spec = new LinkedHashMap<String, Object>();
        spec.put("noteId", "spec");
        spec.put("title", "Spec");
        spec.put("action", "create");
        events.publish("note:created", row.id(), spec);
        return Map.of("workspace", workspace);
    }

    private Map<String, Object> list(Params p) {
        boolean includeArchived = Boolean.TRUE.equals(p.raw().get("includeArchived"));
        var out = new ArrayList<Object>();
        for (WorkspaceRow w : store.tx(db -> store.listWorkspaces(db, includeArchived))) {
            out.add(toWire(w));
        }
        return Map.of("workspaces", out);
    }

    WorkspaceRow require(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found: " + id));
    }

    static Map<String, Object> toWire(WorkspaceRow w) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", w.id());
        m.put("title", w.title());
        m.put("branch", w.branch());
        m.put("status", w.status());
        m.put("statusMessage", w.statusMessage());
        m.put("archived", w.archived());
        m.put("tags", w.tags());
        m.put("createdAt", w.createdAt());
        m.put("updatedAt", w.updatedAt());
        return m;
    }
}
