package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabCheckout.Field;
import dev.intentapp.intentd.store.Store;

/**
 * Saved review selections ({@code workspace.repositorySelection.*}, intentd
 * {@code repository_admission/native_selection.rs}): a capture on the
 * original connection snapshots one root's stored choice (never saved,
 * reset, or saved {@code automatic} / {@code explicit-remote}); one save or
 * reset command per capture compares and sets it against that snapshot and
 * settles with a receipt (applied, unchanged or conflict, with the
 * persistence fact); reconcile reads the receipt without writing; release
 * drops the capture. Retirements are announced as {@code
 * workspace.repositorySelection.retired}. Refusals are -32003 "Repository
 * selection unavailable".
 *
 * <p>Port differences: commands settle synchronously, so an attempt is never
 * observed pending; the root incarnation is always 1 (a registered root's
 * re-registration is not tracked).
 */
final class RepositorySelectionService {
    static final long TTL_MS = 300_000;

    private final Store store;
    private final String daemonId = UUID.randomUUID().toString();
    private final Map<Connection, ConnState> conns = new ConcurrentHashMap<>();

    RepositorySelectionService(Store store) {
        this.store = store;
    }

    static RpcException unavailable() {
        return RpcException.forbidden("Repository selection unavailable");
    }

    static final class ConnState {
        final Map<String, Capture> captures = new LinkedHashMap<>();
        long sequence;
        boolean closed;
    }

    static final class Capture {
        final String id = UUID.randomUUID().toString();
        final String workspaceId;
        final String gitRootId;
        final long revision;
        final long generation;
        final Map<String, Object> snapshot;
        final long deadline = System.currentTimeMillis() + TTL_MS;
        String command;
        Map<String, Object> receipt;

        Capture(String workspaceId, String gitRootId, long revision,
                long generation, Map<String, Object> snapshot) {
            this.workspaceId = workspaceId;
            this.gitRootId = gitRootId;
            this.revision = revision;
            this.generation = generation;
            this.snapshot = snapshot;
        }
    }

    void register(Router router) {
        router.register("workspace.repositorySelection.capture", (p, c) -> capture(p, c));
        router.register("workspace.repositorySelection.save", (p, c) -> save(p, c));
        router.register("workspace.repositorySelection.reset", (p, c) -> reset(p, c));
        router.register("workspace.repositorySelection.reconcile", (p, c) -> reconcile(p, c));
        router.register("workspace.repositorySelection.release", (p, c) -> release(p, c));
    }

    // ---- stored selections ------------------------------------------------------------------------

    /** The saved choice of a root for repository context: {@code {mode: ...}}. */
    static Map<String, Object> savedChoice(Store store, String ws, String gitRoot) {
        var r = store.tx(db -> store.rows(db, "SELECT selection FROM repository_selection WHERE workspace_id = ? AND git_root_id = ?", ws,
                gitRoot == null ? "" : gitRoot));
        if (r.isEmpty() || !(r.getFirst().get("selection") instanceof String text) || text.equals("reset")) {
            return Map.of("mode", "automatic");
        }
        @SuppressWarnings("unchecked")
        var saved = (Map<String, Object>) Json.parse(text);
        return saved;
    }

    /** {revision, stored selection} of a root (never saved: revision 1, no row). */
    private Object[] stored(String ws, String gitRoot) {
        var r = store.tx(db -> store.rows(db, "SELECT selection_revision, selection FROM repository_selection WHERE workspace_id = ? AND git_root_id = ?", ws,
                gitRoot == null ? "" : gitRoot));
        if (r.isEmpty()) {
            return new Object[] {1L, null};
        }
        return new Object[] {r.getFirst().get("selection_revision"), r.getFirst().get("selection")};
    }

    static Map<String, Object> storedWire(Object selection) {
        var m = new LinkedHashMap<String, Object>();
        if (selection == null) {
            m.put("kind", "neverSaved");
        } else if (selection.equals("reset")) {
            m.put("kind", "reset");
        } else {
            m.put("kind", "saved");
            m.put("value", Json.parse((String) selection));
        }
        return m;
    }

    static Map<String, Object> snapshot(String ws, String gitRoot, long revision,
            Object selection) {
        var s = new LinkedHashMap<String, Object>();
        s.put("root", RepositoryContextService.rootId(ws, gitRoot));
        s.put("rootIncarnation", "1");
        s.put("selectionRevision", Long.toString(revision));
        s.put("selection", storedWire(selection));
        return s;
    }

    private long generation(String ws) {
        var r = store.tx(db -> store.rows(db, "SELECT (SELECT authorization_generation FROM host_membership_state WHERE id = 1) AS g FROM workspace WHERE id = ?", ws));
        if (r.isEmpty()) {
            throw unavailable();
        }
        return r.getFirst().get("g") instanceof Long l ? l : 0L;
    }

    // ---- capture lifecycle ------------------------------------------------------------------------

    private ConnState state(Connection c) {
        return conns.computeIfAbsent(c,
                k -> {
                    var s = new ConnState();
                    k.onClose(() -> {
                        synchronized (s) {
                            s.closed = true;
                            s.captures.clear();
                        }
                        conns.remove(k);
                    });
                    return s;
                });
    }

    private void retire(Connection c, ConnState s, String id) {
        Map<String, Object> notice = null;
        synchronized (s) {
            if (s.captures.remove(id) != null && !s.closed) {
                s.sequence++;
                notice = new LinkedHashMap<>();
                notice.put("selectionIds", List.of(id));
                notice.put("sequence", Long.toString(s.sequence));
                notice.put("allRetired", false);
                notice.put("terminal", false);
            }
        }
        if (notice != null) {
            var frame = new LinkedHashMap<String, Object>();
            frame.put("jsonrpc", "2.0");
            frame.put("method", "workspace.repositorySelection.retired");
            frame.put("params", notice);
            c.send(Json.write(frame));
        }
    }

    private Object capture(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("gitRootId", 's', false));
        if (c == null) {
            throw unavailable();
        }
        String ws = (String) q.get("workspaceId");
        String gitRoot = (String) q.get("gitRootId");
        long generation = generation(ws);
        if (gitRoot != null && store.tx(db -> store.rows(db, "SELECT 1 FROM workspace_git_root WHERE id = ? AND workspace_id = ?", gitRoot, ws)).isEmpty()) {
            throw unavailable();
        }
        Object[] cur = stored(ws, gitRoot);
        var snap = snapshot(ws, gitRoot, (Long) cur[0], cur[1]);
        var capture = new Capture(ws, gitRoot, (Long) cur[0], generation,
                snap);
        var s = state(c);
        long sequence;
        synchronized (s) {
            if (s.closed) {
                throw unavailable();
            }
            s.captures.put(capture.id, capture);
            sequence = s.sequence;
        }
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(TTL_MS);
            } catch (InterruptedException e) {
                return;
            }
            retire(c, s, capture.id);
        });
        var scope = new LinkedHashMap<String, Object>();
        scope.put("daemonId", daemonId);
        scope.put("authorityScopeId", capture.id);
        scope.put("authorityGeneration", Long.toString(generation));
        var out = new LinkedHashMap<String, Object>();
        out.put("selectionId", capture.id);
        out.put("scope", scope);
        out.put("root", RepositoryContextService.rootId(ws, gitRoot));
        out.put("snapshot", snap);
        out.put("retirementSequence", Long.toString(sequence));
        out.put("expiresAfterMs", TTL_MS);
        return out;
    }

    static Map<String, Object> dto(Map<String, Object> raw, Field... fields) {
        return GitLabCheckout.dto(raw, fields);
    }

    static final Field[] BOUND = {new Field("workspaceId", 's', true), new Field("gitRootId", 's', false), new Field("selectionId", 's', true)};

    private Capture find(Connection c, Map<String, Object> q) {
        var s = c == null ? null : conns.get(c);
        if (s == null) {
            throw unavailable();
        }
        Capture cap;
        synchronized (s) {
            cap = s.captures.get((String) q.get("selectionId"));
        }
        if (cap == null || !cap.workspaceId.equals(q.get("workspaceId")) || !Objects.equals(cap.gitRootId, q.get("gitRootId"))) {
            throw unavailable();
        }
        if (System.currentTimeMillis() >= cap.deadline) {
            retire(c, s, cap.id);
            throw unavailable();
        }
        return cap;
    }

    /**
     * The {@code choice} of a save: {@code automatic} or {@code
     * explicit-remote} with a clean remote name.
     */
    static Map<String, Object> choice(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw RpcException.invalidParams("invalid type: " + GitLabCheckout.serdeKind(raw) + ", expected internally tagged enum RepositorySelectionChoice");
        }
        if (!(m.get("mode") instanceof String mode)) {
            throw RpcException.invalidParams(m.containsKey("mode") ? "invalid type: " + GitLabCheckout.serdeKind(m.get("mode")) + ", expected variant identifier" : "missing field `mode`");
        }
        var out = new LinkedHashMap<String, Object>();
        switch (mode) {
            case "automatic" -> {
                for (Object k : m.keySet()) {
                    if (!k.equals("mode")) {
                        throw RpcException.invalidParams("unknown field `" + k + "`, there are no fields");
                    }
                }
                out.put("mode", "automatic");
            }
            case "explicit-remote" -> {
                for (Object k : m.keySet()) {
                    if (!k.equals("mode") && !k.equals("remoteName")) {
                        throw RpcException.invalidParams("unknown field `" + k + "`, expected `remoteName`");
                    }
                }
                if (!m.containsKey("remoteName")) {
                    throw RpcException.invalidParams("missing field `remoteName`");
                }
                if (!(m.get("remoteName") instanceof String name)) {
                    throw RpcException.invalidParams("invalid type: " + GitLabCheckout.serdeKind(m.get("remoteName")) + ", expected a string");
                }
                out.put("mode", "explicit-remote");
                out.put("remoteName", name);
            }
            default -> throw RpcException.invalidParams("unknown variant `" + mode + "`, expected `automatic` or `explicit-remote`");
        }
        return out;
    }

    private Object save(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("gitRootId", 's', false),
                new Field("selectionId", 's', true), new Field("choice", 'o', true));
        var choice = choice(q.get("choice"));
        if (choice.get("remoteName") instanceof String name
                && (name.isEmpty()
                        || name.getBytes(StandardCharsets.UTF_8).length > 1024
                        || !name.equals(name.strip())
                        || name.codePoints().anyMatch(Character::isISOControl))) {
            throw RpcException.invalidParams("invalid params: Invalid repository remote name");
        }
        return command(c, q, Json.write(choice));
    }

    private Object reset(Params p, Connection c) {
        return command(c, dto(p.raw(), BOUND), "reset");
    }

    /**
     * One command per capture: the first claims and settles it (compare and
     * set against the captured revision); an identical repeat observes the
     * same attempt; a different command is refused.
     */
    private Object command(Connection c, Map<String, Object> q, String value) {
        Capture cap = find(c, q);
        synchronized (cap) {
            if (cap.command != null) {
                if (!cap.command.equals(value)) {
                    throw RpcException.invalidParams("invalid params: Selection command already claimed");
                }
                return attempt(cap);
            }
            cap.command = value;
            if (generation(cap.workspaceId) != cap.generation) {
                cap.receipt = receipt(Map.of("kind", "failed", "code", "authority-unavailable"), Map.of("kind", "notAttempted"));
                return attempt(cap);
            }
            String ws = cap.workspaceId;
            String root = cap.gitRootId == null ? "" : cap.gitRootId;
            Object[] outcome = store.tx(
                    db -> {
                        var r = store.rows(db, "SELECT selection_revision, selection FROM repository_selection WHERE workspace_id = ? AND git_root_id = ?", ws, root);
                        long revision = r.isEmpty() ? 1L : (Long) r.getFirst().get("selection_revision");
                        Object current = r.isEmpty() ? null : r.getFirst().get("selection");
                        if (revision != cap.revision) {
                            return new Object[] {"conflict", revision, current};
                        }
                        if (value.equals(current)) {
                            return new Object[] {"unchanged", revision, current};
                        }
                        long next = revision + 1;
                        store.exec(db, "INSERT INTO repository_selection (workspace_id, git_root_id, selection_revision, selection) VALUES (?,?,?,?) " + "ON CONFLICT(workspace_id, git_root_id) DO UPDATE SET selection_revision = excluded.selection_revision, selection = excluded.selection",
                                ws, root, next, value);
                        return new Object[] {"applied", next, value};
                    });
            var result = new LinkedHashMap<String, Object>();
            result.put("kind", outcome[0]);
            result.put("snapshot", snapshot(ws, cap.gitRootId, (Long) outcome[1], outcome[2]));
            var persistence = new LinkedHashMap<String, Object>();
            if (outcome[0].equals("applied")) {
                persistence.put("kind", "committed");
                persistence.put("selectionRevision", Long.toString((Long) outcome[1]));
            } else {
                persistence.put("kind", "noEffect");
            }
            cap.receipt = receipt(result, persistence);
            return attempt(cap);
        }
    }

    static Map<String, Object> receipt(Map<String, Object> result, Map<String, Object> persistence) {
        var r = new LinkedHashMap<String, Object>();
        r.put("result", result);
        r.put("persistence", persistence);
        return r;
    }

    private static Map<String, Object> attempt(Capture cap) {
        var a = new LinkedHashMap<String, Object>();
        if (cap.receipt == null) {
            a.put("status", "notStarted");
        } else {
            a.put("status", "settled");
            a.put("receipt", cap.receipt);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("selectionId", cap.id);
        out.put("root", RepositoryContextService.rootId(cap.workspaceId, cap.gitRootId));
        out.put("attempt", a);
        return out;
    }

    private Object reconcile(Params p, Connection c) {
        Capture cap = find(c, dto(p.raw(), BOUND));
        synchronized (cap) {
            return attempt(cap);
        }
    }

    private Object release(Params p, Connection c) {
        var q = dto(p.raw(), BOUND);
        if (c == null) {
            throw unavailable();
        }
        var s = state(c);
        Capture old;
        synchronized (s) {
            if (s.closed) {
                throw unavailable();
            }
            old = s.captures.get((String) q.get("selectionId"));
        }
        if (old != null) {
            if (!old.workspaceId.equals(q.get("workspaceId")) || !Objects.equals(old.gitRootId, q.get("gitRootId"))) {
                throw unavailable();
            }
            retire(c, s, old.id);
        }
        return Map.of("released", true);
    }
}
