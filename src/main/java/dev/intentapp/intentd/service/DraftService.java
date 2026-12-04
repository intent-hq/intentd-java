package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Composer drafts (PROTOCOL §5.16): {@code drafts.get}, {@code drafts.set},
 * {@code drafts.clear}, keyed by (workspace, agent, client). The workspace
 * and agent ids are opaque keys (sentinels allowed). A connection without a
 * client id reads no draft; its first write mints one.
 */
public final class DraftService {
    static final int MAX_ATTACHMENTS_BYTES = 25 * 1024 * 1024;

    private final Store store;
    private final EventBus events;

    public DraftService(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    public void register(Router router) {
        router.register(
                "drafts.get",
                (p, c) -> {
                    var key = key(p.raw());
                    String client = c == null ? null : c.clientId();
                    if (client == null) {
                        return Router.JSON_NULL;
                    }
                    var rows = store.tx(db -> store.rows(db, "SELECT text, updated_at, attachments FROM draft WHERE workspace_id = ? AND agent_id = ? AND client_id = ?", key[0], key[1], client));
                    if (rows.isEmpty()) {
                        return Router.JSON_NULL;
                    }
                    var r = rows.getFirst();
                    var out = new LinkedHashMap<String, Object>();
                    out.put("text", r.get("text"));
                    out.put("updatedAt", r.get("updated_at"));
                    if (r.get("attachments") instanceof String a) {
                        out.put("attachments", Json.parse(a));
                    }
                    return out;
                });
        router.register(
                "drafts.set",
                (p, c) -> {
                    var key = key(p.raw());
                    if (!(p.raw().get("text") instanceof String text)) {
                        throw new RpcException(RpcException.INVALID_PARAMS, "Missing required parameter: text", Map.of("code", "invalid-params"));
                    }
                    Object attachments = validateAttachments(p.raw().get("attachments"));
                    String client = clientFor(c);
                    String updated;
                    if (text.isEmpty() && attachments == null) {
                        store.tx(db -> store.exec(db, "DELETE FROM draft WHERE workspace_id = ? AND agent_id = ? AND client_id = ?", key[0], key[1], client));
                        updated = null;
                    } else {
                        String now = Ids.now();
                        String json = attachments == null ? null : Json.write(attachments);
                        store.tx(db -> store.exec(db, "INSERT INTO draft (workspace_id, agent_id, client_id, text, updated_at, attachments) VALUES (?,?,?,?,?,?) " + "ON CONFLICT(workspace_id, agent_id, client_id) DO UPDATE SET text = excluded.text, updated_at = excluded.updated_at, attachments = excluded.attachments",
                                key[0], key[1], client, text, now, json));
                        updated = now;
                    }
                    publish(key, client, updated != null);
                    var out = new LinkedHashMap<String, Object>();
                    out.put("ok", true);
                    if (updated != null) {
                        out.put("updatedAt", updated);
                    }
                    return out;
                });
        router.register(
                "drafts.clear",
                (p, c) -> {
                    var key = key(p.raw());
                    String client = clientFor(c);
                    store.tx(db -> store.exec(db, "DELETE FROM draft WHERE workspace_id = ? AND agent_id = ? AND client_id = ?", key[0], key[1], client));
                    publish(key, client, false);
                    return new LinkedHashMap<String, Object>(Map.of("ok", true));
                });
    }

    private static String[] key(Map<String, Object> p) {
        if (p.get("workspaceId") instanceof String ws
                && !ws.isEmpty()
                && p.get("agentId") instanceof String agent
                && !agent.isEmpty()) {
            return new String[] {ws, agent};
        }
        throw new RpcException(RpcException.INVALID_PARAMS, "Missing required parameter: workspaceId/agentId",
                Map.of("code", "invalid-params"));
    }

    /**
     * {@code resolve_for_write}: the connection's client id, minted (and
     * recorded) on first use.
     */
    private String clientFor(Connection c) {
        if (c != null && c.clientId() != null) {
            return c.clientId();
        }
        String minted = UUID.randomUUID().toString();
        store.tx(db -> {
            store.touchClient(db, minted, null, Ids.now());
            return null;
        });
        if (c != null) {
            c.setClientId(minted);
        }
        return minted;
    }

    static Object validateAttachments(Object value) {
        if (value == null) {
            return null;
        }
        if (!(value instanceof List<?> items)) {
            throw new RpcException(RpcException.INVALID_PARAMS, "Invalid parameter: attachments must be an array",
                    Map.of("code", "invalid-params"));
        }
        if (items.isEmpty()) {
            return null;
        }
        if (Json.write(value).getBytes(StandardCharsets.UTF_8).length > MAX_ATTACHMENTS_BYTES) {
            throw new RpcException(RpcException.INVALID_PARAMS, "Invalid parameter: attachments exceeds " + MAX_ATTACHMENTS_BYTES + " bytes",
                    Map.of("code", "invalid-params"));
        }
        return value;
    }

    private void publish(String[] key, String client, boolean hasDraft) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", key[0]);
        data.put("agentId", key[1]);
        data.put("clientId", client);
        data.put("hasDraft", hasDraft);
        events.publish("draft:changed", key[0], data);
    }
}
