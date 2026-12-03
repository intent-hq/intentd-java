package dev.intentapp.intentd.service;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * The agent whose {@code workspace_api} binding is running (intentd's
 * {@code caller_agent_id}). Bound only while an agent binding calls into the
 * services, so the RPC front door keeps its user/system attribution.
 */
final class CallerAgent {
    private static final ScopedValue<String> AGENT = ScopedValue.newInstance();

    private CallerAgent() {}

    static <T> T runAs(String agentId, Supplier<T> body) {
        return ScopedValue.where(AGENT, agentId).call(body::get);
    }

    /** The calling agent's id, or null outside an agent binding. */
    static String id() {
        return AGENT.isBound() ? AGENT.get() : null;
    }

    /** The agent's session name, or null when the session row is missing. */
    static String name(Store store, Connection db, String agentId) throws SQLException {
        var rows = store.rows(db, "SELECT name FROM agent_session WHERE id = ?", agentId);
        return rows.isEmpty() || !(rows.getFirst().get("name") instanceof String n)
                ? null
                : n;
    }

    /**
     * intentd's {@code resolve_note_version_author}: the calling agent (its
     * session name, else its id), or the user.
     */
    static VersionAuthor author(Store store, Connection db) throws SQLException {
        String agent = id();
        if (agent == null) {
            return VersionAuthor.USER;
        }
        String name = name(store, db, agent);
        return new VersionAuthor(agent, name == null ? agent : name, "agent");
    }

    /** The agent event actor ({@code type}, {@code id}, {@code name} when known). */
    static Map<String, Object> actor(String agentId, String name) {
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", agentId);
        if (name != null) {
            actor.put("name", name);
        }
        return actor;
    }
}
