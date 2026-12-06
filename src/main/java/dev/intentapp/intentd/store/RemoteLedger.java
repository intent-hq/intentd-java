package dev.intentapp.intentd.store;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.LinkedHashMap;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.Ids;

/**
 * A remote agent's state where intentd keeps it: the session's {@code
 * metadata.remotePlacement} ({@code RemotePlacementView}: node, lease, node
 * name, placement, isolation, placement error, base commit, submodules,
 * setup, skills, shared or home checkout, cloud start, last launch machine)
 * and, while the agent runs under a live lease, its {@code remote_agent} row
 * ({@code record_remote_agent}). A cloud agent waiting for its machine has
 * only the placement, with an empty node and lease. Forgetting an agent
 * ({@code finish_final_stop}) drops the row and keeps the placement.
 */
public final class RemoteLedger {
    private RemoteLedger() {}

    private static final String P = "json_extract(s.metadata, '$.remotePlacement.";

    /**
     * The remote agents with Java's column names, read from the placement and
     * the row. Use as {@code FROM AGENTS AS remote_agent}.
     */
    public static final String AGENTS = "(SELECT s.id AS agent_id, s.workspace_id AS workspace_id, "
            + "COALESCE(r.node_id, "
            + P
            + "nodeId'), '') AS node_id, "
            + "COALESCE(r.lease_id, "
            + P
            + "leaseId'), '') AS lease_id, "
            + "COALESCE(r.created_at, s.created_at) AS created_at, "
            + P
            + "baseCommit') AS base_commit, "
            + P
            + "placement') AS placement_json, "
            + "COALESCE("
            + P
            + "effectiveIsolation'), 'pending') AS effective_isolation, "
            + P
            + "placementError') AS placement_error_json, "
            + "NULL AS repo_path, "
            + P
            + "submodules') AS pins_json, "
            + P
            + "setup') AS setup_json, "
            + P
            + "skills') AS skills_json, "
            + "CASE WHEN "
            + P
            + "homeCheckout') IS NOT NULL THEN 'home:' || "
            + P
            + "homeCheckout') ELSE "
            + P
            + "sharedCheckoutOf') END AS checkout_of, "
            + P
            + "cloudStart') AS cloud_json, "
            + P
            + "launchedOn') AS launched_on "
            + "FROM agent_session s LEFT JOIN remote_agent r ON r.agent_id = s.id "
            + "WHERE json_valid(s.metadata) AND json_type(s.metadata, '$.remotePlacement') = 'object' "
            + "AND (r.agent_id IS NOT NULL OR "
            + P
            + "nodeId') = ''))";

    /** Java column → {@code RemotePlacementView} field (JSON-valued unless noted). */
    static String field(String column) {
        return switch (column) {
            case "base_commit" -> "baseCommit";
            case "placement_json" -> "placement";
            case "effective_isolation" -> "effectiveIsolation";
            case "placement_error_json" -> "placementError";
            case "pins_json" -> "submodules";
            case "setup_json" -> "setup";
            case "skills_json" -> "skills";
            case "cloud_json" -> "cloudStart";
            case "launched_on" -> "launchedOn";
            default -> throw new IllegalArgumentException("not a placement column: " + column);
        };
    }

    /**
     * Places an agent: its whole placement view, and its row when it has a
     * live lease ({@code nodeId} not empty).
     */
    public static void place(
            Connection db,
            String agentId,
            String workspaceId,
            String nodeId,
            String leaseId,
            String nodeName,
            String baseCommit,
            String placementJson,
            String pinsJson,
            String checkoutOf,
            String cloudJson,
            String now)
            throws SQLException {
        var view = new LinkedHashMap<String, Object>();
        view.put("nodeId", nodeId == null ? "" : nodeId);
        view.put("leaseId", leaseId == null ? "" : leaseId);
        view.put("nodeName",
                nodeName == null
                        ? (nodeId == null ? "" : nodeId)
                        : nodeName);
        view.put("placement", Json.parse(placementJson));
        view.put("effectiveIsolation", "pending");
        view.put("baseCommit", baseCommit == null ? "" : baseCommit);
        if (pinsJson != null) {
            view.put("submodules", Json.parse(pinsJson));
        }
        if (checkoutOf != null) {
            if (checkoutOf.startsWith("home:")) {
                view.put("homeCheckout", checkoutOf.substring("home:".length()));
            } else {
                view.put("sharedCheckoutOf", checkoutOf);
            }
        }
        if (cloudJson != null) {
            view.put("cloudStart", Json.parse(cloudJson));
        }
        exec(db, "UPDATE agent_session SET metadata = json_set(CASE WHEN json_valid(metadata) THEN metadata ELSE '{}' END, '$.remotePlacement', json(?)) WHERE id = ?",
                Json.write(view), agentId);
        exec(db, "DELETE FROM remote_agent WHERE agent_id = ?", agentId);
        if (nodeId != null && !nodeId.isEmpty()) {
            exec(db, "INSERT INTO remote_agent (agent_id, workspace_id, node_id, lease_id, created_at) VALUES (?, ?, ?, ?, ?)",
                    agentId, workspaceId, nodeId, leaseId, now);
        }
    }

    /** {@link #place} inside a {@code store.tx} lambda, stamped now. */
    public static Object placeTx(
            Connection db,
            String agentId,
            String workspaceId,
            String nodeId,
            String leaseId,
            String nodeName,
            String baseCommit,
            String placementJson,
            String pinsJson,
            String checkoutOf,
            String cloudJson)
            throws SQLException {
        place(
                db,
                agentId,
                workspaceId,
                nodeId,
                leaseId,
                nodeName,
                baseCommit,
                placementJson,
                pinsJson,
                checkoutOf,
                cloudJson,
                Ids.now());
        return null;
    }

    /** Sets (or, with null, removes) one JSON-valued placement field. */
    public static void setJson(Connection db, String agentId, String column,
            String json)
            throws SQLException {
        String path = "$.remotePlacement." + field(column);
        if (json == null) {
            exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, ?) WHERE id = ? AND json_valid(metadata)",
                    path, agentId);
        } else {
            exec(db, "UPDATE agent_session SET metadata = json_set(metadata, ?, json(?)) WHERE id = ? AND json_valid(metadata) " + "AND json_type(metadata, '$.remotePlacement') = 'object'",
                    path, json, agentId);
        }
    }

    /** Sets (or, with null, removes) one string placement field. */
    public static void setText(Connection db, String agentId, String column,
            String value)
            throws SQLException {
        String path = "$.remotePlacement." + field(column);
        if (value == null) {
            exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, ?) WHERE id = ? AND json_valid(metadata)",
                    path, agentId);
        } else {
            exec(db, "UPDATE agent_session SET metadata = json_set(metadata, ?, ?) WHERE id = ? AND json_valid(metadata) " + "AND json_type(metadata, '$.remotePlacement') = 'object'",
                    path, value, agentId);
        }
    }

    /** Sets the shared or home checkout (null clears both). */
    public static void setCheckout(Connection db, String agentId, String checkoutOf) throws SQLException {
        exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, '$.remotePlacement.sharedCheckoutOf', '$.remotePlacement.homeCheckout') " + "WHERE id = ? AND json_valid(metadata)",
                agentId);
        if (checkoutOf != null) {
            boolean home = checkoutOf.startsWith("home:");
            exec(db, "UPDATE agent_session SET metadata = json_set(metadata, ?, ?) WHERE id = ? AND json_valid(metadata) " + "AND json_type(metadata, '$.remotePlacement') = 'object'", home ? "$.remotePlacement.homeCheckout" : "$.remotePlacement.sharedCheckoutOf",
                    home ? checkoutOf.substring("home:".length()) : checkoutOf, agentId);
        }
    }

    /**
     * Binds the agent to a node and lease (or, with an empty node, unbinds
     * it): the placement's node, lease and name, and the row.
     */
    public static void link(
            Connection db,
            String agentId,
            String workspaceId,
            String nodeId,
            String leaseId,
            String nodeName,
            String now)
            throws SQLException {
        String node = nodeId == null ? "" : nodeId;
        exec(
                db,
                "UPDATE agent_session SET metadata = json_set(metadata, '$.remotePlacement.nodeId', ?, '$.remotePlacement.leaseId', ?, " + "'$.remotePlacement.nodeName', ?) WHERE id = ? AND json_valid(metadata) AND json_type(metadata, '$.remotePlacement') = 'object'",
                node,
                leaseId == null ? "" : leaseId,
                nodeName == null ? node : nodeName,
                agentId);
        exec(db, "DELETE FROM remote_agent WHERE agent_id = ?", agentId);
        if (!node.isEmpty()) {
            exec(db, "INSERT INTO remote_agent (agent_id, workspace_id, node_id, lease_id, created_at) VALUES (?, ?, ?, ?, ?)",
                    agentId, workspaceId, node, leaseId, now);
        }
    }

    /** {@code finish_final_stop}: the row goes; the placement stays. */
    public static void forget(Connection db, String agentId) throws SQLException {
        exec(db, "DELETE FROM remote_agent WHERE agent_id = ?", agentId);
    }

    private static void exec(Connection db, String sql, Object... args) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement(sql)) {
            for (int i = 0; i < args.length; i++) {
                ps.setObject(i + 1, args[i]);
            }
            ps.executeUpdate();
        }
    }
}
