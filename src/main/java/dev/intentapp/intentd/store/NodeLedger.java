package dev.intentapp.intentd.store;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.Ids;

/**
 * intentd's node ledger ({@code execution_node} / {@code node_lease}), kept
 * beside Java's {@code exposed_machine} lease so a remote agent's {@code
 * remote_agent} row satisfies intentd's foreign keys and intentd can read the
 * machine and its lease ({@code record_new_lease} / {@code
 * renew_machine_lease}): a new lease on a machine ends the earlier live one
 * ({@code lost}) and inserts the new one, {@code acquiring}, at {@code
 * generation}.
 */
public final class NodeLedger {
    private NodeLedger() {}

    /**
     * Exposed machines with the facts of their live {@code node_lease} (where
     * intentd keeps them): {@code lease_id}, the link {@code generation}
     * ({@code linkGeneration}) and the delivered-record watermark {@code
     * acked_seq} ({@code ack_seq}). Use as {@code FROM MACHINES AS exposed_machine}.
     */
    public static final String MACHINES = "(SELECT m.*, l.id AS lease_id, COALESCE(json_extract(l.record_json, '$.linkGeneration'), '0') AS generation, " + "COALESCE(l.ack_seq, '0') AS acked_seq FROM exposed_machine m LEFT JOIN node_lease l ON l.node_id = m.id AND l.terminal = 0)";

    /** Sets the live lease's link generation. */
    public static final String SET_GENERATION = "UPDATE node_lease SET record_json = json_set(record_json, '$.linkGeneration', ?) WHERE node_id = ? AND terminal = 0";

    /** Sets the live lease's acknowledged sequence. */
    public static final String SET_ACKED = "UPDATE node_lease SET ack_seq = ?1, record_json = json_set(record_json, '$.ackSeq', ?1) WHERE node_id = ?2 AND terminal = 0";

    /** {@code record_new_lease} for exposed machine {@code machineId}. */
    public static void recordLease(
            Connection db,
            String headId,
            String machineId,
            String name,
            long port,
            String fingerprint,
            String leaseId,
            long generation)
            throws SQLException {
        if (machineId == null
                || machineId.isEmpty()
                || leaseId == null
                || leaseId.isEmpty()) {
            return;
        }
        String now = Ids.now();
        var capacity = new LinkedHashMap<String, Object>();
        capacity.put("maxAgents", 0L);
        capacity.put("reservedAgents", 0L);
        capacity.put("memoryBudgetBytes", 0L);
        capacity.put("usedMemoryBytes", 0L);
        capacity.put("exclusiveReserved", false);
        var record = new LinkedHashMap<String, Object>();
        record.put("id", machineId);
        record.put("headId", headId);
        record.put("nodeIdentity", machineId);
        record.put("name", name == null ? machineId : name);
        record.put("kind", "static");
        record.put("os", "linux");
        record.put("arch", "x86_64");
        record.put("state", "offline");
        record.put("draining", false);
        record.put("capacity", capacity);
        record.put("version", "");
        record.put("endpoint", "wss://localhost:" + port + "/node");
        record.put("certificateSha256", fingerprint);
        record.put("lastSeenAt", null);
        String existingHead = null;
        try (PreparedStatement ps = db.prepareStatement("SELECT head_id FROM execution_node WHERE id = ?")) {
            ps.setString(1, machineId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    existingHead = rs.getString(1);
                }
            }
        }
        if (existingHead == null) {
            exec(db, "INSERT INTO execution_node (id, head_id, node_identity, record_json) VALUES (?, ?, ?, ?)",
                    machineId, headId, machineId, Json.write(record));
        } else {
            exec(db, "UPDATE execution_node SET node_identity = ?, record_json = ? WHERE id = ?",
                    machineId, Json.write(record), machineId);
        }
        try (PreparedStatement ps = db.prepareStatement("SELECT 1 FROM node_lease WHERE id = ?")) {
            ps.setString(1, leaseId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return;
                }
            }
        }
        // end_live_leases: the machine's earlier live lease is lost.
        endLeases(db, machineId);
        var owner = new LinkedHashMap<String, Object>();
        owner.put("headId", headId);
        owner.put("nodeId", machineId);
        owner.put("nodeIdentity", machineId);
        owner.put("leaseId", leaseId);
        owner.put("incarnation", UUID.randomUUID().toString());
        Map<String, Object> lease = new LinkedHashMap<>();
        lease.put("owner", owner);
        lease.put("state", "acquiring");
        lease.put("createdAt", now);
        lease.put("lastSeenAt", null);
        lease.put("ackSeq", "0");
        lease.put("linkGeneration", Long.toString(generation));
        lease.put("releaseRequested", false);
        lease.put("fence", null);
        exec(db, "INSERT INTO node_lease (id, node_id, record_json) VALUES (?, ?, ?)",
                leaseId, machineId, Json.write(lease));
    }

    /**
     * {@code end_live_leases}: every live lease of the machine is {@code lost},
     * fenced now ({@code processes_stopped}).
     */
    public static void endLeases(Connection db, String machineId) throws SQLException {
        exec(db, "UPDATE node_lease SET terminal = 1, record_json = json_set(record_json, '$.state', 'lost', '$.fence', " + "json_object('kind', 'processes_stopped', 'recordedAt', ?)) WHERE node_id = ? AND terminal = 0",
                Ids.now(), machineId);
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
