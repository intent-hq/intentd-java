package dev.intentapp.intentd.store;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The shared-database bridge between intentd-java and intentd.
 * <ul>
 * <li>{@link #OVERLAY}: the tables and columns only intentd-java uses, added
 * after intentd's migrations. All are nullable or defaulted, so intentd's own
 * inserts never miss them, and intentd never reads them.</li>
 * <li>{@link #convertIfNeeded}: a database an older intentd-java created
 * (its own {@code schema_migrations}, no {@code _sqlx_migrations}) is rebuilt
 * once into intentd's schema: a new file gets intentd's migrations and the
 * overlay, every shared column of every shared table is copied over (intentd's
 * triggers fill their derived tables as the rows arrive), and the files are
 * swapped, keeping the old one as {@code <db>.java-legacy}.</li>
 * </ul>
 */
final class LegacyConversion {
    private LegacyConversion() {}

    /** Java-only tables, indexes and columns (idempotent). */
    static final List<String> OVERLAY = List.of("drop home_stop deleted",
    // Columns earlier builds added that intentd keeps elsewhere (home_move's target is its own columns).
    "drop home_move target_json", "drop workspace_home backup_warning");

    /**
     * The remote agent columns earlier intentd-java builds kept on {@code
     * remote_agent}.
     */
    static final List<String> REMOTE_COLUMNS = List.of(
            "base_commit TEXT",
            "placement_json TEXT",
            "effective_isolation TEXT NOT NULL DEFAULT 'pending'",
            "placement_error_json TEXT",
            "repo_path TEXT",
            "pins_json TEXT",
            "setup_json TEXT",
            "skills_json TEXT",
            "checkout_of TEXT",
            "cloud_json TEXT",
            "launched_on TEXT");

    static void overlay(Connection db) throws SQLException {
        // Data an earlier intentd-java kept in its own tables moves into intentd's.
        for (String table : MOVED.keySet()) {
            if (hasTable(db, "main", table)) {
                move(db, "main", table);
                try (Statement st = db.createStatement()) {
                    st.execute("DROP TABLE " + table);
                }
            }
        }
        absorbMachineLeases(db);
        absorbRemoteAgents(db);
        dropRetiredNotePaging(db);
        try (Statement st = db.createStatement()) {
            for (String step : OVERLAY) {
                if (step.startsWith("drop ")) {
                    String[] parts = step.split(" ", 3);
                    if (columns(db, "main", parts[1]).contains(parts[2])) {
                        st.execute("ALTER TABLE " + parts[1] + " DROP COLUMN " + parts[2]);
                    }
                    continue;
                }
                if (!step.startsWith("column ")) {
                    st.execute(step);
                    continue;
                }
                String[] parts = step.split(" ", 4);
                if (!columns(db, "main", parts[1]).contains(parts[2])) {
                    st.execute("ALTER TABLE " + parts[1] + " ADD COLUMN " + parts[2] + " " + parts[3]);
                }
            }
        }
    }

    /**
     * Tables earlier intentd-java builds kept for data intentd stores
     * elsewhere, with the statement that moves their rows ({@code %s} is the
     * schema holding the old table) into intentd's place for it.
     */
    static final Map<String, String> MOVED = new LinkedHashMap<>();

    static {
        // Saved review choices: intentd's repository_selection_state rows (written by its triggers) take the
        // choice for the root's current incarnation.
        MOVED.put("repository_selection", "UPDATE main.repository_selection_state AS s SET selection_revision = s.selection_revision + 1, "
                + "choice_incarnation = s.root_incarnation, "
                + "choice_mode = CASE WHEN o.selection = 'reset' THEN 'reset' "
                + "WHEN json_valid(o.selection) AND o.selection ->> '$.mode' = 'explicit-remote' THEN 'remote' ELSE 'automatic' END, "
                + "remote_name = CASE WHEN o.selection <> 'reset' AND json_valid(o.selection) AND o.selection ->> '$.mode' = 'explicit-remote' "
                + "THEN o.selection ->> '$.remoteName' END, historical_source = NULL, historical_record_id = NULL "
                + "FROM %s.repository_selection AS o "
                + "WHERE o.selection IS NOT NULL AND s.workspace_id = o.workspace_id AND s.root_present = 1 "
                + "AND s.root_kind = CASE WHEN o.git_root_id = '' THEN 'primary' ELSE 'registered' END AND s.root_id = o.git_root_id");
        // Cloud machine entries: the same JSON in intentd's cloud_machine_provider.
        MOVED.put("cloud_provider", "INSERT OR REPLACE INTO main.cloud_machine_provider (id, config_json, updated_at) " + "SELECT id, json, strftime('%%Y-%%m-%%dT%%H:%%M:%%fZ', 'now') FROM %s.cloud_provider ORDER BY rowid");
    }

    static {
        // Desktop control state: intentd keeps the same desktop.v1/ keys in its settings table.
        MOVED.put("desktop_state", "INSERT OR REPLACE INTO main.settings (key, value) " + "SELECT key, value FROM %s.desktop_state WHERE key GLOB 'desktop.v1/*' ORDER BY rowid");
    }

    static void move(Connection db, String schema, String table) throws SQLException {
        try (Statement st = db.createStatement()) {
            st.executeUpdate(MOVED.get(table).formatted(schema));
        }
    }

    /**
     * Earlier intentd-java builds kept a machine's lease id, link generation
     * and acknowledged sequence in {@code exposed_machine} columns; intentd
     * keeps them in the machine's live {@code node_lease}. The values move
     * there (the node and lease are recorded when missing) and the columns go.
     */
    static void absorbMachineLeases(Connection db) throws SQLException {
        if (!hasTable(db, "main", "exposed_machine") || !columns(db, "main", "exposed_machine").contains("lease_id")) {
            return;
        }
        String head = null;
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT value FROM settings WHERE key = 'executor.daemonId'")) {
            if (rs.next()) {
                String raw = rs.getString(1);
                head = raw != null && raw.length() > 2 && raw.startsWith("\"")
                        ? raw.substring(1, raw.length() - 1)
                        : raw;
            }
        }
        var rows = new ArrayList<Object[]>();
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, name, port, fingerprint, lease_id, generation, acked_seq FROM exposed_machine WHERE lease_id IS NOT NULL")) {
            while (rs.next()) {
                rows.add(
                        new Object[] {
                            rs.getString(1),
                            rs.getString(2),
                            rs.getLong(3),
                            rs.getString(4),
                            rs.getString(5),
                            rs.getString(6),
                            rs.getString(7)
                        });
            }
        }
        for (Object[] r : rows) {
            long generation;
            try {
                generation = Long.parseLong((String) r[5]);
            } catch (NumberFormatException e) {
                generation = 0;
            }
            NodeLedger.recordLease(
                    db,
                    head == null ? "" : head,
                    (String) r[0],
                    (String) r[1],
                    (Long) r[2],
                    (String) r[3],
                    (String) r[4],
                    generation);
            try (var ps = db.prepareStatement("UPDATE node_lease SET ack_seq = ?1, record_json = json_set(record_json, '$.ackSeq', ?1, '$.linkGeneration', ?2) " + "WHERE id = ?3 AND terminal = 0")) {
                ps.setString(1,
                        r[6] == null ? "0" : (String) r[6]);
                ps.setString(2, Long.toString(generation));
                ps.setString(3, (String) r[4]);
                ps.executeUpdate();
            }
        }
        try (Statement st = db.createStatement()) {
            for (String column : List.of("lease_id", "generation", "acked_seq")) {
                if (columns(db, "main", "exposed_machine").contains(column)) {
                    st.execute("ALTER TABLE exposed_machine DROP COLUMN " + column);
                }
            }
        }
    }

    /**
     * Earlier intentd-java builds kept a remote agent's placement in extra
     * {@code remote_agent} columns and stored a waiting cloud agent with an
     * empty node and lease (placeholder node and lease rows). intentd keeps
     * the placement in the session's {@code metadata.remotePlacement} and a
     * row only under a live lease: the values move, unbound rows and the
     * placeholders go, and the columns are dropped.
     */
    static void absorbRemoteAgents(Connection db) throws SQLException {
        if (!hasTable(db, "main", "remote_agent") || !columns(db, "main", "remote_agent").contains("placement_json")) {
            return;
        }
        String p = "'$.remotePlacement'";
        try (Statement st = db.createStatement()) {
            st.executeUpdate("UPDATE agent_session AS s SET metadata = json_set(CASE WHEN json_valid(s.metadata) THEN s.metadata ELSE '{}' END, "
                    + p
                    + ", "
                    + "json_patch(json_object('nodeId', r.node_id, 'leaseId', r.lease_id, 'nodeName', COALESCE((SELECT name FROM exposed_machine WHERE id = r.node_id), r.node_id), "
                    + "'placement', json(COALESCE(r.placement_json, '{}')), 'effectiveIsolation', COALESCE(r.effective_isolation, 'pending'), 'baseCommit', COALESCE(r.base_commit, '')), "
                    + "json_object("
                    + "'placementError', CASE WHEN r.placement_error_json IS NOT NULL THEN json(r.placement_error_json) END, "
                    + "'submodules', CASE WHEN r.pins_json IS NOT NULL THEN json(r.pins_json) END, "
                    + "'setup', CASE WHEN r.setup_json IS NOT NULL THEN json(r.setup_json) END, "
                    + "'skills', CASE WHEN r.skills_json IS NOT NULL THEN json(r.skills_json) END, "
                    + "'homeCheckout', CASE WHEN r.checkout_of LIKE 'home:%' THEN substr(r.checkout_of, 6) END, "
                    + "'sharedCheckoutOf', CASE WHEN r.checkout_of IS NOT NULL AND r.checkout_of NOT LIKE 'home:%' THEN r.checkout_of END, "
                    + "'cloudStart', CASE WHEN r.cloud_json IS NOT NULL THEN json(r.cloud_json) END, "
                    + "'launchedOn', r.launched_on))) "
                    + "FROM remote_agent AS r WHERE r.agent_id = s.id");
            // json_patch with a null member removes it: the optional fields absent in the column stay absent.
            st.executeUpdate("DELETE FROM remote_agent WHERE node_id = '' OR lease_id = ''");
            for (String c : REMOTE_COLUMNS) {
                String name = c.substring(0, c.indexOf(' '));
                if (columns(db, "main", "remote_agent").contains(name)) {
                    st.execute("ALTER TABLE remote_agent DROP COLUMN " + name);
                }
            }
            st.executeUpdate("DELETE FROM node_lease WHERE id = '' AND NOT EXISTS (SELECT 1 FROM remote_agent WHERE lease_id = '')");
            st.executeUpdate("DELETE FROM execution_node WHERE id = '' AND NOT EXISTS (SELECT 1 FROM node_lease WHERE node_id = '')");
        }
    }

    /**
     * {@code note_paging_cleanup}: the retired note paging index (migration
     * 0164 leaves {@code note_page_entry} and {@code note_page_head}) is
     * emptied in batches and dropped; nothing reads or writes it.
     */
    static void dropRetiredNotePaging(Connection db) throws SQLException {
        for (String table : List.of("note_page_entry", "note_page_head")) {
            if (!hasTable(db, "main", table)) {
                continue;
            }
            try (Statement st = db.createStatement()) {
                while (st.executeUpdate("DELETE FROM " + table + " WHERE rowid IN (SELECT rowid FROM " + table + " LIMIT 5000)") > 0) {
                    // Short batches, as intentd's cleanup.
                }
                st.execute("DROP TABLE " + table);
            }
        }
    }

    private static boolean hasTable(Connection db, String schema, String table) throws SQLException {
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1 FROM " + schema + ".sqlite_master WHERE type = 'table' AND name = '" + table + "'")) {
            return rs.next();
        }
    }

    private static Set<String> columns(Connection db, String schema, String table) throws SQLException {
        var out = new LinkedHashSet<String>();
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("PRAGMA " + schema + ".table_info(\"" + table + "\")")) {
            while (rs.next()) {
                out.add(rs.getString("name"));
            }
        }
        return out;
    }

    /**
     * Rebuilds a database an older intentd-java made into intentd's schema,
     * once. A fresh file, or one that already has {@code _sqlx_migrations}, is
     * left as is.
     */
    static void convertIfNeeded(Path file) throws SQLException {
        if (!Files.exists(file)) {
            return;
        }
        try {
            if (Files.size(file) == 0) {
                return;
            }
        } catch (IOException e) {
            return;
        }
        String url = "jdbc:sqlite:" + file.toAbsolutePath();
        try (Connection old = DriverManager.getConnection(url)) {
            if (!hasTable(old, "main", "schema_migrations") || SqlxMigrations.present(old)) {
                return;
            }
            // Bring the old file to the newest Java schema first, so every column it can hold is present.
            Store.migrateLegacy(old);
            try (Statement st = old.createStatement()) {
                st.execute("PRAGMA wal_checkpoint(TRUNCATE)");
            }
        }
        Path next = file.resolveSibling(file.getFileName() + ".converting");
        Path backup = file.resolveSibling(file.getFileName() + ".java-legacy");
        try {
            Files.deleteIfExists(next);
            Files.deleteIfExists(Path.of(next + "-wal"));
            Files.deleteIfExists(Path.of(next + "-shm"));
        } catch (IOException e) {
            throw new SQLException("cannot prepare the database conversion: " + e.getMessage(), e);
        }
        int copied = 0;
        try (Connection db = DriverManager.getConnection("jdbc:sqlite:" + next.toAbsolutePath())) {
            try (Statement st = db.createStatement()) {
                st.execute("PRAGMA auto_vacuum=INCREMENTAL");
                st.execute("PRAGMA foreign_keys=ON");
            }
            SqlxMigrations.run(db);
            overlay(db);
            try (Statement st = db.createStatement()) {
                st.execute("PRAGMA foreign_keys=OFF");
                st.execute("ATTACH DATABASE '" + file.toAbsolutePath()
                        .toString()
                        .replace("'", "''")
                        + "' AS old");
            }
            var tables = new ArrayList<String>();
            var skip = new LinkedHashSet<String>();
            try (Statement st = db.createStatement();
                 ResultSet rs = st.executeQuery("SELECT name, sql FROM main.sqlite_master WHERE type = 'table' ORDER BY rowid")) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String sql = rs.getString(2);
                    if (sql != null && sql.toUpperCase().startsWith("CREATE VIRTUAL TABLE")) {
                        // A full-text index and its shadow tables are filled by triggers.
                        skip.add(name);
                        continue;
                    }
                    tables.add(name);
                }
            }
            // Placement facts an older build kept on remote_agent are copied too, then moved into the metadata.
            if (hasTable(db, "old", "remote_agent") && columns(db, "old", "remote_agent").contains("placement_json")) {
                try (Statement st = db.createStatement()) {
                    for (String c : REMOTE_COLUMNS) {
                        st.execute("ALTER TABLE main.remote_agent ADD COLUMN " + c);
                    }
                }
            }
            // Lease facts an older build kept on exposed_machine are copied too, then moved into node_lease.
            if (hasTable(db, "old", "exposed_machine") && columns(db, "old", "exposed_machine").contains("lease_id")) {
                try (Statement st = db.createStatement()) {
                    st.execute("ALTER TABLE main.exposed_machine ADD COLUMN lease_id TEXT");
                    st.execute("ALTER TABLE main.exposed_machine ADD COLUMN generation TEXT NOT NULL DEFAULT '0'");
                    st.execute("ALTER TABLE main.exposed_machine ADD COLUMN acked_seq TEXT NOT NULL DEFAULT '0'");
                }
            }
            db.setAutoCommit(false);
            try (Statement st = db.createStatement()) {
                // Java once kept clients in its own client_identity table; intentd's is client.
                if (hasTable(db, "old", "client_identity")) {
                    copied += st.executeUpdate("INSERT OR REPLACE INTO main.client (id, name, capabilities, first_seen, last_seen, hostname, pretty_hostname, device_kind, last_hello_at) " + "SELECT client_id, name, COALESCE(capabilities, '{}'), first_seen, last_seen, hostname, pretty_hostname, device_kind, last_hello_at FROM old.client_identity");
                }
                for (String t : tables) {
                    if (t.startsWith("sqlite_")
                            || t.equals("_sqlx_migrations")
                            || skip.stream().anyMatch(v -> t.startsWith(v + "_"))
                            || !hasTable(db, "old", t)) {
                        continue;
                    }
                    var shared = new ArrayList<String>(columns(db, "main", t));
                    shared.retainAll(columns(db, "old", t));
                    if (shared.isEmpty()) {
                        continue;
                    }
                    String cols = String.join(", ",
                            shared.stream()
                                  .map(c -> "\"" + c + "\"")
                                  .toList());
                    copied += st.executeUpdate("INSERT OR REPLACE INTO main.\""
                            + t
                            + "\" ("
                            + cols
                            + ") SELECT "
                            + cols
                            + " FROM old.\""
                            + t
                            + "\"");
                }
                for (String table : MOVED.keySet()) {
                    if (hasTable(db, "old", table)) {
                        move(db, "old", table);
                    }
                }
                absorbMachineLeases(db);
                absorbRemoteAgents(db);
                // The child-git choice moves into the secret store at the next start (GitLabChildGit).
                if (hasTable(db, "old", "gitlab_child_git_policy")) {
                    st.execute("CREATE TABLE main.gitlab_child_git_policy AS SELECT * FROM old.gitlab_child_git_policy");
                }
                db.commit();
            } catch (SQLException e) {
                db.rollback();
                throw new SQLException("converting the database to intentd's schema failed: " + e.getMessage(), e);
            } finally {
                db.setAutoCommit(true);
            }
            try (Statement st = db.createStatement()) {
                st.execute("DETACH DATABASE old");
                st.execute("PRAGMA foreign_keys=ON");
            }
        }
        try {
            Files.move(file, backup, StandardCopyOption.REPLACE_EXISTING);
            for (String suffix : List.of("-wal", "-shm")) {
                Files.deleteIfExists(Path.of(file + suffix));
            }
            Files.move(next, file, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new SQLException("cannot swap in the converted database: " + e.getMessage(), e);
        }
        System.err.println("store: converted the database to intentd's schema (" + copied + " rows; the old file is " + backup.getFileName() + ")");
    }
}
