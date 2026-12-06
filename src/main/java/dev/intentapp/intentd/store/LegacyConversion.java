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
import java.util.LinkedHashSet;
import java.util.List;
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
    static final List<String> OVERLAY = List.of(
            "CREATE TABLE IF NOT EXISTS cloud_provider (id TEXT PRIMARY KEY, json TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS desktop_state (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            """
            CREATE TABLE IF NOT EXISTS gitlab_child_git_policy (
              instance TEXT NOT NULL,
              account_id TEXT NOT NULL,
              enabled INTEGER NOT NULL DEFAULT 0,
              revision TEXT NOT NULL,
              PRIMARY KEY (instance, account_id))""",
            """
            CREATE TABLE IF NOT EXISTS repository_selection (
              workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
              git_root_id TEXT NOT NULL,
              selection_revision INTEGER NOT NULL DEFAULT 1,
              selection TEXT,
              PRIMARY KEY (workspace_id, git_root_id))""",
            // A cloud agent waiting for its machine is stored with an empty node and lease: placeholders, removed and
            // finished, keep intentd's remote_agent keys satisfied (intentd ignores a removed node and a terminal lease).
            "INSERT OR IGNORE INTO execution_node (id, head_id, node_identity, record_json) VALUES ('', '', '', " + "'{\"id\":\"\",\"headId\":\"\",\"nodeIdentity\":\"\",\"name\":\"\",\"kind\":\"static\",\"os\":\"linux\",\"arch\":\"x86_64\",\"state\":\"removed\"," + "\"draining\":false,\"capacity\":{\"maxAgents\":0,\"reservedAgents\":0,\"memoryBudgetBytes\":0,\"usedMemoryBytes\":0,\"exclusiveReserved\":false}," + "\"version\":\"\",\"endpoint\":null,\"certificateSha256\":null,\"lastSeenAt\":null}')",
            "INSERT OR IGNORE INTO node_lease (id, node_id, terminal, record_json) VALUES ('', '', 1, " + "'{\"owner\":{\"headId\":\"\",\"nodeId\":\"\",\"nodeIdentity\":\"\",\"leaseId\":\"\",\"incarnation\":\"\"},\"state\":\"released\"," + "\"createdAt\":\"1970-01-01T00:00:00Z\",\"lastSeenAt\":null,\"ackSeq\":\"0\",\"linkGeneration\":\"0\",\"releaseRequested\":false,\"fence\":null}')",
            "column exposed_machine lease_id TEXT",
            "column exposed_machine generation TEXT NOT NULL DEFAULT '0'",
            "column exposed_machine acked_seq TEXT NOT NULL DEFAULT '0'",
            "column home_move target_json TEXT",
            "column home_stop deleted INTEGER NOT NULL DEFAULT 0",
            "column workspace_home backup_warning INTEGER NOT NULL DEFAULT 0",
            "column remote_agent base_commit TEXT",
            "column remote_agent placement_json TEXT",
            "column remote_agent effective_isolation TEXT NOT NULL DEFAULT 'pending'",
            "column remote_agent placement_error_json TEXT",
            "column remote_agent repo_path TEXT",
            "column remote_agent pins_json TEXT",
            "column remote_agent setup_json TEXT",
            "column remote_agent skills_json TEXT",
            "column remote_agent checkout_of TEXT",
            "column remote_agent cloud_json TEXT",
            "column remote_agent launched_on TEXT");

    static void overlay(Connection db) throws SQLException {
        try (Statement st = db.createStatement()) {
            for (String step : OVERLAY) {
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
