package dev.intentapp.intentd.store;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.json.Json;

/**
 * SQLite store. Table and column names follow intentd's {@code intent-store/migrations/0001_init.sql}
 * for the subset this slice serves, so the two schemas can converge.
 */
public final class Store implements AutoCloseable {
    private static final String[] MIGRATIONS = {
        """
        CREATE TABLE workspace (
          id              TEXT PRIMARY KEY,
          title           TEXT NOT NULL,
          branch          TEXT NOT NULL,
          status          TEXT NOT NULL DEFAULT 'active',
          status_message  TEXT,
          archived        INTEGER NOT NULL DEFAULT 0,
          tags            TEXT NOT NULL DEFAULT '[]',
          created_at      TEXT NOT NULL,
          updated_at      TEXT NOT NULL
        );
        CREATE TABLE note (
          id           TEXT PRIMARY KEY,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          content_type TEXT NOT NULL DEFAULT 'markdown',
          tags         TEXT NOT NULL DEFAULT '[]',
          is_pinned    INTEGER NOT NULL DEFAULT 0,
          is_archived  INTEGER NOT NULL DEFAULT 0,
          is_default   INTEGER NOT NULL DEFAULT 0,
          parent_id    TEXT,
          visibility   TEXT NOT NULL DEFAULT 'workspace',
          task_json    TEXT,
          rev          INTEGER NOT NULL DEFAULT 0,
          created_at   TEXT NOT NULL,
          updated_at   TEXT NOT NULL
        );
        CREATE INDEX idx_note_workspace ON note(workspace_id);
        CREATE TABLE client_identity (
          client_id  TEXT PRIMARY KEY,
          name       TEXT,
          first_seen TEXT NOT NULL,
          last_seen  TEXT NOT NULL
        );
        """,
        // intent-store 0021 + 0030 + 0121: one full snapshot per content write, newest 50 kept.
        """
        CREATE TABLE note_version (
          note_id      TEXT NOT NULL REFERENCES note(id) ON DELETE CASCADE,
          workspace_id TEXT NOT NULL,
          v            INTEGER NOT NULL,
          date         TEXT NOT NULL,
          author_id    TEXT NOT NULL,
          author_name  TEXT NOT NULL,
          author_type  TEXT NOT NULL,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          rev          INTEGER NULL,
          PRIMARY KEY (workspace_id, note_id, v)
        );
        CREATE INDEX idx_note_version_rev ON note_version(workspace_id, note_id, rev);
        """,
        // intent-store 0030 + 0017: note ids are unique per workspace, the spec note is "spec" in
        // every workspace, deleting a parent clears its children's parent_id, and versions follow
        // the composite key. Plus the idempotency table.
        """
        CREATE TABLE note_new (
          id           TEXT NOT NULL,
          workspace_id TEXT NOT NULL REFERENCES workspace(id) ON DELETE CASCADE,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          content_type TEXT NOT NULL DEFAULT 'markdown',
          tags         TEXT NOT NULL DEFAULT '[]',
          is_pinned    INTEGER NOT NULL DEFAULT 0,
          is_archived  INTEGER NOT NULL DEFAULT 0,
          is_default   INTEGER NOT NULL DEFAULT 0,
          parent_id    TEXT,
          visibility   TEXT NOT NULL DEFAULT 'workspace',
          task_json    TEXT,
          rev          INTEGER NOT NULL DEFAULT 0,
          created_at   TEXT NOT NULL,
          updated_at   TEXT NOT NULL,
          PRIMARY KEY (id, workspace_id)
        );
        INSERT INTO note_new (id, workspace_id, title, content, content_type, tags, is_pinned,
          is_archived, is_default, parent_id, visibility, task_json, rev, created_at, updated_at)
        SELECT CASE WHEN n.is_default = 1 THEN 'spec' ELSE n.id END, n.workspace_id, n.title,
          n.content, n.content_type, n.tags, n.is_pinned, n.is_archived, n.is_default,
          CASE WHEN p.is_default = 1 THEN 'spec' ELSE n.parent_id END, n.visibility, n.task_json,
          n.rev, n.created_at, n.updated_at
        FROM note n LEFT JOIN note p ON p.id = n.parent_id;
        CREATE TABLE note_version_new (
          note_id      TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          v            INTEGER NOT NULL,
          date         TEXT NOT NULL,
          author_id    TEXT NOT NULL,
          author_name  TEXT NOT NULL,
          author_type  TEXT NOT NULL,
          title        TEXT NOT NULL,
          content      TEXT NOT NULL,
          rev          INTEGER NULL,
          PRIMARY KEY (workspace_id, note_id, v),
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id) ON DELETE CASCADE
        );
        INSERT INTO note_version_new (note_id, workspace_id, v, date, author_id, author_name,
          author_type, title, content, rev)
        SELECT CASE WHEN n.is_default = 1 THEN 'spec' ELSE nv.note_id END, nv.workspace_id, nv.v,
          nv.date, nv.author_id, nv.author_name, nv.author_type, nv.title, nv.content, nv.rev
        FROM note_version nv JOIN note n ON n.id = nv.note_id;
        DROP TABLE note_version;
        DROP TABLE note;
        ALTER TABLE note_new RENAME TO note;
        ALTER TABLE note_version_new RENAME TO note_version;
        CREATE INDEX idx_note_workspace ON note(workspace_id);
        CREATE INDEX idx_note_version_rev ON note_version(workspace_id, note_id, rev);
        CREATE TRIGGER note_parent_set_null_on_delete
        AFTER DELETE ON note
        BEGIN
          UPDATE note SET parent_id = NULL
          WHERE parent_id = OLD.id AND workspace_id = OLD.workspace_id;
        END;
        CREATE TABLE idempotency_key (
          workspace_id    TEXT NOT NULL,
          idempotency_key TEXT NOT NULL,
          method          TEXT NOT NULL,
          result_json     TEXT NOT NULL,
          created_at      TEXT NOT NULL,
          PRIMARY KEY (workspace_id, idempotency_key)
        );
        CREATE INDEX idx_idempotency_created ON idempotency_key(created_at);
        """,
        // intent-store 0028 + 0030: one line-attribution row per note, cascading with it.
        """
        CREATE TABLE note_line_attribution (
          note_id           TEXT NOT NULL,
          workspace_id      TEXT NOT NULL,
          computed_at       TEXT NOT NULL,
          attributions_json TEXT NOT NULL,
          PRIMARY KEY (workspace_id, note_id),
          FOREIGN KEY (note_id, workspace_id) REFERENCES note(id, workspace_id) ON DELETE CASCADE
        );
        CREATE INDEX idx_note_line_attribution_workspace ON note_line_attribution(workspace_id);
        """,
        // Not in intentd: rewrite stored timestamps with a fixed 9-digit fraction (see Ids.iso).
        """
        UPDATE workspace SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        UPDATE workspace SET updated_at = CASE WHEN length(updated_at) = 20 THEN substr(updated_at, 1, 19) || '.000000000Z' ELSE substr(updated_at, 1, 20) || substr(substr(updated_at, 21, length(updated_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE updated_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note SET updated_at = CASE WHEN length(updated_at) = 20 THEN substr(updated_at, 1, 19) || '.000000000Z' ELSE substr(updated_at, 1, 20) || substr(substr(updated_at, 21, length(updated_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE updated_at LIKE '____-__-__T__:__:__%Z';
        UPDATE note_version SET date = CASE WHEN length(date) = 20 THEN substr(date, 1, 19) || '.000000000Z' ELSE substr(date, 1, 20) || substr(substr(date, 21, length(date) - 21) || '000000000', 1, 9) || 'Z' END WHERE date LIKE '____-__-__T__:__:__%Z';
        UPDATE note_line_attribution SET computed_at = CASE WHEN length(computed_at) = 20 THEN substr(computed_at, 1, 19) || '.000000000Z' ELSE substr(computed_at, 1, 20) || substr(substr(computed_at, 21, length(computed_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE computed_at LIKE '____-__-__T__:__:__%Z';
        UPDATE idempotency_key SET created_at = CASE WHEN length(created_at) = 20 THEN substr(created_at, 1, 19) || '.000000000Z' ELSE substr(created_at, 1, 20) || substr(substr(created_at, 21, length(created_at) - 21) || '000000000', 1, 9) || 'Z' END WHERE created_at LIKE '____-__-__T__:__:__%Z';
        """,};

    /**
     * Splits a migration into statements: a statement ends with a line ending
     * in {@code ;}, except inside a {@code CREATE TRIGGER} body, which ends
     * with {@code END;}.
     */
    static List<String> statements(String migration) {
        var out = new ArrayList<String>();
        var current = new StringBuilder();
        boolean inTrigger = false;
        for (String line : migration.split("\n")) {
            String t = line.strip();
            if (t.isEmpty() || t.startsWith("--")) {
                continue;
            }
            current.append(line).append('\n');
            if (t.toUpperCase(Locale.ROOT).startsWith("CREATE TRIGGER")) {
                inTrigger = true;
            }
            boolean ends = inTrigger ? t.equalsIgnoreCase("END;") : t.endsWith(";");
            if (ends) {
                out.add(current.toString().strip());
                current.setLength(0);
                inTrigger = false;
            }
        }
        if (!current.toString().isBlank()) {
            out.add(current.toString().strip());
        }
        return out;
    }

    /** intentd's {@code MAX_NOTE_VERSIONS}. */
    public static final int MAX_NOTE_VERSIONS = 50;

    private final Connection db;
    private final ReentrantLock lock = new ReentrantLock();

    public Store(Path file) throws SQLException {
        try {
            Files.createDirectories(file.toAbsolutePath().getParent());
        } catch (IOException e) {
            throw new SQLException("cannot create data directory: " + e.getMessage(), e);
        }
        db = DriverManager.getConnection("jdbc:sqlite:" + file.toAbsolutePath());
        try (var st = db.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL");
            st.execute("PRAGMA foreign_keys=ON");
            st.execute("PRAGMA busy_timeout=5000");
        }
        migrate();
    }

    private void migrate() throws SQLException {
        try (var st = db.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY)");
            int current = 0;
            try (ResultSet rs = st.executeQuery("SELECT COALESCE(MAX(version), 0) FROM schema_migrations")) {
                if (rs.next()) {
                    current = rs.getInt(1);
                }
            }
            // Table rebuilds drop parent tables; with foreign keys on, that would cascade-delete the
            // children. SQLite only honours this pragma outside a transaction.
            st.execute("PRAGMA foreign_keys=OFF");
            try {
                for (int v = current; v < MIGRATIONS.length; v++) {
                    db.setAutoCommit(false);
                    try {
                        for (String sql : statements(MIGRATIONS[v])) {
                            st.execute(sql);
                        }
                        try (ResultSet rs = st.executeQuery("PRAGMA foreign_key_check")) {
                            if (rs.next()) {
                                throw new SQLException("migration " + (v + 1) + " left a foreign key violation in " + rs.getString(1));
                            }
                        }
                        st.execute("INSERT INTO schema_migrations(version) VALUES (" + (v + 1) + ")");
                        db.commit();
                    } catch (SQLException e) {
                        db.rollback();
                        throw e;
                    } finally {
                        db.setAutoCommit(true);
                    }
                }
            } finally {
                st.execute("PRAGMA foreign_keys=ON");
            }
        }
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Connection db) throws SQLException;
    }

    /** Runs {@code work} in one transaction under the store lock. */
    public <T> T tx(Work<T> work) {
        lock.lock();
        try {
            db.setAutoCommit(false);
            try {
                T result = work.run(db);
                db.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                db.rollback();
                throw e;
            } finally {
                db.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new StoreException(e);
        } finally {
            lock.unlock();
        }
    }

    public static final class StoreException extends RuntimeException {
        StoreException(SQLException cause) {
            super(cause.getMessage(), cause);
        }
    }

    // ---- workspaces ----

    public record WorkspaceRow(
            String id,
            String title,
            String branch,
            String status,
            String statusMessage,
            boolean archived,
            List<String> tags,
            String createdAt,
            String updatedAt) {}

    public void insertWorkspace(Connection c, WorkspaceRow w) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO workspace(id,title,branch,status,status_message,archived,tags,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, w.id());
            ps.setString(2, w.title());
            ps.setString(3, w.branch());
            ps.setString(4, w.status());
            ps.setString(5, w.statusMessage());
            ps.setInt(6, w.archived() ? 1 : 0);
            ps.setString(7, Json.write(w.tags()));
            ps.setString(8, w.createdAt());
            ps.setString(9, w.updatedAt());
            ps.executeUpdate();
        }
    }

    public Optional<WorkspaceRow> findWorkspace(Connection c, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT * FROM workspace WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(workspace(rs)) : Optional.empty();
            }
        }
    }

    public List<WorkspaceRow> listWorkspaces(Connection c, boolean includeArchived) throws SQLException {
        String sql = "SELECT * FROM workspace" + (includeArchived ? "" : " WHERE archived = 0") + " ORDER BY created_at, id";
        try (PreparedStatement ps = c.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            var out = new ArrayList<WorkspaceRow>();
            while (rs.next()) {
                out.add(workspace(rs));
            }
            return out;
        }
    }

    private static WorkspaceRow workspace(ResultSet rs) throws SQLException {
        return new WorkspaceRow(
                rs.getString("id"),
                rs.getString("title"),
                rs.getString("branch"),
                rs.getString("status"),
                rs.getString("status_message"),
                rs.getInt("archived") != 0,
                stringList(rs.getString("tags")),
                rs.getString("created_at"),
                rs.getString("updated_at"));
    }

    // ---- notes ----

    public record NoteRow(
            String id,
            String workspaceId,
            String title,
            String content,
            String contentType,
            List<String> tags,
            boolean isPinned,
            boolean isArchived,
            boolean isDefault,
            String parentId,
            String visibility,
            String taskJson,
            long rev,
            String createdAt,
            String updatedAt) {}

    public void insertNote(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note(id,workspace_id,title,content,content_type,tags,is_pinned,is_archived,is_default,parent_id,visibility,task_json,rev,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setString(3, n.title());
            ps.setString(4, n.content());
            ps.setString(5, n.contentType());
            ps.setString(6, Json.write(n.tags()));
            ps.setInt(7, n.isPinned() ? 1 : 0);
            ps.setInt(8, n.isArchived() ? 1 : 0);
            ps.setInt(9, n.isDefault() ? 1 : 0);
            ps.setString(10, n.parentId());
            ps.setString(11, n.visibility());
            ps.setString(12, n.taskJson());
            ps.setLong(13, n.rev());
            ps.setString(14, n.createdAt());
            ps.setString(15, n.updatedAt());
            ps.executeUpdate();
        }
    }

    public void updateNote(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE note SET title=?, content=?, tags=?, rev=?, updated_at=? WHERE workspace_id=? AND id=?")) {
            ps.setString(1, n.title());
            ps.setString(2, n.content());
            ps.setString(3, Json.write(n.tags()));
            ps.setLong(4, n.rev());
            ps.setString(5, n.updatedAt());
            ps.setString(6, n.workspaceId());
            ps.setString(7, n.id());
            ps.executeUpdate();
        }
    }

    /** A note-version author ({@code NoteVersionAuthor}). */
    public record VersionAuthor(String id, String name, String type) {
        /**
         * intentd's {@code system_version_author}: daemon-internal writes such
         * as the spec seed.
         */
        public static final VersionAuthor SYSTEM = new VersionAuthor("system", "intentd", "system");

        /**
         * intentd's {@code user_version_author}: writes over the wire with no
         * agent caller.
         */
        public static final VersionAuthor USER = new VersionAuthor("user", "User", "user");
    }

    /**
     * Appends a snapshot of {@code n} (title, content, post-write rev) as the
     * next version, stamped with {@code author}, and prunes to the newest
     * {@link #MAX_NOTE_VERSIONS}. Returns its {@code v}.
     */
    public long appendNoteVersion(Connection c, NoteRow n, String date,
            VersionAuthor author)
            throws SQLException {
        long v;
        try (PreparedStatement ps = c.prepareStatement("SELECT COALESCE(MAX(v), 0) + 1 FROM note_version WHERE note_id=? AND workspace_id=?")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                v = rs.getLong(1);
            }
        }
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note_version (note_id, workspace_id, v, date, author_id, author_name, author_type, title, content, rev) VALUES (?,?,?,?,?,?,?,?,?,?)")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setLong(3, v);
            ps.setString(4, date);
            ps.setString(5, author.id());
            ps.setString(6, author.name());
            ps.setString(7, author.type());
            ps.setString(8, n.title());
            ps.setString(9, n.content());
            ps.setLong(10, n.rev());
            ps.executeUpdate();
        }
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM note_version WHERE note_id=? AND workspace_id=? AND v <= ?")) {
            ps.setString(1, n.id());
            ps.setString(2, n.workspaceId());
            ps.setLong(3, v - MAX_NOTE_VERSIONS);
            ps.executeUpdate();
        }
        return v;
    }

    /**
     * A stored version; {@code content} is null and {@code contentLength} set
     * for list summaries.
     */
    public record NoteVersionRow(
            long v,
            String date,
            String authorId,
            String authorName,
            String authorType,
            String title,
            String content,
            long contentLength) {}

    /**
     * Version summaries ascending by {@code v}; {@code contentLength} is SQL
     * {@code LENGTH}, as in intentd.
     */
    public List<NoteVersionRow> listNoteVersions(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, LENGTH(content) FROM note_version WHERE note_id=? AND workspace_id=? ORDER BY v")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteVersionRow>();
                while (rs.next()) {
                    out.add(
                            new NoteVersionRow(
                                    rs.getLong(1),
                                    rs.getString(2),
                                    rs.getString(3),
                                    rs.getString(4),
                                    rs.getString(5),
                                    rs.getString(6),
                                    null,
                                    rs.getLong(7)));
                }
                return out;
            }
        }
    }

    public Optional<NoteVersionRow> findNoteVersion(Connection c, String workspaceId, String noteId,
            long v)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, content FROM note_version WHERE note_id=? AND workspace_id=? AND v=?")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            ps.setLong(3, v);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                String content = rs.getString(7);
                return Optional.of(
                        new NoteVersionRow(
                                rs.getLong(1),
                                rs.getString(2),
                                rs.getString(3),
                                rs.getString(4),
                                rs.getString(5),
                                rs.getString(6),
                                content,
                                content.codePointCount(0, content.length())));
            }
        }
    }

    /**
     * intentd's {@code get_note_version_content_by_rev}: the content of the
     * newest snapshot whose rev is at most {@code rev}, the base a writer at
     * that rev read.
     */
    public Optional<String> findNoteVersionContentByRev(Connection c, String workspaceId, String noteId,
            long rev)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT content FROM note_version WHERE workspace_id=? AND note_id=? AND rev IS NOT NULL AND rev <= ? ORDER BY rev DESC, v DESC LIMIT 1")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            ps.setLong(3, rev);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    /** Every stored version of a note with its content, oldest first. */
    public List<NoteVersionRow> listNoteVersionsFull(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT v, date, author_id, author_name, author_type, title, content FROM note_version WHERE note_id=? AND workspace_id=? ORDER BY v")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteVersionRow>();
                while (rs.next()) {
                    String content = rs.getString(7);
                    out.add(
                            new NoteVersionRow(
                                    rs.getLong(1),
                                    rs.getString(2),
                                    rs.getString(3),
                                    rs.getString(4),
                                    rs.getString(5),
                                    rs.getString(6),
                                    content,
                                    content.codePointCount(0, content.length())));
                }
                return out;
            }
        }
    }

    /** {computed_at, attributions_json} of a note's line attribution, if computed. */
    public Optional<String[]> findLineAttribution(Connection c, String workspaceId, String noteId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT computed_at, attributions_json FROM note_line_attribution WHERE workspace_id=? AND note_id=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, noteId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(new String[] {rs.getString(1), rs.getString(2)}) : Optional.empty();
            }
        }
    }

    public void upsertLineAttribution(Connection c, String workspaceId, String noteId,
            String computedAt, String attributionsJson)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO note_line_attribution (note_id, workspace_id, computed_at, attributions_json) VALUES (?,?,?,?) ON CONFLICT(workspace_id, note_id) DO UPDATE SET computed_at=excluded.computed_at, attributions_json=excluded.attributions_json")) {
            ps.setString(1, noteId);
            ps.setString(2, workspaceId);
            ps.setString(3, computedAt);
            ps.setString(4, attributionsJson);
            ps.executeUpdate();
        }
    }

    /** The stored result of an idempotent call, keyed by workspace and key. */
    public Optional<String> findIdempotent(Connection c, String workspaceId, String key) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT result_json FROM idempotency_key WHERE workspace_id=? AND idempotency_key=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        }
    }

    public void insertIdempotent(Connection c, String workspaceId, String key,
            String method, String resultJson, String createdAt)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO idempotency_key (workspace_id, idempotency_key, method, result_json, created_at) VALUES (?,?,?,?,?)")) {
            ps.setString(1, workspaceId);
            ps.setString(2, key);
            ps.setString(3, method);
            ps.setString(4, resultJson);
            ps.setString(5, createdAt);
            ps.executeUpdate();
        }
    }

    /**
     * Replace the stored result of an idempotency key (the final result of a
     * write).
     */
    public void updateIdempotent(Connection c, String workspaceId, String key,
            String resultJson)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE idempotency_key SET result_json = ? WHERE workspace_id = ? AND idempotency_key = ?")) {
            ps.setString(1, resultJson);
            ps.setString(2, workspaceId);
            ps.setString(3, key);
            ps.executeUpdate();
        }
    }

    /**
     * intentd's full-row metadata write: title, tags, task_json, updated_at and
     * rev.
     */
    public void updateNoteMetadata(Connection c, NoteRow n) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("UPDATE note SET title=?, tags=?, task_json=?, rev=?, updated_at=? WHERE workspace_id=? AND id=?")) {
            ps.setString(1, n.title());
            ps.setString(2, Json.write(n.tags()));
            ps.setString(3, n.taskJson());
            ps.setLong(4, n.rev());
            ps.setString(5, n.updatedAt());
            ps.setString(6, n.workspaceId());
            ps.setString(7, n.id());
            ps.executeUpdate();
        }
    }

    public boolean deleteNote(Connection c, String workspaceId, String id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("DELETE FROM note WHERE workspace_id=? AND id=?")) {
            ps.setString(1, workspaceId);
            ps.setString(2, id);
            return ps.executeUpdate() > 0;
        }
    }

    /**
     * Finds a note by id; the well-known id {@code "spec"} addresses the
     * workspace's default note.
     */
    public Optional<NoteRow> findNote(Connection c, String workspaceId, String id) throws SQLException {
        String sql = "spec".equals(id) ? "SELECT * FROM note WHERE workspace_id=? AND (id=? OR is_default=1) ORDER BY is_default DESC LIMIT 1" : "SELECT * FROM note WHERE workspace_id=? AND id=?";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, workspaceId);
            ps.setString(2, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(note(rs)) : Optional.empty();
            }
        }
    }

    public List<NoteRow> listNotes(Connection c, String workspaceId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT * FROM note WHERE workspace_id=? ORDER BY is_default DESC, created_at, id")) {
            ps.setString(1, workspaceId);
            try (ResultSet rs = ps.executeQuery()) {
                var out = new ArrayList<NoteRow>();
                while (rs.next()) {
                    out.add(note(rs));
                }
                return out;
            }
        }
    }

    private static NoteRow note(ResultSet rs) throws SQLException {
        return new NoteRow(
                rs.getString("id"),
                rs.getString("workspace_id"),
                rs.getString("title"),
                rs.getString("content"),
                rs.getString("content_type"),
                stringList(rs.getString("tags")),
                rs.getInt("is_pinned") != 0,
                rs.getInt("is_archived") != 0,
                rs.getInt("is_default") != 0,
                rs.getString("parent_id"),
                rs.getString("visibility"),
                rs.getString("task_json"),
                rs.getLong("rev"),
                rs.getString("created_at"),
                rs.getString("updated_at"));
    }

    // ---- client identity ----

    public void touchClient(Connection c, String clientId, String name,
                            String now)
            throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO client_identity(client_id,name,first_seen,last_seen) VALUES (?,?,?,?) " + "ON CONFLICT(client_id) DO UPDATE SET name=COALESCE(excluded.name, client_identity.name), last_seen=excluded.last_seen")) {
            ps.setString(1, clientId);
            ps.setString(2, name);
            ps.setString(3, now);
            ps.setString(4, now);
            ps.executeUpdate();
        }
    }

    private static List<String> stringList(String json) {
        var out = new ArrayList<String>();
        if (json != null && Json.parse(json) instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String s) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    @Override
    public void close() throws SQLException {
        db.close();
    }
}
