package dev.intentapp.intentd.store;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * intentd's own SQLite migrations ({@code intent-store/migrations}, bundled
 * from the release named in {@code migrations/SOURCE}), run the way {@code
 * sqlx::migrate!} runs them, so a database file works in both daemons:
 * {@code _sqlx_migrations} with sqlx's columns, each migration's
 * description from its file name and its SHA-384 checksum over the file's
 * bytes, one transaction per migration. Like intentd, an applied version this
 * build does not know is refused (the database is newer), and so are a failed
 * ({@code success = 0}) row and a checksum that no longer matches.
 */
public final class SqlxMigrations {
    private SqlxMigrations() {}

    static final String RESOURCE_DIR = "/dev/intentapp/intentd/store/migrations/";

    /** One bundled migration. */
    public record Migration(long version, String description, String sql,
                            byte[] checksum) {}

    private static volatile List<Migration> cached;

    /** The bundled migrations in version order. */
    public static List<Migration> bundled() {
        List<Migration> c = cached;
        if (c != null) {
            return c;
        }
        var out = new ArrayList<Migration>();
        String index = read(RESOURCE_DIR + "index.txt");
        for (String name : index.split("\n")) {
            name = name.strip();
            if (name.isEmpty()) {
                continue;
            }
            byte[] bytes = bytes(RESOURCE_DIR + name);
            String stem = name.substring(0, name.length() - ".sql".length());
            int underscore = stem.indexOf('_');
            long version = Long.parseLong(stem.substring(0, underscore));
            // sqlx: the description is the rest of the file name with underscores as spaces.
            String description = stem.substring(underscore + 1).replace('_', ' ');
            out.add(new Migration(version, description, new String(bytes, StandardCharsets.UTF_8), sha384(bytes)));
        }
        cached = List.copyOf(out);
        return cached;
    }

    private static byte[] bytes(String resource) {
        try (InputStream in = SqlxMigrations.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("missing bundled migration resource " + resource);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new IllegalStateException("cannot read " + resource, e);
        }
    }

    private static String read(String resource) {
        return new String(bytes(resource), StandardCharsets.UTF_8);
    }

    static byte[] sha384(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-384").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The {@code _sqlx_migrations} table, as sqlx's SQLite driver creates it. */
    static final String CREATE_TABLE =
            """
            CREATE TABLE IF NOT EXISTS _sqlx_migrations (
                version BIGINT PRIMARY KEY,
                description TEXT NOT NULL,
                installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                success BOOLEAN NOT NULL,
                checksum BLOB NOT NULL,
                execution_time BIGINT NOT NULL
            )""";

    /** Whether the database already carries sqlx's migration table. */
    static boolean present(Connection db) throws SQLException {
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '_sqlx_migrations'")) {
            return rs.next();
        }
    }

    /**
     * {@code Migrator::run}: validate the applied rows, then apply every
     * pending migration in order, one transaction each.
     */
    static void run(Connection db) throws SQLException {
        List<Migration> all = bundled();
        Map<Long, Migration> byVersion = new LinkedHashMap<>();
        for (Migration m : all) {
            byVersion.put(m.version(), m);
        }
        try (Statement st = db.createStatement()) {
            st.execute(CREATE_TABLE);
        }
        var applied = new LinkedHashMap<Long, byte[]>();
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")) {
            while (rs.next()) {
                long version = rs.getLong(1);
                if (!rs.getBoolean(2)) {
                    throw new SQLException("migrations failed: migration " + version + " is partially applied; try repairing the database");
                }
                applied.put(version, rs.getBytes(3));
            }
        }
        for (var e : applied.entrySet()) {
            Migration m = byVersion.get(e.getKey());
            if (m == null) {
                throw new SQLException("database schema is newer than this intentd build (found applied migration " + e.getKey() + " not known to this build); downgrades are unsupported — upgrade intentd to the version that created this database");
            }
            if (!Arrays.equals(m.checksum(), e.getValue())) {
                throw new SQLException("migrations failed: migration " + e.getKey() + " was previously applied but has been modified");
            }
        }
        for (Migration m : all) {
            if (applied.containsKey(m.version())) {
                continue;
            }
            long started = System.nanoTime();
            boolean auto = db.getAutoCommit();
            db.setAutoCommit(false);
            try (Statement st = db.createStatement()) {
                for (String sql : statements(m.sql())) {
                    st.execute(sql);
                }
                try (PreparedStatement ps = db.prepareStatement("INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) VALUES (?, ?, TRUE, ?, ?)")) {
                    ps.setLong(1, m.version());
                    ps.setString(2, m.description());
                    ps.setBytes(3, m.checksum());
                    ps.setLong(4, System.nanoTime() - started);
                    ps.executeUpdate();
                }
                db.commit();
            } catch (SQLException e) {
                db.rollback();
                throw new SQLException("migrations failed: while executing migration " + m.version() + ": " + e.getMessage(), e);
            } finally {
                db.setAutoCommit(auto);
            }
        }
    }

    /**
     * Splits a migration into statements the way {@code sqlite3_complete}
     * judges a statement complete: a {@code ;} outside quotes and comments
     * ends one, except inside a {@code CREATE TRIGGER} body, which ends only
     * at an {@code END;} that follows a {@code ;} (so a {@code CASE ... END;}
     * inside the body does not end it).
     */
    public static List<String> statements(String sql) {
        var out = new ArrayList<String>();
        int start = 0;
        int i = 0;
        int n = sql.length();
        boolean trigger = false;
        var words = new ArrayList<String>();
        String lastWord = null;
        boolean sawToken = false;
        // sqlite3_complete: a trigger body ends only at "; END ;" (an END right after a semicolon).
        boolean afterSemi = false;
        boolean endAfterSemi = false;
        while (i < n) {
            char c = sql.charAt(i);
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                while (i < n && sql.charAt(i) != '\n') {
                    i++;
                }
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                int j = i + 1;
                while (j < n) {
                    if (sql.charAt(j) == c) {
                        if (j + 1 < n && sql.charAt(j + 1) == c) {
                            j += 2;
                            continue;
                        }
                        break;
                    }
                    j++;
                }
                i = j + 1;
                sawToken = true;
                lastWord = null;
                afterSemi = false;
                continue;
            }
            if (c == '[') {
                int end = sql.indexOf(']', i + 1);
                i = end < 0 ? n : end + 1;
                sawToken = true;
                lastWord = null;
                afterSemi = false;
                continue;
            }
            if (Character.isLetterOrDigit(c) || c == '_') {
                int j = i;
                while (j < n
                        && (Character.isLetterOrDigit(sql.charAt(j)) || sql.charAt(j) == '_' || sql.charAt(j) == '$')) {
                    j++;
                }
                String word = sql.substring(i, j).toUpperCase(Locale.ROOT);
                if (words.size() < 4) {
                    words.add(word);
                    // CREATE [TEMP|TEMPORARY] TRIGGER starts a trigger body.
                    if (words.size() >= 2
                            && words.get(0).equals("CREATE")
                            && (words.get(1).equals("TRIGGER")
                                    || (words.size() >= 3
                                            && (words.get(1).equals("TEMP") || words.get(1).equals("TEMPORARY"))
                                            && words.get(2).equals("TRIGGER")))) {
                        trigger = true;
                    }
                }
                lastWord = word;
                endAfterSemi = word.equals("END") && afterSemi;
                afterSemi = false;
                sawToken = true;
                i = j;
                continue;
            }
            if (c == ';') {
                boolean ends = !trigger || ("END".equals(lastWord) && endAfterSemi);
                i++;
                if (ends) {
                    String stmt = sql.substring(start, i).strip();
                    if (sawToken) {
                        out.add(stmt);
                    }
                    start = i;
                    trigger = false;
                    words.clear();
                    lastWord = null;
                    sawToken = false;
                } else {
                    lastWord = null;
                    afterSemi = true;
                }
                continue;
            }
            if (!Character.isWhitespace(c)) {
                sawToken = true;
                lastWord = null;
                afterSemi = false;
            }
            i++;
        }
        if (sawToken) {
            String rest = sql.substring(start).strip();
            if (!rest.isEmpty()) {
                out.add(rest);
            }
        }
        return out;
    }
}
