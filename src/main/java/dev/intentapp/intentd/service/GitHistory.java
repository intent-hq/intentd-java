package dev.intentapp.intentd.service;

import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Commit history reads, ported from intentd's {@code intent_git::history}
 * ({@code history_since}, {@code commit_details}) on {@code git log} and
 * {@code git diff-tree}: a first-parent walk from HEAD that skips merges, the
 * libgit2 summary as {@code message}, committer time as {@code date}, and the
 * {@code Agent-Id} / {@code Linked-Note-Id} trailers.
 */
final class GitHistory {
    private GitHistory() {}

    record Commit(
            String hash,
            String author,
            String email,
            String date,
            String message,
            String agentId,
            String linkedNoteId) {
        Map<String, Object> summary() {
            var m = new LinkedHashMap<String, Object>();
            m.put("hash", hash);
            m.put("sha", hash.substring(0, Math.min(7, hash.length())));
            m.put("author", author);
            m.put("email", email);
            m.put("date", date);
            m.put("message", message);
            if (agentId != null) {
                m.put("agentId", agentId);
            }
            if (linkedNoteId != null) {
                m.put("linkedNoteId", linkedNoteId);
            }
            return m;
        }
    }

    /** {@code iso_from_unix_secs}: RFC 3339 in UTC, whole seconds. */
    static String iso(long secs) {
        try {
            return Instant.ofEpochSecond(secs).toString();
        } catch (DateTimeException e) {
            return "";
        }
    }

    /** {@code parse_trailers}. */
    static String[] trailers(String body) {
        String agent = null;
        String note = null;
        for (String raw : body.split("\n", -1)) {
            String line = raw.strip();
            if (line.startsWith("Agent-Id:")) {
                String v = line.substring("Agent-Id:".length()).strip();
                if (!v.isEmpty()) {
                    agent = v;
                }
            } else if (line.startsWith("Linked-Note-Id:")) {
                String v = line.substring("Linked-Note-Id:".length()).strip();
                if (!v.isEmpty()) {
                    note = v;
                }
            }
        }
        return new String[] {agent, note};
    }

    private static final String FIELDS = "%H%x1f%an%x1f%ae%x1f%ct%x1f%B%x1e";

    private static boolean isSpace(char c) {
        return c == ' '
                || c == '\t'
                || c == '\n'
                || c == '\r'
                || c == '\u000b'
                || c == '\f';
    }

    /** {@code git_commit_message}: the raw message without leading newlines. */
    private static String message(String raw) {
        int i = 0;
        while (i < raw.length() && raw.charAt(i) == '\n') {
            i++;
        }
        return raw.substring(i);
    }

    /**
     * libgit2's {@code git_commit_summary}: the first paragraph (up to a
     * blank line or the final newline); whitespace runs holding a newline
     * become one space, other runs stay, trailing ones are dropped.
     */
    static String summary(String raw) {
        String msg = message(raw);
        var out = new StringBuilder();
        int space = -1;
        boolean spaceNewline = false;
        for (int i = 0; i < msg.length(); i++) {
            char c = msg.charAt(i);
            if (c == '\n') {
                // End of the first paragraph: the end, an empty line, or a line of only whitespace.
                int next = i + 1;
                while (next < msg.length() && msg.charAt(next) != '\n' && isSpace(msg.charAt(next))) {
                    next++;
                }
                if (next == msg.length() || msg.charAt(next) == '\n') {
                    break;
                }
            }
            if (isSpace(c)) {
                if (space < 0) {
                    space = i;
                    spaceNewline = false;
                }
                spaceNewline |= c == '\n';
            } else {
                if (space >= 0) {
                    if (spaceNewline) {
                        out.append(' ');
                    } else {
                        out.append(msg, space, i);
                    }
                    space = -1;
                }
                out.append(c);
            }
        }
        return out.toString();
    }

    /**
     * libgit2's {@code git_commit_body}: after the first paragraph, trimmed; ""
     * when none.
     */
    static String body(String raw) {
        String msg = message(raw);
        int i = 0;
        while (i < msg.length() && !(msg.charAt(i) == '\n' && (i + 1 == msg.length() || msg.charAt(i + 1) == '\n'))) {
            i++;
        }
        int start = i;
        while (start < msg.length() && isSpace(msg.charAt(start))) {
            start++;
        }
        int end = msg.length();
        while (end > start && isSpace(msg.charAt(end - 1))) {
            end--;
        }
        return msg.substring(start, end);
    }

    private static Commit parse(String rec) {
        String[] f = rec.split("\u001f", -1);
        String[] t = trailers(body(f[4]));
        long secs = f[3].isEmpty() ? 0 : Long.parseLong(f[3]);
        return new Commit(f[0], f[1], f[2], iso(secs),
                summary(f[4]), t[0], t[1]);
    }

    /** {@code history_since(worktree, None, limit, false)}. */
    static List<Commit> history(Path repo, long limit) {
        var out = new ArrayList<Commit>();
        if (limit <= 0 || GitCli.commitOf(repo, "HEAD") == null) {
            return out;
        }
        Result r = GitCli.run(
                repo,
                "-c",
                "log.showSignature=false",
                "log",
                "--first-parent",
                "--no-merges",
                "--no-color",
                "-n",
                Long.toString(limit),
                "--format=" + FIELDS,
                "HEAD",
                "--");
        if (!r.ok()) {
            throw RpcException.internal(r.err().strip());
        }
        for (String rec : r.out().split("\u001e", -1)) {
            String trimmed = rec.startsWith("\n") ? rec.substring(1) : rec;
            if (!trimmed.isEmpty()) {
                out.add(parse(trimmed));
            }
        }
        return out;
    }

    /** {@code commit_details}, or null when {@code spec} names no commit. */
    static Map<String, Object> details(Path repo, String spec) {
        String hash = GitCli.commitOf(repo, spec);
        if (hash == null) {
            return null;
        }
        Result meta = GitCli.run(repo, "-c", "log.showSignature=false", "show", "-s", "--no-color",
                "--format=" + FIELDS, hash, "--");
        if (!meta.ok()) {
            throw RpcException.internal(meta.err().strip());
        }
        Commit c = parse(meta.out().substring(0, meta.out().lastIndexOf('\u001e')));
        String parent = GitCli.commitOf(repo, hash + "^1");
        var cmd = new ArrayList<>(List.of("diff-tree", "-r", "-z", "--raw", "--numstat", "--no-renames",
                "--no-color", "--ignore-submodules=none", "--no-ext-diff", "--no-textconv"));
        if (parent == null) {
            cmd.add("--root");
            cmd.add(hash);
        } else {
            cmd.add(parent);
            cmd.add(hash);
        }
        Result diff = GitCli.run(repo, cmd.toArray(String[]::new));
        if (!diff.ok()) {
            throw RpcException.internal(diff.err().strip());
        }
        // --raw records (":old new oldsha newsha T\0path\0") come first, then numstat ("a\td\tpath\0").
        var typechanged = new HashMap<String, String[]>();
        var files = new ArrayList<Object>();
        var fileDetails = new ArrayList<Object>();
        String[] recs = diff.out().split("\0", -1);
        for (int i = 0; i < recs.length; i++) {
            String rec = recs[i];
            if (rec.startsWith(":")) {
                String[] raw = rec.split(" ");
                if (i + 1 < recs.length && raw.length >= 5 && raw[4].equals("T")) {
                    typechanged.put(recs[i + 1],
                            new String[] {raw[0].substring(1), raw[1], raw[2], raw[3]});
                }
                i++;
                continue;
            }
            String[] f = rec.split("\t", 3);
            if (f.length < 3 || f[2].isEmpty()) {
                continue;
            }
            long adds = f[0].equals("-") ? 0L : Long.parseLong(f[0]);
            long dels = f[1].equals("-") ? 0L : Long.parseLong(f[1]);
            if (typechanged.containsKey(f[2])) {
                // libgit2 (no INCLUDE_TYPECHANGE) splits a type change into a deletion and an
                // addition, each counted on its own side.
                String[] t = typechanged.get(f[2]);
                files.add(f[2]);
                fileDetails.add(stat(f[2], 0, sideLines(repo, t[0], t[2])));
                files.add(f[2]);
                fileDetails.add(stat(f[2], sideLines(repo, t[1], t[3]), 0));
            } else {
                files.add(f[2]);
                fileDetails.add(stat(f[2], adds, dels));
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("commitHash", hash);
        m.put("author", c.author());
        m.put("authorEmail", c.email());
        m.put("date", c.date());
        m.put("message", c.message());
        m.put("files", files);
        m.put("fileDetails", fileDetails);
        return m;
    }

    /**
     * libgit2's {@code git_diff_driver_content_is_binary}: a NUL in the first
     * 8,000 bytes.
     */
    static boolean isBinary(byte[] b) {
        for (int i = 0; i < Math.min(b.length, 8000); i++) {
            if (b[i] == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Lines on one side of a split type change: 0 for binary, 1 for a submodule
     * pin.
     */
    private static long sideLines(Path repo, String mode, String sha) {
        if (mode.equals("160000")) {
            return 1;
        }
        byte[] b = GitCli.runBytes(repo, "cat-file", "blob", sha);
        if (b == null || isBinary(b)) {
            return 0;
        }
        long lines = 0;
        for (byte x : b) {
            if (x == '\n') {
                lines++;
            }
        }
        return b.length > 0 && b[b.length - 1] != '\n'
                ? lines + 1
                : lines;
    }

    private static Map<String, Object> stat(String path, long adds, long dels) {
        var d = new LinkedHashMap<String, Object>();
        d.put("path", path);
        d.put("additions", adds);
        d.put("deletions", dels);
        return d;
    }

    /** {@code empty_commit_details}. */
    static Map<String, Object> emptyDetails(String spec) {
        var m = new LinkedHashMap<String, Object>();
        m.put("commitHash", spec);
        m.put("author", "");
        m.put("authorEmail", "");
        m.put("date", "");
        m.put("message", "");
        m.put("files", List.of());
        m.put("fileDetails", List.of());
        return m;
    }
}
