package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntToLongFunction;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.json.Utf8;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * {@code git.diffs} and {@code git.branchDiff}, ported from intentd's
 * {@code git_ops::build_diffs} / {@code build_branch_diff} and the libgit2
 * patches behind them: per-file deltas in path order (a type change split in
 * two), hunks with libgit2's line shape (content with its newline, 1-based
 * numbers, the "No newline at end of file" marker as its own context line),
 * submodule pin pseudo-hunks, and the {@code DiffPacker} byte budget with
 * {@code nextToken} pages.
 */
final class GitDiff {
    private GitDiff() {}

    static final int RESULT_BUDGET = 480_000;
    static final int FILE_BUDGET = 448 * 1024;
    static final int MIN_BUDGET = 64 * 1024;
    static final int SINGLE_ROW_RESERVE = 4096;
    static final int MIN_BODY_SLACK = 256;
    static final String TOO_LARGE = "fileTooLarge";
    static final String PAGE_BUDGET = "pageBudget";
    static final String EOFNL = "\n\\ No newline at end of file\n";
    private static final String ZERO = "0000000000000000000000000000000000000000";

    /** {@code DiffBudget::for_max_bytes}. */
    record Budget(long result, long file) {
        static Budget of(Long maxBytes) {
            long result = Math.clamp(maxBytes == null ? Long.MAX_VALUE : maxBytes, MIN_BUDGET, RESULT_BUDGET);
            return new Budget(result, Math.min(FILE_BUDGET, result - SINGLE_ROW_RESERVE));
        }
    }

    /**
     * One libgit2 diff delta. A null sha is an absent side; {@code ZERO} means
     * "the work-tree file".
     */
    record Delta(String path, String oldMode, String newMode,
                 String oldSha, String newSha, boolean binary) {
        boolean oldGitlink() {
            return "160000".equals(oldMode);
        }

        boolean newGitlink() {
            return "160000".equals(newMode);
        }
    }

    // ---- deltas ------------------------------------------------------------------------------

    private static String side(String mode, String sha) {
        return mode.equals("000000") ? null : sha;
    }

    /**
     * Deltas from a {@code --raw -z} diff, in path order, with a type change
     * split into a deletion and an addition (libgit2 without
     * INCLUDE_TYPECHANGE).
     */
    static List<Delta> rawDeltas(Path repo, String... diffArgs) {
        var cmd = new ArrayList<String>();
        // Work-tree diffs go through porcelain "git diff", which refreshes stat data first
        // (diff-files would list files whose timestamps changed but whose content did not).
        boolean workTree = diffArgs[0].equals("diff-files") || (diffArgs[0].equals("diff-index") && !List.of(diffArgs).contains("--cached"));
        cmd.add(workTree ? "diff" : diffArgs[0]);
        cmd.addAll(List.of("-r", "-z", "--raw", "--no-abbrev", "--no-renames", "--no-color",
                "--ignore-submodules=none", "--no-ext-diff", "--no-textconv", "--full-index"));
        cmd.addAll(List.of(diffArgs).subList(1, diffArgs.length));
        Result r = GitCli.run(repo, cmd.toArray(String[]::new));
        if (!r.ok()) {
            throw RpcException.internal(r.err().strip());
        }
        var out = new ArrayList<Delta>();
        var seenUnmerged = new HashSet<String>();
        boolean cached = List.of(diffArgs).contains("--cached");
        String[] recs = r.out().split("\0", -1);
        for (int i = 0; i + 1 < recs.length; i += 2) {
            String rec = recs[i];
            if (!rec.startsWith(":")) {
                i--;
                continue;
            }
            String[] f = rec.substring(1).split(" ");
            String path = recs[i + 1];
            String status = f[4];
            if (status.equals("U")) {
                if (cached) {
                    // HEAD-to-index: the conflicted path has no stage-0 entry, so the HEAD version is deleted.
                    if (seenUnmerged.add(path) && !f[0].equals("000000")) {
                        out.add(new Delta(path, f[0], "000000", f[2], null, false));
                    }
                } else if (seenUnmerged.add(path)) {
                    out.add(new Delta(path, f[0], f[1], null, null, false));
                }
                continue;
            }
            if (seenUnmerged.contains(path)) {
                continue; // the stage records of a conflicted path: libgit2 lists it once
            }
            if (status.equals("T")) {
                out.add(new Delta(path, f[0], "000000", f[2], null, false));
                out.add(new Delta(path, "000000", f[1], null, f[3], false));
                continue;
            }
            out.add(new Delta(path, f[0], f[1], side(f[0], f[2]),
                    side(f[1], f[3]), false));
        }
        return out;
    }

    /**
     * The index→workdir deltas libgit2 builds with untracked files and their
     * content included.
     */
    static List<Delta> unstagedDeltas(Path repo, Set<String> pathspecs) {
        var args = new ArrayList<>(List.of("diff-files"));
        var lsArgs = new ArrayList<>(List.of("ls-files", "--others", "--exclude-standard", "-z", "--"));
        if (pathspecs != null) {
            args.add("--");
            for (String p : pathspecs) {
                args.add(":(literal)" + p);
                lsArgs.add(":(literal)" + p);
            }
        }
        var out = new ArrayList<Delta>();
        for (Delta d : rawDeltas(repo, args.toArray(String[]::new))) {
            // An empty intent-to-add file equals its empty index blob, so libgit2 sees no change.
            if (d.oldSha() == null && ZERO.equals(d.newSha()) && emptyFile(repo.resolve(d.path()))) {
                continue;
            }
            out.add(d);
        }
        Result untracked = GitCli.run(repo, lsArgs.toArray(String[]::new));
        for (String p : untracked.out().split("\0")) {
            // A nested repository is listed as "dir/"; libgit2 keeps it (without hunks) only when its HEAD resolves.
            if (!p.isEmpty() && (!p.endsWith("/") || GitCli.commitOf(repo.resolve(p), "HEAD") != null)) {
                out.add(new Delta(p, "000000", "100644", null, ZERO, false));
            }
        }
        out.sort((a, b) -> GitService.byteCompare(a.path(), b.path()));
        return out;
    }

    // ---- content and hunks -------------------------------------------------------------------

    /**
     * A side's bytes: a blob, or the work-tree file / symlink text for {@code
     * ZERO}.
     */
    static byte[] content(Path repo, String path, String mode,
                          String sha) {
        if (sha == null) {
            return new byte[0];
        }
        if (sha.equals(ZERO)) {
            Path p = repo.resolve(path);
            try {
                if (Files.isSymbolicLink(p)) {
                    return Files.readSymbolicLink(p)
                            .toString()
                            .getBytes(StandardCharsets.UTF_8);
                }
                return Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) ? Files.readAllBytes(p) : new byte[0];
            } catch (IOException e) {
                return new byte[0];
            }
        }
        byte[] b = GitCli.runBytes(repo, "cat-file", "blob", sha);
        if (b == null) {
            throw RpcException.internal("object not found - no match for id (" + sha + ")");
        }
        return b;
    }

    private static boolean emptyFile(Path p) {
        try {
            return Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) && Files.size(p) == 0;
        } catch (IOException e) {
            return false;
        }
    }

    static Map<String, Object> line(String type, String content, Integer oldNo,
            Integer newNo) {
        var m = new LinkedHashMap<String, Object>();
        m.put("type", type);
        m.put("content", content);
        if (oldNo != null) {
            m.put("oldNumber", (long) oldNo);
        }
        if (newNo != null) {
            m.put("newNumber", (long) newNo);
        }
        return m;
    }

    static Map<String, Object> hunk(long oldStart, long oldLines, long newStart,
            long newLines, List<Object> lines) {
        var m = new LinkedHashMap<String, Object>();
        m.put("oldStart", oldStart);
        m.put("oldLines", oldLines);
        m.put("newStart", newStart);
        m.put("newLines", newLines);
        m.put("lines", lines);
        return m;
    }

    /** Split into lines that keep their {@code \n}; the last may lack one. */
    static List<byte[]> lines(byte[] b) {
        var out = new ArrayList<byte[]>();
        int start = 0;
        for (int i = 0; i < b.length; i++) {
            if (b[i] == '\n') {
                out.add(Arrays.copyOfRange(b, start, i + 1));
                start = i + 1;
            }
        }
        if (start < b.length) {
            out.add(Arrays.copyOfRange(b, start, b.length));
        }
        return out;
    }

    /** The single hunk of a whole-file addition ({@code add}) or deletion. */
    static List<Object> wholeFile(byte[] b, boolean add) {
        List<byte[]> ls = lines(b);
        if (ls.isEmpty()) {
            return List.of();
        }
        var out = new ArrayList<Object>();
        int n = 0;
        for (byte[] l : ls) {
            n++;
            out.add(
                    line(add ? "Addition" : "Deletion", Utf8.lossy(l),
                            add ? null : n, add ? n : null));
        }
        if (b[b.length - 1] != '\n') {
            out.add(line("Context", EOFNL, add ? null : n,
                    add ? n : null));
        }
        return List.of(add ? hunk(0, 0, 1, n, out) : hunk(1, n, 0, 0, out));
    }

    /** Hunks parsed from one file's unified diff ({@code git diff -U3}). */
    static List<Object> parseHunks(byte[] patch) {
        var hunks = new ArrayList<Object>();
        List<Object> cur = null;
        int oldNo = 0;
        int newNo = 0;
        Map<String, Object> last = null;
        for (byte[] raw : lines(patch)) {
            if (raw.length == 0) {
                continue;
            }
            char c = (char) (raw[0] & 0xFF);
            String text = Utf8.lossy(raw);
            if (text.startsWith("@@ ")) {
                // "@@ -a[,b] +c[,d] @@"
                String[] parts = text.split(" ");
                long[] o = range(parts[1].substring(1));
                long[] n = range(parts[2].substring(1));
                cur = new ArrayList<>();
                hunks.add(hunk(o[0], o[1], n[0], n[1], cur));
                oldNo = (int) o[0];
                newNo = (int) n[0];
                last = null;
                continue;
            }
            if (cur == null) {
                continue;
            }
            String body = text.substring(1);
            switch (c) {
                case ' ' -> {
                    last = line("Context", body, oldNo++, newNo++);
                    cur.add(last);
                }
                case '-' -> {
                    last = line("Deletion", body, oldNo++, null);
                    cur.add(last);
                }
                case '+' -> {
                    last = line("Addition", body, null, newNo++);
                    cur.add(last);
                }
                case '\\' -> {
                    Integer o = null;
                    Integer n = null;
                    if (last != null) {
                        String content = (String) last.get("content");
                        if (content.endsWith("\n")) {
                            last.put("content", content.substring(0, content.length() - 1));
                        }
                        o = last.get("oldNumber") instanceof Long l ? (int) (long) l : null;
                        n = last.get("newNumber") instanceof Long l ? (int) (long) l : null;
                    }
                    // libgit2 numbers the marker like the line it follows.
                    cur.add(line("Context", EOFNL, o, n));
                }
                default -> {
                    // A file header of the next section; one file per call, so nothing to do.
                }
            }
        }
        return hunks;
    }

    private static long[] range(String spec) {
        int comma = spec.indexOf(',');
        if (comma < 0) {
            return new long[] {Long.parseLong(spec), 1};
        }
        return new long[] {Long.parseLong(spec.substring(0, comma)), Long.parseLong(spec.substring(comma + 1))};
    }

    private static final List<String> DIFF_FLAGS = List.of(
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "-U3",
            "--diff-algorithm=myers",
            "--no-indent-heuristic",
            "--no-renames",
            "--ignore-submodules=none");

    private static boolean hasNul(byte[] b) {
        return GitHistory.isBinary(b);
    }

    /**
     * {@code gitlink_hunks}: the "Subproject commit" pseudo-hunk from the pin
     * sides.
     */
    static List<Object> gitlinkHunks(String oldSha, String newSha) {
        var ls = new ArrayList<Object>();
        if (oldSha != null) {
            ls.add(line("Deletion", "Subproject commit " + oldSha + "\n", 1, null));
        }
        if (newSha != null) {
            ls.add(line("Addition", "Subproject commit " + newSha + "\n", null, 1));
        }
        if (ls.isEmpty()) {
            return List.of();
        }
        int o = oldSha != null ? 1 : 0;
        int n = newSha != null ? 1 : 0;
        return List.of(hunk(o, o, n, n, ls));
    }

    /** The submodule's checked-out commit for a work-tree gitlink side. */
    private static String workdirPin(Path repo, String path) {
        return GitCli.commitOf(repo.resolve(path), "HEAD");
    }

    /** Hunks for one delta, as libgit2 would patch it. */
    static List<Object> hunks(Path repo, Delta d, boolean workdir) {
        if (d.oldGitlink() || d.newGitlink()) {
            String o = d.oldGitlink() && d.oldSha() != null && !d.oldSha().equals(ZERO)
                    ? d.oldSha()
                    : null;
            String n = null;
            if (d.newGitlink()) {
                n = d.newSha() == null
                        ? null
                        : d.newSha().equals(ZERO) ? workdirPin(repo, d.path()) : d.newSha();
            }
            return gitlinkHunks(o, n);
        }
        byte[] oldBytes = content(repo, d.path(), d.oldMode(),
                d.oldSha());
        byte[] newBytes = content(repo, d.path(), d.newMode(),
                d.newSha());
        if (hasNul(oldBytes) || hasNul(newBytes)) {
            return List.of();
        }
        if (d.oldSha() == null) {
            return wholeFile(newBytes, true);
        }
        if (d.newSha() == null) {
            return wholeFile(oldBytes, false);
        }
        var cmd = new ArrayList<>(List.of("diff"));
        cmd.addAll(DIFF_FLAGS);
        if (d.newSha().equals(ZERO)) {
            cmd.add("--");
            cmd.add(":(literal)" + d.path());
        } else {
            cmd.add(d.oldSha());
            cmd.add(d.newSha());
        }
        byte[] patch = GitCli.runBytes(repo, cmd.toArray(String[]::new));
        return patch == null ? List.of() : parseHunks(patch);
    }

    // ---- packing -----------------------------------------------------------------------------

    static long jsonLen(Object v) {
        return Json.write(v).getBytes(StandardCharsets.UTF_8).length;
    }

    static String encodeToken(String method, String after) {
        var m = new LinkedHashMap<String, Object>();
        m.put("v", 1L);
        m.put("method", method);
        m.put("after", after);
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(Json.write(m).getBytes(StandardCharsets.UTF_8));
    }

    /** {@code decode_page_token}: the path a token resumes after. */
    static String decodeToken(String method, String token) {
        RpcException invalid = RpcException.invalidParams("invalid params: " + method + ": invalid nextToken");
        try {
            if (token.contains("=")) {
                throw invalid;
            }
            byte[] raw = Base64.getUrlDecoder().decode(token);
            if (Json.parse(new String(raw, StandardCharsets.UTF_8)) instanceof Map<?, ?> v
                    && Long.valueOf(1).equals(v.get("v"))
                    && method.equals(v.get("method"))
                    && v.get("after") instanceof String after) {
                return after;
            }
        } catch (IllegalArgumentException | ParseException e) {
            throw invalid;
        }
        throw invalid;
    }

    /**
     * {@code page_files}: this page's file indices, and the continuation entry
     * or null.
     */
    static Object[] pageFiles(String method, Budget budget, List<String> paths,
            String after, IntToLongFunction omittedLen) {
        var order = new ArrayList<Integer>();
        for (int i = 0; i < paths.size(); i++) {
            if (after == null || GitService.byteCompare(paths.get(i), after) > 0) {
                order.add(i);
            }
        }
        order.sort((a, b) -> GitService.byteCompare(paths.get(a), paths.get(b)));
        long cap = budget.result() / 2;
        long total = 2;
        for (int k = 0; k < order.size(); k++) {
            total += omittedLen.applyAsLong(order.get(k)) + (k > 0 ? 1 : 0);
            if (total > cap && k > 0) {
                int keep = k;
                while (true) {
                    var cont = new LinkedHashMap<String, Object>();
                    cont.put("nextToken", encodeToken(method, paths.get(order.get(keep - 1))));
                    long rows = 0;
                    for (int j = 0; j < keep; j++) {
                        rows += omittedLen.applyAsLong(order.get(j)) + 1;
                    }
                    if (keep == 1 || 2 + rows + jsonLen(cont) <= cap) {
                        return new Object[] {new ArrayList<>(order.subList(0, keep)), cont};
                    }
                    keep--;
                }
            }
        }
        return new Object[] {order, null};
    }

    /** {@code DiffPacker}. */
    static final class Packer {
        private final Budget budget;
        private final List<Object> out = new ArrayList<>();
        private Object continuation;
        private long total;

        Packer(Budget budget, List<Long> omittedLens, Object continuation) {
            this.budget = budget;
            this.continuation = continuation;
            long t = 2;
            int n = 0;
            for (long len : omittedLens) {
                t += len;
                n++;
            }
            if (continuation != null) {
                t += jsonLen(continuation);
                n++;
            }
            t += Math.max(0, n - 1);
            this.total = t;
        }

        void push(Function<String, Map<String, Object>> omitted, Supplier<Map<String, Object>> full) {
            long reserved = jsonLen(omitted.apply(TOO_LARGE));
            Map<String, Object> pageRow = omitted.apply(PAGE_BUDGET);
            long pageLen = jsonLen(pageRow);
            if (budget.result() - total < MIN_BODY_SLACK) {
                total = total - reserved + pageLen;
                out.add(pageRow);
                return;
            }
            Map<String, Object> entry = full.get();
            long len = jsonLen(entry);
            if (len > budget.file()) {
                out.add(omitted.apply(TOO_LARGE));
                return;
            }
            long room = Math.max(0, budget.result() - total) + reserved;
            if (len > room) {
                total = total - reserved + pageLen;
                out.add(pageRow);
                return;
            }
            total = total - reserved + len;
            out.add(entry);
        }

        List<Object> finish() {
            if (continuation != null) {
                out.add(continuation);
                continuation = null;
            }
            return out;
        }
    }

    // ---- git.diffs ---------------------------------------------------------------------------

    static Map<String, Object> omittedRow(String path, String reason) {
        var m = new LinkedHashMap<String, Object>();
        m.put("path", path);
        m.put("hunks", List.of());
        m.put("truncated", true);
        m.put("truncatedReason", reason);
        return m;
    }

    /**
     * {@code build_diffs}; null when {@code commitHash} names no commit (an
     * empty result).
     */
    static List<Object> buildDiffs(Path repo, List<String> paths, boolean staged,
            String commitHash, Budget budget, String after) {
        Set<String> wanted = paths == null || paths.isEmpty()
                ? null
                : new LinkedHashSet<>(paths);
        List<Delta> deltas;
        boolean workdir = commitHash == null && !staged;
        if (workdir) {
            deltas = unstagedDeltas(repo, wanted);
        } else if (commitHash != null) {
            String hash = GitCli.commitOf(repo, commitHash);
            if (hash == null) {
                return List.of();
            }
            String parent = GitCli.commitOf(repo, hash + "^1");
            deltas = parent == null ? rawDeltas(repo, "diff-tree", "--root", hash) : rawDeltas(repo, "diff-tree", parent, hash);
        } else {
            String head = GitCli.commitOf(repo, "HEAD");
            deltas = rawDeltas(repo, "diff-index", "--cached",
                    head == null ? GitService.EMPTY_TREE : head);
        }
        List<Delta> files = deltas.stream()
                .filter(d -> wanted == null || wanted.contains(d.path()))
                .toList();
        List<String> names = files.stream()
                .map(Delta::path)
                .toList();
        Object[] page = pageFiles("git.diffs", budget, names, after,
                i -> jsonLen(omittedRow(names.get(i), TOO_LARGE)));
        @SuppressWarnings("unchecked")
        List<Integer> idx = (List<Integer>) page[0];
        var packer = new Packer(
                budget,
                idx.stream()
                   .map(i -> jsonLen(omittedRow(names.get(i), TOO_LARGE)))
                   .toList(),
                page[1]);
        for (int i : idx) {
            Delta d = files.get(i);
            packer.push(
                    reason -> omittedRow(d.path(), reason),
                    () -> {
                        var m = new LinkedHashMap<String, Object>();
                        m.put("path", d.path());
                        m.put("hunks", hunks(repo, d, workdir));
                        return m;
                    });
        }
        return packer.finish();
    }

    /**
     * {@code normalize_diff_paths}: an absolute path under the root becomes
     * relative.
     */
    static List<String> normalizePaths(Path root, List<String> paths) {
        String prefix = root + "/";
        return paths.stream()
                    .map(p -> p.startsWith(prefix) ? p.substring(prefix.length()) : p)
                    .toList();
    }

    // ---- git.branchDiff ----------------------------------------------------------------------

    /**
     * {@code build_branch_diff}: whole contents of each file at the boundary
     * and the target.
     */
    static List<Object> buildBranchDiff(
            Path repo,
            String baseRef,
            String baseSha,
            String target,
            List<String> paths,
            Budget budget,
            String after) {
        String boundary = GitService.resolveBoundary(repo, baseRef, baseSha, target);
        if (boundary == null) {
            return List.of();
        }
        Result from = GitCli.run(repo, "rev-parse", "--verify", "-q", boundary + "^{tree}");
        Result to = GitCli.run(repo, "rev-parse", "--verify", "-q", target + "^{tree}");
        if (!from.ok() || !to.ok()) {
            return List.of();
        }
        Set<String> filter = paths == null ? null : new HashSet<>(paths);
        List<Delta> files = rawDeltas(
                        repo,
                        "diff-tree",
                        from.out().strip(),
                        to.out().strip())
                .stream()
                .filter(d -> filter == null || filter.contains(d.path()))
                .toList();
        if (files.isEmpty()) {
            return List.of();
        }
        String newRef = GitCli.commitOf(repo, target);
        if (newRef == null) {
            throw RpcException.internal("revspec '" + target + "^{commit}' not found");
        }
        BiFunction<String, String, Map<String, Object>> omitted = (path, reason) -> {
            var m = new LinkedHashMap<String, Object>();
            m.put("file", path);
            m.put("chunks", List.of());
            m.put("oldContent", "");
            m.put("newContent", "");
            m.put("truncated", true);
            m.put("truncatedReason", reason);
            m.put("oldRef", boundary);
            m.put("newRef", newRef);
            return m;
        };
        List<String> names = files.stream()
                .map(Delta::path)
                .toList();
        Object[] page = pageFiles("git.branchDiff", budget, names, after,
                i -> jsonLen(omitted.apply(names.get(i), TOO_LARGE)));
        @SuppressWarnings("unchecked")
        List<Integer> idx = (List<Integer>) page[0];
        var packer = new Packer(
                budget,
                idx.stream()
                   .map(i -> jsonLen(omitted.apply(names.get(i), TOO_LARGE)))
                   .toList(),
                page[1]);
        for (int i : idx) {
            Delta d = files.get(i);
            packer.push(
                    reason -> omitted.apply(d.path(), reason),
                    () -> {
                        // A gitlink side is a "Subproject commit" pseudo-content; a missing side is empty.
                        String oldContent = d.oldGitlink()
                                ? (d.oldSha() == null ? "" : "Subproject commit " + d.oldSha() + "\n")
                                : Utf8.lossy(GitService.showFileBytes(repo, boundary, d.path()));
                        String newContent = d.newGitlink()
                                ? (d.newSha() == null ? "" : "Subproject commit " + d.newSha() + "\n")
                                : Utf8.lossy(GitService.showFileBytes(repo, newRef, d.path()));
                        var m = new LinkedHashMap<String, Object>();
                        m.put("file", d.path());
                        m.put("chunks", List.of());
                        m.put("oldContent", oldContent);
                        m.put("newContent", newContent);
                        return m;
                    });
        }
        return packer.finish();
    }
}
