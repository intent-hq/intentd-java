package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * {@code detect_merge_conflicts}: would merging {@code ours} and {@code
 * theirs} conflict, without touching the worktree. libgit2's in-memory
 * {@code merge_trees} is replaced by a three-way {@code read-tree} into a
 * temporary index plus {@code git merge-file} for paths changed on both
 * sides (git 2.34 has no {@code merge-tree --write-tree}). libgit2's rename
 * detection during the merge is not reproduced.
 */
final class GitMerge {
    private GitMerge() {}

    private static String commit(Path repo, String rev) {
        String oid = GitCli.commitOf(repo, rev);
        if (oid == null) {
            throw RpcException.internal("revspec '" + rev + "' not found");
        }
        return oid;
    }

    /**
     * Conflicted paths in index order, or null when there is no merge base
     * (cannot determine).
     */
    static List<String> conflicts(Path repo, String ours, String theirs) {
        String o = commit(repo, ours);
        String t = commit(repo, theirs);
        Result base = GitCli.run(repo, "merge-base", o, t);
        if (!base.ok() || base.out().isBlank()) {
            return null;
        }
        Path tmp;
        try {
            Path gitDir = Path.of(GitCli.run(repo, "rev-parse", "--absolute-git-dir")
                    .out()
                    .strip());
            tmp = Files.createTempFile(gitDir, "intentd-merge-", ".index");
            Files.delete(tmp);
        } catch (IOException e) {
            throw RpcException.internal("cannot create a temporary index: " + e.getMessage());
        }
        try {
            Map<String, String> env = Map.of("GIT_INDEX_FILE", tmp.toString());
            Result rt = GitCli.runEnv(
                    repo,
                    env,
                    null,
                    "read-tree",
                    "-i",
                    "-m",
                    "--aggressive",
                    base.out()
                        .strip()
                        .split("\n")[0],
                    o,
                    t);
            if (!rt.ok()) {
                throw RpcException.internal(rt.err().strip());
            }
            // Unmerged entries: path -> stage -> "mode sha".
            var stages = new LinkedHashMap<String, String[]>();
            for (String rec : GitCli.runEnv(repo, env, null, "ls-files", "-u", "-z")
                    .out()
                    .split("\0")) {
                int tab = rec.indexOf('\t');
                if (tab < 0) {
                    continue;
                }
                String[] meta = rec.substring(0, tab).split(" ");
                String path = rec.substring(tab + 1);
                stages.computeIfAbsent(path, k -> new String[4])[Integer.parseInt(meta[2])] = meta[0] + " " + meta[1];
            }
            String mb = base.out()
                            .strip()
                            .split("\n")[0];
            Map<String, String> oursRenames = renames(repo, mb, o);
            Map<String, String> theirsRenames = renames(repo, mb, t);
            var out = new ArrayList<String>();
            for (var e : stages.entrySet()) {
                String path = e.getKey();
                String[] s = e.getValue();
                if (s[1] != null
                        && s[2] != null
                        && s[3] != null
                        && cleanContentMerge(repo, s)) {
                    continue;
                }
                // libgit2 detects renames: a side that renamed the path (rather than deleting it)
                // carries the other side's edit to the new name, so the edit is merged there.
                if (s[1] != null
                        && s[2] == null
                        && s[3] != null
                        && oursRenames.containsKey(path)
                        && renamedMergesCleanly(repo, s, entry(repo, o, oursRenames.get(path)), false)) {
                    continue;
                }
                if (s[1] != null
                        && s[3] == null
                        && s[2] != null
                        && theirsRenames.containsKey(path)
                        && renamedMergesCleanly(repo, s, entry(repo, t, theirsRenames.get(path)), true)) {
                    continue;
                }
                // Both sides renamed the same file to this path: merge against the original.
                if (s[1] == null && s[2] != null && s[3] != null) {
                    String fromOurs = renamedFrom(oursRenames, path);
                    if (fromOurs != null && fromOurs.equals(renamedFrom(theirsRenames, path))) {
                        String original = entry(repo, mb, fromOurs);
                        if (original != null && cleanContentMerge(repo, new String[] {null, original, s[2], s[3]})) {
                            continue;
                        }
                    }
                }
                out.add(path);
            }
            // A rename on one side and a deletion on the other conflict on both names.
            for (int side = 0; side < 2; side++) {
                Map<String, String> ren = side == 0 ? oursRenames : theirsRenames;
                Map<String, String> otherRen = side == 0 ? theirsRenames : oursRenames;
                String other = side == 0 ? t : o;
                for (var r : ren.entrySet()) {
                    if (entry(repo, other, r.getKey()) == null && !otherRen.containsKey(r.getKey())) {
                        if (!out.contains(r.getKey())) {
                            out.add(r.getKey());
                        }
                        if (!out.contains(r.getValue())) {
                            out.add(r.getValue());
                        }
                    }
                }
            }
            out.sort(GitService::byteCompare);
            return out;
        } finally {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
                // Best effort.
            }
        }
    }

    /**
     * Renames base→side as old path → new path ({@code diff-tree -M}, 50%
     * similarity).
     */
    private static Map<String, String> renames(Path repo, String base, String side) {
        var out = new LinkedHashMap<String, String>();
        Result r = GitCli.run(repo, "diff-tree", "-r", "-z", "-M", "--name-status",
                base, side);
        String[] f = r.out().split("\0", -1);
        for (int i = 0; i < f.length; i++) {
            if ((f[i].startsWith("R") || f[i].startsWith("C")) && i + 2 < f.length) {
                if (f[i].startsWith("R")) {
                    out.put(f[i + 1], f[i + 2]);
                }
                i += 2;
            } else if (!f[i].isEmpty() && i + 1 < f.length) {
                i += 1;
            }
        }
        return out;
    }

    private static String renamedFrom(Map<String, String> renames, String to) {
        return renames.entrySet()
                      .stream()
                      .filter(e -> e.getValue().equals(to))
                      .map(Entry::getKey)
                      .findFirst()
                      .orElse(null);
    }

    /** "mode sha" of {@code path} in {@code rev}, or null. */
    private static String entry(Path repo, String rev, String path) {
        Result r = GitCli.run(repo, "ls-tree", "-z", rev, "--", path);
        String rec = r.out().split("\0", -1)[0];
        int tab = rec.indexOf('\t');
        if (!r.ok() || tab < 0) {
            return null;
        }
        String[] meta = rec.substring(0, tab).split(" ");
        return meta[0] + " " + meta[2];
    }

    /**
     * The other side's edit applied to the renamed file merges without a
     * conflict.
     */
    private static boolean renamedMergesCleanly(Path repo, String[] s, String renamed,
            boolean renamedIsTheirs) {
        if (renamed == null) {
            return false;
        }
        String[] three = renamedIsTheirs ? new String[] {null, s[1], s[2], renamed} : new String[] {null, s[1], renamed, s[3]};
        return cleanContentMerge(repo, three);
    }

    /** True when the three regular-file versions merge without a conflict. */
    private static boolean cleanContentMerge(Path repo, String[] s) {
        String[] base = s[1].split(" ");
        String[] ours = s[2].split(" ");
        String[] theirs = s[3].split(" ");
        boolean regular = List.of(base[0], ours[0], theirs[0])
                .stream()
                .allMatch(m -> m.startsWith("100"));
        // A mode change on both sides that disagrees is a conflict.
        boolean modesOk = ours[0].equals(theirs[0]) || ours[0].equals(base[0]) || theirs[0].equals(base[0]);
        if (!regular || !modesOk) {
            return false;
        }
        Path dir = null;
        try {
            dir = Files.createTempDirectory("intentd-merge-file");
            Path b = dir.resolve("base");
            Path x = dir.resolve("ours");
            Path y = dir.resolve("theirs");
            for (var pair : List.of(new Object[] {b, base[1]}, new Object[] {x, ours[1]},
                    new Object[] {y, theirs[1]})) {
                byte[] bytes = GitCli.runBytes(repo, "cat-file", "blob", (String) pair[1]);
                if (bytes == null || GitHistory.isBinary(bytes)) {
                    return false; // binary content changed on both sides cannot be merged
                }
                Files.write((Path) pair[0], bytes);
            }
            Result r = GitCli.run(dir, "merge-file", "-p", "-q", x.toString(),
                    b.toString(), y.toString());
            return r.exit() == 0;
        } catch (IOException e) {
            return false;
        } finally {
            if (dir != null) {
                try (var walk = Files.walk(dir)) {
                    for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(p);
                    }
                } catch (IOException ignored) {
                    // Best effort.
                }
            }
        }
    }
}
