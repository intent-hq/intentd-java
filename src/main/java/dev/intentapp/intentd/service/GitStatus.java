package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitCli.Result;

/**
 * Working-tree status, ported from intentd's {@code intent_git::status} on
 * {@code git status --porcelain=v2 -z --untracked-files=all}: branch,
 * ahead/behind vs {@code origin/<branch>}, upstream tracking, and the
 * porcelain file list with the staged+unstaged double-entry rule.
 */
final class GitStatus {
    private GitStatus() {}

    static final int MAX_STATUS_FILES = 5000;
    private static final String ZERO = "0000000000000000000000000000000000000000";

    /**
     * One {@code FileStatus}: path, porcelain status, staged, plus gitlink
     * metadata.
     */
    record FileStatus(String path, String status, boolean staged,
                      String mode, String oldSha, String newSha) {
        Map<String, Object> toWire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("path", path);
            m.put("status", status);
            m.put("staged", staged);
            if (mode != null) {
                m.put("mode", mode);
            }
            if (oldSha != null) {
                m.put("oldSha", oldSha);
            }
            if (newSha != null) {
                m.put("newSha", newSha);
            }
            return m;
        }
    }

    record Status(String branch, long ahead, long behind,
                  List<FileStatus> files, boolean hasUpstream) {
        boolean hasUncommitted() {
            return files.stream().anyMatch(f -> f.staged() || !f.status().equals("?"));
        }

        boolean hasUntracked() {
            return files.stream().anyMatch(f -> f.status().equals("?"));
        }
    }

    /** {@code empty_status}, as a wire object. */
    static Map<String, Object> emptyWire() {
        return toWire(new Status("", 0, 0, List.of(), false));
    }

    /**
     * The wire {@code GitStatus} with {@code files} capped ({@code
     * cap_status_files}).
     */
    static Map<String, Object> toWire(Status s) {
        List<FileStatus> files = s.files();
        Integer total = null;
        if (files.size() > MAX_STATUS_FILES) {
            total = files.size();
            var kept = new ArrayList<FileStatus>(MAX_STATUS_FILES);
            files.stream()
                 .filter(f -> !f.status().equals("?"))
                 .limit(MAX_STATUS_FILES)
                 .forEach(kept::add);
            files.stream()
                 .filter(f -> f.status().equals("?"))
                 .limit(MAX_STATUS_FILES - kept.size())
                 .forEach(kept::add);
            files = kept;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("branch", s.branch());
        m.put("ahead", s.ahead());
        m.put("behind", s.behind());
        m.put("diverged", s.ahead() > 0 && s.behind() > 0);
        m.put("files",
                files.stream()
                     .map(FileStatus::toWire)
                     .toList());
        m.put("hasUncommittedChanges", s.hasUncommitted());
        m.put("hasUntrackedFiles", s.hasUntracked());
        if (total != null) {
            m.put("filesTruncated", true);
            m.put("totalFiles", (long) total);
        }
        m.put("hasUpstream", s.hasUpstream());
        if (s.hasUpstream()) {
            m.put("unpushedCount", s.ahead());
        }
        return m;
    }

    /**
     * {@code current_branch}: the branch shorthand, the unborn name, or "" when
     * detached.
     */
    static String currentBranch(Path repo) {
        Result r = GitCli.run(repo, "symbolic-ref", "-q", "HEAD");
        if (!r.ok()) {
            return "";
        }
        String ref = r.out().strip();
        return ref.startsWith("refs/heads/") ? ref.substring("refs/heads/".length()) : "";
    }

    /** {@code status}: the full scan. */
    static Status status(Path repo) {
        String branch = currentBranch(repo);
        long ahead = 0;
        long behind = 0;
        boolean hasUpstream = false;
        if (!branch.isEmpty() && GitCli.commitOf(repo, "HEAD") != null) {
            String upstream = "refs/remotes/origin/" + branch;
            if (GitCli.commitOf(repo, upstream) != null) {
                hasUpstream = true;
                Result counts = GitCli.run(repo, "rev-list", "--left-right", "--count", "HEAD..." + upstream);
                String[] parts = counts.ok() ? counts.out()
                        .strip()
                        .split("\\s+")
                        : new String[0];
                if (parts.length == 2) {
                    ahead = Long.parseLong(parts[0]);
                    behind = Long.parseLong(parts[1]);
                }
            }
        }
        return new Status(branch, ahead, behind, files(repo, true), hasUpstream);
    }

    /**
     * {@code collect_files_with}: the porcelain entries, renames detected or as
     * D + A pairs.
     */
    static List<FileStatus> files(Path repo, boolean detectRenames) {
        Result r = GitCli.run(repo, "-c", "core.quotePath=false", "status", "--porcelain=v2", "-z",
                "--untracked-files=all", "--ignored=no", detectRenames ? "--renames" : "--no-renames");
        if (!r.ok()) {
            throw RpcException.internal("git error: " + r.err().strip());
        }
        // libgit2 lists every entry in one path-ordered walk; porcelain puts untracked last.
        record Raw(String path, char x, char y,
                   String[] modes) {}
        var raws = new ArrayList<Raw>();
        String[] records = r.out().split("\0", -1);
        for (int i = 0; i < records.length; i++) {
            String rec = records[i];
            if (rec.isEmpty()) {
                continue;
            }
            char kind = rec.charAt(0);
            if (kind == '?') {
                String path = rec.substring(2);
                if (!path.endsWith("/")) {
                    raws.add(new Raw(path, '?', '?', null));
                }
                continue;
            }
            if (kind != '1' && kind != '2' && kind != 'u') {
                continue;
            }
            int fields = kind == '1'
                    ? 8
                    : kind == '2' ? 9 : 10;
            String[] f = rec.split(" ", fields + 1);
            String path = f[fields];
            if (kind == '2') {
                i++; // the original path follows; both deltas report the new path
            }
            if (kind == 'u') {
                raws.add(new Raw(path, 'U', 'U', null));
                continue;
            }
            char x = f[1].charAt(0) == '.' ? ' ' : f[1].charAt(0);
            char y = f[1].charAt(1) == '.' ? ' ' : f[1].charAt(1);
            if (y == 'A') {
                // Intent-to-add: libgit2 sees a new index entry (an empty blob) and a modified workdir.
                x = 'A';
                y = emptyFile(repo.resolve(path)) ? ' ' : 'M';
            }
            // 1 XY sub mH mI mW hH hI path
            raws.add(new Raw(path, x, y,
                    new String[] {f[3], f[4], f[5], f[6], f[7]}));
        }
        // libgit2 folds a staged deletion and a new untracked file at the same path into one entry.
        var tracked = new HashSet<String>();
        raws.stream()
            .filter(raw -> raw.x() != '?')
            .forEach(raw -> tracked.add(raw.path()));
        raws.removeIf(raw -> raw.x() == '?' && tracked.contains(raw.path()));
        raws.sort(
                (a, b) -> Arrays.compareUnsigned(a.path().getBytes(StandardCharsets.UTF_8),
                        b.path().getBytes(StandardCharsets.UTF_8)));
        var out = new ArrayList<FileStatus>();
        for (Raw raw : raws) {
            push(
                    out,
                    repo,
                    raw.path(),
                    raw.path(),
                    raw.x(),
                    raw.y(),
                    raw.modes());
        }
        return out;
    }

    private static final String EMPTY_BLOB = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391";

    private static boolean emptyFile(Path p) {
        try {
            return Files.size(p) == 0;
        } catch (IOException e) {
            return false;
        }
    }

    private static String sha(String mode, String sha) {
        return mode.equals("160000") && !sha.equals(ZERO)
                ? sha
                : null;
    }

    /**
     * {@code push_entries}. {@code m} = mH, mI, mW, hH, hI (null for untracked
     * / unmerged).
     */
    private static void push(
            List<FileStatus> files,
            Path repo,
            String stagedPath,
            String unstagedPath,
            char index,
            char wt,
            String[] m) {
        String[] stagedLink = null;
        String[] unstagedLink = null;
        if (m != null) {
            if (m[0].equals("160000") || m[1].equals("160000")) {
                stagedLink = new String[] {"160000", sha(m[0], m[3]), sha(m[1], m[4])};
            }
            if (m[1].equals("160000") || m[2].equals("160000")) {
                String workdirSha = null;
                if (m[2].equals("160000")) {
                    workdirSha = GitCli.commitOf(repo.resolve(unstagedPath), "HEAD");
                }
                unstagedLink = new String[] {"160000", sha(m[1], m[4]), workdirSha};
            }
        }
        char actual = wt != ' '
                ? wt
                : index != ' ' ? index : '?';
        boolean hasStaged = index != ' ' && index != '?';
        boolean hasUnstaged = wt != ' ';
        if (hasStaged && hasUnstaged) {
            add(files, stagedPath, index, true, stagedLink);
            add(files, unstagedPath, wt, false, unstagedLink);
        } else if (hasStaged) {
            add(files, stagedPath, actual, true, stagedLink);
        } else {
            add(files, unstagedPath, actual, false, unstagedLink);
        }
    }

    private static void add(List<FileStatus> files, String path, char c,
                            boolean staged, String[] link) {
        String status = switch (c) {
            case 'M', 'T', 'U' -> "M";
            case 'A' -> "A";
            case 'D' -> "D";
            case 'R' -> "R";
            case 'C' -> "C";
            case '?' -> "?";
            case '!' -> "!";
            default -> null;
        };
        if (status == null) {
            return;
        }
        files.add(link == null ? new FileStatus(path, status, staged, null, null, null) : new FileStatus(path, status, staged, link[0], link[1], link[2]));
    }
}
