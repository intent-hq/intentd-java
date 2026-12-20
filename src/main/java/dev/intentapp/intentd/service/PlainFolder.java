package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * Plain-folder workspaces (PROTOCOL §5.1), ported from intentd's {@code
 * plain_folder.rs}: the create shape check, the target folder check, and the
 * guard that keeps every path-based cleanup away from a user's plain folder.
 */
final class PlainFolder {
    private PlainFolder() {}

    /** {@code Error::PlainFolderInvalidParams}. */
    static RpcException invalid(String message) {
        return RpcException.invalidParams("invalid params: " + message);
    }

    /** {@code Error::PlainFolderPathRejected}. */
    static RpcException rejected(String reason, Path path, Path repositoryRoot) {
        String p = path.toString();
        String message = switch (reason) {
            case "inside-git-repo" -> p + " is inside the git repository " + repositoryRoot + "; choose a folder outside any git repository or create a git workspace";
            case "inside-workspaces-root" -> p + " is inside the Intent workspaces folder; choose a folder outside it";
            case "contains-workspaces-root" -> p + " contains the Intent workspaces folder; choose a folder that does not hold it";
            case "not-a-directory" -> p + " exists and is not a folder";
            default -> p + " does not exist and neither does its parent folder";
        };
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "plain-folder-path-rejected");
        data.put("reason", reason);
        data.put("path", p);
        if (repositoryRoot != null) {
            data.put("repositoryRoot", repositoryRoot.toString());
        }
        return new RpcException(RpcException.INVALID_PARAMS, message, data);
    }

    private static boolean nonblank(Object v) {
        return v instanceof String s && !SetContentRules.trimUnicode(s).isEmpty();
    }

    /**
     * {@code validate_create_shape}: git-only options, a PR context link, or no
     * repositoryPath.
     */
    static void validateCreateShape(Map<String, Object> raw) {
        if (!Boolean.TRUE.equals(raw.get("plainFolder"))) {
            return;
        }
        Object[][] gitOnly = {
            {"githubUrl", nonblank(raw.get("githubUrl"))},
            {"repositoryCheckout", raw.get("repositoryCheckout") != null},
            {"clonePath", nonblank(raw.get("clonePath"))},
            {"isNewRepo", Boolean.TRUE.equals(raw.get("isNewRepo"))},
            {"baseRef", nonblank(raw.get("baseRef"))},
            {"branch", nonblank(raw.get("branch"))},
            {"worktreePath", nonblank(raw.get("worktreePath"))},
            {"isRemote", Boolean.TRUE.equals(raw.get("isRemote"))},
        };
        for (Object[] option : gitOnly) {
            if ((Boolean) option[1]) {
                throw invalid(option[0] + " cannot be combined with plainFolder: plain-folder workspaces have no git repository");
            }
        }
        if (raw.get("contextLinks") instanceof List<?> links && links.stream().anyMatch(l -> l instanceof Map<?, ?> m && "pr".equals(m.get("kind")))) {
            throw invalid("contextLinks: a pull-request link cannot be combined with plainFolder");
        }
        if (!nonblank(raw.get("repositoryPath"))) {
            throw invalid("repositoryPath is required when plainFolder is true");
        }
    }

    /**
     * The folder a plain-folder create works in; {@code created} = it does not
     * exist yet.
     */
    record Target(Path path, boolean isNew) {
        /** Create a new folder (that one directory); true when this call created it. */
        boolean materialize() {
            if (!isNew) {
                return false;
            }
            try {
                Files.createDirectory(path);
                return true;
            } catch (FileAlreadyExistsException e) {
                if (Files.isDirectory(path)) {
                    return false;
                }
                throw RpcException.internal("cannot create folder " + path + ": " + FileService.ioText(e));
            } catch (IOException e) {
                throw RpcException.internal("cannot create folder " + path + ": " + FileService.ioText(e));
            }
        }
    }

    /** Canonical form when the path exists, else its lexical normal form. */
    static Path comparable(Path path) {
        try {
            return path.toRealPath();
        } catch (IOException e) {
            return path.normalize();
        }
    }

    /**
     * Whether a {@code .} / {@code ..} segment of {@code path}, as written,
     * follows a prefix that is not a directory. macOS {@code realpath} accepts
     * {@code <file>/.}, where Linux fails with {@code ENOTDIR}.
     */
    private static boolean dotSegmentAfterNonDir(Path path) {
        String text = path.toString();
        int end = 0;
        int len = text.length();
        while (end <= len) {
            int next = text.indexOf('/', end);
            int sep = next < 0 ? len : next;
            String segment = text.substring(end, sep);
            if ((segment.equals(".") || segment.equals("..")) && !Files.isDirectory(Path.of(text.substring(0, end)))) {
                return true;
            }
            if (next < 0) {
                break;
            }
            end = next + 1;
        }
        return false;
    }

    /**
     * {@code resolved}: the longest existing prefix canonicalized, the missing
     * tail appended; null when uncertain (relative, a dangling symlink, a
     * {@code .}/{@code ..} in the missing tail, or another I/O error).
     */
    static Path resolved(Path path) {
        if (!path.isAbsolute()) {
            return null;
        }
        Path existing = path;
        var missing = new ArrayList<String>();
        while (true) {
            try {
                Path out = existing.toRealPath();
                if (dotSegmentAfterNonDir(existing)) {
                    return null;
                }
                for (int i = missing.size() - 1; i >= 0; i--) {
                    out = out.resolve(missing.get(i));
                }
                return out;
            } catch (NoSuchFileException e) {
                if (Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) {
                    return null; // a dangling symlink
                }
                Path name = existing.getFileName();
                if (name == null || name.toString().equals(".") || name.toString().equals("..")) {
                    return null;
                }
                missing.add(name.toString());
                existing = existing.getParent();
                if (existing == null) {
                    return null;
                }
            } catch (IOException e) {
                return null;
            }
        }
    }

    /** Nearest ancestor (inclusive) holding a {@code .git} entry. */
    static Path enclosingGitRepo(Path dir) {
        for (Path d = dir;
             d != null;
             d = d.getParent()) {
            if (Files.exists(d.resolve(".git"), LinkOption.NOFOLLOW_LINKS)) {
                return d;
            }
        }
        return null;
    }

    /** {@code resolve_target}: classify the folder; nothing is created. */
    static Target resolveTarget(Path path, List<Path> workspacesRoots) {
        if (!path.isAbsolute()) {
            throw invalid("repositoryPath must be an absolute path when plainFolder is true");
        }
        Target target;
        Path probe;
        Path resolvedPath;
        if (Files.isDirectory(path)) {
            resolvedPath = comparable(path);
            target = new Target(path, false);
            probe = resolvedPath;
        } else if (Files.exists(path)) {
            throw rejected("not-a-directory", path, null);
        } else {
            Path parent = path.getParent();
            Path name = path.getFileName();
            if (parent == null || name == null || name.toString().equals("..")) {
                throw invalid("repositoryPath must name a folder when plainFolder is true");
            }
            if (Files.isDirectory(parent)) {
                // The parent is usable.
            } else if (Files.exists(parent)) {
                throw rejected("not-a-directory", path, null);
            } else {
                throw rejected("parent-missing", path, null);
            }
            probe = comparable(parent);
            resolvedPath = probe.resolve(name.toString());
            target = new Target(path, true);
        }
        Path r = resolvedPath;
        if (workspacesRoots.stream()
                           .map(PlainFolder::comparable)
                           .anyMatch(r::startsWith)) {
            throw rejected("inside-workspaces-root", path, null);
        }
        if (workspacesRoots.stream()
                           .map(PlainFolder::comparable)
                           .anyMatch(root -> root.startsWith(r))) {
            throw rejected("contains-workspaces-root", path, null);
        }
        Path repo = enclosingGitRepo(probe);
        if (repo != null) {
            throw rejected("inside-git-repo", path, repo);
        }
        return target;
    }

    /**
     * {@code PlainFolderGuard}: the plain folders every path-based cleanup must
     * keep; an unresolvable folder makes everything protected (fail closed).
     */
    static final class Guard {
        private final List<Path> folders = new ArrayList<>();
        private boolean unresolved;

        Guard(List<String> paths) {
            for (String p : paths) {
                if (p == null || p.isEmpty()) {
                    continue;
                }
                Path r = resolved(Path.of(p));
                if (r == null) {
                    unresolved = true;
                } else {
                    folders.add(r);
                }
            }
        }

        /** {@code protects}: {@code dir} is, holds or lies inside a plain folder. */
        boolean protects(Path dir) {
            if (unresolved) {
                return true;
            }
            if (folders.isEmpty()) {
                return false;
            }
            Path d = resolved(dir);
            return d == null || folders.stream().anyMatch(f -> f.startsWith(d) || d.startsWith(f));
        }

        /** {@code is_inside}: {@code dir} is or lies inside a plain folder. */
        boolean isInside(Path dir) {
            if (unresolved) {
                return true;
            }
            if (folders.isEmpty()) {
                return false;
            }
            Path d = resolved(dir);
            return d == null || folders.stream().anyMatch(d::startsWith);
        }
    }
}
