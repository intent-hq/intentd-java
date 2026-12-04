package dev.intentapp.intentd.service;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.NotDirectoryException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The basic {@code file.*} methods (protocol §5.9), ported from intentd's
 * {@code file_ops}: paths resolve lexically against the workspace root (the
 * worktree, else the repository path; the Assistant workspace has its own
 * {@code <data-dir>/chief-cwd}), must stay inside it, also after symlinks,
 * and I/O failures carry Rust's {@code io::Error} text.
 */
public final class FileService {
    static final String ACCESS_DENIED = "Access denied: path outside workspace";
    static final long READ_CHUNK_MAX_BYTES = 16L * 1024 * 1024;

    private final Store store;
    private final GitService git;
    private final Path chiefRoot;

    /**
     * A remote agent's checkout on this machine: while bound, the file methods
     * work in it instead of a workspace's worktree (the machine has no
     * workspace row for a remote agent).
     */
    static final ScopedValue<String> CHECKOUT_ROOT = ScopedValue.newInstance();

    public FileService(Store store, GitService git, Path dataDir) {
        this.store = store;
        this.git = git;
        this.chiefRoot = dataDir.resolve("chief-cwd");
    }

    public void register(Router router) {
        router.register("file.read", (p, c) -> read(p));
        router.register("file.readChunk", (p, c) -> readChunk(p));
        router.register("file.write", (p, c) -> write(p));
        router.register("file.list", (p, c) -> list(p, false));
        router.register("file.tree", (p, c) -> list(p, true));
        router.register("file.delete", (p, c) -> delete(p));
        router.register("file.mkdir", (p, c) -> mkdir(p));
        router.register("file.rename", (p, c) -> rename(p));
        router.register("file.exists", (p, c) -> exists(p));
        router.register("file.stat", (p, c) -> stat(p));
    }

    // ---- errors ------------------------------------------------------------------------------

    private static final Map<String, Integer> ERRNO = Map.ofEntries(
            Map.entry("No such file or directory", 2),
            Map.entry("Permission denied", 13),
            Map.entry("Is a directory", 21),
            Map.entry("Not a directory", 20),
            Map.entry("File exists", 17),
            Map.entry("Directory not empty", 39),
            Map.entry("Read-only file system", 30),
            Map.entry("No space left on device", 28),
            Map.entry("Too many levels of symbolic links", 40),
            Map.entry("File name too long", 36),
            Map.entry("Operation not permitted", 1),
            Map.entry("Invalid cross-device link", 18));

    /** Rust's {@code io::Error} display for a Java I/O failure. */
    static String ioText(IOException e) {
        if (e instanceof NoSuchFileException) {
            return "No such file or directory (os error 2)";
        }
        if (e instanceof AccessDeniedException) {
            return "Permission denied (os error 13)";
        }
        if (e instanceof NotDirectoryException) {
            return "Not a directory (os error 20)";
        }
        if (e instanceof DirectoryNotEmptyException) {
            return "Directory not empty (os error 39)";
        }
        if (e instanceof FileAlreadyExistsException) {
            return "File exists (os error 17)";
        }
        if (e instanceof CharacterCodingException) {
            return "stream did not contain valid UTF-8";
        }
        String reason = e instanceof FileSystemException fe && fe.getReason() != null
                ? fe.getReason()
                : e.getMessage();
        if (reason != null) {
            for (var en : ERRNO.entrySet()) {
                if (reason.contains(en.getKey())) {
                    return en.getKey() + " (os error " + en.getValue() + ")";
                }
            }
        }
        return reason == null ? e.toString() : reason;
    }

    static RpcException io(IOException e) {
        return RpcException.internal(ioText(e));
    }

    // ---- roots and paths ---------------------------------------------------------------------

    /**
     * {@code resolve_root}: the worktree / repository path, the chief root, or
     * "" (no access).
     */
    String root(String workspaceId) {
        if (CHECKOUT_ROOT.isBound()) {
            return CHECKOUT_ROOT.get();
        }
        if (WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            try {
                Files.createDirectories(chiefRoot);
                try {
                    Files.setPosixFilePermissions(chiefRoot, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));
                } catch (UnsupportedOperationException ignored) {
                    // Non-POSIX.
                }
                return chiefRoot.toString();
            } catch (IOException e) {
                return "";
            }
        }
        Optional<WorkspaceRow> w = store.tx(db -> store.findWorkspace(db, workspaceId));
        Path wt = w.map(GitService::worktreePath).orElse(null);
        return wt == null ? "" : wt.toString();
    }

    /** {@code resolve_file_read_root}: a registered git root, else {@link #root}. */
    String readRoot(String workspaceId, String gitRootId) {
        if (gitRootId == null) {
            return root(workspaceId);
        }
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElseThrow(() -> RpcException.notFound("not found: workspace " + workspaceId));
        Path p = git.readRoot(w, gitRootId);
        return p == null ? "" : p.toString();
    }

    /**
     * {@code normalize_lexical}: drop "." and resolve ".." without touching the
     * disk.
     */
    static Path normalizeLexical(Path p) {
        var parts = new ArrayList<String>();
        for (Path part : p) {
            String s = part.toString();
            if (s.equals(".")) {
                continue;
            }
            if (s.equals("..")) {
                if (!parts.isEmpty()) {
                    parts.remove(parts.size() - 1);
                }
                continue;
            }
            parts.add(s);
        }
        Path out = p.isAbsolute() ? p.getRoot() : Path.of("");
        for (String s : parts) {
            out = out.resolve(s);
        }
        return out;
    }

    /** {@code node_resolve}. */
    static Path nodeResolve(String base, String rel) {
        Path r = Path.of(rel);
        Path combined;
        if (r.isAbsolute()) {
            combined = r;
        } else if (base.isEmpty()) {
            combined = Path.of("")
                    .toAbsolutePath()
                    .resolve(rel);
        } else if (Path.of(base).isAbsolute()) {
            combined = Path.of(base).resolve(rel);
        } else {
            combined = Path.of("")
                    .toAbsolutePath()
                    .resolve(base)
                    .resolve(rel);
        }
        return normalizeLexical(combined);
    }

    /** {@code is_within}: component prefix of the lexically normal root. */
    static boolean isWithin(String root, Path full) {
        if (root.isEmpty()) {
            return false;
        }
        if (root.replaceAll("[/\\\\]+$", "").isEmpty()) {
            return full.isAbsolute();
        }
        return full.startsWith(normalizeLexical(Path.of(root)));
    }

    /**
     * {@code enforce_symlink_containment}: the nearest existing ancestor
     * canonicalizes inside the root.
     */
    static void enforceSymlinks(String root, Path full) {
        if (root.replaceAll("[/\\\\]+$", "").isEmpty()) {
            return;
        }
        Path canonRoot;
        try {
            canonRoot = Path.of(root).toRealPath();
        } catch (IOException e) {
            throw RpcException.internal(ACCESS_DENIED);
        }
        Path probe = full;
        Path canon;
        while (true) {
            try {
                canon = probe.toRealPath();
                break;
            } catch (IOException e) {
                if (Files.exists(probe, LinkOption.NOFOLLOW_LINKS) || probe.getFileName() == null || probe.getParent() == null) {
                    throw RpcException.internal(ACCESS_DENIED);
                }
                probe = probe.getParent();
            }
        }
        if (!canon.startsWith(canonRoot)) {
            throw RpcException.internal(ACCESS_DENIED);
        }
    }

    static Path resolveWithin(String root, String rel) {
        Path full = nodeResolve(root, rel);
        if (!isWithin(root, full)) {
            throw RpcException.internal(ACCESS_DENIED);
        }
        enforceSymlinks(root, full);
        return full;
    }

    void refuseIfRetired(String id) {
        if (CHECKOUT_ROOT.isBound()) {
            return;
        }
        store.tx(db -> store.findWorkspace(db, id))
             .filter(w -> "Retired".equals(w.str("status")))
             .ifPresent(w -> {
                 throw WorkspaceService.retired(id);
             });
    }

    // ---- methods -----------------------------------------------------------------------------

    private Object read(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        Long max = AssetService.maxBytes(p.raw().get("maxBytes"));
        Path full = resolveWithin(readRoot(id, GitService.gitRootId(p)), path);
        String content;
        try {
            byte[] bytes = Files.readAllBytes(full);
            content = StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (IOException e) {
            throw io(e);
        }
        if (max == null) {
            return content;
        }
        // bound_text: { content, truncated, totalBytes }.
        return GitService.boundText(content, max);
    }

    /** {@code require_u64}. */
    static long requireU64(Params p, String name) {
        if (p.raw().get(name) instanceof Long l && l >= 0) {
            return l;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    /** {@code validate_chunk_length}: 1 byte to 16 MiB. */
    static void validateChunkLength(long length) {
        if (length == 0) {
            throw RpcException.invalidParams("invalid params: length must be positive");
        }
        if (length > READ_CHUNK_MAX_BYTES) {
            throw RpcException.invalidParams("invalid params: length of " + length + " bytes exceeds the " + READ_CHUNK_MAX_BYTES + " byte cap");
        }
    }

    /**
     * {@code window_bytes}: one offset window of in-memory bytes as {@code {
     * content (base64), bytesRead, size }}.
     */
    static Map<String, Object> window(byte[] bytes, long offset, long length) {
        validateChunkLength(length);
        int start = (int) Math.min(offset, bytes.length);
        int len = (int) Math.min(length, bytes.length - start);
        var m = new LinkedHashMap<String, Object>();
        m.put("content", Base64.getEncoder().encodeToString(Arrays.copyOfRange(bytes, start, start + len)));
        m.put("bytesRead", (long) len);
        m.put("size", (long) bytes.length);
        return m;
    }

    private Map<String, Object> readChunk(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        long offset = requireU64(p, "offset");
        long length = requireU64(p, "length");
        String root = readRoot(id, GitService.gitRootId(p));
        if (root.isEmpty()) {
            throw RpcException.internal(ACCESS_DENIED);
        }
        validateChunkLength(length);
        Path full = resolveWithin(root, path);
        try {
            if (Files.isDirectory(full)) {
                throw RpcException.invalidParams("invalid params: path is a directory — file.readChunk serves regular files: " + path);
            }
            long size = Files.size(full);
            int len = offset >= size ? 0 : (int) Math.min(size - offset, length);
            byte[] buf = new byte[len];
            if (len > 0) {
                try (var f = new RandomAccessFile(full.toFile(), "r")) {
                    f.seek(offset);
                    f.readFully(buf);
                }
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("content", Base64.getEncoder().encodeToString(buf));
            m.put("bytesRead", (long) len);
            m.put("size", size);
            return m;
        } catch (FileNotFoundException e) {
            throw RpcException.internal(e.getMessage() != null && e.getMessage().contains("Permission denied")
                    ? "Permission denied (os error 13)"
                    : "No such file or directory (os error 2)");
        } catch (IOException e) {
            throw io(e);
        }
    }

    private Map<String, Object> write(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        String content = GitService.requireStr(p, "content");
        refuseIfRetired(id);
        Path full = resolveWithin(root(id), path);
        try {
            if (full.getParent() != null) {
                Files.createDirectories(full.getParent());
            }
            Files.writeString(full, content);
        } catch (IOException e) {
            throw io(e);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("path", path);
        m.put("size", (long) content.length()); // UTF-16 code units, as intentd counts
        return m;
    }

    private static String joinRel(String base, String name) {
        String b = base.strip();
        if (b.startsWith("./")) {
            b = b.substring(2);
        }
        b = b.replaceAll("^/+|/+$", "");
        return b.isEmpty() || b.equals(".")
                ? name
                : b + "/" + name;
    }

    /**
     * {@code file.list} ({@code [{ name, type }]}) and {@code file.tree}
     * ({@code [{ path, name, isDirectory }]}).
     */
    private List<Object> list(Params p, boolean tree) {
        String id = GitService.requireWorkspace(p);
        String path = p.raw().get("path") instanceof String s ? s : ".";
        Path full = resolveWithin(root(id), path);
        var out = new ArrayList<Object>();
        try (var dir = Files.newDirectoryStream(full)) {
            for (Path entry : dir) {
                String name = entry.getFileName().toString();
                boolean isDir = Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS);
                var m = new LinkedHashMap<String, Object>();
                if (tree) {
                    m.put("path", joinRel(path, name));
                    m.put("name", name);
                    m.put("isDirectory", isDir);
                } else {
                    m.put("name", name);
                    m.put("type", isDir ? "directory" : "file");
                }
                out.add(m);
            }
        } catch (IOException e) {
            throw io(e);
        }
        return out;
    }

    private Map<String, Object> delete(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        refuseIfRetired(id);
        Path full = resolveWithin(root(id), path);
        if (!Files.exists(full)) {
            throw RpcException.internal("File not found: " + path);
        }
        if (Files.isDirectory(full)) {
            throw RpcException.internal("Cannot delete directory with this method: " + path);
        }
        try {
            Files.delete(full);
        } catch (IOException e) {
            throw io(e);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("path", path);
        m.put("deleted", true);
        return m;
    }

    private Map<String, Object> mkdir(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        Path full = resolveWithin(root(id), path);
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("path", path);
        if (Files.exists(full)) {
            if (Files.isDirectory(full)) {
                m.put("existed", true);
                return m;
            }
            throw RpcException.internal("Path exists but is not a directory: " + path);
        }
        try {
            Files.createDirectories(full);
        } catch (IOException e) {
            throw io(e);
        }
        m.put("created", true);
        return m;
    }

    private Map<String, Object> rename(Params p) {
        String id = GitService.requireWorkspace(p);
        String oldPath = GitService.requireStr(p, "oldPath");
        String newPath = GitService.requireStr(p, "newPath");
        String root = root(id);
        Path oldFull = resolveWithin(root, oldPath);
        Path newFull = resolveWithin(root, newPath);
        if (!Files.exists(oldFull)) {
            throw RpcException.internal("Source file not found: " + oldPath);
        }
        if (Files.exists(newFull)) {
            throw RpcException.internal("Destination already exists: " + newPath);
        }
        boolean isDir = Files.isDirectory(oldFull, LinkOption.NOFOLLOW_LINKS);
        try {
            if (newFull.getParent() != null) {
                Files.createDirectories(newFull.getParent());
            }
            Files.move(oldFull, newFull, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw io(e);
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("oldPath", oldPath);
        m.put("newPath", newPath);
        m.put("renamed", true);
        m.put("isDirectory", isDir);
        return m;
    }

    private Map<String, Object> exists(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        Path full = resolveWithin(root(id), path);
        boolean exists = Files.exists(full);
        var m = new LinkedHashMap<String, Object>();
        m.put("exists", exists);
        m.put("isFile", exists && Files.isRegularFile(full));
        m.put("isDirectory", exists && Files.isDirectory(full));
        return m;
    }

    private static final DateTimeFormatter MTIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private Map<String, Object> stat(Params p) {
        String id = GitService.requireWorkspace(p);
        String path = GitService.requireStr(p, "path");
        Path full = resolveWithin(root(id), path);
        try {
            boolean link = Files.isSymbolicLink(full);
            if (!link && !Files.exists(full, LinkOption.NOFOLLOW_LINKS)) {
                throw new NoSuchFileException(full.toString());
            }
            var attrs = Files.readAttributes(full, PosixFileAttributes.class);
            long ms = attrs.lastModifiedTime().toMillis();
            String mtime = ms < 0 ? "1970-01-01T00:00:00.000Z" : MTIME.format(Instant.ofEpochMilli(ms));
            int mode = 0;
            for (PosixFilePermission perm : attrs.permissions()) {
                mode |= 1 << (8 - perm.ordinal());
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("size", attrs.size());
            m.put("mtime", mtime);
            m.put("isFile", attrs.isRegularFile());
            m.put("isDirectory", attrs.isDirectory());
            m.put("isSymlink", link);
            m.put("permissions", "0" + Integer.toOctalString(mode));
            return m;
        } catch (IOException e) {
            throw io(e);
        }
    }
}
