package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppPaths.Access;
import dev.intentapp.intentd.service.AppPaths.Policy;
import dev.intentapp.intentd.service.AppPaths.Root;

/**
 * The {@code app.fs.*} calls ({@code app_ops/fs.rs} with {@code
 * fs/at_unix.rs}): every path is resolved to its canonical form and checked
 * against the granted roots; the I/O then goes through directory handles
 * opened from {@code /} one component at a time without following links
 * ({@link SecureDirectoryStream}: {@code openat} / {@code fstatat} / {@code
 * unlinkat} / {@code renameat} with {@code O_NOFOLLOW}), so a link swapped in
 * after the check is refused rather than followed. {@code mkdir} has no
 * handle form in Java and creates by path under an opened parent.
 */
final class AppFs {
    static final int MAX_FS_BYTES = 16 * 1024 * 1024;
    private static final boolean MAC = System.getProperty("os.name", "")
            .toLowerCase()
            .contains("mac");
    private static final DateTimeFormatter ISO_MILLIS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private AppFs() {}

    enum Kind {
        FILE("file"),
        DIRECTORY("directory"),
        SYMLINK("symlink"),
        OTHER("other");

        final String wire;

        Kind(String wire) {
            this.wire = wire;
        }
    }

    record Stat(Kind kind, long size, FileTime modified,
                FileTime created) {}

    /** The policy and roots of one call ({@code FsCtx}). */
    record Ctx(Policy policy, List<Root> roots) {
        void check(Path p, Access access) {
            AppPaths.checkAccess(policy, roots, p, access);
        }
    }

    // ---- errors --------------------------------------------------------------------------

    static RpcException notFound() {
        return AppLibrary.refusal("file-not-found", "no such file or directory");
    }

    static boolean isLinkError(IOException e) {
        return FileService.ioText(e).contains("(os error 40)");
    }

    static boolean isNotEmpty(IOException e) {
        String t = FileService.ioText(e);
        return e instanceof DirectoryNotEmptyException || t.contains("(os error 39)") || t.contains("(os error 17)");
    }

    /** {@code io_error}. */
    static RpcException ioError(IOException e) {
        if (e instanceof NoSuchFileException || FileService.ioText(e).contains("(os error 2)")) {
            return notFound();
        }
        if (e instanceof FileAlreadyExistsException || FileService.ioText(e).contains("(os error 17)")) {
            return AppLibrary.refusal("file-exists", "the path exists");
        }
        if (isLinkError(e)) {
            return AppLibrary.invalidParams("a path component is a symlink");
        }
        return AppLibrary.invalidParams("file system error: " + FileService.ioText(e));
    }

    // ---- handles (at_unix.rs) ------------------------------------------------------------

    /** A directory handle; closing it closes the descriptor. */
    static final class Dir implements AutoCloseable {
        final SecureDirectoryStream<Path> sds;

        Dir(SecureDirectoryStream<Path> sds) {
            this.sds = sds;
        }

        @Override
        public void close() {
            try {
                sds.close();
            } catch (IOException ignored) {
                // Closing a directory handle.
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Dir root() throws IOException {
        var ds = Files.newDirectoryStream(Path.of("/"));
        if (!(ds instanceof SecureDirectoryStream<?> s)) {
            ds.close();
            throw new IOException("secure directory handles are not supported here");
        }
        return new Dir((SecureDirectoryStream<Path>) s);
    }

    private static Dir child(Dir dir, Path name) throws IOException {
        return new Dir(dir.sds.newDirectoryStream(name, LinkOption.NOFOLLOW_LINKS));
    }

    /**
     * {@code open_dir}: from {@code /}, one component at a time, no link
     * followed.
     */
    static Dir openDir(Path dir) throws IOException {
        Dir fd = root();
        try {
            for (Path name : dir) {
                Dir next = child(fd, name);
                fd.close();
                fd = next;
            }
            return fd;
        } catch (IOException | RuntimeException e) {
            fd.close();
            throw e;
        }
    }

    record Parent(Dir dir, Path name) {}

    static Parent parent(Path path) throws IOException {
        Path parent = path.getParent();
        Path name = path.getFileName();
        if (parent == null || name == null) {
            throw new IOException("the path has no parent");
        }
        return new Parent(openDir(parent), name);
    }

    private static Stat toStat(PosixFileAttributes a) {
        Kind kind = a.isSymbolicLink()
                ? Kind.SYMLINK
                : a.isDirectory()
                        ? Kind.DIRECTORY
                        : a.isRegularFile() ? Kind.FILE : Kind.OTHER;
        return new Stat(kind, a.size(), a.lastModifiedTime(),
                MAC ? a.creationTime() : null);
    }

    static Stat lstatIn(Dir dir, Path name) throws IOException {
        var view = dir.sds.getFileAttributeView(name, PosixFileAttributeView.class, LinkOption.NOFOLLOW_LINKS);
        return toStat(view.readAttributes());
    }

    static Stat statDir(Dir dir) throws IOException {
        return toStat(dir.sds.getFileAttributeView(PosixFileAttributeView.class)
                         .readAttributes());
    }

    enum Open {
        READ,
        CREATE_NEW,
        APPEND
    }

    static SeekableByteChannel openIn(Dir dir, Path name, Open how) throws IOException {
        Set<OpenOption> opts = switch (how) {
            case READ -> Set.of(StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
            case CREATE_NEW -> Set.of(StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW, LinkOption.NOFOLLOW_LINKS);
            case APPEND -> Set.of(StandardOpenOption.WRITE, StandardOpenOption.APPEND, StandardOpenOption.CREATE, LinkOption.NOFOLLOW_LINKS);
        };
        return how == Open.READ ? dir.sds.newByteChannel(name, opts) : dir.sds.newByteChannel(name, opts, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-r--r--")));
    }

    static void mkdirAt(Path path) throws IOException {
        Files.createDirectory(path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwxr-xr-x")));
    }

    /**
     * {@code mkdir_in}: create {@code name} in an opened parent (by path; see
     * the class note).
     */
    static void mkdirIn(Path parentPath, Dir dir, Path name) throws IOException {
        lstatInMissing(dir, name);
        mkdirAt(parentPath.resolve(name));
    }

    private static void lstatInMissing(Dir dir, Path name) throws IOException {
        try {
            lstatIn(dir, name);
            throw new FileAlreadyExistsException(name.toString());
        } catch (NoSuchFileException expected) {
            // Free to create.
        }
    }

    /**
     * {@code mkdir_all}: every component created or kept, each opened without
     * following links.
     */
    static void mkdirAll(Path path) throws IOException {
        Dir fd = root();
        try {
            Path cur = Path.of("/");
            for (Path name : path) {
                cur = cur.resolve(name);
                try {
                    mkdirAt(cur);
                } catch (FileAlreadyExistsException ignored) {
                    // Kept.
                }
                Dir next = child(fd, name);
                fd.close();
                fd = next;
            }
        } finally {
            fd.close();
        }
    }

    static void unlinkIn(Dir dir, Path name, boolean isDir) throws IOException {
        if (isDir) {
            dir.sds.deleteDirectory(name);
        } else {
            dir.sds.deleteFile(name);
        }
    }

    static void renameIn(Dir dir, Path from, Path to) throws IOException {
        dir.sds.move(from, dir.sds, to);
    }

    record Entry(String name, Path raw, Stat stat) {}

    /**
     * {@code entries}: every name but {@code .} / {@code ..} with its lstat;
     * unreadable ones skipped.
     */
    static List<Entry> entries(Path dirPath) throws IOException {
        var out = new ArrayList<Entry>();
        try (Dir d = openDir(dirPath)) {
            for (Path p : d.sds) {
                Path name = p.getFileName();
                try {
                    out.add(new Entry(name.toString(), name, lstatIn(d, name)));
                } catch (IOException ignored) {
                    // Gone or unreadable.
                }
            }
        }
        return out;
    }

    static void removeTreeIn(Dir dir, Path name) throws IOException {
        try (Dir sub = child(dir, name)) {
            var children = new ArrayList<Path>();
            for (Path p : sub.sds) {
                children.add(p.getFileName());
            }
            for (Path c : children) {
                Stat st;
                try {
                    st = lstatIn(sub, c);
                } catch (IOException e) {
                    continue;
                }
                if (st.kind() == Kind.DIRECTORY) {
                    removeTreeIn(sub, c);
                } else {
                    unlinkIn(sub, c, false);
                }
            }
        }
        unlinkIn(dir, name, true);
    }

    // ---- calls (fs.rs) -------------------------------------------------------------------

    static Object isoTs(FileTime t) {
        if (t == null) {
            return null;
        }
        Instant i = t.toInstant();
        return ISO_MILLIS.format(i);
    }

    static Path reqPath(Params p) {
        Object v = p.raw().get("path");
        if (v instanceof String s) {
            return AppPaths.resolve(s);
        }
        if (v == null) {
            throw AppLibrary.invalidParams("path is required");
        }
        throw AppLibrary.invalidParams("path must be a string");
    }

    static Stat lstat(Path p) {
        try {
            if (p.getParent() == null) {
                try (Dir dir = openDir(p)) {
                    return statDir(dir);
                }
            }
            var par = parent(p);
            try (Dir dir = par.dir()) {
                return lstatIn(dir, par.name());
            }
        } catch (IOException e) {
            throw ioError(e);
        }
    }

    static Map<String, Object> stat(Ctx ctx, Params params) {
        Path p = reqPath(params);
        ctx.check(p, Access.READ);
        Stat st = lstat(p);
        var out = new LinkedHashMap<String, Object>();
        out.put("path", AppPaths.shown(p));
        out.put("type", st.kind().wire);
        out.put("sizeBytes", st.size());
        out.put("modifiedAt", isoTs(st.modified()));
        out.put("createdAt", isoTs(st.created()));
        return out;
    }

    static Map<String, Object> list(Ctx ctx, Params params) {
        Path p = reqPath(params);
        Path root = AppPaths.checkAccess(ctx.policy(), ctx.roots(), p, Access.READ).path();
        Long rawLimit = AppLibrary.optU64(params, "limit");
        long limit = rawLimit == null ? 200 : rawLimit;
        if (limit < 1 || limit > 1000) {
            throw AppLibrary.invalidParams("limit must be 1–1000");
        }
        Object ih = params.raw().get("includeHidden");
        boolean includeHidden;
        if (ih == null) {
            includeHidden = true;
        } else if (ih instanceof Boolean b) {
            includeHidden = b;
        } else {
            throw AppLibrary.invalidParams("includeHidden must be a boolean");
        }
        String cursor = AppLibrary.optStr(params, "cursor");
        String after = cursor == null ? null : AppLibrary.decodeCursor(cursor);
        if (lstat(p).kind() != Kind.DIRECTORY) {
            throw AppLibrary.invalidParams("path is not a directory");
        }
        List<Entry> all;
        try {
            all = entries(p);
        } catch (IOException e) {
            throw ioError(e);
        }
        var kept = new ArrayList<Entry>();
        for (Entry e : all) {
            if (!includeHidden && e.name().startsWith(".")) {
                continue;
            }
            if (!ctx.policy().rootReaches(root, p.resolve(e.raw()))) {
                continue;
            }
            if (after != null && AppBundle.compareBytes(e.name(), after) <= 0) {
                continue;
            }
            kept.add(e);
        }
        kept.sort((a, b) -> AppBundle.compareBytes(a.name(), b.name()));
        String next = null;
        if (kept.size() > limit) {
            kept.subList((int) limit, kept.size()).clear();
            next = AppBundle.hex(kept.getLast()
                    .name()
                    .getBytes(StandardCharsets.UTF_8));
        }
        var entriesOut = new ArrayList<Object>();
        for (Entry e : kept) {
            var m = new LinkedHashMap<String, Object>();
            m.put("name", e.name());
            m.put("type", e.stat().kind().wire);
            m.put("sizeBytes", e.stat().size());
            m.put("modifiedAt", isoTs(e.stat().modified()));
            entriesOut.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("entries", entriesOut);
        out.put("nextCursor", next);
        return out;
    }

    static Map<String, Object> read(Ctx ctx, Params params) {
        Path p = reqPath(params);
        ctx.check(p, Access.READ);
        Long rawOffset = AppLibrary.optU64(params, "offset");
        long offset = rawOffset == null ? 0 : rawOffset;
        Long rawLength = AppLibrary.optU64(params, "length");
        long length = rawLength == null ? MAX_FS_BYTES : rawLength;
        if (length < 1 || length > MAX_FS_BYTES) {
            throw AppLibrary.invalidParams("length must be 1–16777216");
        }
        try {
            var par = parent(p);
            try (Dir dir = par.dir()) {
                Stat st = lstatIn(dir, par.name());
                if (st.kind() == Kind.SYMLINK) {
                    throw AppLibrary.invalidParams("a path component is a symlink");
                }
                if (st.kind() != Kind.FILE) {
                    throw AppLibrary.invalidParams("path is not a file");
                }
                try (var ch = openIn(dir, par.name(), Open.READ)) {
                    long size = ch.size();
                    var buf = new ByteArrayOutputStream();
                    if (offset < size) {
                        ch.position(offset);
                        ByteBuffer bb = ByteBuffer.allocate((int) Math.min(64 * 1024, length));
                        long left = length;
                        while (left > 0) {
                            bb.clear();
                            bb.limit((int) Math.min(bb.capacity(), left));
                            int n = ch.read(bb);
                            if (n <= 0) {
                                break;
                            }
                            buf.write(bb.array(), 0, n);
                            left -= n;
                        }
                    }
                    byte[] bytes = buf.toByteArray();
                    var out = new LinkedHashMap<String, Object>();
                    out.put("contentBase64", Base64.getEncoder().encodeToString(bytes));
                    out.put("sizeBytes", size);
                    out.put("offset", offset);
                    out.put("bytesRead", (long) bytes.length);
                    out.put("eof", offset + bytes.length >= size);
                    return out;
                }
            }
        } catch (IOException e) {
            throw ioError(e);
        }
    }

    static Map<String, Object> write(Ctx ctx, Params params) {
        Path p = reqPath(params);
        ctx.check(p, Access.WRITE);
        Object raw = params.raw().get("contentBase64");
        byte[] content;
        if (raw instanceof String s) {
            try {
                content = AssetService.decodeStandard(s);
            } catch (IllegalArgumentException e) {
                throw AppLibrary.invalidParams("contentBase64 is not base64");
            }
        } else if (raw == null) {
            throw AppLibrary.invalidParams("contentBase64 is required");
        } else {
            throw AppLibrary.invalidParams("contentBase64 must be a string");
        }
        if (content.length > MAX_FS_BYTES) {
            throw AppLibrary.invalidParams("content is larger than 16 MiB");
        }
        String mode = AppLibrary.optStr(params, "mode");
        if (mode == null) {
            mode = "overwrite";
        }
        if (!List.of("overwrite", "create", "append").contains(mode)) {
            throw AppLibrary.invalidParams("mode must be overwrite, create or append");
        }
        boolean createParents = AppLibrary.optBool(params, "createParents");
        Path parentPath = p.getParent();
        if (parentPath == null) {
            throw AppLibrary.invalidParams("path has no parent");
        }
        try (Dir dir = openParent(parentPath, createParents)) {
            Path name = p.getFileName();
            try {
                if (lstatIn(dir, name).kind() == Kind.DIRECTORY) {
                    throw AppLibrary.invalidParams("path is a directory");
                }
            } catch (IOException ignored) {
                // Not there yet.
            }
            try {
                switch (mode) {
                    case "create" -> {
                        try (var ch = openIn(dir, name, Open.CREATE_NEW)) {
                            writeAll(ch, content);
                        }
                    }
                    case "append" -> {
                        try (var ch = openIn(dir, name, Open.APPEND)) {
                            writeAll(ch, content);
                        }
                    }
                    default -> {
                        Path tmp = Path.of(".intent-app-write-" + UUID.randomUUID()
                                .toString()
                                .replace("-", ""));
                        try {
                            try (var ch = openIn(dir, tmp, Open.CREATE_NEW)) {
                                writeAll(ch, content);
                                if (ch instanceof FileChannel fc) {
                                    fc.force(true);
                                }
                            }
                            renameIn(dir, tmp, name);
                        } catch (IOException e) {
                            try {
                                unlinkIn(dir, tmp, false);
                            } catch (IOException ignored) {
                                // Best effort.
                            }
                            throw e;
                        }
                    }
                }
            } catch (IOException e) {
                throw ioError(e);
            }
            long size;
            try {
                size = lstatIn(dir, name).size();
            } catch (IOException e) {
                size = 0;
            }
            return Map.of("sizeBytes", size);
        }
    }

    private static Dir openParent(Path parentPath, boolean createParents) {
        try {
            try {
                return openDir(parentPath);
            } catch (NoSuchFileException e) {
                if (!createParents) {
                    throw e;
                }
                mkdirAll(parentPath);
                return openDir(parentPath);
            }
        } catch (IOException e) {
            throw ioError(e);
        }
    }

    private static void writeAll(SeekableByteChannel ch, byte[] content) throws IOException {
        ByteBuffer bb = ByteBuffer.wrap(content);
        while (bb.hasRemaining()) {
            ch.write(bb);
        }
    }

    static Map<String, Object> mkdir(Ctx ctx, Params params) {
        Path p = reqPath(params);
        ctx.check(p, Access.WRITE);
        boolean recursive = AppLibrary.optBool(params, "recursive");
        Stat existing;
        try {
            existing = lstat(p);
        } catch (RpcException e) {
            existing = null;
        }
        if (existing != null) {
            if (existing.kind() == Kind.DIRECTORY) {
                return Map.of("created", false);
            }
            throw AppLibrary.invalidParams("path exists and is not a directory");
        }
        try {
            if (recursive) {
                mkdirAll(p);
            } else {
                var par = parent(p);
                try (Dir dir = par.dir()) {
                    mkdirIn(p.getParent(), dir, par.name());
                }
            }
        } catch (IOException e) {
            throw ioError(e);
        }
        return Map.of("created", true);
    }

    static Map<String, Object> delete(Ctx ctx, Params params) {
        String raw = AppLibrary.reqStr(params, "path");
        if (AppPaths.hasDotSegment(raw)) {
            throw AppLibrary.invalidParams("path segments must not be . or ..");
        }
        Path rawPath;
        try {
            rawPath = Path.of(raw);
        } catch (InvalidPathException e) {
            throw AppLibrary.invalidParams("path must be an absolute path of at most 4096 bytes without NUL");
        }
        Path nameP = rawPath.getFileName();
        if (nameP == null) {
            throw AppLibrary.invalidParams("path has no parent");
        }
        Path parentRaw = rawPath.getParent();
        Path parent = AppPaths.resolve(parentRaw == null ? "" : parentRaw.toString());
        Path p = parent.resolve(nameP);
        Path root = AppPaths.checkAccess(ctx.policy(), ctx.roots(), p, Access.WRITE).path();
        if (ctx.roots()
               .stream()
               .anyMatch(r -> r.path().equals(p))) {
            throw AppPaths.outsideRoot("outside-root", p);
        }
        boolean recursive = AppLibrary.optBool(params, "recursive");
        Dir opened;
        try {
            opened = openDir(parent);
        } catch (NoSuchFileException e) {
            return Map.of("deleted", false);
        } catch (IOException e) {
            throw ioError(e);
        }
        try (Dir dir = opened) {
            Stat st;
            try {
                st = lstatIn(dir, nameP);
            } catch (IOException e) {
                return Map.of("deleted", false);
            }
            if (st.kind() == Kind.DIRECTORY) {
                if (ctx.policy().touchesBlocked(p) || ctx.policy().cutsSensitive(root, p)) {
                    throw AppPaths.outsideRoot("blocked", p);
                }
                if (recursive) {
                    try {
                        removeTreeIn(dir, nameP);
                    } catch (IOException e) {
                        throw ioError(e);
                    }
                } else {
                    try {
                        unlinkIn(dir, nameP, true);
                    } catch (IOException e) {
                        if (isNotEmpty(e)) {
                            throw AppLibrary.invalidParams("the directory is not empty; pass recursive: true");
                        }
                        throw ioError(e);
                    }
                }
            } else {
                try {
                    unlinkIn(dir, nameP, false);
                } catch (IOException e) {
                    throw ioError(e);
                }
            }
            return Map.of("deleted", true);
        }
    }
}
