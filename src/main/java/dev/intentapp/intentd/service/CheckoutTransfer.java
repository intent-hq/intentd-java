package dev.intentapp.intentd.service;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code ws.file.pull}: copy a file or folder from one agent's checkout into
 * another's, in ranged pieces (monorepo {@code
 * docs/protocol/methods/files-terminal-browser.md} "Agent file pull";
 * intentd {@code checkout_transfer.rs}).
 *
 * <p>The source answers {@link PieceSource#read}: its first piece makes a
 * snapshot outside the checkout (a copy of the file, or the folder packed as
 * one pax tar archive) named by a {@code transferId}, so later pieces read
 * fixed bytes. The caller's side drives {@link #pullInto}: it asks for each
 * piece where its copy ends, writes them to a part file under the
 * checkout's git-ignored {@code .intent/pulls/}, and keeps the copy only when
 * its size and sha256 match the first piece's. Port difference: the writes
 * are path-based with no-follow checks on every step, not descriptor-based
 * ({@code place.rs}), so a concurrent swap of a parent for a link between a
 * check and a write is not excluded.
 */
final class CheckoutTransfer {
    static final long MAX_PULL_BYTES = 209_715_200L;
    static final long MAX_PULL_ENTRIES = 100_000L;
    static final int MAX_PIECE_BYTES = 4_194_304;
    static final long SNAPSHOT_IDLE_TTL_MS = 2 * 60_000L;
    static final int MAX_SNAPSHOTS_PER_SOURCE = 4;
    static final String PULLS_DIR = ".intent/pulls";

    private CheckoutTransfer() {}

    // ---- errors ------------------------------------------------------------------------------------

    static RpcException refused(String code, Object detail) {
        return RpcException.invalidParams("file-pull-" + code + ": " + detail);
    }

    static RpcException outside(String path) {
        return refused("outside-checkout", path);
    }

    static RpcException mismatch(String detail) {
        return refused("mismatch", detail);
    }

    static RpcException conflict(String to, String why) {
        return refused("destination-conflict", to + ": " + why);
    }

    private static RpcException io(String context, IOException e) {
        return RpcException.internal("file pull: " + context + ": " + e.getMessage());
    }

    // ---- paths -------------------------------------------------------------------------------------

    static boolean isGit(String part) {
        return part.equalsIgnoreCase(".git");
    }

    /**
     * {@code plain_parts}: the parts of a plain relative path (no {@code ..},
     * not absolute, no {@code .git} at any depth); null otherwise. {@code ""}
     * and {@code .} are the checkout itself.
     */
    static List<String> plainParts(String rel) {
        if (rel.startsWith("/") || rel.indexOf('\0') >= 0) {
            return null;
        }
        var parts = new ArrayList<String>();
        for (String part : rel.split("/")) {
            if (part.isEmpty() || part.equals(".")) {
                continue;
            }
            if (part.equals("..") || isGit(part)) {
                return null;
            }
            parts.add(part);
        }
        return parts;
    }

    /** Whether {@code canonical} lies in {@code root} outside any {@code .git}. */
    static boolean confined(Path root, Path canonical) {
        if (!canonical.startsWith(root)) {
            return false;
        }
        for (Path part : root.relativize(canonical)) {
            if (isGit(part.toString())) {
                return false;
            }
        }
        return true;
    }

    private static Path join(Path root, List<String> parts) {
        Path p = root;
        for (String part : parts) {
            p = p.resolve(part);
        }
        return p;
    }

    /** The canonical checkout and the canonical form of {@code rel} in it. */
    static Path[] resolveSource(Path checkout, String rel) {
        var parts = plainParts(rel);
        if (parts == null) {
            throw outside(rel);
        }
        Path root;
        try {
            root = checkout.toRealPath();
        } catch (IOException e) {
            throw refused("source-unavailable", "the agent's checkout is gone");
        }
        Path canonical;
        try {
            canonical = join(root, parts).toRealPath();
        } catch (IOException e) {
            // A broken link reads as missing, wherever it pointed.
            throw refused("not-found", rel);
        }
        if (!confined(root, canonical)) {
            throw outside(rel);
        }
        return new Path[] {root, canonical};
    }

    static String sha256(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            var md = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[64 * 1024];
            int n;
            while ((n = in.read(buf)) > 0) {
                md.update(buf, 0, n);
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- pieces ------------------------------------------------------------------------------------

    /** One piece: {@code FilePullPiece}. */
    record Piece(
            String kind,
            long size,
            long offset,
            String data,
            String sha256,
            String transferId,
            Long skipped) {
        Map<String, Object> toMap() {
            var m = new LinkedHashMap<String, Object>();
            m.put("kind", kind);
            m.put("size", size);
            m.put("offset", offset);
            m.put("data", data);
            if (sha256 != null) {
                m.put("sha256", sha256);
            }
            m.put("transferId", transferId);
            if (skipped != null) {
                m.put("skipped", skipped);
            }
            return m;
        }

        /** A closed {@code FilePullPiece}; null when malformed. */
        static Piece of(Object raw) {
            if (!(raw instanceof Map<?, ?> m)
                    || !Set.of("kind", "size", "offset", "data", "sha256", "transferId",
                            "skipped")
                            .containsAll(m.keySet())
                    || !(m.get("kind") instanceof String kind)
                    || !(kind.equals("file") || kind.equals("directory"))
                    || !(m.get("size") instanceof Number size)
                    || !(m.get("offset") instanceof Number offset)
                    || !(m.get("data") instanceof String data)
                    || !(m.get("transferId") instanceof String transferId)
                    || m.get("sha256") != null && !(m.get("sha256") instanceof String)
                    || m.get("skipped") != null && !(m.get("skipped") instanceof Number)) {
                return null;
            }
            return new Piece(
                    kind,
                    size.longValue(),
                    offset.longValue(),
                    data,
                    (String) m.get("sha256"),
                    transferId,
                    m.get("skipped") instanceof Number n ? n.longValue() : null);
        }
    }

    /** What a destination asks a source for: one piece. */
    record PieceRequest(String path, long offset, long length,
                        String transferId) {}

    // ---- source ------------------------------------------------------------------------------------

    /**
     * Serves pieces of files and folders in agents' checkouts from snapshots
     * under its staging folder. A snapshot lives until its last piece is
     * read, it sits idle past the TTL, or its source is forgotten.
     */
    static final class PieceSource {
        private static final class Snapshot {
            final String source;
            final String path;
            final Path file;
            String kind = "file";
            long size;
            long used = System.nanoTime();
            boolean ready;

            Snapshot(String source, String path, Path file) {
                this.source = source;
                this.path = path;
                this.file = file;
            }
        }

        private final Path staging;
        private final long cap;
        private final long maxEntries;
        private final Map<String, Snapshot> snapshots = new HashMap<>();

        PieceSource(Path staging) {
            this(staging, MAX_PULL_BYTES, MAX_PULL_ENTRIES);
        }

        PieceSource(Path staging, long cap, long maxEntries) {
            this.staging = staging;
            this.cap = cap;
            this.maxEntries = maxEntries;
        }

        private synchronized void removeWhere(Predicate<Snapshot> doomed) {
            snapshots.values().removeIf(s -> {
                if (doomed.test(s)) {
                    try {
                        Files.deleteIfExists(s.file);
                    } catch (IOException e) {
                        // left for the next start's cleanup
                    }
                    return true;
                }
                return false;
            });
        }

        /** Removes every ready snapshot idle past the TTL. */
        void sweep() {
            long now = System.nanoTime();
            removeWhere(s -> s.ready && now - s.used >= SNAPSHOT_IDLE_TTL_MS * 1_000_000L);
        }

        /** Removes every snapshot of {@code source} (its checkout is gone). */
        void forget(String source) {
            removeWhere(s -> s.source.equals(source));
        }

        /** Removes snapshot {@code transferId} (its pull failed). */
        synchronized void release(String transferId) {
            var s = snapshots.remove(transferId);
            if (s != null) {
                try {
                    Files.deleteIfExists(s.file);
                } catch (IOException e) {
                    // left for the next start's cleanup
                }
            }
        }

        /**
         * One piece of {@code read.path} in {@code checkout}, the checkout of
         * agent {@code source}. Without a transfer id the piece starts a
         * snapshot (offset 0 only); with one it reads that snapshot, which
         * must be {@code source}'s for the same path.
         */
        Piece read(String source, Path checkout, PieceRequest read) {
            sweep();
            long length = Math.min(read.length(), MAX_PIECE_BYTES);
            String id;
            String firstSha = null;
            Long skipped = null;
            if (read.transferId() != null) {
                if (read.offset() == 0) {
                    throw mismatch("a transferId names only pieces past offset 0");
                }
                id = read.transferId();
            } else {
                if (read.offset() != 0) {
                    throw mismatch("a piece past offset 0 needs its transferId");
                }
                var made = snapshot(source, checkout, read.path());
                id = made[0];
                firstSha = made[1];
                skipped = made[2] == null ? null : Long.parseLong(made[2]);
            }
            Path file;
            String kind;
            long size;
            synchronized (this) {
                var s = snapshots.get(id);
                if (s == null
                        || !s.ready
                        || !s.source.equals(source)
                        || !s.path.equals(read.path())) {
                    throw refused("transfer-expired", "no live snapshot; pull again");
                }
                s.used = System.nanoTime();
                file = s.file;
                kind = s.kind;
                size = s.size;
            }
            if (read.offset() >= size && !(read.offset() == 0 && size == 0)) {
                throw mismatch("offset " + read.offset() + " is at or past the end (" + size + " bytes)");
            }
            byte[] data;
            try (var ch = FileChannel.open(file, StandardOpenOption.READ)) {
                ch.position(read.offset());
                var buf = ByteBuffer.allocate((int) Math.min(length, Math.max(0, size - read.offset())));
                while (buf.hasRemaining() && ch.read(buf) > 0) {
                    // fill
                }
                data = Arrays.copyOf(buf.array(), buf.position());
            } catch (IOException e) {
                throw io("read the snapshot", e);
            }
            if (read.offset() + data.length >= size) {
                removeWhere(s -> s.file.equals(file));
            }
            return new Piece(
                    kind,
                    size,
                    read.offset(),
                    Base64.getEncoder().encodeToString(data),
                    firstSha,
                    id,
                    skipped);
        }

        /** {id, sha256, skipped or null}. */
        private String[] snapshot(String source, Path checkout, String rel) {
            Path[] resolved = resolveSource(checkout, rel);
            String id = UUID.randomUUID()
                            .toString()
                            .replace("-", "");
            Path file = staging.resolve(id);
            synchronized (this) {
                long live = snapshots.values()
                                     .stream()
                                     .filter(s -> s.source.equals(source))
                                     .count();
                if (live >= MAX_SNAPSHOTS_PER_SOURCE) {
                    throw refused("busy", "agent " + source + " already serves " + MAX_SNAPSHOTS_PER_SOURCE + " pulls; retry later");
                }
                snapshots.put(id, new Snapshot(source, rel, file));
            }
            String kind;
            long size;
            Long skipped = null;
            String sha;
            try {
                Files.createDirectories(staging);
                BasicFileAttributes meta;
                try {
                    meta = Files.readAttributes(resolved[1], BasicFileAttributes.class);
                } catch (IOException e) {
                    throw refused("not-found", rel);
                }
                if (meta.isRegularFile()) {
                    kind = "file";
                    size = copyFile(resolved[0], resolved[1], file, cap, rel);
                } else if (meta.isDirectory()) {
                    kind = "directory";
                    long[] packed = TarPack.pack(resolved[0], resolved[1], file, cap, maxEntries);
                    size = packed[0];
                    skipped = packed[1];
                } else {
                    throw refused("not-found", rel);
                }
                sha = sha256(file);
            } catch (OverCap e) {
                drop(id, file);
                throw refused("too-large", rel + " is over the limit of " + cap + " bytes or " + maxEntries + " entries");
            } catch (IOException e) {
                drop(id, file);
                throw io("make the snapshot", e);
            } catch (RuntimeException e) {
                drop(id, file);
                throw e;
            }
            synchronized (this) {
                var s = snapshots.get(id);
                if (s == null) {
                    // Forgotten while it was made: its checkout went away.
                    try {
                        Files.deleteIfExists(file);
                    } catch (IOException ignored) {
                        // swept later
                    }
                    throw refused("source-unavailable", "the agent's checkout went away");
                }
                s.kind = kind;
                s.size = size;
                s.used = System.nanoTime();
                s.ready = true;
            }
            return new String[] {id, sha,
                    skipped == null ? null : skipped.toString()};
        }

        private synchronized void drop(String id, Path file) {
            snapshots.remove(id);
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // swept later
            }
        }
    }

    /** A snapshot stopped at a cap. */
    static final class OverCap extends IOException {
        OverCap() {
            super("over-cap");
        }
    }

    /**
     * Opens {@code canonical} (already resolved inside {@code root}) without
     * following a final link, and checks the path is still a confined regular
     * file.
     */
    static InputStream openConfined(Path root, Path canonical, String shown) {
        FileChannel ch;
        try {
            ch = FileChannel.open(canonical, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
        } catch (IOException e) {
            throw outside(shown);
        }
        try {
            Path again = canonical.toRealPath();
            var there = Files.readAttributes(again, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!again.equals(canonical) || !confined(root, again) || !there.isRegularFile()) {
                ch.close();
                throw outside(shown);
            }
        } catch (IOException e) {
            try {
                ch.close();
            } catch (IOException ignored) {
                // closing a read channel
            }
            throw outside(shown);
        }
        return Channels.newInputStream(ch);
    }

    private static long copyFile(Path root, Path source, Path dest,
            long cap, String shown)
            throws IOException {
        try (InputStream in = openConfined(root, source, shown);
             OutputStream out = Files.newOutputStream(dest, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            byte[] buf = new byte[64 * 1024];
            long copied = 0;
            int n;
            while ((n = in.read(buf)) > 0) {
                copied += n;
                if (copied > cap) {
                    throw new OverCap();
                }
                out.write(buf, 0, n);
            }
            return copied;
        }
    }

    // ---- pax tar -------------------------------------------------------------------------------------

    /**
     * The pax tar of a folder snapshot: regular files, folders and pax path
     * records only.
     */
    static final class TarPack {
        private final OutputStream out;
        private final Path root;
        private final long cap;
        private final long maxEntries;
        private long written;
        private long entries;
        private long skipped;
        private final List<Path> ancestors = new ArrayList<>();

        private TarPack(OutputStream out, Path root, long cap,
                        long maxEntries) {
            this.out = out;
            this.root = root;
            this.cap = cap;
            this.maxEntries = maxEntries;
        }

        /** {archive size, skipped}. */
        static long[] pack(Path root, Path dir, Path archive,
                           long cap, long maxEntries)
                throws IOException {
            try (var out = new BufferedOutputStream(Files.newOutputStream(archive, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE))) {
                var p = new TarPack(out, root, cap, maxEntries);
                p.ancestors.add(dir);
                p.walk(dir, "");
                p.write(new byte[1024]);
                return new long[] {p.written, p.skipped};
            }
        }

        private void write(byte[] b) throws IOException {
            write(b, 0, b.length);
        }

        private void write(byte[] b, int off, int len) throws IOException {
            if (written + len > cap) {
                throw new OverCap();
            }
            out.write(b, off, len);
            written += len;
        }

        private void walk(Path dir, String rel) throws IOException {
            var names = new ArrayList<String>();
            try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
                for (Path p : ds) {
                    names.add(p.getFileName().toString());
                }
            }
            Collections.sort(names);
            for (String name : names) {
                String entryRel = rel.isEmpty() ? name : rel + "/" + name;
                Path canonical;
                try {
                    canonical = dir.resolve(name).toRealPath();
                } catch (IOException e) {
                    skipped++;
                    continue;
                }
                if (isGit(name) || !confined(root, canonical)) {
                    skipped++;
                    continue;
                }
                BasicFileAttributes meta;
                try {
                    meta = Files.readAttributes(canonical, BasicFileAttributes.class);
                } catch (IOException e) {
                    skipped++;
                    continue;
                }
                if (meta.isDirectory()) {
                    if (ancestors.contains(canonical)) {
                        skipped++;
                        continue;
                    }
                    entry(entryRel, '5', 0755, 0);
                    ancestors.add(canonical);
                    walk(canonical, entryRel);
                    ancestors.removeLast();
                } else if (meta.isRegularFile()) {
                    InputStream in;
                    try {
                        in = openConfined(root, canonical, "");
                    } catch (RpcException e) {
                        skipped++;
                        continue;
                    }
                    try (in) {
                        long size = meta.size();
                        boolean exec;
                        try {
                            exec = Files.getPosixFilePermissions(canonical)
                                    .stream()
                                    .anyMatch(perm -> perm == PosixFilePermission.OWNER_EXECUTE || perm == PosixFilePermission.GROUP_EXECUTE || perm == PosixFilePermission.OTHERS_EXECUTE);
                        } catch (UnsupportedOperationException e) {
                            exec = false;
                        }
                        entry(entryRel, '0', exec ? 0755 : 0644, size);
                        byte[] buf = new byte[64 * 1024];
                        long left = size;
                        while (left > 0) {
                            int n = in.read(buf, 0, (int) Math.min(buf.length, left));
                            if (n <= 0) {
                                throw RpcException.invalidParams("file-pull-source-unavailable: a file changed while the folder was packed; retry the pull");
                            }
                            write(buf, 0, n);
                            left -= n;
                        }
                        pad(size);
                    }
                } else {
                    skipped++;
                }
            }
        }

        private void pad(long size) throws IOException {
            int rem = (int) (size % 512);
            if (rem != 0) {
                write(new byte[512 - rem]);
            }
        }

        private void entry(String rel, char type, int mode,
                           long size)
                throws IOException {
            entries++;
            if (entries > maxEntries) {
                throw new OverCap();
            }
            byte[] name = rel.getBytes(StandardCharsets.UTF_8);
            if (name.length > 100) {
                String rec = paxRecord("path", rel);
                byte[] body = rec.getBytes(StandardCharsets.UTF_8);
                write(header("PaxHeaders/" + shortName(rel), 'x', 0644, body.length));
                write(body);
                pad(body.length);
                write(header(shortName(rel), type, mode, size));
            } else {
                write(header(rel, type, mode, size));
            }
        }

        private static String shortName(String rel) {
            String last = rel.substring(rel.lastIndexOf('/') + 1);
            var sb = new StringBuilder();
            last.codePoints()
                .limit(90)
                .forEach(sb::appendCodePoint);
            String s = sb.toString();
            while (s.getBytes(StandardCharsets.UTF_8).length > 90) {
                s = s.substring(0, s.length() - 1);
            }
            return s;
        }

        static String paxRecord(String key, String value) {
            String body = " " + key + "=" + value + "\n";
            int bodyLen = body.getBytes(StandardCharsets.UTF_8).length;
            int len = bodyLen + 1;
            while (Integer.toString(len).length() + bodyLen != len) {
                len = Integer.toString(len).length() + bodyLen;
            }
            return len + body;
        }

        static byte[] header(String name, char type, int mode,
                             long size) {
            byte[] h = new byte[512];
            put(h, 0, 100, name.getBytes(StandardCharsets.UTF_8));
            octal(h, 100, 8, mode);
            octal(h, 108, 8, 0);
            octal(h, 116, 8, 0);
            octal(h, 124, 12, size);
            octal(h, 136, 12, 0);
            h[156] = (byte) type;
            put(h, 257, 6, "ustar\0".getBytes(StandardCharsets.US_ASCII));
            put(h, 263, 2, "00".getBytes(StandardCharsets.US_ASCII));
            for (int i = 148; i < 156; i++) {
                h[i] = ' ';
            }
            long sum = 0;
            for (byte b : h) {
                sum += b & 0xff;
            }
            String ck = String.format("%06o", sum);
            put(h, 148, 6, ck.getBytes(StandardCharsets.US_ASCII));
            h[154] = 0;
            h[155] = ' ';
            return h;
        }

        private static void put(byte[] h, int off, int len,
                                byte[] v) {
            System.arraycopy(v, 0, h, off, Math.min(len, v.length));
        }

        private static void octal(byte[] h, int off, int len,
                long v) {
            String s = Long.toOctalString(v);
            while (s.length() < len - 1) {
                s = "0" + s;
            }
            put(h, off, len - 1, s.getBytes(StandardCharsets.US_ASCII));
            h[off + len - 1] = 0;
        }
    }

    // ---- destination ---------------------------------------------------------------------------------

    /** Where a pull lands in the caller's checkout. */
    record Destination(String rel, Path root, List<String> parts) {
        Path dest() {
            return join(root, parts);
        }
    }

    /**
     * Checks {@code to} in {@code destRoot} before anything is fetched: a
     * plain relative path (not under {@code .intent}) whose existing part
     * resolves inside the checkout (not in {@code .git} or {@code .intent})
     * and is a folder.
     */
    static Destination resolveDestination(Path destRoot, String to) {
        var parts = plainParts(to);
        if (parts == null || parts.isEmpty() || parts.getFirst().equalsIgnoreCase(".intent")) {
            throw outside(to);
        }
        Path root;
        try {
            root = destRoot.toRealPath();
        } catch (IOException e) {
            throw io("the caller's checkout is unavailable", e);
        }
        Path dest = join(root, parts);
        Path anchor = dest.getParent() == null ? root : dest.getParent();
        while (!Files.exists(anchor, LinkOption.NOFOLLOW_LINKS)) {
            if (anchor.equals(root) || anchor.getParent() == null) {
                throw outside(to);
            }
            anchor = anchor.getParent();
        }
        Path canonical;
        try {
            canonical = anchor.toRealPath();
        } catch (IOException e) {
            throw outside(to);
        }
        if (!confined(root, canonical)) {
            throw outside(to);
        }
        if (!Files.isDirectory(canonical)) {
            throw conflict(to, "a file is in the way of its folder");
        }
        Path resolved = canonical.resolve(anchor.relativize(dest));
        if (!resolved.startsWith(root)) {
            throw outside(to);
        }
        var out = new ArrayList<String>();
        for (Path p : root.relativize(resolved)) {
            out.add(p.toString());
        }
        if (out.isEmpty() || out.getFirst().equalsIgnoreCase(".intent") || out.stream().anyMatch(CheckoutTransfer::isGit)) {
            throw outside(to);
        }
        return new Destination(to, root, out);
    }

    /**
     * Whether pulling {@code path} to {@code to} within one checkout copies it
     * onto itself or a folder into itself.
     */
    static boolean ontoItself(String path, String to) {
        var p = plainParts(path);
        var t = plainParts(to);
        return p != null
                && t != null
                && t.size() >= p.size()
                && t.subList(0, p.size()).equals(p);
    }

    /**
     * Walks (making missing) folders {@code parts} below {@code base}, never
     * through a link.
     */
    private static Path walk(Path base, List<String> parts, boolean create,
            List<Path> made, String shown) {
        Path at = base;
        for (String part : parts) {
            at = at.resolve(part);
            if (Files.isSymbolicLink(at)) {
                throw outside(shown);
            }
            if (Files.isDirectory(at, LinkOption.NOFOLLOW_LINKS)) {
                continue;
            }
            if (Files.exists(at, LinkOption.NOFOLLOW_LINKS)) {
                throw conflict(shown, "a file is in the way of its folder");
            }
            if (!create) {
                throw outside(shown);
            }
            try {
                Files.createDirectory(at);
                made.add(at);
            } catch (FileAlreadyExistsException e) {
                if (!Files.isDirectory(at, LinkOption.NOFOLLOW_LINKS)) {
                    throw outside(shown);
                }
            } catch (IOException e) {
                throw io("make " + shown, e);
            }
        }
        return at;
    }

    /** Fetches one piece at {@code offset} (with the transfer id after the first). */
    interface Fetch {
        Piece fetch(long offset, String transferId);
    }

    /**
     * {@code pull_into}: pull into {@code to} in {@code destRoot}, asking
     * {@code fetch} for each piece where the copy ends. {@code sameSource} is
     * the source path when the source checkout is this one. Returns {@code {
     * path, kind, size, sha256, files, skipped }}; nothing is left behind on
     * failure.
     */
    static Map<String, Object> pullInto(Path destRoot, String to, String sameSource,
            long cap, Fetch fetch) {
        var destination = resolveDestination(destRoot, to);
        if (sameSource != null && ontoItself(sameSource, to)) {
            throw conflict(to, "it is the source itself, or inside it");
        }
        var first = fetch.fetch(0, null);
        if (first.offset() != 0 || first.sha256() == null) {
            throw mismatch("the first piece has no sha256");
        }
        if (first.size() > cap) {
            throw refused("too-large", first.size() + " bytes; limit " + cap);
        }
        var made = new ArrayList<Path>();
        Path pulls = walk(destination.root(), List.of(".intent", "pulls"), true, made,
                PULLS_DIR);
        made.clear();
        try {
            Path ignore = pulls.resolve(".gitignore");
            if (!Files.exists(ignore, LinkOption.NOFOLLOW_LINKS)) {
                Files.writeString(ignore, "*\n");
            }
        } catch (IOException e) {
            throw io("prepare .intent/pulls", e);
        }
        checkExisting(destination, first.kind());
        String id = UUID.randomUUID()
                        .toString()
                        .replace("-", "");
        Path part = pulls.resolve(id + ".part");
        Path unpacked = pulls.resolve(id + ".d");
        boolean done = false;
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            long written = 0;
            try (var out = Files.newOutputStream(part, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                var piece = first;
                while (true) {
                    if (piece.offset() != written
                            || piece.size() != first.size()
                            || !piece.kind().equals(first.kind())
                            || !piece.transferId().equals(first.transferId())) {
                        throw mismatch("a piece did not start where the copy ended");
                    }
                    byte[] bytes;
                    try {
                        bytes = Base64.getDecoder().decode(piece.data());
                    } catch (IllegalArgumentException e) {
                        throw mismatch("a piece is not base64");
                    }
                    if (written + bytes.length > first.size()) {
                        throw mismatch("the source sent more bytes than the snapshot has");
                    }
                    out.write(bytes);
                    md.update(bytes);
                    written += bytes.length;
                    if (bytes.length == 0 || written >= first.size()) {
                        break;
                    }
                    piece = fetch.fetch(written, first.transferId());
                }
            }
            String digest = HexFormat.of().formatHex(md.digest());
            if (written != first.size() || !digest.equalsIgnoreCase(first.sha256())) {
                throw mismatch(to
                        + " arrived as "
                        + written
                        + " bytes with sha256 "
                        + digest
                        + ", but the source has "
                        + first.size()
                        + " bytes with sha256 "
                        + first.sha256()
                        + "; try again");
            }
            var parts = destination.parts();
            Path parent = walk(destination.root(), parts.subList(0, parts.size() - 1), true,
                    made, to);
            Path dest = parent.resolve(parts.getLast());
            long files;
            if (first.kind().equals("file")) {
                if (Files.isDirectory(dest, LinkOption.NOFOLLOW_LINKS)) {
                    throw conflict(to, "a folder is there");
                }
                Files.move(part, dest, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                files = 1;
            } else {
                Files.createDirectory(unpacked);
                files = unpack(part, unpacked);
                if (!Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
                    Files.move(unpacked, dest, StandardCopyOption.ATOMIC_MOVE);
                } else if (Files.isSymbolicLink(dest)) {
                    throw outside(to);
                } else if (!Files.isDirectory(dest, LinkOption.NOFOLLOW_LINKS)) {
                    throw conflict(to, "a file is there");
                } else {
                    var moves = new ArrayList<List<String>>();
                    planMerge(unpacked, dest, List.of(), to, moves);
                    for (var m : moves) {
                        Path from = join(unpacked, m);
                        Path into = walk(dest, m.subList(0, m.size() - 1), false,
                                new ArrayList<>(), to)
                                .resolve(m.getLast());
                        if (Files.isDirectory(into, LinkOption.NOFOLLOW_LINKS)) {
                            throw conflict(to, "a file and a folder have the same name");
                        }
                        Files.move(from, into, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                    }
                }
            }
            done = true;
            var result = new LinkedHashMap<String, Object>();
            result.put("path", to);
            result.put("kind", first.kind());
            result.put("size", first.size());
            result.put("sha256", first.sha256());
            result.put("files", files);
            result.put("skipped", first.skipped() == null ? 0L : first.skipped());
            return result;
        } catch (IOException e) {
            throw io("write the copy", e);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        } finally {
            try {
                Files.deleteIfExists(part);
            } catch (IOException ignored) {
                // a leftover part file is git-ignored
            }
            deleteTree(unpacked);
            if (!done) {
                for (int i = made.size() - 1; i >= 0; i--) {
                    try {
                        Files.deleteIfExists(made.get(i));
                    } catch (IOException ignored) {
                        // a non-empty folder stays
                    }
                }
            }
        }
    }

    private static void checkExisting(Destination to, String kind) {
        Path dest = to.dest();
        if (!Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        boolean link = Files.isSymbolicLink(dest);
        boolean dir = Files.isDirectory(dest, LinkOption.NOFOLLOW_LINKS);
        if (kind.equals("file") && dir) {
            throw conflict(to.rel(), "a folder is there");
        }
        if (kind.equals("directory") && link) {
            throw outside(to.rel());
        }
        if (kind.equals("directory") && !dir) {
            throw conflict(to.rel(), "a file is there");
        }
    }

    private static void planMerge(Path from, Path into, List<String> rel,
            String shown, List<List<String>> moves)
            throws IOException {
        var names = new ArrayList<String>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(from)) {
            for (Path p : ds) {
                names.add(p.getFileName().toString());
            }
        }
        Collections.sort(names);
        for (String name : names) {
            var entryRel = new ArrayList<>(rel);
            entryRel.add(name);
            String label = shown + "/" + String.join("/", entryRel);
            boolean incomingDir = Files.isDirectory(from.resolve(name), LinkOption.NOFOLLOW_LINKS);
            Path there = into.resolve(name);
            boolean exists = Files.exists(there, LinkOption.NOFOLLOW_LINKS);
            boolean link = Files.isSymbolicLink(there);
            boolean dir = !link && Files.isDirectory(there, LinkOption.NOFOLLOW_LINKS);
            if (!exists || !incomingDir && !dir) {
                moves.add(entryRel);
            } else if (incomingDir && link) {
                throw outside(label);
            } else if (incomingDir && dir) {
                planMerge(from.resolve(name), there, entryRel, shown, moves);
            } else {
                throw conflict(label, "a file and a folder have the same name");
            }
        }
    }

    /**
     * Unpacks the archive into the empty folder {@code into}, allowing only
     * what a snapshot holds; the number of regular files.
     */
    static long unpack(Path archive, Path into) throws IOException {
        long files = 0;
        long entries = 0;
        var seen = new HashSet<String>();
        try (InputStream in = new BufferedInputStream(Files.newInputStream(archive))) {
            String paxPath = null;
            Long paxSize = null;
            while (true) {
                byte[] h = in.readNBytes(512);
                if (h.length < 512) {
                    throw mismatch("the archive is malformed");
                }
                boolean zero = true;
                for (byte b : h) {
                    if (b != 0) {
                        zero = false;
                        break;
                    }
                }
                if (zero) {
                    return files;
                }
                char type = (char) h[156];
                long size = parseOctal(h, 124, 12);
                long mode = parseOctal(h, 100, 8) & 07777;
                String name = cString(h, 0, 100);
                if (new String(h, 257, 5, StandardCharsets.US_ASCII).equals("ustar")) {
                    String prefix = cString(h, 345, 155);
                    if (!prefix.isEmpty()) {
                        name = prefix + "/" + name;
                    }
                }
                if (type == 'x') {
                    if (size > 1 << 20) {
                        throw mismatch("the archive holds a bad pax record on " + name);
                    }
                    byte[] body = in.readNBytes((int) size);
                    skipPad(in, size);
                    var records = parsePax(body, name);
                    paxPath = records.get("path");
                    paxSize = records.containsKey("size") ? Long.parseLong(records.get("size")) : null;
                    continue;
                }
                if (paxPath != null) {
                    name = paxPath;
                }
                if (paxSize != null) {
                    size = paxSize;
                }
                paxPath = null;
                paxSize = null;
                entries++;
                if (entries > MAX_PULL_ENTRIES) {
                    throw refused("too-large", "over the limit of " + MAX_PULL_ENTRIES + " entries");
                }
                boolean file = type == '0' || type == 0;
                if (!file && type != '5') {
                    throw mismatch("the archive holds a link or special entry " + name);
                }
                var parts = plainParts(name);
                if (parts == null || parts.isEmpty()) {
                    throw mismatch("the archive holds the path " + name);
                }
                String key = String.join("/", parts);
                if (!seen.add(key)) {
                    throw mismatch("the archive holds twice the path " + name);
                }
                if (mode != 0644 && mode != 0755) {
                    throw mismatch("the archive holds a mode not allowed on " + name);
                }
                var made = new ArrayList<Path>();
                if (file) {
                    Path parent = walk(into, parts.subList(0, parts.size() - 1), true, made,
                            name);
                    Path target = parent.resolve(parts.getLast());
                    if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                        throw mismatch("the archive holds twice the path " + name);
                    }
                    try (OutputStream out = Files.newOutputStream(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                        long left = size;
                        byte[] buf = new byte[64 * 1024];
                        while (left > 0) {
                            int n = in.read(buf, 0, (int) Math.min(buf.length, left));
                            if (n <= 0) {
                                throw mismatch("the archive is malformed");
                            }
                            out.write(buf, 0, n);
                            left -= n;
                        }
                    }
                    skipPad(in, size);
                    Files.setPosixFilePermissions(target, PosixFilePermissions.fromString(mode == 0755 ? "rwxr-xr-x" : "rw-r--r--"));
                    files++;
                } else {
                    walk(into, parts, true, made, name);
                    if (size > 0) {
                        in.skipNBytes(size);
                        skipPad(in, size);
                    }
                }
            }
        } catch (NoSuchFileException e) {
            throw mismatch("the archive is malformed");
        } catch (NumberFormatException e) {
            throw mismatch("the archive is malformed");
        }
    }

    private static void skipPad(InputStream in, long size) throws IOException {
        int rem = (int) (size % 512);
        if (rem != 0) {
            in.skipNBytes(512 - rem);
        }
    }

    private static String cString(byte[] h, int off, int len) {
        int end = off;
        while (end < off + len && h[end] != 0) {
            end++;
        }
        return new String(h, off, end - off, StandardCharsets.UTF_8);
    }

    private static long parseOctal(byte[] h, int off, int len) {
        String s = cString(h, off, len).trim();
        return s.isEmpty() ? 0 : Long.parseLong(s, 8);
    }

    private static Map<String, String> parsePax(byte[] body, String name) {
        var out = new HashMap<String, String>();
        int i = 0;
        while (i < body.length) {
            int sp = i;
            while (sp < body.length && body[sp] != ' ') {
                sp++;
            }
            int len;
            try {
                len = Integer.parseInt(new String(body, i, sp - i, StandardCharsets.US_ASCII));
            } catch (NumberFormatException e) {
                throw mismatch("the archive holds a bad pax record on " + name);
            }
            if (len <= 0 || i + len > body.length || body[i + len - 1] != '\n') {
                throw mismatch("the archive holds a bad pax record on " + name);
            }
            String rec = new String(body, sp + 1, i + len - sp - 2, StandardCharsets.UTF_8);
            int eq = rec.indexOf('=');
            if (eq < 0) {
                throw mismatch("the archive holds a bad pax record on " + name);
            }
            String k = rec.substring(0, eq);
            if (!k.equals("path") && !k.equals("size")) {
                throw mismatch("the archive holds a pax record not allowed on " + name);
            }
            out.put(k, rec.substring(eq + 1));
            i += len;
        }
        return out;
    }

    static void deleteTree(Path p) {
        if (!Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(p)) {
            for (Path x : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(x);
            }
        } catch (IOException ignored) {
            // a leftover is git-ignored
        }
    }

    static byte[] readAll(InputStream in) throws IOException {
        var out = new ByteArrayOutputStream();
        in.transferTo(out);
        return out.toByteArray();
    }
}
