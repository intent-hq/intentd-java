package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.zip.CRC32;
import java.util.zip.DataFormatException;
import java.util.zip.Inflater;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * App packages (PROTOCOL §5.60 "App packages", {@code app_ops/package.rs}): a
 * ZIP archive of a bundle directory, unpacked into a private scratch
 * directory that {@link AppBundle#read} then reads, so a package and a
 * workspace install of the same files give the same bundle hash. The whole
 * central directory is checked before any entry is decompressed; each entry
 * then inflates through a cap of its declared size plus one byte. The ZIP
 * reader is this port's own (stored and deflated entries, ZIP64 sizes); its
 * damaged-archive details differ from the Rust zip crate's.
 */
final class AppPackage {
    static final int MAX_ENTRIES = 10_000;
    private static final String MACOS_FORKS = "__MACOSX/";
    private static final int S_IFMT = 0170000;
    private static final int S_IFREG = 0100000;
    private static final int S_IFDIR = 0040000;
    private static final int S_IFLNK = 0120000;

    private AppPackage() {}

    static RpcException invalidPackage(String detail, String entry) {
        var extra = new LinkedHashMap<String, Object>();
        extra.put("detail", detail);
        extra.put("entry", entry);
        return AppBundle.appError("invalid-package", "invalid package: " + detail, extra);
    }

    private enum Kind {
        FILE,
        DIR,
        SYMLINK,
        SPECIAL
    }

    /** A central directory record. */
    private record Raw(
            byte[] name,
            int madeBy,
            int flags,
            int method,
            long crc,
            long compSize,
            long size,
            long external,
            long localOffset) {}

    private record Entry(Raw raw, String name, Kind kind,
                         long size) {}

    /** {@code is_unsafe_name}. */
    static boolean isUnsafeName(String name) {
        String t = name.endsWith("/") ? name.substring(0, name.length() - 1) : name;
        if (t.isEmpty()
                || t.startsWith("/")
                || t.contains("\\")
                || AppBundle.hasControl(t)) {
            return true;
        }
        if (t.length() >= 2
                && t.charAt(1) == ':'
                && t.charAt(0) < 0x80
                && Character.isLetter(t.charAt(0))) {
            return true;
        }
        for (String seg : t.split("/", -1)) {
            if (seg.isEmpty() || seg.equals(".") || seg.equals("..")) {
                return true;
            }
        }
        return false;
    }

    /** The zip crate's {@code get_unix_mode}: null without evidence. */
    static Integer unixMode(int madeBy, long external) {
        if (external == 0) {
            return null;
        }
        int mode = (int) (external >>> 16);
        int system = madeBy >>> 8;
        if (system == 3) {
            return mode & ~07000;
        }
        if (system == 0) {
            int dos = (int) (external & 0xFF);
            int m = (dos & 0x10) != 0 ? S_IFDIR | 0775 : S_IFREG | 0664;
            if ((dos & 0x01) != 0) {
                m &= ~0222;
            }
            return m;
        }
        return mode != 0 ? mode & ~07000 : null;
    }

    static Kind kind(String name, Integer mode) {
        if (mode != null && (mode & S_IFLNK) == S_IFLNK) {
            return Kind.SYMLINK;
        }
        int type = mode == null ? 0 : mode & S_IFMT;
        if (mode != null && type == S_IFDIR) {
            return Kind.DIR;
        }
        if (mode == null || type == 0 || type == S_IFREG) {
            return name.endsWith("/") ? Kind.DIR : Kind.FILE;
        }
        return Kind.SPECIAL;
    }

    static String methodName(int method) {
        return switch (method) {
            case 0 -> "Stored";
            case 1 -> "Shrink";
            case 2 -> "Reduce(1)";
            case 3 -> "Reduce(2)";
            case 4 -> "Reduce(3)";
            case 5 -> "Reduce(4)";
            case 6 -> "Implode";
            case 8 -> "Deflated";
            case 9 -> "Deflate64";
            case 12 -> "Bzip2";
            case 14 -> "Lzma";
            case 95 -> "Xz";
            case 93 -> "Zstd";
            case 98 -> "Ppmd";
            case 99 -> "Aes";
            default -> "Unknown";
        };
    }

    private static RpcException unusable(String why) {
        return invalidPackage("not a usable ZIP archive: " + why, null);
    }

    /** The central directory records, in order. */
    static List<Raw> centralDirectory(ByteBuffer b) {
        int len = b.limit();
        int eocd = -1;
        for (int i = len - 22; i >= Math.max(0, len - 22 - 0xFFFF); i--) {
            if (b.getInt(i) == 0x06054b50) {
                eocd = i;
                break;
            }
        }
        if (eocd < 0) {
            throw unusable("could not find the end of central directory record");
        }
        long count = Short.toUnsignedLong(b.getShort(eocd + 10));
        long cdSize = Integer.toUnsignedLong(b.getInt(eocd + 12));
        long cdOffset = Integer.toUnsignedLong(b.getInt(eocd + 16));
        if (count == 0xFFFF || cdSize == 0xFFFFFFFFL || cdOffset == 0xFFFFFFFFL) {
            int loc = eocd - 20;
            if (loc >= 0 && b.getInt(loc) == 0x07064b50) {
                long z = b.getLong(loc + 8);
                if (z < 0 || z > len - 56 || b.getInt((int) z) != 0x06064b50) {
                    throw unusable("a damaged ZIP64 end of central directory record");
                }
                count = b.getLong((int) z + 32);
                cdSize = b.getLong((int) z + 40);
                cdOffset = b.getLong((int) z + 48);
            }
        }
        if (cdOffset < 0
                || cdSize < 0
                || cdOffset + cdSize > len
                || count < 0) {
            throw unusable("the central directory is outside the archive");
        }
        var out = new ArrayList<Raw>();
        int pos = (int) cdOffset;
        int end = (int) (cdOffset + cdSize);
        for (long n = 0; n < count; n++) {
            if (pos + 46 > end || b.getInt(pos) != 0x02014b50) {
                throw unusable("a damaged central directory header");
            }
            int madeBy = Short.toUnsignedInt(b.getShort(pos + 4));
            int flags = Short.toUnsignedInt(b.getShort(pos + 8));
            int method = Short.toUnsignedInt(b.getShort(pos + 10));
            long crc = Integer.toUnsignedLong(b.getInt(pos + 16));
            long comp = Integer.toUnsignedLong(b.getInt(pos + 20));
            long size = Integer.toUnsignedLong(b.getInt(pos + 24));
            int nameLen = Short.toUnsignedInt(b.getShort(pos + 28));
            int extraLen = Short.toUnsignedInt(b.getShort(pos + 30));
            int commentLen = Short.toUnsignedInt(b.getShort(pos + 32));
            long external = Integer.toUnsignedLong(b.getInt(pos + 38));
            long offset = Integer.toUnsignedLong(b.getInt(pos + 42));
            int next = pos + 46 + nameLen + extraLen + commentLen;
            if (next > end) {
                throw unusable("a damaged central directory header");
            }
            byte[] name = new byte[nameLen];
            b.get(pos + 46, name);
            int x = pos + 46 + nameLen;
            int xEnd = x + extraLen;
            while (x + 4 <= xEnd) {
                int id = Short.toUnsignedInt(b.getShort(x));
                int sz = Short.toUnsignedInt(b.getShort(x + 2));
                int f = x + 4;
                if (f + sz > xEnd) {
                    break;
                }
                if (id == 0x0001) {
                    int q = f;
                    if (size == 0xFFFFFFFFL && q + 8 <= f + sz) {
                        size = b.getLong(q);
                        q += 8;
                    }
                    if (comp == 0xFFFFFFFFL && q + 8 <= f + sz) {
                        comp = b.getLong(q);
                        q += 8;
                    }
                    if (offset == 0xFFFFFFFFL && q + 8 <= f + sz) {
                        offset = b.getLong(q);
                    }
                }
                x = f + sz;
            }
            out.add(new Raw(name, madeBy, flags, method, crc, comp,
                    size, external, offset));
            pos = next;
        }
        return out;
    }

    /** {@code package_root}: "" or "{folder}/". */
    private static String packageRoot(List<Entry> entries) {
        String manifest = AppBundle.MANIFEST_FILE;
        if (entries.stream().anyMatch(e -> e.kind != Kind.DIR && e.name.equals(manifest))) {
            return "";
        }
        var tops = new TreeSet<String>();
        for (var e : entries) {
            int slash = e.name.indexOf('/');
            tops.add(slash < 0 ? e.name : e.name.substring(0, slash));
        }
        RpcException layout = invalidPackage("intent-app.json is not at the package root or inside exactly one top-level folder", null);
        if (tops.size() != 1) {
            throw layout;
        }
        String prefix = tops.first() + "/";
        boolean inside = entries.stream().allMatch(e -> e.name.startsWith(prefix));
        boolean has = entries.stream().anyMatch(e -> e.kind != Kind.DIR && e.name.equals(prefix + manifest));
        if (!inside || !has) {
            throw layout;
        }
        return prefix;
    }

    private record Planned(Raw raw, String path, long size) {}

    /**
     * {@code unpack_package}: unpack {@code pkg} into {@code dest} (an
     * existing, empty, private directory) or refuse with {@code
     * invalid-package} / {@code invalid-bundle}.
     */
    static void unpack(Path pkg, Path dest) {
        try (FileChannel ch = FileChannel.open(pkg, StandardOpenOption.READ)) {
            if (ch.size() > Integer.MAX_VALUE) {
                throw unusable("the archive is too large");
            }
            ByteBuffer b = ch.map(MapMode.READ_ONLY, 0, ch.size()).order(ByteOrder.LITTLE_ENDIAN);
            unpack(b, dest);
        } catch (IOException e) {
            throw RpcException.internal("open app package failed: " + FileService.ioText(e));
        }
    }

    static void unpack(ByteBuffer b, Path dest) {
        List<Raw> raws = centralDirectory(b);
        var seen = new HashSet<String>();
        for (Raw r : raws) {
            if (!seen.add(new String(r.name, StandardCharsets.ISO_8859_1))) {
                throw invalidPackage("two entries have the same name", null);
            }
        }
        if (raws.size() > MAX_ENTRIES) {
            throw invalidPackage("the archive has more than " + MAX_ENTRIES + " entries", null);
        }
        var entries = new ArrayList<Entry>();
        var decoder = StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        for (Raw r : raws) {
            String name;
            try {
                name = decoder.decode(ByteBuffer.wrap(r.name)).toString();
            } catch (CharacterCodingException e) {
                throw invalidPackage("an entry name is not UTF-8", new String(r.name, StandardCharsets.UTF_8));
            }
            if (name.startsWith(MACOS_FORKS)) {
                continue;
            }
            if (isUnsafeName(name)) {
                throw invalidPackage("an entry name is not a safe relative path", name);
            }
            if ((r.flags & 1) != 0) {
                throw invalidPackage("encrypted entries are not supported", name);
            }
            Kind kind = kind(name, unixMode(r.madeBy, r.external));
            if (kind == Kind.FILE && r.method != 0 && r.method != 8) {
                throw invalidPackage("compression method " + methodName(r.method) + " is not supported", name);
            }
            entries.add(new Entry(r, name, kind, r.size));
        }
        String prefix = packageRoot(entries);
        var files = new ArrayList<Planned>();
        Set<String> filePaths = new HashSet<>();
        Set<String> dirPaths = new HashSet<>();
        long total = 0;
        for (var e : entries) {
            String stripped = e.name.substring(prefix.length());
            String path = stripped.endsWith("/") ? stripped.substring(0, stripped.length() - 1) : stripped;
            if (path.isEmpty()) {
                continue;
            }
            switch (e.kind) {
                case DIR -> {
                    dirPaths.add(path);
                    continue;
                }
                case SYMLINK -> throw AppBundle.invalidBundle("symlinks are not allowed", path);
                case SPECIAL -> throw AppBundle.invalidBundle("special files are not allowed", path);
                case FILE -> {}
            }
            if (!AppBundle.isBundlePath(path)) {
                throw AppBundle.invalidBundle("a bundle path breaks the path rules", path);
            }
            if (!filePaths.add(path)) {
                throw invalidPackage("two entries have the same name", e.name);
            }
            if (path.equals(AppBundle.SIGNATURE_FILE) && Long.compareUnsigned(e.size, AppBundle.MAX_SIGNATURE_BYTES) > 0) {
                throw AppBundle.invalidBundle("intent-app.sig is larger than 16 KiB", AppBundle.SIGNATURE_FILE);
            }
            if (path.equals(AppBundle.MANIFEST_FILE) && Long.compareUnsigned(e.size, AppBundle.MAX_MANIFEST_BYTES) > 0) {
                throw AppBundle.invalidManifest("intent-app.json is larger than 64 KiB", "");
            }
            if (Long.compareUnsigned(e.size, AppBundle.MAX_FILE_BYTES) > 0) {
                throw AppBundle.invalidBundle("a file is larger than 16 MiB", path);
            }
            total += e.size;
            if (total > AppBundle.MAX_TOTAL_BYTES) {
                throw AppBundle.invalidBundle("the bundle is larger than 64 MiB", null);
            }
            files.add(new Planned(e.raw, path, e.size));
            if (files.size() > AppBundle.MAX_FILES) {
                throw AppBundle.invalidBundle("the bundle has more than 2000 files", null);
            }
        }
        var all = new ArrayList<String>(filePaths);
        all.addAll(dirPaths);
        for (String path : all) {
            String ancestor = path;
            int slash;
            while ((slash = ancestor.lastIndexOf('/')) >= 0) {
                String parent = ancestor.substring(0, slash);
                if (filePaths.contains(parent)) {
                    throw invalidPackage("a file entry is also a folder of another entry", prefix + parent);
                }
                ancestor = parent;
            }
        }
        if (dirPaths.stream().anyMatch(filePaths::contains)) {
            throw invalidPackage("a file entry is also a folder entry", null);
        }
        for (var f : files) {
            extract(b, f, prefix + f.path, dest.resolve(f.path));
        }
    }

    private static void extract(ByteBuffer b, Planned f, String shown,
            Path target) {
        try {
            Files.createDirectories(target.getParent());
        } catch (IOException e) {
            throw invalidPackage("cannot create a folder: " + FileService.ioText(e), shown);
        }
        Raw r = f.raw;
        long lh = r.localOffset;
        if (lh < 0 || lh + 30 > b.limit() || b.getInt((int) lh) != 0x04034b50) {
            throw invalidPackage("cannot read an entry: a damaged local file header", shown);
        }
        long start = lh + 30 + Short.toUnsignedInt(b.getShort((int) lh + 26)) + Short.toUnsignedInt(b.getShort((int) lh + 28));
        if (r.compSize < 0 || start + r.compSize > b.limit()) {
            throw invalidPackage("cannot read an entry: the entry data is outside the archive", shown);
        }
        ByteBuffer data = b.slice((int) start, (int) r.compSize);
        var attrs = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"));
        long declared = f.size;
        try (SeekableByteChannel out = Files.newByteChannel(target, Set.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS), attrs)) {
            var crc = new CRC32();
            long written = 0;
            if (r.method == 0) {
                long n = Math.min(r.compSize, declared + 1);
                if (n > declared) {
                    throw invalidPackage("an entry decompresses to more bytes than it declares", shown);
                }
                ByteBuffer chunk = data.slice(0, (int) n);
                crc.update(chunk.duplicate());
                while (chunk.hasRemaining()) {
                    out.write(chunk);
                }
                written = n;
            } else {
                var inf = new Inflater(true);
                try {
                    inf.setInput(data);
                    byte[] buf = new byte[64 * 1024];
                    while (!inf.finished()) {
                        int n = inf.inflate(buf);
                        if (n == 0) {
                            if (inf.needsInput() || inf.needsDictionary()) {
                                throw invalidPackage("cannot read an entry: the deflate stream ends early", shown);
                            }
                            continue;
                        }
                        written += n;
                        if (written > declared) {
                            throw invalidPackage("an entry decompresses to more bytes than it declares", shown);
                        }
                        crc.update(buf, 0, n);
                        out.write(ByteBuffer.wrap(buf, 0, n));
                    }
                } catch (DataFormatException e) {
                    throw invalidPackage("cannot read an entry: " + e.getMessage(), shown);
                } finally {
                    inf.end();
                }
            }
            if (written != declared) {
                throw invalidPackage("an entry decompresses to fewer bytes than it declares", shown);
            }
            if (crc.getValue() != r.crc) {
                throw invalidPackage("cannot read an entry: invalid checksum", shown);
            }
        } catch (FileAlreadyExistsException e) {
            throw invalidPackage("two entries name the same file on this file system", shown);
        } catch (IOException e) {
            throw RpcException.internal("write app package entry failed: " + FileService.ioText(e));
        }
    }
}
