package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.logging.Logger;

import dev.intentapp.intentd.rpc.RpcException;

/**
 * intentd's {@code script_output_store.rs}: one append-only log per script
 * run at {@code <data>/script-output/<ws>/<script>/<run>.log}, capped per run
 * (the oldest half is dropped, realigned to a line start, by writing a
 * sibling temp file and renaming it over the log). Every byte of a run has a
 * stream position that never goes back within one daemon boot; writers of one
 * run share one state, and cursor reads take bytes and positions under it.
 * IDs are percent-encoded into one safe path segment.
 */
final class ScriptOutputStore {
    private static final Logger LOG = Logger.getLogger(ScriptOutputStore.class.getName());

    static final String SCRIPT_OUTPUT_DIR = "script-output";
    static final long DEFAULT_MAX_BYTES_PER_RUN = 52_428_800L;
    private static final String LOG_EXT = ".log";
    private static final int MAX_SEGMENT_BYTES = 255;
    private static final int SCAN_CHUNK = 64 * 1024;

    /** One run's write state ({@code RunState}). */
    private static final class RunState {
        FileChannel file;
        long len;
        long base;
        long contiguous;
        long cap;
        long credit;
        boolean warned;
        int writers;
        long epoch;

        RunState(long cap) {
            this.cap = cap;
        }
    }

    private final Path root;
    private final Map<Path, RunState> runs = new HashMap<>();

    ScriptOutputStore(Path dataDir) {
        this.root = dataDir.resolve(SCRIPT_OUTPUT_DIR);
    }

    // ---- keys ---------------------------------------------------------------------------------

    /** {@code encode_segment}. */
    static String encodeSegment(String id) {
        if (id.isEmpty()) {
            throw RpcException.invalidParams("invalid params: script output id must not be empty");
        }
        if (id.indexOf('\0') >= 0) {
            throw RpcException.invalidParams("invalid params: script output id must not contain NUL");
        }
        var out = new StringBuilder();
        for (byte b : id.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if ((c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || c == '_'
                    || c == '-') {
                out.append((char) c);
            } else {
                out.append('%').append(String.format("%02X", c));
            }
        }
        if (out.length() > MAX_SEGMENT_BYTES) {
            throw RpcException.invalidParams("invalid params: script output id is too long (" + id.getBytes(StandardCharsets.UTF_8).length + " bytes)");
        }
        return out.toString();
    }

    Path workspaceDir(String ws) {
        return root.resolve(encodeSegment(ws));
    }

    Path scriptDir(String ws, String script) {
        return workspaceDir(ws).resolve(encodeSegment(script));
    }

    Path runPath(String ws, String script, String run) {
        String seg = encodeSegment(run);
        if (seg.length() + LOG_EXT.length() > MAX_SEGMENT_BYTES) {
            throw RpcException.invalidParams("invalid params: script output run id is too long (" + run.getBytes(StandardCharsets.UTF_8).length + " bytes)");
        }
        return scriptDir(ws, script).resolve(seg + LOG_EXT);
    }

    // ---- writers ------------------------------------------------------------------------------

    /** {@code RunOutputWriter}: appends never fail the caller. */
    final class Writer implements AutoCloseable {
        private final Path path;
        private final RunState state;
        private final long epoch;
        private boolean closed;

        private Writer(Path path, RunState state, long epoch) {
            this.path = path;
            this.state = state;
            this.epoch = epoch;
        }

        /** The stream position after the last byte. */
        long end() {
            synchronized (state) {
                return state.base + state.len;
            }
        }

        void append(byte[] chunk) {
            if (chunk.length == 0) {
                return;
            }
            synchronized (state) {
                RunState s = state;
                if (s.epoch != epoch) {
                    return;
                }
                long end = s.base + s.len + chunk.length;
                long dropped;
                if (s.file != null && path != null) {
                    try {
                        dropped = writeCapped(path, s, chunk);
                    } catch (IOException e) {
                        LOG.warning("script output log write failed; disabling log for this run: " + path + ": " + e);
                        closeQuietly(s.file);
                        s.file = null;
                        dropped = -1;
                    }
                } else {
                    dropped = -1;
                }
                if (dropped < 0) {
                    s.contiguous = s.len;
                } else if (dropped > 0) {
                    s.contiguous = Math.max(0, s.contiguous - dropped);
                }
                s.base = end - s.len;
            }
        }

        @Override
        public void close() {
            if (path == null) {
                return;
            }
            synchronized (runs) {
                synchronized (state) {
                    if (closed) {
                        return;
                    }
                    closed = true;
                    state.writers = Math.max(0, state.writers - 1);
                    if (state.writers > 0) {
                        return;
                    }
                    closeQuietly(state.file);
                    state.file = null;
                    if (state.base == 0 && state.contiguous == 0 && runs.get(path) == state) {
                        runs.remove(path);
                    }
                }
            }
        }
    }

    /**
     * {@code open_writer}: creates parents; an invalid id or a disk error
     * yields a writer that only counts positions.
     */
    Writer openWriter(String ws, String script, String run,
                      long cap) {
        long capped = Math.max(1, cap);
        Path path;
        try {
            path = runPath(ws, script, run);
        } catch (RpcException e) {
            LOG.warning("script output log disabled: invalid id: " + e.getMessage());
            var s = new RunState(capped);
            s.writers = 1;
            return new Writer(null, s, 0);
        }
        synchronized (runs) {
            boolean known = runs.containsKey(path);
            RunState s = runs.computeIfAbsent(path, k -> new RunState(capped));
            synchronized (s) {
                s.writers++;
                s.epoch++;
                s.cap = capped;
                if (s.file == null) {
                    try {
                        refuseSymlinks(path);
                        Files.createDirectories(path.getParent());
                        FileChannel file = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                        long onDisk = file.size();
                        long len = onDisk;
                        if (len > s.cap) {
                            try {
                                byte[] kept = newestBytesAtLineStart(file, len, s.cap);
                                FileChannel fresh = replace(path, kept);
                                file.close();
                                file = fresh;
                                len = kept.length;
                            } catch (IOException e) {
                                LOG.warning("script output log compaction failed on reopen; keeping the old log: " + path + ": " + e);
                            }
                        }
                        if (known) {
                            long end = s.base + s.len;
                            s.contiguous = onDisk == s.len ? Math.max(0, s.contiguous - (onDisk - len)) : len;
                            s.base = Math.max(0, end - len);
                        } else {
                            s.base = onDisk - len;
                        }
                        s.len = len;
                        s.file = file;
                    } catch (IOException | UncheckedIOException e) {
                        LOG.warning("script output log disabled: open failed: " + path + ": " + e);
                    }
                }
                return new Writer(path, s, s.epoch);
            }
        }
    }

    /** Symlinks below the root are never followed. */
    private void refuseSymlinks(Path path) throws IOException {
        Path p = root;
        for (Path part : root.relativize(path)) {
            p = p.resolve(part);
            if (Files.isSymbolicLink(p)) {
                throw new IOException("refusing symlink " + p);
            }
        }
    }

    private static final AtomicLong SEQ = new AtomicLong();
    static final String TEMP_SUFFIX = ".compact";
    static final Duration STALE_COMPACT_AGE = Duration.ofSeconds(300);

    private static FileChannel replace(Path path, byte[] kept) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName()
                + "."
                + ProcessHandle.current().pid()
                + "-"
                + SEQ.getAndIncrement()
                + TEMP_SUFFIX);
        Files.write(tmp, kept);
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        return FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    /**
     * {@code write_capped}: returns the bytes dropped by compaction (0 for a
     * plain append), or -1 when the chunk was not saved.
     */
    private static long writeCapped(Path path, RunState s, byte[] chunk) throws IOException {
        long chunkLen = chunk.length;
        long newLen = s.len + chunkLen;
        if (newLen <= s.cap) {
            appendChunk(s, chunk);
            return 0;
        }
        boolean fitsFallback = newLen <= s.cap * 2;
        if (s.credit > 0) {
            s.credit = Math.max(0, s.credit - chunkLen);
            if (fitsFallback) {
                appendChunk(s, chunk);
                return 0;
            }
            return -1;
        }
        byte[] kept;
        if (chunkLen >= s.cap) {
            kept = new byte[0];
        } else {
            long budget = Math.min(Math.min(s.cap / 2, s.cap - chunkLen),
                    s.len);
            // Through the open handle: the log may have been unlinked.
            kept = newestBytesAtLineStart(s.file, s.len, budget);
        }
        byte[] tail = chunkLen > s.cap ? Arrays.copyOfRange(chunk, (int) (chunk.length - s.cap), chunk.length) : chunk;
        long dropped = s.len - kept.length;
        byte[] all = Arrays.copyOf(kept, kept.length + tail.length);
        System.arraycopy(tail, 0, all, kept.length, tail.length);
        try {
            FileChannel fresh = replace(path, all);
            closeQuietly(s.file);
            s.file = fresh;
            s.len = all.length;
            s.credit = 0;
            return dropped;
        } catch (IOException e) {
            if (!s.warned) {
                s.warned = true;
                LOG.warning("script output log compaction failed; keeping the old log (output past twice the cap is not saved) and retrying: " + path + ": " + e);
            }
            s.credit = Math.max(1, s.cap / 4);
            if (fitsFallback) {
                appendChunk(s, chunk);
                return 0;
            }
            return -1;
        }
    }

    private static void appendChunk(RunState s, byte[] chunk) throws IOException {
        // O_APPEND: always at the file's end.
        var buf = ByteBuffer.wrap(chunk);
        long at = s.file.size();
        while (buf.hasRemaining()) {
            at += s.file.write(buf, at);
        }
        s.len += chunk.length;
    }

    private static void closeQuietly(FileChannel f) {
        if (f != null) {
            try {
                f.close();
            } catch (IOException e) {
                // best effort
            }
        }
    }

    // ---- reads --------------------------------------------------------------------------------

    private static byte[] readAt(FileChannel f, long pos, long n) throws IOException {
        var buf = ByteBuffer.allocate((int) n);
        long at = pos;
        while (buf.hasRemaining()) {
            int r = f.read(buf, at);
            if (r < 0) {
                break;
            }
            at += r;
        }
        return Arrays.copyOf(buf.array(), buf.position());
    }

    /** {@code newest_bytes_at_line_start}. */
    static byte[] newestBytesAtLineStart(FileChannel f, long len, long budget) throws IOException {
        if (budget == 0) {
            return new byte[0];
        }
        long start = len - budget;
        long readFrom = Math.max(0, start - 1);
        byte[] buf = readAt(f, readFrom, len - readFrom);
        if (start == 0) {
            return buf;
        }
        byte[] window = Arrays.copyOfRange(buf, 1, buf.length);
        if (buf[0] == '\n') {
            return window;
        }
        for (int i = 0; i < window.length; i++) {
            if (window[i] == '\n') {
                return i + 1 < window.length ? Arrays.copyOfRange(window, i + 1, window.length) : window;
            }
        }
        return window;
    }

    /** {@code tail_cut}: the offset after the n-th newline from the end. */
    private static long tailCut(FileChannel f, long len, int n) throws IOException {
        long pos = len;
        int newlines = 0;
        while (pos > 0) {
            int step = (int) Math.min(pos, SCAN_CHUNK);
            pos -= step;
            byte[] buf = readAt(f, pos, step);
            for (int i = buf.length - 1; i >= 0; i--) {
                if (buf[i] == '\n' && ++newlines == n) {
                    return pos + i + 1;
                }
            }
        }
        return 0;
    }

    private static int countNewlines(FileChannel f, long from, long to) throws IOException {
        int count = 0;
        long pos = from;
        while (pos < to) {
            int step = (int) Math.min(to - pos, SCAN_CHUNK);
            byte[] buf = readAt(f, pos, step);
            if (buf.length == 0) {
                break;
            }
            for (byte b : buf) {
                if (b == '\n') {
                    count++;
                }
            }
            pos += buf.length;
        }
        return count;
    }

    private FileChannel openRead(Path path) throws IOException {
        refuseSymlinks(path);
        try {
            return FileChannel.open(path, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    private RpcException readError(Path path, IOException e) {
        return RpcException.internal("script output " + path + ": " + e.getMessage());
    }

    record TailText(String text, int totalLines) {}

    /** {@code tail}: the last lines of a run's log, or null without a log. */
    TailText tail(String ws, String script, String run,
                  int maxLines) {
        Path path = runPath(ws, script, run);
        try (FileChannel f = openRead(path)) {
            if (f == null) {
                return null;
            }
            long len = f.size();
            long cut = tailCut(f, len, Math.max(1, maxLines));
            String text = new String(readAt(f, cut, len - cut), StandardCharsets.UTF_8);
            return new TailText(text, countNewlines(f, 0, len) + 1);
        } catch (IOException e) {
            throw readError(path, e);
        }
    }

    /** {@code tail_bytes}. */
    byte[] tailBytes(String ws, String script, String run,
                     long maxBytes) {
        Path path = runPath(ws, script, run);
        try (FileChannel f = openRead(path)) {
            if (f == null) {
                return null;
            }
            long len = f.size();
            long from = Math.max(0, len - maxBytes);
            return readAt(f, from, len - from);
        } catch (IOException e) {
            throw readError(path, e);
        }
    }

    /** Whether a run's log is missing or holds only whitespace. */
    boolean blank(String ws, String script, String run) {
        Path path = runPath(ws, script, run);
        try (FileChannel f = openRead(path)) {
            if (f == null) {
                return true;
            }
            long len = f.size();
            for (long pos = 0; pos < len; pos += SCAN_CHUNK) {
                String text = new String(readAt(f, pos, Math.min(SCAN_CHUNK, len - pos)), StandardCharsets.UTF_8);
                if (!SetContentRules.trimUnicode(text).isEmpty()) {
                    return false;
                }
            }
            return true;
        } catch (IOException e) {
            throw readError(path, e);
        }
    }

    record CursorTail(byte[] bytes, long start, long end,
                      long logStart, int totalLines) {}

    /** {@code cursor_tail}. */
    CursorTail cursorTail(String ws, String script, String run,
                          int maxLines, long maxBytes) {
        Path path = runPath(ws, script, run);
        synchronized (runs) {
            RunState s = runs.get(path);
            if (s == null) {
                try (FileChannel f = openRead(path)) {
                    if (f == null) {
                        return null;
                    }
                    return positioned(f, 0, 0, f.size(), maxLines,
                            maxBytes);
                } catch (IOException e) {
                    throw readError(path, e);
                }
            }
            synchronized (s) {
                FileChannel opened;
                try {
                    opened = openRead(path);
                } catch (IOException e) {
                    opened = null;
                }
                final FileChannel f = opened;
                if (f == null) {
                    long end = s.base + s.len;
                    return new CursorTail(new byte[0], end, end, end, 0);
                }
                try (f) {
                    long len = Math.min(s.len, f.size());
                    return positioned(f, s.base + s.len - len, Math.min(s.contiguous, len), len,
                            maxLines, maxBytes);
                } catch (IOException e) {
                    throw readError(path, e);
                }
            }
        }
    }

    private static CursorTail positioned(FileChannel f, long base, long from,
            long len, int maxLines, long maxBytes)
            throws IOException {
        long cut = Math.max(tailCut(f, len, Math.max(1, maxLines)), from);
        byte[] bytes = len - cut > maxBytes ? newestBytesAtLineStart(f, len, maxBytes) : readAt(f, cut, len - cut);
        int total = countNewlines(f, from, len) + 1;
        return new CursorTail(bytes, base + len - bytes.length, base + len,
                base + from, total);
    }

    /**
     * {@code paginate}: {@code paginate_text_lines} over the whole log; a
     * missing log is an empty page.
     */
    Map<String, Object> paginate(String ws, String script, String run,
            Long limit, String token) {
        Path path = runPath(ws, script, run);
        String text;
        try (FileChannel f = openRead(path)) {
            text = f == null ? "" : new String(readAt(f, 0, f.size()), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw readError(path, e);
        }
        return TerminalText.paginateTextLines(text, limit, token);
    }

    // ---- sweep ----------------------------------------------------------------------------------

    /**
     * {@code decode_segment}: null unless {@code segment} is a canonical
     * encoding.
     */
    static String decodeSegment(String segment) {
        var out = new ByteArrayOutputStream();
        int i = 0;
        while (i < segment.length()) {
            char c = segment.charAt(i);
            if (c == '%') {
                if (i + 3 > segment.length()) {
                    return null;
                }
                String hex = segment.substring(i + 1, i + 3);
                int v;
                try {
                    v = Integer.parseInt(hex, 16);
                } catch (NumberFormatException e) {
                    return null;
                }
                if (plain(v) || !hex.equals(String.format("%02X", v))) {
                    return null;
                }
                out.write(v);
                i += 3;
            } else if (c < 0x80 && plain(c)) {
                out.write(c);
                i++;
            } else {
                return null;
            }
        }
        byte[] bytes = out.toByteArray();
        var decoder = StandardCharsets.UTF_8.newDecoder();
        try {
            String id = decoder.decode(ByteBuffer.wrap(bytes)).toString();
            return id.isEmpty() ? null : id;
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private static boolean plain(int c) {
        return (c >= '0' && c <= '9')
                || (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || c == '_'
                || c == '-';
    }

    record Child(Path path, String id) {}

    /**
     * {@code decoded_children}: folders, or {@code .log} files, with decodable
     * names.
     */
    private List<Child> children(Path dir, boolean dirs, int[] failed) {
        var out = new ArrayList<Child>();
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            return out;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path p : entries) {
                String name = p.getFileName().toString();
                String segment;
                if (dirs) {
                    if (!Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)) {
                        continue;
                    }
                    segment = name;
                } else {
                    if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) || !name.endsWith(LOG_EXT)) {
                        continue;
                    }
                    segment = name.substring(0, name.length() - LOG_EXT.length());
                }
                String id = decodeSegment(segment);
                if (id != null) {
                    out.add(new Child(p, id));
                }
            }
        } catch (IOException e) {
            LOG.warning("script output sweep: read_dir failed: " + dir + ": " + e);
            failed[0]++;
        }
        return out;
    }

    /** {@code workspace_ids}. */
    List<String> workspaceIds() {
        return children(root, true, new int[1])
                .stream()
                .map(Child::id)
                .toList();
    }

    record SweepReport(int deleted, int skippedLive, int failed,
                       int staleTempsDeleted) {}

    /** The three ids of one run's log. */
    record RunKey(String workspace, String script, String run) {}

    /**
     * {@code sweep}: delete logs older than {@code maxAge} (zero keeps them)
     * unless their run is live, crash-left compaction temps older than five
     * minutes, and the folders that end up empty.
     */
    SweepReport sweep(Duration maxAge, Predicate<RunKey> isLive) {
        int deleted = 0;
        int skipped = 0;
        int[] failed = {0};
        int temps = 0;
        long now = System.currentTimeMillis();
        Long logCutoff = maxAge.isZero() ? null : now - maxAge.toMillis();
        long tempCutoff = now - STALE_COMPACT_AGE.toMillis();
        for (Child ws : children(root, true, failed)) {
            for (Child script : children(ws.path(), true, failed)) {
                try (DirectoryStream<Path> entries = Files.newDirectoryStream(script.path())) {
                    for (Path p : entries) {
                        if (p.getFileName()
                             .toString()
                             .endsWith(TEMP_SUFFIX)
                                && Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) && Files.getLastModifiedTime(p, LinkOption.NOFOLLOW_LINKS).toMillis() < tempCutoff) {
                            try {
                                Files.deleteIfExists(p);
                                temps++;
                            } catch (IOException e) {
                                failed[0]++;
                            }
                        }
                    }
                } catch (IOException e) {
                    // unreadable folder: nothing to sweep
                }
                if (logCutoff == null) {
                    continue;
                }
                for (Child log : children(script.path(), false, failed)) {
                    long modified;
                    try {
                        modified = Files.getLastModifiedTime(log.path(), LinkOption.NOFOLLOW_LINKS).toMillis();
                    } catch (NoSuchFileException e) {
                        continue;
                    } catch (IOException e) {
                        LOG.warning("script output sweep: stat failed: " + log.path() + ": " + e);
                        failed[0]++;
                        continue;
                    }
                    if (modified >= logCutoff) {
                        continue;
                    }
                    if (isLive.test(new RunKey(ws.id(), script.id(), log.id()))) {
                        skipped++;
                        continue;
                    }
                    try {
                        Files.deleteIfExists(log.path());
                        synchronized (runs) {
                            RunState st = runs.get(log.path());
                            if (st != null && st.writers == 0) {
                                runs.remove(log.path());
                            }
                        }
                        deleted++;
                    } catch (IOException e) {
                        LOG.warning("script output sweep: delete failed: " + log.path() + ": " + e);
                        failed[0]++;
                    }
                }
                pruneDir(script.path());
            }
            if (logCutoff != null) {
                pruneDir(ws.path());
            }
        }
        return new SweepReport(deleted, skipped, failed[0], temps);
    }

    private static void pruneDir(Path dir) {
        try {
            Files.deleteIfExists(dir);
        } catch (IOException e) {
            // not empty
        }
    }

    // ---- deletes ------------------------------------------------------------------------------

    private void forget(Path prefix) {
        synchronized (runs) {
            runs.entrySet().removeIf(e -> e.getKey().startsWith(prefix) && e.getValue().writers == 0);
        }
    }

    /** {@code delete_script}: best effort by the caller; a missing folder is fine. */
    void deleteScript(String ws, String script) throws IOException {
        Path dir = scriptDir(ws, script);
        forget(dir);
        deleteTree(dir);
    }

    void deleteWorkspace(String ws) throws IOException {
        Path dir = workspaceDir(ws);
        forget(dir);
        deleteTree(dir);
    }

    private static void deleteTree(Path dir) throws IOException {
        if (Files.isSymbolicLink(dir)) {
            Files.delete(dir);
            return;
        }
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            Files.deleteIfExists(dir);
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path p : entries) {
                deleteTree(p);
            }
        }
        Files.deleteIfExists(dir);
    }
}
