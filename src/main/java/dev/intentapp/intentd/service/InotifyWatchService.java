package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.Linker.Option;
import java.lang.foreign.MemoryLayout.PathElement;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
import java.nio.charset.StandardCharsets;
import java.nio.file.ClosedWatchServiceException;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchEvent.Kind;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.nio.file.Watchable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * A Linux inotify {@link WatchService} (the {@code notify} crate's backend in
 * intentd): unlike the JDK's, it keeps moves apart from creates and deletes,
 * so {@code IN_MOVED_FROM} / {@code IN_MOVED_TO} arrive as
 * {@link #ENTRY_RENAME} for the old and the new name, as intentd's watcher
 * reports {@code action: "rename"} for both paths of a move. Create, delete
 * and modify map as in the JDK service ({@code IN_ATTRIB} is a modify). A
 * watched directory that is deleted or moved away invalidates its key.
 * {@link #open()} returns null where inotify is unavailable; the caller then
 * uses the JDK service. Only the dispatcher thread polls.
 */
final class InotifyWatchService implements WatchService {
    private static final Logger LOG = Logger.getLogger(InotifyWatchService.class.getName());

    /** A move into or out of a watched directory (either name of a rename). */
    static final Kind<Path> ENTRY_RENAME = new Kind<>() {
        @Override
        public String name() {
            return "ENTRY_RENAME";
        }

        @Override
        public Class<Path> type() {
            return Path.class;
        }

        @Override
        public String toString() {
            return name();
        }
    };

    static final int IN_MODIFY = 0x2;
    static final int IN_ATTRIB = 0x4;
    static final int IN_MOVED_FROM = 0x40;
    static final int IN_MOVED_TO = 0x80;
    static final int IN_CREATE = 0x100;
    static final int IN_DELETE = 0x200;
    static final int IN_DELETE_SELF = 0x400;
    static final int IN_MOVE_SELF = 0x800;
    static final int IN_Q_OVERFLOW = 0x4000;
    static final int IN_IGNORED = 0x8000;
    static final int IN_ONLYDIR = 0x01000000;
    static final int IN_DONT_FOLLOW = 0x02000000;
    static final int IN_NONBLOCK = 04000;
    static final int IN_CLOEXEC = 02000000;
    static final int POLLIN = 0x1;
    static final int WATCH_MASK = IN_MODIFY
            | IN_ATTRIB
            | IN_MOVED_FROM
            | IN_MOVED_TO
            | IN_CREATE
            | IN_DELETE
            | IN_DELETE_SELF
            | IN_MOVE_SELF
            | IN_ONLYDIR
            | IN_DONT_FOLLOW;

    private static final StructLayout CALL_STATE = Option.captureStateLayout();
    private static final VarHandle ERRNO = CALL_STATE.varHandle(PathElement.groupElement("errno"));

    private static MethodHandle INIT;
    private static MethodHandle ADD;
    private static MethodHandle RM;
    private static MethodHandle POLL;
    private static MethodHandle READ;
    private static MethodHandle CLOSE;
    private static boolean linked;

    private static synchronized boolean link() {
        if (linked) {
            return INIT != null;
        }
        linked = true;
        if (!System.getProperty("os.name", "")
                .toLowerCase()
                .contains("linux")) {
            return false;
        }
        try {
            Linker linker = Linker.nativeLinker();
            SymbolLookup libc = linker.defaultLookup();
            var errno = Option.captureCallState("errno");
            INIT = linker.downcallHandle(libc.find("inotify_init1").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
            ADD = linker.downcallHandle(libc.find("inotify_add_watch").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT), errno);
            RM = linker.downcallHandle(libc.find("inotify_rm_watch").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT), errno);
            POLL = linker.downcallHandle(libc.find("poll").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT), errno);
            READ = linker.downcallHandle(libc.find("read").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_LONG, ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_LONG), errno);
            CLOSE = linker.downcallHandle(libc.find("close").orElseThrow(),
                    FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
            return true;
        } catch (RuntimeException | LinkageError e) {
            LOG.info("inotify is unavailable, using the JDK watch service: " + e);
            INIT = null;
            return false;
        }
    }

    /** A new inotify instance, or null when inotify cannot be used here. */
    static InotifyWatchService open() {
        if (!link()) {
            return null;
        }
        try {
            int fd = (int) INIT.invokeExact(IN_NONBLOCK | IN_CLOEXEC);
            return fd < 0 ? null : new InotifyWatchService(fd);
        } catch (Throwable t) {
            LOG.info("inotify_init1 failed, using the JDK watch service: " + t);
            return null;
        }
    }

    private final int fd;
    private volatile boolean closed;
    private final Map<Integer, Key> keys = new ConcurrentHashMap<>();
    private final ArrayDeque<Key> ready = new ArrayDeque<>();
    private final Arena arena = Arena.ofShared();
    private final MemorySegment buffer;
    private final MemorySegment pollfd;
    private final MemorySegment state;

    private InotifyWatchService(int fd) {
        this.fd = fd;
        this.buffer = arena.allocate(64 * 1024, 8);
        this.pollfd = arena.allocate(8, 4);
        this.state = arena.allocate(CALL_STATE);
    }

    /** One watched directory. */
    final class Key implements WatchKey {
        final int wd;
        final Path dir;
        volatile boolean valid = true;
        boolean signalled;
        final List<WatchEvent<?>> events = new ArrayList<>();

        Key(int wd, Path dir) {
            this.wd = wd;
            this.dir = dir;
        }

        @Override
        public boolean isValid() {
            return valid && !closed;
        }

        @Override
        public List<WatchEvent<?>> pollEvents() {
            synchronized (InotifyWatchService.this) {
                var out = new ArrayList<>(events);
                events.clear();
                return out;
            }
        }

        @Override
        public boolean reset() {
            synchronized (InotifyWatchService.this) {
                if (!isValid()) {
                    return false;
                }
                signalled = false;
                if (!events.isEmpty()) {
                    signalled = true;
                    ready.add(this);
                }
                return true;
            }
        }

        @Override
        public void cancel() {
            if (!valid) {
                return;
            }
            valid = false;
            keys.remove(wd, this);
            if (!closed) {
                try {
                    int ignored = (int) RM.invokeExact(state, fd, wd);
                } catch (Throwable t) {
                    // the watch is gone already
                }
            }
        }

        @Override
        public Watchable watchable() {
            return dir;
        }
    }

    private record Event(Kind<Path> kind, Path context) implements WatchEvent<Path> {
        @Override
        public int count() {
            return 1;
        }
    }

    /**
     * {@code inotify_add_watch}: the key for {@code dir} (one key per watched
     * inode).
     */
    synchronized Key register(Path dir) throws IOException {
        if (closed) {
            throw new ClosedWatchServiceException();
        }
        int wd;
        try (var a = Arena.ofConfined()) {
            wd = (int) ADD.invokeExact(state, fd, a.allocateFrom(dir.toString(), StandardCharsets.UTF_8), WATCH_MASK);
        } catch (Throwable t) {
            throw new IOException("inotify_add_watch failed: " + t);
        }
        if (wd < 0) {
            int err = (int) ERRNO.get(state, 0L);
            throw new IOException("inotify_add_watch failed for " + dir + ": errno " + err);
        }
        Key existing = keys.get(wd);
        if (existing != null && existing.valid) {
            return existing;
        }
        Key key = new Key(wd, dir);
        keys.put(wd, key);
        return key;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            keys.values().forEach(k -> k.valid = false);
            keys.clear();
        }
        try {
            int ignored = (int) CLOSE.invokeExact(fd);
        } catch (Throwable t) {
            // closed anyway
        }
    }

    @Override
    public WatchKey poll() {
        return poll(0);
    }

    @Override
    public WatchKey poll(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (true) {
            WatchKey k = poll(0);
            if (k != null) {
                return k;
            }
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return null;
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            waitReadable((int) Math.min(TimeUnit.NANOSECONDS.toMillis(left) + 1, 1000));
        }
    }

    @Override
    public WatchKey take() throws InterruptedException {
        while (true) {
            WatchKey k = poll(1000, TimeUnit.MILLISECONDS);
            if (k != null) {
                return k;
            }
        }
    }

    /** Drain what the kernel has queued, then hand out the next signalled key. */
    private WatchKey poll(int unused) {
        if (closed) {
            throw new ClosedWatchServiceException();
        }
        drain();
        synchronized (this) {
            return ready.poll();
        }
    }

    private void waitReadable(int millis) {
        if (closed) {
            throw new ClosedWatchServiceException();
        }
        pollfd.set(ValueLayout.JAVA_INT, 0, fd);
        pollfd.set(ValueLayout.JAVA_SHORT, 4, (short) POLLIN);
        pollfd.set(ValueLayout.JAVA_SHORT, 6, (short) 0);
        try {
            int ignored = (int) POLL.invokeExact(state, pollfd, 1L, millis);
        } catch (Throwable t) {
            throw new ClosedWatchServiceException();
        }
    }

    private void drain() {
        while (!closed) {
            long n;
            try {
                n = (long) READ.invokeExact(state, fd, buffer, buffer.byteSize());
            } catch (Throwable t) {
                return;
            }
            if (n <= 0) {
                return;
            }
            parse(n);
        }
    }

    private void parse(long n) {
        long off = 0;
        while (off + 16 <= n) {
            int wd = buffer.get(ValueLayout.JAVA_INT, off);
            int mask = buffer.get(ValueLayout.JAVA_INT, off + 4);
            int len = buffer.get(ValueLayout.JAVA_INT, off + 12);
            String name = null;
            if (len > 0) {
                byte[] raw = buffer.asSlice(off + 16, len).toArray(ValueLayout.JAVA_BYTE);
                int end = 0;
                while (end < raw.length && raw[end] != 0) {
                    end++;
                }
                name = new String(raw, 0, end, StandardCharsets.UTF_8);
            }
            off += 16 + len;
            if ((mask & IN_Q_OVERFLOW) != 0) {
                for (Key k : keys.values()) {
                    deliver(k, new Event(cast(StandardWatchEventKinds.OVERFLOW), null));
                }
                continue;
            }
            Key key = keys.get(wd);
            if (key == null) {
                continue;
            }
            if ((mask & IN_IGNORED) != 0 || (mask & IN_MOVE_SELF) != 0) {
                // The directory itself is gone or moved away: its key is no longer valid.
                if ((mask & IN_MOVE_SELF) != 0) {
                    key.cancel();
                } else {
                    key.valid = false;
                    keys.remove(wd, key);
                }
                deliver(key, null);
                continue;
            }
            if (name == null || name.isEmpty()) {
                continue;
            }
            Kind<Path> kind;
            if ((mask & (IN_MOVED_FROM | IN_MOVED_TO)) != 0) {
                kind = ENTRY_RENAME;
            } else if ((mask & IN_CREATE) != 0) {
                kind = StandardWatchEventKinds.ENTRY_CREATE;
            } else if ((mask & IN_DELETE) != 0) {
                kind = StandardWatchEventKinds.ENTRY_DELETE;
            } else if ((mask & (IN_MODIFY | IN_ATTRIB)) != 0) {
                kind = StandardWatchEventKinds.ENTRY_MODIFY;
            } else {
                continue;
            }
            deliver(key, new Event(kind, Path.of(name)));
        }
    }

    @SuppressWarnings("unchecked")
    private static Kind<Path> cast(Kind<?> k) {
        return (Kind<Path>) k;
    }

    private synchronized void deliver(Key key, WatchEvent<?> event) {
        if (event != null) {
            key.events.add(event);
        }
        if (!key.signalled) {
            key.signalled = true;
            ready.add(key);
        }
    }
}
