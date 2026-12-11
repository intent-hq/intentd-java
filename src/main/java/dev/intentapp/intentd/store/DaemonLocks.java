package dev.intentapp.intentd.store;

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
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The OS locks intentd holds for its whole life, taken the same way so the two
 * daemons exclude each other on one data directory and one database:
 * <ul>
 * <li>{@code <data-dir>/intentd.lock}: an exclusive, non-blocking {@code
 * flock} (intentd {@code acquire_data_dir_lock}, §5.6).</li>
 * <li>{@code <database>.daemon.lock} next to the resolved database file
 * (intentd {@code DaemonOwnership::acquire}).</li>
 * <li>{@code <data-dir>/intentd.pid} with this process id, removed on exit
 * (intentd {@code acquire_single_instance}).</li>
 * </ul>
 * A JDK {@code FileChannel} lock is an {@code fcntl} record lock, which does
 * not conflict with {@code flock} on Linux, so the calls go to libc through
 * the FFM API. The descriptors stay open until the process exits, which
 * releases the locks. Linux only (other systems take no lock).
 */
public final class DaemonLocks {
    private DaemonLocks() {}

    private static final int O_RDWR = 2;
    private static final int O_CREAT = 0100;
    private static final int O_CLOEXEC = 02000000;
    private static final int LOCK_EX = 2;
    private static final int LOCK_NB = 4;
    private static final int EWOULDBLOCK = 11;

    private static final class Libc {
        static final Linker LINKER = Linker.nativeLinker();
        static final SymbolLookup LIBC = LINKER.defaultLookup();
        static final StructLayout STATE = Option.captureStateLayout();
        static final VarHandle ERRNO = STATE.varHandle(PathElement.groupElement("errno"));
        // open(2) is variadic in C: the mode is the first variadic argument.
        static final MethodHandle OPEN = LINKER.downcallHandle(LIBC.find("open").orElseThrow(), FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.ADDRESS, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT),
                Option.firstVariadicArg(2), Option.captureCallState("errno"));
        static final MethodHandle FLOCK = LINKER.downcallHandle(LIBC.find("flock").orElseThrow(),
                FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT), Option.captureCallState("errno"));
    }

    private static boolean linux() {
        return System.getProperty("os.name", "")
                .toLowerCase()
                .contains("linux");
    }

    /**
     * Opens (creating) {@code path} and takes an exclusive non-blocking
     * {@code flock}: 0 when held, else the errno.
     */
    static int flock(Path path) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(Libc.STATE);
            MemorySegment name = arena.allocateFrom(path.toString(), StandardCharsets.UTF_8);
            int fd = (int) Libc.OPEN.invokeExact(state, name, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
            if (fd < 0) {
                return (int) Libc.ERRNO.get(state, 0L);
            }
            int rc = (int) Libc.FLOCK.invokeExact(state, fd, LOCK_EX | LOCK_NB);
            if (rc != 0) {
                return (int) Libc.ERRNO.get(state, 0L);
            }
            // The descriptor is kept open (never closed) so the lock lives as long as the process.
            return 0;
        } catch (Throwable e) {
            throw new IllegalStateException("flock " + path + " failed: " + e.getMessage(), e);
        }
    }

    /**
     * {@code acquire_data_dir_lock}: refuses to start while another daemon
     * (intentd or intentd-java) holds the data directory.
     */
    public static void lockDataDir(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        if (!linux()) {
            return;
        }
        Path lock = dataDir.resolve("intentd.lock");
        int errno = flock(lock);
        if (errno == 0) {
            return;
        }
        throw new IOException("intentd data dir " + dataDir + " is locked by another running instance (" + holder(dataDir.resolve("intentd.pid"), errno) + ") — refusing to start a second instance");
    }

    /** {@code lock_holder_detail}: the pidfile's pid and whether it is alive. */
    private static String holder(Path pidFile, int errno) {
        if (errno == EWOULDBLOCK) {
            Long pid = readPid(pidFile);
            if (pid != null && pid > 0) {
                boolean alive = ProcessHandle.of(pid)
                        .map(ProcessHandle::isAlive)
                        .orElse(false);
                return alive ? "pid " + pid + ", alive" : "stale pidfile names pid " + pid + " (not running); holder unknown";
            }
        }
        return "errno " + errno;
    }

    private static Long readPid(Path pidFile) {
        try {
            return Long.parseLong(Files.readString(pidFile).strip());
        } catch (IOException | NumberFormatException e) {
            return null;
        }
    }

    /**
     * {@code DaemonOwnership::acquire}: the exclusive lock on {@code
     * <database>.daemon.lock}, next to the resolved database file.
     */
    public static void lockDatabase(Path db) throws IOException {
        if (!linux()) {
            return;
        }
        Path physical = Files.exists(db) ? db.toRealPath() : db.toAbsolutePath()
                .getParent()
                .toRealPath()
                .resolve(db.getFileName());
        Path lock = Path.of(physical + ".daemon.lock");
        int errno = flock(lock);
        if (errno != 0) {
            throw new IOException("cannot acquire exclusive daemon database ownership at "
                    + lock
                    + ": "
                    + (errno == EWOULDBLOCK ? "EWOULDBLOCK: Resource temporarily unavailable" : "errno " + errno));
        }
    }

    /**
     * Claims {@code <data-dir>/intentd.pid} for this process (the data-dir
     * lock is already held, so a pid there is stale) and removes it on exit.
     */
    public static void writePidFile(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        Path pidFile = dataDir.resolve("intentd.pid");
        String pid = Long.toString(ProcessHandle.current().pid());
        Files.writeString(pidFile, pid);
        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    try {
                        if (pid.equals(Files.readString(pidFile).strip())) {
                            Files.deleteIfExists(pidFile);
                        }
                    } catch (IOException ignored) {
                        // Already gone.
                    }
                },
                        "pidfile-cleanup"));
    }
}
