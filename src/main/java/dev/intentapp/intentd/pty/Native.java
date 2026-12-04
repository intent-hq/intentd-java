package dev.intentapp.intentd.pty;

import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.Linker.Option;
import java.lang.foreign.MemoryLayout.PathElement;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.foreign.ValueLayout.OfInt;
import java.lang.foreign.ValueLayout.OfLong;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.Map;

/**
 * The libc calls the PTY host needs, through the FFM API (no native library
 * of our own): {@code openpty}, {@code posix_spawn} with a new session and the
 * slave as the controlling terminal, {@code read} / {@code write} on the
 * master, {@code ioctl(TIOCSWINSZ)}, {@code waitpid}, {@code kill} and
 * {@code tcgetpgrp}. Linux / glibc only. Every signature here is also listed
 * in the native-image reachability metadata.
 */
public final class Native {
    private Native() {}

    private static final Linker LINKER = Linker.nativeLinker();
    private static final SymbolLookup LIBC = LINKER.defaultLookup();
    private static final StructLayout CALL_STATE = Option.captureStateLayout();
    private static final VarHandle ERRNO = CALL_STATE.varHandle(PathElement.groupElement("errno"));

    private static final OfInt INT = ValueLayout.JAVA_INT;
    private static final OfLong LONG = ValueLayout.JAVA_LONG;
    private static final AddressLayout PTR = ValueLayout.ADDRESS;

    private static MethodHandle handle(String name, FunctionDescriptor fd, boolean errno) {
        var symbol = LIBC.find(name).orElseThrow(() -> new UnsatisfiedLinkError(name));
        return errno ? LINKER.downcallHandle(symbol, fd, Option.captureCallState("errno")) : LINKER.downcallHandle(symbol, fd);
    }

    private static final MethodHandle OPENPTY = handle("openpty", FunctionDescriptor.of(INT, PTR, PTR, PTR, PTR, PTR), true);
    private static final MethodHandle TTYNAME_R = handle("ttyname_r", FunctionDescriptor.of(INT, INT, PTR, ValueLayout.JAVA_LONG), false);
    private static final MethodHandle FA_INIT = handle("posix_spawn_file_actions_init", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle FA_DESTROY = handle("posix_spawn_file_actions_destroy", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle FA_OPEN = handle("posix_spawn_file_actions_addopen", FunctionDescriptor.of(INT, PTR, INT, PTR, INT, INT), false);
    private static final MethodHandle FA_DUP2 = handle("posix_spawn_file_actions_adddup2", FunctionDescriptor.of(INT, PTR, INT, INT), false);
    private static final MethodHandle FA_CLOSE = handle("posix_spawn_file_actions_addclose", FunctionDescriptor.of(INT, PTR, INT), false);
    private static final MethodHandle FA_CHDIR = handle("posix_spawn_file_actions_addchdir_np", FunctionDescriptor.of(INT, PTR, PTR), false);
    private static final MethodHandle AT_INIT = handle("posix_spawnattr_init", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle AT_DESTROY = handle("posix_spawnattr_destroy", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle AT_FLAGS = handle("posix_spawnattr_setflags", FunctionDescriptor.of(INT, PTR, ValueLayout.JAVA_SHORT), false);
    private static final MethodHandle AT_SIGDEFAULT = handle("posix_spawnattr_setsigdefault", FunctionDescriptor.of(INT, PTR, PTR), false);
    private static final MethodHandle AT_SIGMASK = handle("posix_spawnattr_setsigmask", FunctionDescriptor.of(INT, PTR, PTR), false);
    private static final MethodHandle SIGFILLSET = handle("sigfillset", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle SIGEMPTYSET = handle("sigemptyset", FunctionDescriptor.of(INT, PTR), false);
    private static final MethodHandle SPAWN = handle(
            "posix_spawn",
            FunctionDescriptor.of(INT, PTR, PTR, PTR, PTR, PTR,
                    PTR),
            false);
    private static final MethodHandle READ = handle("read", FunctionDescriptor.of(LONG, INT, PTR, LONG), true);
    private static final MethodHandle WRITE = handle("write", FunctionDescriptor.of(LONG, INT, PTR, LONG), true);
    private static final MethodHandle CLOSE = handle("close", FunctionDescriptor.of(INT, INT), false);
    // ioctl and fcntl are variadic in C: the third argument is the first variadic one.
    private static final MethodHandle IOCTL = LINKER.downcallHandle(LIBC.find("ioctl").orElseThrow(),
            FunctionDescriptor.of(INT, INT, LONG, PTR), Option.firstVariadicArg(2), Option.captureCallState("errno"));
    private static final MethodHandle WAITPID = handle("waitpid", FunctionDescriptor.of(INT, INT, PTR, INT), true);
    private static final MethodHandle KILL = handle("kill", FunctionDescriptor.of(INT, INT, INT), true);
    private static final MethodHandle PIPE2 = handle("pipe2", FunctionDescriptor.of(INT, PTR, INT), false);
    private static final MethodHandle AT_PGROUP = handle("posix_spawnattr_setpgroup", FunctionDescriptor.of(INT, PTR, INT), false);
    private static final MethodHandle TCGETPGRP = handle("tcgetpgrp", FunctionDescriptor.of(INT, INT), false);
    private static final MethodHandle FCNTL = LINKER.downcallHandle(LIBC.find("fcntl").orElseThrow(),
            FunctionDescriptor.of(INT, INT, INT, INT), Option.firstVariadicArg(2));

    static final int EINTR = 4;
    static final int EAGAIN = 11;
    static final int EIO = 5;
    static final int ECHILD = 10;
    static final int SIGINT = 2;
    static final int SIGKILL = 9;
    static final int SIGTERM = 15;
    static final int WNOHANG = 1;
    private static final short POSIX_SPAWN_SETSIGMASK = 0x08;
    private static final short POSIX_SPAWN_SETSIGDEF = 0x04;
    private static final short POSIX_SPAWN_SETSID = 0x80;
    private static final short POSIX_SPAWN_SETPGROUP = 0x02;
    private static final int O_CLOEXEC = 0x80000;
    private static final long TIOCSWINSZ = 0x5414;
    private static final int O_RDWR = 2;
    private static final int F_SETFD = 2;
    private static final int FD_CLOEXEC = 1;

    /** A native call failed: {@code errno} and a description. */
    public static final class NativeException extends RuntimeException {
        public final int errno;

        NativeException(String what, int errno) {
            super(what + " failed (errno " + errno + ")", null, false, false);
            this.errno = errno;
        }
    }

    private static int errno(MemorySegment state) {
        return (int) ERRNO.get(state, 0L);
    }

    private static RuntimeException rethrow(Throwable t) {
        if (t instanceof RuntimeException r) {
            return r;
        }
        if (t instanceof Error e) {
            throw e;
        }
        return new IllegalStateException(t);
    }

    /**
     * {@code openpty} with the size set; returns {master, slave}, both
     * close-on-exec.
     */
    static int[] openpty(int rows, int cols) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            MemorySegment master = arena.allocate(INT);
            MemorySegment slave = arena.allocate(INT);
            MemorySegment ws = winsize(arena, rows, cols);
            int rc = (int) OPENPTY.invokeExact(state, master, slave, MemorySegment.NULL, MemorySegment.NULL, ws);
            if (rc != 0) {
                throw new NativeException("openpty", errno(state));
            }
            int m = master.get(INT, 0);
            int s = slave.get(INT, 0);
            int unused1 = (int) FCNTL.invokeExact(m, F_SETFD, FD_CLOEXEC);
            int unused2 = (int) FCNTL.invokeExact(s, F_SETFD, FD_CLOEXEC);
            return new int[] {m, s};
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    private static MemorySegment winsize(Arena arena, int rows, int cols) {
        MemorySegment ws = arena.allocate(8);
        ws.set(ValueLayout.JAVA_SHORT, 0, (short) rows);
        ws.set(ValueLayout.JAVA_SHORT, 2, (short) cols);
        return ws;
    }

    /**
     * The slave's path ({@code ttyname_r}: {@code ttyname}'s static buffer
     * raced when two runs spawned at once, and one script's output went to
     * the other's terminal).
     */
    static String ttyname(int fd) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment buf = arena.allocate(4096);
            int rc = (int) TTYNAME_R.invokeExact(fd, buf, 4096L);
            if (rc != 0) {
                throw new NativeException("ttyname_r", rc);
            }
            return buf.getString(0);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    private static MemorySegment cStrings(Arena arena, List<String> values) {
        MemorySegment array = arena.allocate(PTR, values.size() + 1L);
        for (int i = 0; i < values.size(); i++) {
            array.setAtIndex(PTR, i, arena.allocateFrom(values.get(i)));
        }
        array.setAtIndex(PTR, values.size(), MemorySegment.NULL);
        return array;
    }

    /**
     * Spawn {@code argv} (looked up on the child's PATH) in a new session with
     * the PTY slave {@code slavePath} as stdin / stdout / stderr and
     * controlling terminal, default signal dispositions and an empty signal
     * mask; returns the pid. {@code spawnError} is the {@code posix_spawn}
     * result (an errno) when nonzero.
     */
    static int spawn(
            String program,
            List<String> argv,
            Map<String, String> env,
            String cwd,
            String slavePath,
            int master,
            int slave) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment fa = arena.allocate(256);
            MemorySegment attr = arena.allocate(1024);
            MemorySegment sigs = arena.allocate(256);
            int rc = (int) FA_INIT.invokeExact(fa);
            rc |= (int) AT_INIT.invokeExact(attr);
            try {
                rc |= (int) SIGFILLSET.invokeExact(sigs);
                rc |= (int) AT_SIGDEFAULT.invokeExact(attr, sigs);
                MemorySegment empty = arena.allocate(256);
                rc |= (int) SIGEMPTYSET.invokeExact(empty);
                rc |= (int) AT_SIGMASK.invokeExact(attr, empty);
                rc |= (int) AT_FLAGS.invokeExact(attr, (short) (POSIX_SPAWN_SETSID | POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETSIGMASK));
                if (cwd != null) {
                    rc |= (int) FA_CHDIR.invokeExact(fa, arena.allocateFrom(cwd));
                }
                rc |= (int) FA_CLOSE.invokeExact(fa, master);
                rc |= (int) FA_CLOSE.invokeExact(fa, slave);
                rc |= (int) FA_OPEN.invokeExact(fa, 0, arena.allocateFrom(slavePath), O_RDWR, 0);
                rc |= (int) FA_DUP2.invokeExact(fa, 0, 1);
                rc |= (int) FA_DUP2.invokeExact(fa, 0, 2);
                if (rc != 0) {
                    throw new NativeException("posix_spawn setup", rc);
                }
                MemorySegment pid = arena.allocate(INT);
                var envList = env.entrySet()
                                 .stream()
                                 .map(e -> e.getKey() + "=" + e.getValue())
                                 .toList();
                int spawned = (int) SPAWN.invokeExact(pid, arena.allocateFrom(program), fa, attr,
                        cStrings(arena, argv), cStrings(arena, envList));
                if (spawned != 0) {
                    throw new NativeException("posix_spawn", spawned);
                }
                return pid.get(INT, 0);
            } finally {
                int d1 = (int) FA_DESTROY.invokeExact(fa);
                int d2 = (int) AT_DESTROY.invokeExact(attr);
            }
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /** {@code pipe2(O_CLOEXEC)}: {@code [read end, write end]}. */
    public static int[] pipe() {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment fds = arena.allocate(INT, 2);
            int rc = (int) PIPE2.invokeExact(fds, O_CLOEXEC);
            if (rc != 0) {
                throw new NativeException("pipe2", rc);
            }
            return new int[] {fds.getAtIndex(INT, 0), fds.getAtIndex(INT, 1)};
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /**
     * Spawn {@code program} (an absolute path) with {@code argv} in a new
     * process group of its own, {@code stdin} / {@code stdout} / {@code
     * stderr} as fds 0-2 (every other pipe end is close-on-exec), default
     * signal dispositions and an empty mask; returns the pid. Throws a
     * {@link NativeException} with the {@code posix_spawn} errno.
     */
    public static int spawnPiped(
            String program,
            List<String> argv,
            Map<String, String> env,
            String cwd,
            int stdin,
            int stdout,
            int stderr) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment fa = arena.allocate(256);
            MemorySegment attr = arena.allocate(1024);
            MemorySegment sigs = arena.allocate(256);
            int rc = (int) FA_INIT.invokeExact(fa);
            rc |= (int) AT_INIT.invokeExact(attr);
            try {
                rc |= (int) SIGFILLSET.invokeExact(sigs);
                rc |= (int) AT_SIGDEFAULT.invokeExact(attr, sigs);
                MemorySegment empty = arena.allocate(256);
                rc |= (int) SIGEMPTYSET.invokeExact(empty);
                rc |= (int) AT_SIGMASK.invokeExact(attr, empty);
                rc |= (int) AT_PGROUP.invokeExact(attr, 0);
                rc |= (int) AT_FLAGS.invokeExact(attr, (short) (POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGDEF | POSIX_SPAWN_SETSIGMASK));
                if (cwd != null) {
                    rc |= (int) FA_CHDIR.invokeExact(fa, arena.allocateFrom(cwd));
                }
                rc |= (int) FA_DUP2.invokeExact(fa, stdin, 0);
                rc |= (int) FA_DUP2.invokeExact(fa, stdout, 1);
                rc |= (int) FA_DUP2.invokeExact(fa, stderr, 2);
                if (rc != 0) {
                    throw new NativeException("posix_spawn setup", rc);
                }
                MemorySegment pid = arena.allocate(INT);
                var envList = env.entrySet()
                                 .stream()
                                 .map(e -> e.getKey() + "=" + e.getValue())
                                 .toList();
                int spawned = (int) SPAWN.invokeExact(pid, arena.allocateFrom(program), fa, attr,
                        cStrings(arena, argv), cStrings(arena, envList));
                if (spawned != 0) {
                    throw new NativeException("posix_spawn", spawned);
                }
                return pid.get(INT, 0);
            } finally {
                int d1 = (int) FA_DESTROY.invokeExact(fa);
                int d2 = (int) AT_DESTROY.invokeExact(attr);
            }
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /**
     * Blocking {@code waitpid(pid, 0)}: the raw status, or {@code
     * Integer.MIN_VALUE} (ECHILD).
     */
    public static int waitBlocking(int pid) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            MemorySegment status = arena.allocate(INT);
            while (true) {
                int rc = (int) WAITPID.invokeExact(state, pid, status, 0);
                if (rc > 0) {
                    return status.get(INT, 0);
                }
                if (rc < 0 && errno(state) != EINTR) {
                    return Integer.MIN_VALUE;
                }
            }
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /** {@link #read} for other packages. */
    public static int readFd(int fd, byte[] buf) {
        return read(fd, buf);
    }

    /** {@link #writeAll} for other packages. */
    public static void writeFd(int fd, byte[] data) {
        writeAll(fd, data);
    }

    /** {@link #close} for other packages. */
    public static void closeFd(int fd) {
        close(fd);
    }

    /** {@link #kill} for other packages: a negative pid signals the group. */
    public static int signal(int pid, int sig) {
        return kill(pid, sig);
    }

    /**
     * {@code read}; returns bytes read, 0 at EOF / EIO (the slave side closed),
     * -1 to retry.
     */
    static int read(int fd, byte[] buf) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            MemorySegment seg = arena.allocate(buf.length);
            long n = (long) READ.invokeExact(state, fd, seg, (long) buf.length);
            if (n < 0) {
                int err = errno(state);
                if (err == EINTR || err == EAGAIN) {
                    return -1;
                }
                return 0;
            }
            MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, 0, buf, 0,
                    (int) n);
            return (int) n;
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /** {@code write} all of {@code data}. */
    static void writeAll(int fd, byte[] data) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            MemorySegment seg = arena.allocateFrom(ValueLayout.JAVA_BYTE, data);
            long off = 0;
            while (off < data.length) {
                long n = (long) WRITE.invokeExact(state, fd, seg.asSlice(off), (long) data.length - off);
                if (n < 0) {
                    int err = errno(state);
                    if (err == EINTR || err == EAGAIN) {
                        Thread.onSpinWait();
                        continue;
                    }
                    throw new NativeException("write", err);
                }
                off += n;
            }
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    static void close(int fd) {
        try {
            int unused = (int) CLOSE.invokeExact(fd);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    static void resize(int fd, int rows, int cols) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            int rc = (int) IOCTL.invokeExact(state, fd, TIOCSWINSZ, winsize(arena, rows, cols));
            if (rc != 0) {
                throw new NativeException("ioctl(TIOCSWINSZ)", errno(state));
            }
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /**
     * {@code waitpid(pid, WNOHANG)}: null while running; else the raw status;
     * {@code Integer.MIN_VALUE} when the child cannot be waited for (ECHILD).
     */
    static Integer tryWait(int pid) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            MemorySegment status = arena.allocate(INT);
            int rc = (int) WAITPID.invokeExact(state, pid, status, WNOHANG);
            if (rc == 0) {
                return null;
            }
            if (rc < 0) {
                return errno(state) == EINTR ? null : Integer.MIN_VALUE;
            }
            return status.get(INT, 0);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /**
     * {@code kill(pid, sig)}; a negative pid signals the process group. Returns
     * errno (0 = sent).
     */
    static int kill(int pid, int sig) {
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment state = arena.allocate(CALL_STATE);
            int rc = (int) KILL.invokeExact(state, pid, sig);
            return rc == 0 ? 0 : errno(state);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }

    /** The terminal's foreground process group, or -1. */
    static int foregroundGroup(int fd) {
        try {
            return (int) TCGETPGRP.invokeExact(fd);
        } catch (Throwable t) {
            throw rethrow(t);
        }
    }
}
