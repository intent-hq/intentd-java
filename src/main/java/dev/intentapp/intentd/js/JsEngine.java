package dev.intentapp.intentd.js;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Function;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Json;

/**
 * The Java port of {@code intent-js}: agent JavaScript runs in QuickJS-ng (the
 * engine rquickjs bundles) through a small C shim and FFM. Each call gets a
 * fresh runtime and context with a 64 MiB memory limit; {@code host(arg)}
 * crosses to Java as JSON and resolves with a {@code {ok, value | error}}
 * frame; a wall-clock deadline interrupts hot loops and pending awaits.
 */
public final class JsEngine {
    private JsEngine() {}

    public static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    public static final long DEFAULT_MEMORY_LIMIT_BYTES = 64L * 1024 * 1024;
    static final Duration OUTER_SAFETY_MARGIN = Duration.ofMillis(250);

    /** {@code JsError}: its message is the Rust display text. */
    public static final class JsError extends Exception {
        public final String kind;

        JsError(String kind, String message) {
            super(message, null, false, false);
            this.kind = kind;
        }

        static JsError timeout(long ms) {
            return new JsError("timeout", "javascript execution timed out after " + ms + "ms");
        }

        static JsError runtime(String m) {
            return new JsError("runtime", "javascript error: " + m);
        }

        static JsError engine(String m) {
            return new JsError("engine", "engine error: " + m);
        }
    }

    /**
     * The host: a JSON argument to a value, or an error message ({@link
     * HostError}).
     */
    @FunctionalInterface
    public interface Host extends Function<Object, Object> {}

    /** Thrown by a host to reject the call with {@code message}. */
    public static final class HostError extends RuntimeException {
        public HostError(String message) {
            super(message, null, false, false);
        }
    }

    /**
     * intent-js's {@code HOST_BRIDGE_JS}, byte for byte (stack positions depend
     * on it).
     */
    static final String HOST_BRIDGE_JS = loadBridge();

    private static String loadBridge() {
        try (InputStream in = JsEngine.class.getResourceAsStream("/dev/intentapp/intentd/js/host-bridge.js")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException | NullPointerException e) {
            throw new IllegalStateException("missing host-bridge.js", e);
        }
    }

    // ---- native binding ------------------------------------------------------------------------

    private static final Linker LINKER = Linker.nativeLinker();
    private static volatile Lib lib;

    private record Lib(
            MethodHandle newShim,
            MethodHandle interrupt,
            MethodHandle free,
            MethodHandle freeString,
            MethodHandle installHost,
            MethodHandle eval,
            MethodHandle runJobs,
            MethodHandle settle,
            MethodHandle pendingCalls,
            MethodHandle nextCall) {}

    static String libraryResource() {
        String osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String os;
        String ext;
        if (osName.contains("mac") || osName.contains("darwin")) {
            os = "macos";
            ext = "dylib";
        } else if (osName.contains("win")) {
            os = "windows";
            ext = "dll";
        } else {
            os = "linux";
            ext = "so";
        }
        String arch = System.getProperty("os.arch", "");
        arch = switch (arch) {
                    case "amd64", "x86_64" -> "x86_64";
                    case "aarch64", "arm64" -> "aarch64";
                    default -> arch;
                };
        return "/dev/intentapp/intentd/native/libintentjs-" + os + "-" + arch + "." + ext;
    }

    private static Path extract() throws IOException {
        String resource = libraryResource();
        byte[] bytes;
        try (InputStream in = JsEngine.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IOException("missing " + resource);
            }
            bytes = in.readAllBytes();
        }
        String hash;
        try {
            hash = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes), 0,
                    8);
        } catch (NoSuchAlgorithmException e) {
            throw new IOException(e);
        }
        String ext = resource.substring(resource.lastIndexOf('.'));
        Path dir = Path.of(System.getProperty("java.io.tmpdir"));
        Path target = dir.resolve("intentd-java-js-" + hash + ext);
        if (!Files.isRegularFile(target) || Files.size(target) != bytes.length) {
            Path tmp = Files.createTempFile(dir, "intentd-java-js-", ".tmp");
            Files.write(tmp, bytes);
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
        return target;
    }

    private static Lib lib() throws JsError {
        Lib l = lib;
        if (l != null) {
            return l;
        }
        synchronized (JsEngine.class) {
            if (lib != null) {
                return lib;
            }
            try {
                SymbolLookup lookup = SymbolLookup.libraryLookup(extract(), Arena.global());
                var A = ValueLayout.ADDRESS;
                var J = ValueLayout.JAVA_LONG;
                var I = ValueLayout.JAVA_INT;
                BiFunction<String, FunctionDescriptor, MethodHandle> h = (name, fd) -> LINKER.downcallHandle(lookup.find(name).orElseThrow(), fd);
                lib = new Lib(
                        h.apply("qjs_new", FunctionDescriptor.of(A, J)),
                        h.apply("qjs_interrupt", FunctionDescriptor.ofVoid(A, I)),
                        h.apply("qjs_free", FunctionDescriptor.ofVoid(A)),
                        h.apply("qjs_free_string", FunctionDescriptor.ofVoid(A)),
                        h.apply(
                                "qjs_install_host",
                                FunctionDescriptor.of(I, A, A, A, J, A,
                                        A)),
                        h.apply("qjs_eval", FunctionDescriptor.of(I, A, A, J, A, A)),
                        h.apply("qjs_run_jobs", FunctionDescriptor.of(I, A, A, A)),
                        h.apply(
                                "qjs_settle",
                                FunctionDescriptor.of(I, A, J, A, J, A,
                                        J)),
                        h.apply("qjs_pending_calls", FunctionDescriptor.of(J, A)),
                        h.apply("qjs_next_call", FunctionDescriptor.of(I, A, A, A, A)));
                return lib;
            } catch (IOException | RuntimeException e) {
                throw JsError.engine("cannot load the JavaScript engine: " + e.getMessage());
            }
        }
    }

    // ---- one evaluation ------------------------------------------------------------------------

    private record Completion(long id, String frame) {}

    private static final class Run {
        final Host host;
        final LinkedBlockingQueue<Completion> done = new LinkedBlockingQueue<>();

        Run(Host host) {
            this.host = host;
        }
    }

    /**
     * Start every host call {@code __hostRaw(json)} queued since the last
     * drain, each on a virtual thread (the shim queues calls; Java polls with
     * {@code qjs_next_call} instead of taking an FFM upcall, whose
     * native-image trampoline is not executable on linux-aarch64).
     */
    private static void drainCalls(Lib l, MemorySegment shim, Run run,
            MemorySegment idSeg, MemorySegment jsonSeg, MemorySegment lenSeg)
            throws Throwable {
        while ((int) l.nextCall().invokeExact(shim, idSeg, jsonSeg, lenSeg) == 1) {
            long id = idSeg.get(ValueLayout.JAVA_LONG, 0);
            long len = lenSeg.get(ValueLayout.JAVA_LONG, 0);
            MemorySegment json = jsonSeg.get(ValueLayout.ADDRESS, 0);
            String arg = new String(json.reinterpret(len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
            l.freeString().invokeExact(json);
            Thread.ofVirtual().start(() -> run.done.add(new Completion(id, frame(run.host, arg))));
        }
    }

    /** {@code encode_host_outcome} as JSON text. */
    static String frame(Host host, String argJson) {
        var out = new LinkedHashMap<String, Object>();
        Object arg;
        try {
            arg = Json.parse(argJson);
        } catch (RuntimeException e) {
            out.put("ok", false);
            out.put("error", "engine: host received non-JSON argument: " + e.getMessage());
            return Json.write(out);
        }
        try {
            Object v = host == null ? null : host.apply(arg);
            out.put("ok", true);
            out.put("value", v);
        } catch (HostError e) {
            out.put("ok", false);
            out.put("error", e.getMessage());
        } catch (RuntimeException e) {
            out.put("ok", false);
            out.put("error", String.valueOf(e.getMessage()));
        }
        return Json.write(out);
    }

    /** {@code approx_json_len}. */
    static long approxJsonLen(Object v) {
        return switch (v) {
            case String s -> s.getBytes(StandardCharsets.UTF_8).length + 2L;
            case List<?> l -> l.stream()
                               .mapToLong(JsEngine::approxJsonLen)
                               .sum()
                    + 2;
            case Map<?, ?> m -> {
                long n = 2;
                for (var e : m.entrySet()) {
                    n += String.valueOf(e.getKey()).getBytes(StandardCharsets.UTF_8).length + 3L + approxJsonLen(e.getValue());
                }
                yield n;
            }
            case null, default -> 8;
        };
    }

    private static String string(MemorySegment p, long len) {
        return new String(p.reinterpret(len).toArray(ValueLayout.JAVA_BYTE), StandardCharsets.UTF_8);
    }

    /** {@code eval}: run {@code code} as an async function body; the JSON result. */
    public static Object eval(String code, Duration timeout, Long memoryLimit,
            Host host)
            throws JsError {
        // QuickJS checks stack depth against the native stack it saw at runtime creation: run each
        // evaluation on its own platform thread (8 MiB stack), never on a virtual thread that may hop carriers.
        var result = new Object[1];
        var error = new JsError[1];
        Thread t = new Thread(null, () -> {
            try {
                result[0] = evalHere(code, timeout, memoryLimit, host);
            } catch (JsError e) {
                error[0] = e;
            }
        },
                "js-eval", 8L * 1024 * 1024);
        t.setDaemon(true);
        t.start();
        try {
            t.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            t.interrupt();
            throw JsError.runtime("execution cancelled");
        }
        if (error[0] != null) {
            throw error[0];
        }
        return result[0];
    }

    private static Object evalHere(String code, Duration timeout, Long memoryLimit,
            Host host)
            throws JsError {
        Lib l = lib();
        long timeoutMs = timeout.toMillis();
        long start = System.nanoTime();
        long deadline = start + timeout.toNanos();
        long outer = deadline + OUTER_SAFETY_MARGIN.toNanos();
        MemorySegment shim;
        try {
            shim = (MemorySegment) l.newShim().invokeExact(memoryLimit == null ? 0L : memoryLimit);
        } catch (Throwable t) {
            throw JsError.engine(String.valueOf(t.getMessage()));
        }
        if (shim.address() == 0) {
            throw JsError.engine("cannot create a JavaScript runtime");
        }
        var run = new Run(host);
        var timer = Thread.ofVirtual().start(() -> {
            try {
                long wait = deadline - System.nanoTime();
                if (wait > 0) {
                    Thread.sleep(Duration.ofNanos(wait));
                }
                l.interrupt().invokeExact(shim, 1);
            } catch (InterruptedException ignored) {
                // finished first
            } catch (Throwable ignored) {
                // nothing to interrupt
            }
        });
        try (Arena arena = Arena.ofConfined()) {
            MemorySegment out = arena.allocate(ValueLayout.ADDRESS);
            MemorySegment outLen = arena.allocate(ValueLayout.JAVA_LONG);
            MemorySegment callId = arena.allocate(ValueLayout.JAVA_LONG);
            MemorySegment callJson = arena.allocate(ValueLayout.ADDRESS);
            MemorySegment callLen = arena.allocate(ValueLayout.JAVA_LONG);
            if (host != null) {
                byte[] bridge = HOST_BRIDGE_JS.getBytes(StandardCharsets.UTF_8);
                MemorySegment b = arena.allocateFrom(ValueLayout.JAVA_BYTE, bridge);
                int rc = (int) l.installHost().invokeExact(shim, MemorySegment.NULL, b, (long) bridge.length,
                        out, outLen);
                if (rc != 0) {
                    throw JsError.engine(take(l, out, outLen));
                }
            }
            String wrapped = "(async () => { const __r = await (async () => { "
                    + code
                    + " })(); "
                    + "if (__r === undefined) return '{\"kind\":\"undefined\"}'; "
                    + "const __s = JSON.stringify(__r); "
                    + "if (typeof __s !== 'string') throw new TypeError('result is not JSON-serializable'); "
                    + "return '{\"kind\":\"value\",\"json\":' + __s + '}'; })()";
            byte[] src = wrapped.getBytes(StandardCharsets.UTF_8);
            MemorySegment srcSeg = arena.allocateFrom(ValueLayout.JAVA_BYTE, src);
            int rc = (int) l.eval().invokeExact(shim, srcSeg, (long) src.length, out,
                    outLen);
            if (rc != 0) {
                throw runtimeOrTimeout(take(l, out, outLen), deadline, timeoutMs);
            }
            while (true) {
                int st = (int) l.runJobs().invokeExact(shim, out, outLen);
                drainCalls(l, shim, run, callId, callJson, callLen);
                switch (st) {
                    case 1 -> {
                        return envelope(take(l, out, outLen));
                    }
                    case 2, 3 -> throw runtimeOrTimeout(take(l, out, outLen), deadline, timeoutMs);
                    case 4 -> throw JsError.engine("result is not a promise");
                    default -> {
                        // pending: wait for a host completion
                    }
                }
                long left = outer - System.nanoTime();
                if (left <= 0) {
                    throw JsError.timeout(timeoutMs);
                }
                Completion c = run.done.poll(left, TimeUnit.NANOSECONDS);
                if (c == null) {
                    throw JsError.timeout(timeoutMs);
                }
                settle(l, arena, shim, c);
                Completion more;
                while ((more = run.done.poll()) != null) {
                    settle(l, arena, shim, more);
                }
            }
        } catch (JsError e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw JsError.runtime("execution cancelled");
        } catch (Throwable t) {
            throw JsError.engine(String.valueOf(t.getMessage()));
        } finally {
            timer.interrupt();
            try {
                l.free().invokeExact(shim);
            } catch (Throwable ignored) {
                // freed
            }
        }
    }

    private static void settle(Lib l, Arena arena, MemorySegment shim,
            Completion c)
            throws Throwable {
        byte[] f = c.frame().getBytes(StandardCharsets.UTF_8);
        Object parsed = Json.parse(c.frame());
        String oversized = "host reply (~" + approxJsonLen(parsed) + " bytes) does not fit in the script memory limit; " + "if this call changes state it may already have been applied";
        byte[] o = oversized.getBytes(StandardCharsets.UTF_8);
        int unused = (int) l.settle().invokeExact(
                shim,
                c.id(),
                arena.allocateFrom(ValueLayout.JAVA_BYTE, f),
                (long) f.length,
                arena.allocateFrom(ValueLayout.JAVA_BYTE, o),
                (long) o.length);
    }

    private static JsError runtimeOrTimeout(String msg, long deadline, long timeoutMs) {
        return System.nanoTime() >= deadline ? JsError.timeout(timeoutMs) : JsError.runtime(ErrorText.render(msg));
    }

    private static String take(Lib l, MemorySegment out, MemorySegment outLen) throws Throwable {
        MemorySegment p = out.get(ValueLayout.ADDRESS, 0);
        long len = outLen.get(ValueLayout.JAVA_LONG, 0);
        String s = p.address() == 0 ? "" : string(p, len);
        l.freeString().invokeExact(p);
        return s;
    }

    private static Object envelope(String text) throws JsError {
        Object parsed;
        try {
            parsed = Json.parse(text);
        } catch (RuntimeException e) {
            throw JsError.engine("engine: bad result envelope: " + e.getMessage());
        }
        Object kind = parsed instanceof Map<?, ?> m ? m.get("kind") : null;
        if ("undefined".equals(kind)) {
            return null;
        }
        if ("value".equals(kind)) {
            return ((Map<?, ?>) parsed).get("json");
        }
        throw JsError.engine("engine: unknown result envelope kind: " + (kind instanceof String s ? "Some(" + Toml.rustDebug(s) + ")" : "None"));
    }
}
