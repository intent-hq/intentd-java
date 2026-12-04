package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.pty.Native;
import dev.intentapp.intentd.pty.Native.NativeException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppScopes.Exec;
import dev.intentapp.intentd.service.AppScopes.Scopes;

/**
 * {@code app.exec.run} ({@code app_ops/exec.rs}): the request checks, the
 * command scope and secret environment, a sanitized environment, the
 * program lookup, and the run: the child leads its own process group (the
 * group is signalled on timeout, on session end and after exit), output is
 * capped, redacted and cut at a character boundary, and the exit signal is
 * reported by name. Unix only.
 */
final class AppExec {
    static final String SHELL_PREFIX = "sh -c";
    static final int MAX_OUTPUT_BYTES = 1024 * 1024;
    static final int MAX_ARGS = 1024;
    static final int MAX_ARG_BYTES = 32 * 1024;
    static final int MAX_ENV = 128;
    static final int MAX_SECRET_ENV = 16;
    static final int MAX_STDIN_BYTES = 1024 * 1024;
    static final long DEFAULT_TIMEOUT_MS = 30_000;
    static final Duration KILL_GRACE = Duration.ofSeconds(2);
    static final int REDACT_SLACK = 8192;
    static final List<String> INHERITED = List.of("PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG",
            "TZ", "TMPDIR");
    private static final int SIGTERM = 15;
    private static final int SIGKILL = 9;

    private AppExec() {}

    record Request(
            String command,
            List<String> args,
            boolean shell,
            String cwd,
            List<String[]> env,
            List<String[]> secretEnv,
            String stdin,
            long timeoutMs,
            int maxOutput) {}

    record Prepared(String program, List<String> argv, Path cwd,
                    Map<String, String> env) {}

    static boolean isForbiddenEnv(String name) {
        String upper = name.toUpperCase(Locale.ROOT);
        return List.of("LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "NODE_OPTIONS", "ELECTRON_RUN_AS_NODE").contains(upper)
                || upper.startsWith("DYLD_")
                || upper.startsWith("INTENTD_")
                || upper.startsWith("INTENT_");
    }

    static boolean isEnvName(String name) {
        if (name.isEmpty() || name.length() > 128) {
            return false;
        }
        char c0 = name.charAt(0);
        if (!((c0 >= 'a' && c0 <= 'z')
                || (c0 >= 'A' && c0 <= 'Z')
                || c0 == '_')) {
            return false;
        }
        return name.chars().allMatch(c -> c < 0x80 && (Character.isLetterOrDigit(c) || c == '_'));
    }

    /**
     * {@code base_env}: the inherited daemon variables, minus forbidden ones,
     * plus {@code TERM=dumb}.
     */
    static TreeMap<String, String> baseEnv(Map<String, String> daemon) {
        var out = new TreeMap<String, String>(AppBundle::compareBytes);
        daemon.forEach((k, v) -> {
            boolean inherit = INHERITED.contains(k) || k.startsWith("LC_");
            if (inherit && !isForbiddenEnv(k)) {
                out.put(k, v);
            }
        });
        out.put("TERM", "dumb");
        return out;
    }

    static RpcException commandNotFound(String command) {
        return AppBundle.appError("command-not-found", "command not found: " + command, Map.of("command", command));
    }

    static RpcException processKilled() {
        return AppLibrary.serviceError("process-killed", "the process was killed because the app session ended", null);
    }

    private static List<String[]> stringMap(Params p, String key) {
        Object v = p.raw().get(key);
        var out = new ArrayList<String[]>();
        if (v == null) {
            return out;
        }
        if (!(v instanceof Map<?, ?> m)) {
            throw AppLibrary.invalidParams(key + " must be an object");
        }
        for (var e : m.entrySet()) {
            if (!(e.getValue() instanceof String s)) {
                throw AppLibrary.invalidParams(key + " values must be strings");
            }
            out.add(new String[] {(String) e.getKey(), s});
        }
        return out;
    }

    private static int utf8Len(String s) {
        return s.getBytes(StandardCharsets.UTF_8).length;
    }

    /** {@code parse_request}. */
    static Request parse(Params p) {
        Object rc = p.raw().get("command");
        String command;
        if (rc instanceof String c && !c.isEmpty() && !c.contains("\0")) {
            command = c;
        } else if (rc == null) {
            throw AppLibrary.invalidParams("command is required");
        } else {
            throw AppLibrary.invalidParams("command must be a non-empty string without NUL");
        }
        boolean shell = AppLibrary.optBool(p, "shell");
        List<String> args = null;
        Object ra = p.raw().get("args");
        if (ra != null) {
            if (!(ra instanceof List<?> items)) {
                throw AppLibrary.invalidParams("args must be an array");
            }
            if (items.size() > MAX_ARGS) {
                throw AppLibrary.invalidParams("args has more than 1024 entries");
            }
            args = new ArrayList<>();
            for (Object it : items) {
                if (!(it instanceof String s) || utf8Len(s) > MAX_ARG_BYTES || s.contains("\0")) {
                    throw AppLibrary.invalidParams("args must be strings of at most 32 KiB without NUL");
                }
                args.add(s);
            }
        }
        if (shell && args != null) {
            throw AppLibrary.invalidParams("a shell call has no args");
        }
        if (!shell && !AppScopes.isCommandEntry(command)) {
            throw AppLibrary.invalidParams("command must be a program name or an absolute path");
        }
        String cwd = AppLibrary.optStr(p, "cwd");
        var env = stringMap(p, "env");
        if (env.size() > MAX_ENV) {
            throw AppLibrary.invalidParams("env has more than 128 entries");
        }
        for (String[] kv : env) {
            if (!isEnvName(kv[0]) || isForbiddenEnv(kv[0])) {
                throw AppLibrary.invalidParams("env name " + Toml.rustDebug(kv[0]) + " is not allowed");
            }
            if (utf8Len(kv[1]) > MAX_ARG_BYTES || kv[1].contains("\0")) {
                throw AppLibrary.invalidParams("env values must be at most 32 KiB without NUL");
            }
        }
        var secretEnv = stringMap(p, "secretEnv");
        if (secretEnv.size() > MAX_SECRET_ENV) {
            throw AppLibrary.invalidParams("secretEnv has more than 16 entries");
        }
        for (String[] kv : secretEnv) {
            if (!isEnvName(kv[0]) || isForbiddenEnv(kv[0])) {
                throw AppLibrary.invalidParams("secretEnv name " + Toml.rustDebug(kv[0]) + " is not allowed");
            }
        }
        String stdin = AppLibrary.optStr(p, "stdin");
        if (stdin != null && utf8Len(stdin) > MAX_STDIN_BYTES) {
            throw AppLibrary.invalidParams("stdin is larger than 1 MiB");
        }
        Long rt = AppLibrary.optU64(p, "timeoutMs");
        long timeoutMs = rt == null ? DEFAULT_TIMEOUT_MS : rt;
        if (timeoutMs < 1000 || timeoutMs > 120_000) {
            throw AppLibrary.invalidParams("timeoutMs must be 1000–120000");
        }
        Long rm = AppLibrary.optU64(p, "maxOutputBytes");
        long maxOutput = rm == null ? MAX_OUTPUT_BYTES : rm;
        if (maxOutput < 1 || maxOutput > MAX_OUTPUT_BYTES) {
            throw AppLibrary.invalidParams("maxOutputBytes must be 1–1048576");
        }
        return new Request(
                command,
                args == null ? List.of() : args,
                shell,
                cwd,
                env,
                secretEnv,
                stdin,
                timeoutMs,
                (int) maxOutput);
    }

    /** {@code check_scope}: the granted entry the call runs under. */
    static String checkScope(Scopes grant, Request req) {
        Exec exec = grant.exec();
        if (exec == null) {
            throw AppPrivileged.scopeDenied("no exec scope is granted");
        }
        if (req.shell()) {
            if (!exec.allowShell()) {
                throw AppPrivileged.scopeDenied("shell calls are not granted");
            }
            return AppScopes.SHELL_BINDING;
        }
        if (exec.commands().equals(List.of("*"))) {
            return "*";
        }
        if (exec.commands().contains(req.command())) {
            return req.command();
        }
        throw AppPrivileged.scopeDenied("command " + req.command() + " is not granted");
    }

    static RpcException secretNotBound(String name) {
        return AppBundle.appError("secret-not-bound", "secret " + name + " is not granted or not bound here",
                Map.of("name", name));
    }

    static RpcException secretMissing(String name) {
        return AppBundle.appError("secret-missing", "secret " + name + " has no provided value", Map.of("name", name));
    }

    /** {@code secret_env_values}. */
    static List<String[]> secretEnvValues(Scopes grant, String entry, List<String[]> pairs,
            Map<String, String> secrets) {
        List<String> granted = grant.secrets() == null ? List.of() : grant.secrets().names();
        var out = new ArrayList<String[]>();
        for (String[] kv : pairs) {
            String secret = kv[1];
            boolean bound = granted.contains(secret) && AppScopes.effectiveBinding(grant, secret)
                    .commands()
                    .contains(entry);
            if (!bound) {
                throw secretNotBound(secret);
            }
            String value = secrets.get(secret);
            if (value == null) {
                throw secretMissing(secret);
            }
            out.add(new String[] {kv[0], value});
        }
        return out;
    }

    static boolean isExecutableFile(Path p) {
        return Files.isRegularFile(p) && Files.isExecutable(p);
    }

    /** {@code resolve_program}. */
    static Path resolveProgram(String command, String pathVar) {
        Path p = Path.of(command);
        if (p.isAbsolute()) {
            if (isExecutableFile(p)) {
                return p;
            }
            throw commandNotFound(command);
        }
        if (!AppScopes.isProgramName(command)) {
            throw commandNotFound(command);
        }
        for (String dir : (pathVar == null ? "" : pathVar).split(":", -1)) {
            Path d;
            try {
                d = Path.of(dir);
            } catch (InvalidPathException e) {
                continue;
            }
            if (!d.isAbsolute()) {
                continue;
            }
            Path candidate = d.resolve(command);
            if (isExecutableFile(candidate)) {
                return candidate;
            }
        }
        throw commandNotFound(command);
    }

    /** {@code prepare}. */
    static Prepared prepare(Request req, Path cwd, List<String[]> secretEnv) {
        var env = baseEnv(System.getenv());
        for (String[] kv : req.env()) {
            env.put(kv[0], kv[1]);
        }
        for (String[] kv : secretEnv) {
            env.put(kv[0], kv[1]);
        }
        if (req.shell()) {
            return new Prepared("/bin/sh", List.of("-c", req.command()), cwd, env);
        }
        return new Prepared(resolveProgram(req.command(), env.get("PATH")).toString(),
                req.args(), cwd, env);
    }

    /** {@code cut}: at most {@code max} UTF-8 bytes, at a character boundary. */
    static String[] cut(String s, int max) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        if (b.length <= max) {
            return new String[] {s, "false"};
        }
        int end = max;
        while (end > 0 && (b[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String[] {new String(b, 0, end, StandardCharsets.UTF_8), "true"};
    }

    static String signalName(int n) {
        String[] names = {
            null,
            "SIGHUP",
            "SIGINT",
            "SIGQUIT",
            "SIGILL",
            "SIGTRAP",
            "SIGABRT",
            "SIGBUS",
            "SIGFPE",
            "SIGKILL",
            "SIGUSR1",
            "SIGSEGV",
            "SIGUSR2",
            "SIGPIPE",
            "SIGALRM",
            "SIGTERM",
            "SIGSTKFLT",
            "SIGCHLD",
            "SIGCONT",
            "SIGSTOP",
            "SIGTSTP",
            "SIGTTIN",
            "SIGTTOU",
            "SIGURG",
            "SIGXCPU",
            "SIGXFSZ",
            "SIGVTALRM",
            "SIGPROF",
            "SIGWINCH",
            "SIGIO",
            "SIGPWR",
            "SIGSYS"
        };
        return n > 0 && n < names.length
                ? names[n]
                : "SIG" + n;
    }

    /** A pipe reader on a platform thread (FFM reads pin a carrier). */
    private static CompletableFuture<Object[]> readCapped(int fd, int keep) {
        var f = new CompletableFuture<Object[]>();
        Thread.ofPlatform()
                .daemon()
                .name("app-exec-read")
                .start(
                        () -> {
                            var buf = new ByteArrayOutputStream();
                            boolean more = false;
                            byte[] chunk = new byte[64 * 1024];
                            try {
                                while (true) {
                                    int n = Native.readFd(fd, chunk);
                                    if (n == -1) {
                                        continue;
                                    }
                                    if (n <= 0) {
                                        break;
                                    }
                                    int room = Math.max(0, keep - buf.size());
                                    if (n > room) {
                                        more = true;
                                    }
                                    buf.write(chunk, 0, Math.min(n, room));
                                }
                            } catch (RuntimeException ignored) {
                                // A read error ends the stream.
                            } finally {
                                Native.closeFd(fd);
                            }
                            f.complete(new Object[] {buf.toByteArray(), more});
                        });
        return f;
    }

    /** {@code run}: spawn, feed stdin, wait (timeout / session end), collect. */
    static Map<String, Object> run(Request req, Prepared prepared, Map<String, String> secrets,
            CompletableFuture<Void> ended) {
        int[] in = Native.pipe();
        int[] out = Native.pipe();
        int[] err = Native.pipe();
        var argv = new ArrayList<String>();
        argv.add(prepared.program());
        argv.addAll(prepared.argv());
        long started = System.nanoTime();
        int pid;
        try {
            pid = Native.spawnPiped(
                    prepared.program(),
                    argv,
                    prepared.env(),
                    prepared.cwd().toString(),
                    in[0],
                    out[1],
                    err[1]);
        } catch (NativeException e) {
            for (int fd : new int[] {in[0], in[1], out[0], out[1], err[0], err[1]}) {
                Native.closeFd(fd);
            }
            throw commandNotFound(req.command());
        }
        Native.closeFd(in[0]);
        Native.closeFd(out[1]);
        Native.closeFd(err[1]);
        byte[] stdinBytes = req.stdin() == null ? new byte[0] : req.stdin().getBytes(StandardCharsets.UTF_8);
        int stdinFd = in[1];
        Thread.ofPlatform()
                .daemon()
                .name("app-exec-stdin")
                .start(() -> {
                    try {
                        Native.writeFd(stdinFd, stdinBytes);
                    } catch (RuntimeException ignored) {
                        // The child closed its stdin.
                    } finally {
                        Native.closeFd(stdinFd);
                    }
                });
        int keep = req.maxOutput() + REDACT_SLACK;
        var outF = readCapped(out[0], keep);
        var errF = readCapped(err[0], keep);
        var exit = new CompletableFuture<Integer>();
        Thread.ofPlatform()
                .daemon()
                .name("app-exec-wait")
                .start(() -> exit.complete(Native.waitBlocking(pid)));
        var endedFlag = new CompletableFuture<Boolean>();
        exit.thenRun(() -> endedFlag.complete(false));
        ended.thenRun(() -> endedFlag.complete(true));
        boolean timedOut = false;
        Integer status = null;
        try {
            boolean sessionEnded = endedFlag.get(req.timeoutMs(), TimeUnit.MILLISECONDS);
            if (sessionEnded && !exit.isDone()) {
                Native.signal(-pid, SIGTERM);
                if (waitFor(exit, KILL_GRACE) == null) {
                    Native.signal(-pid, SIGKILL);
                    waitFor(exit, Duration.ofDays(1));
                }
                Native.signal(-pid, SIGKILL);
                throw processKilled();
            }
            status = exit.getNow(null);
        } catch (TimeoutException e) {
            timedOut = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            timedOut = true;
        } catch (ExecutionException e) {
            status = null;
        }
        if (status == null) {
            Native.signal(-pid, SIGTERM);
            status = waitFor(exit, KILL_GRACE);
            if (status == null) {
                Native.signal(-pid, SIGKILL);
                status = waitFor(exit, Duration.ofDays(1));
            }
        }
        Native.signal(-pid, SIGKILL);
        Object[] o = outF.join();
        Object[] e2 = errF.join();
        String[] stdout = finish((byte[]) o[0], (Boolean) o[1],
                req.maxOutput(), secrets);
        String[] stderr = finish((byte[]) e2[0], (Boolean) e2[1],
                req.maxOutput(), secrets);
        Long exitCode = null;
        String signal = null;
        if (status != null && status != Integer.MIN_VALUE) {
            int st = status;
            if ((st & 0x7f) == 0) {
                exitCode = (long) ((st >> 8) & 0xff);
            } else if (((st & 0x7f) + 1) >> 1 > 0) {
                signal = signalName(st & 0x7f);
            }
        }
        var res = new LinkedHashMap<String, Object>();
        res.put("exitCode", exitCode);
        res.put("signal", signal);
        res.put("stdout", stdout[0]);
        res.put("stderr", stderr[0]);
        res.put("timedOut", timedOut);
        res.put("truncated", Boolean.parseBoolean(stdout[1]) || Boolean.parseBoolean(stderr[1]));
        res.put("durationMs", (System.nanoTime() - started) / 1_000_000);
        return res;
    }

    private static Integer waitFor(CompletableFuture<Integer> exit, Duration d) {
        try {
            return exit.get(d.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (ExecutionException e) {
            return null;
        }
    }

    private static String[] finish(byte[] bytes, boolean more, int max,
            Map<String, String> secrets) {
        boolean over = more || bytes.length > max;
        String text = AppPrivileged.redact(new String(bytes, StandardCharsets.UTF_8), secrets);
        String[] c = cut(text, max);
        return new String[] {c[0], String.valueOf(over || Boolean.parseBoolean(c[1]))};
    }
}
