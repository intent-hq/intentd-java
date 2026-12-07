package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * intent-services' {@code host_exec}: one bounded host command ({@code
 * host.exec} on the wire, {@code ws.host.exec} for agents) with stdout,
 * stderr and the exit code, an optional {@code timeoutMs} (capped at ten
 * minutes) that kills the process group, and a {@code cwd} kept inside the
 * workspace root.
 */
public final class HostExec {
    static final int INVALID_PARAMS = -32602;
    static final int INTERNAL_ERROR = -32603;
    static final long MAX_TIMEOUT_MS = 10 * 60 * 1000;
    static final long TERM_GRACE_MS = 500;
    static final long REAP_WAIT_MS = 5000;

    private final Store store;

    public HostExec(Store store) {
        this.store = store;
    }

    public void register(Router router) {
        router.register("host.exec",
                (p, c) -> run(parseArgs(p.raw())));
    }

    /** {@code host.execStream*}; returns the shutdown fence. */
    public Runnable registerStreams(Router router, EventBus events) {
        var streams = new HostExecStream(this, events);
        streams.register(router);
        return streams::shutdown;
    }

    /** {@code HostExecArgs}. */
    record Args(String command, List<String> args, String cwd,
                Map<String, String> env, Long timeoutMs, String workspaceId) {}

    /**
     * {@code events::error_frame}: a fast-path {@code -32602} carries {@code
     * data.code: "invalid-params"}.
     */
    static RpcException error(int code, String message) {
        return new RpcException(code, message,
                code == -32602 ? Map.of("code", "invalid-params") : null);
    }

    /** {@code parse_args}. */
    static Args parseArgs(Map<?, ?> params) {
        if (params.containsKey("secretEnv")) {
            throw error(INVALID_PARAMS, "Invalid parameter: secretEnv is only available to agents through ws.host.exec");
        }
        String command = params.get("command") instanceof String s ? SkillService.rustTrim(s) : "";
        if (command.isEmpty()) {
            throw error(INVALID_PARAMS, "Missing required parameter: command");
        }
        var args = new ArrayList<String>();
        Object rawArgs = params.get("args");
        if (rawArgs instanceof List<?> l) {
            for (Object v : l) {
                if (!(v instanceof String s)) {
                    throw error(INVALID_PARAMS, "Invalid parameter: args must be an array of strings");
                }
                args.add(s);
            }
        } else if (rawArgs != null) {
            throw error(INVALID_PARAMS, "Invalid parameter: args must be an array of strings");
        }
        var env = new TreeMap<String, String>();
        Object rawEnv = params.get("env");
        if (rawEnv instanceof Map<?, ?> m) {
            for (var e : m.entrySet()) {
                if (!(e.getValue() instanceof String s)) {
                    throw error(INVALID_PARAMS, "Invalid parameter: env values must be strings");
                }
                env.put(String.valueOf(e.getKey()), s);
            }
        } else if (rawEnv != null) {
            throw error(INVALID_PARAMS, "Invalid parameter: env must be an object of string values");
        }
        String cwd = params.get("cwd") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String ws = params.get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        Long timeout = null;
        Object rawTimeout = params.get("timeoutMs");
        if (rawTimeout != null) {
            if (!(rawTimeout instanceof Long n) || n < 0) {
                throw error(INVALID_PARAMS, "Invalid parameter: timeoutMs must be a positive integer");
            }
            timeout = Math.min(n, MAX_TIMEOUT_MS);
        }
        if (cwd != null && ws == null) {
            throw error(INVALID_PARAMS, "Invalid parameter: cwd requires workspaceId for the containment guard");
        }
        return new Args(command, args, cwd, env, timeout, ws);
    }

    /**
     * {@code run_for_workspace}: the binding seam, pinned to the caller's
     * workspace.
     */
    Map<String, Object> runForWorkspace(String workspaceId, Map<?, ?> params) {
        var map = new LinkedHashMap<Object, Object>(params);
        map.put("workspaceId", workspaceId);
        Args a;
        try {
            a = parseArgs(map);
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: " + e.getMessage());
        }
        try {
            return run(a);
        } catch (RpcException e) {
            throw e.code() == INVALID_PARAMS ? RpcException.invalidParams("invalid params: " + e.getMessage()) : RpcException.internal(e.getMessage());
        }
    }

    private String workspaceRoot(String workspaceId) {
        if (FileService.CHECKOUT_ROOT.isBound()) {
            return FileService.CHECKOUT_ROOT.get();
        }
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
        if (w == null) {
            return null;
        }
        Path wt = GitService.worktreePath(w);
        return wt == null ? "" : wt.toString();
    }

    /** {@code prepare}: the resolved working directory, or null for the daemon's. */
    /** The workspace's checkout folder, or null. */
    Path worktreeOf(String ws) {
        String root = workspaceRoot(ws);
        return root == null || root.isEmpty()
                ? null
                : Path.of(root);
    }

    Path prepare(Args a) {
        if (a.workspaceId() == null) {
            return null;
        }
        String root = workspaceRoot(a.workspaceId());
        if (a.cwd() == null) {
            if (root == null || root.isEmpty()) {
                return null;
            }
            Path p = Path.of(root);
            return Files.isDirectory(p) ? p : null;
        }
        if (root == null) {
            throw error(INTERNAL_ERROR, "workspace lookup failed: not found: workspace " + a.workspaceId());
        }
        if (root.isEmpty()) {
            throw error(INTERNAL_ERROR, "Access denied: workspace has no filesystem root");
        }
        Path rel = Path.of(a.cwd());
        Path base = Path.of(root);
        if (!rel.isAbsolute() && !base.isAbsolute()) {
            throw error(INTERNAL_ERROR, "cwd resolution requires an absolute workspace root");
        }
        Path full = normalizeLexical(rel.isAbsolute() ? rel : base.resolve(rel));
        RpcException denied = error(INTERNAL_ERROR, "Access denied: cwd outside workspace");
        if (!full.startsWith(base)) {
            throw denied;
        }
        try {
            if (!full.toRealPath().startsWith(base.toRealPath())) {
                throw denied;
            }
        } catch (IOException e) {
            throw denied;
        }
        return full;
    }

    /**
     * {@code normalize_lexical}: {@code ..} pops a component (never past the
     * root).
     */
    static Path normalizeLexical(Path p) {
        Path out = p.getRoot();
        for (Path part : p) {
            String s = part.toString();
            if (s.equals("..")) {
                if (out != null && out.getParent() != null) {
                    out = out.getParent();
                }
            } else if (!s.equals(".")) {
                out = out == null ? part : out.resolve(part);
            }
        }
        return out == null ? Path.of("") : out;
    }

    /** {@code run}. */
    /** {@code build_command}: argv only, the enriched PATH and the caller's env. */
    static ProcessBuilder command(Args a, Path cwd) {
        var argv = new ArrayList<String>();
        argv.add(a.command());
        argv.addAll(a.args());
        var pb = new ProcessBuilder(Workloads.wrap(Kind.HOST_EXEC, argv));
        if (cwd != null) {
            pb.directory(cwd.toFile());
        }
        Map<String, String> env = pb.environment();
        env.remove("XPC_FLAGS");
        String path = ScriptRuns.enhancedShellPath();
        if (path != null) {
            env.put("PATH", path);
        }
        for (var e : ScriptRuns.commitIdentityEnv(cwd)) {
            env.put(e.getKey(), e.getValue());
        }
        env.putAll(a.env());
        return pb;
    }

    Map<String, Object> run(Args a) {
        Path cwd = prepare(a);
        var pb = command(a, cwd);
        Path leaf = Workloads.leafOf(pb.command());
        pb.redirectInput(Redirect.from(new File("/dev/null")));
        Process proc;
        try {
            proc = pb.start();
        } catch (IOException e) {
            throw error(INTERNAL_ERROR, "spawn failed: " + a.command() + ": " + FileService.ioText(e));
        }
        CompletableFuture<byte[]> out = drain(proc.getInputStream());
        CompletableFuture<byte[]> err = drain(proc.getErrorStream());
        boolean timedOut = false;
        try {
            if (a.timeoutMs() != null) {
                if (!proc.waitFor(a.timeoutMs(), TimeUnit.MILLISECONDS)) {
                    timedOut = true;
                    kill(proc);
                }
            } else {
                proc.waitFor();
            }
        } catch (InterruptedException e) {
            kill(proc);
            Thread.currentThread().interrupt();
            throw error(INTERNAL_ERROR, "host.exec stopped");
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("stdout", lossy(await(out, timedOut)));
        result.put("stderr", lossy(await(err, timedOut)));
        long code;
        try {
            proc.waitFor(REAP_WAIT_MS, TimeUnit.MILLISECONDS);
            // A killed (timed-out) command has no exit code in Rust: -1.
            code = proc.isAlive() || timedOut
                    ? -1
                    : proc.exitValue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            code = -1;
        }
        result.put("exitCode", code);
        if (timedOut) {
            result.put("timedOut", true);
        }
        if (Workloads.memoryLimited(!timedOut && code == 0, leaf)) {
            result.put("exitReason", "memoryLimit");
        }
        return result;
    }

    private static CompletableFuture<byte[]> drain(InputStream in) {
        var f = new CompletableFuture<byte[]>();
        Thread.ofVirtual().start(() -> {
            var buf = new ByteArrayOutputStream();
            try (in) {
                in.transferTo(buf);
            } catch (IOException ignored) {
                // closed by a kill
            }
            f.complete(buf.toByteArray());
        });
        return f;
    }

    private static byte[] await(CompletableFuture<byte[]> f, boolean bounded) {
        try {
            return bounded ? f.get(REAP_WAIT_MS, TimeUnit.MILLISECONDS) : f.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new byte[0];
        } catch (ExecutionException | TimeoutException e) {
            return new byte[0];
        }
    }

    /** {@code String::from_utf8_lossy}. */
    static String lossy(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    /** SIGTERM to the process and its descendants, then SIGKILL after the grace. */
    static void kill(Process proc) {
        List<ProcessHandle> family = new ArrayList<>(proc.descendants().toList());
        proc.destroy();
        family.forEach(ProcessHandle::destroy);
        try {
            if (!proc.waitFor(TERM_GRACE_MS, TimeUnit.MILLISECONDS)) {
                proc.destroyForcibly();
            }
        } catch (InterruptedException e) {
            proc.destroyForcibly();
            Thread.currentThread().interrupt();
        }
        family.stream()
              .filter(ProcessHandle::isAlive)
              .forEach(ProcessHandle::destroyForcibly);
    }
}
