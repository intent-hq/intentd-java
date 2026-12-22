package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer.Bindings;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.CheckoutTransfer.Piece;

/**
 * A remote agent's {@code workspace_api} on the machine (intentd {@code
 * executor/workspace_api.rs}): each frame is routed by {@link RemoteRouting}.
 * File, {@code git.commit}, {@code host.exec} and {@code workspace.info} run
 * against the agent's own checkout here; the control-plane calls are
 * forwarded to the backend as {@code workspace.call} link requests (the
 * backend checks the agent is on the link's lease); everything else fails
 * with {@code remote-agent-unsupported:}.
 */
final class NodeWorkspaceApi implements Bindings {
    /** Forwards one frame to the backend for the agent. */
    interface Forwarder {
        Object call(String method, Object args);

        /** The negotiated node-link protocol, or 0 without a link. */
        int protocol();

        /**
         * The agent's setup run once it ends, waiting up to {@code waitMs}
         * (SetupRetryOutcome).
         */
        default Map<String, Object> awaitSetup(long waitMs) {
            return null;
        }
    }

    private final String workspaceId;
    private final Path checkout;
    private final Forwarder head;
    private final AgentRuntime runtime;
    private final BooleanSupplier push;

    /**
     * The agent's held secret values (nodeProtocol 14), or null when it has no
     * secretEnv.
     */
    private final Function<String, String> secrets;

    /** The calling agent. */
    private final String agentId;

    NodeWorkspaceApi(
            String workspaceId,
            Path checkout,
            Forwarder head,
            AgentRuntime runtime,
            BooleanSupplier push,
            String agentId,
            Function<String, String> secrets,
            String[] gitIdentity) {
        this.workspaceId = workspaceId;
        this.checkout = checkout;
        this.head = head;
        this.runtime = runtime;
        this.push = push;
        this.secrets = secrets;
        this.agentId = agentId;
        this.gitIdentity = gitIdentity;
    }

    /** The launch's commit identity, or null. */
    private final String[] gitIdentity;

    /** {@code ws.workspace.retrySetup} on a link that negotiated nodeProtocol 22. */
    @Override
    public boolean offersSetupRetry() {
        return head.protocol() >= 22;
    }

    @Override
    public String workspacePath() {
        return checkout.toString();
    }

    @Override
    public Object dispatch(String method, Object args) {
        Map<?, ?> a = args instanceof Map<?, ?> m ? m : Map.of();
        return switch (RemoteRouting.route(method)) {
            case UNSUPPORTED -> throw new HostError(RemoteRouting.unsupportedMessage(method));
            case FORWARD -> forward(method, args);
            case LOCAL -> local(method, a);
        };
    }

    private Object forward(String method, Object args) {
        if ((method.equals("script.start") || method.equals("script.run") || method.equals("script.restart"))
                && args instanceof Map<?, ?> m
                && m.get("secretEnv") != null) {
            if (method.equals("script.restart")) {
                throw new HostError("secretEnv is not supported by ws.script.restart; use ws.script.start(scriptId, { secretEnv }) on a command-mode script");
            }
            if (secrets == null) {
                throw new HostError("script: secretEnv is unavailable — " + AgentBindings.SECRET_REQUESTS_UNAVAILABLE);
            }
            List<String[]> pairs;
            try {
                pairs = SecretRequests.parseSecretEnv(m.get("secretEnv"));
            } catch (RpcException e) {
                throw new HostError(AgentBindings.errorText(e));
            }
            if (!pairs.isEmpty()) {
                int p = head.protocol();
                if (p < RemoteRouting.SCRIPT_SECRETS_PROTOCOL) {
                    throw new HostError(RemoteRouting.UNSUPPORTED_CODE + ": secretEnv on ws.script.start / ws.script.run requires a newer Intent on the backend and this machine; update Intent and reconnect");
                }
                for (String[] pair : pairs) {
                    if (secrets.apply(pair[1]) == null) {
                        throw new HostError(AgentBindings.errorText(SecretRequests.remoteUnavailable(pair[1])));
                    }
                }
            }
        }
        int min = RemoteRouting.forwardMinProtocol(method);
        int protocol = head.protocol();
        if (protocol != 0 && protocol < min) {
            throw new HostError(RemoteRouting.forwardRefusal(method));
        }
        Object out = head.call(method, args);
        if (method.equals(RemoteRouting.RETRY_SETUP_METHOD)) {
            // The backend started the run; wait for it within the call's budget less 5 s.
            var left = WorkspaceMcpServer.remainingBudget();
            long waitMs = left == null ? 25_000 : left.toMillis() - 5_000;
            var outcome = head.awaitSetup(waitMs);
            if (outcome != null) {
                return outcome;
            }
        }
        if (method.equals(RemoteRouting.GIT_ROOTS_METHOD)) {
            return resolveRoots(checkout, out);
        }
        return out;
    }

    /**
     * The backend's {@code git.listRoots} rows with each relative {@code path}
     * made absolute in the checkout and its branch read there; a row whose
     * repository is not checked out here is left out.
     */
    static Object resolveRoots(Path checkout, Object roots) {
        if (!(roots instanceof List<?> rows)) {
            return roots;
        }
        var out = new ArrayList<Object>();
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> r) || !(r.get("path") instanceof String rel) || Path.of(rel).isAbsolute()) {
                out.add(row);
                continue;
            }
            Path path = checkout.resolve(rel);
            if (!Files.exists(path.resolve(".git"), LinkOption.NOFOLLOW_LINKS)) {
                continue;
            }
            var fields = new LinkedHashMap<String, Object>();
            r.forEach((k, v) -> fields.put(String.valueOf(k), v));
            String branch = gitOut(path, "symbolic-ref", "--quiet", "--short", "HEAD");
            if (branch != null) {
                fields.put("branch", branch.strip());
            } else {
                fields.remove("branch");
            }
            fields.put("path", path.toString());
            out.add(fields);
        }
        return out;
    }

    // ---- on the machine ----------------------------------------------------------------------------

    private Object local(String method, Map<?, ?> a) {
        try {
            return ScopedValue.where(FileService.CHECKOUT_ROOT, checkout.toString())
                    .where(GitCommit.IDENTITY, gitIdentity)
                    .call(() -> switch (method) {
                                case "workspace.info" -> {
                                    var out = new LinkedHashMap<String, Object>();
                                    out.put("id", workspaceId);
                                    out.put("path", checkout.toString());
                                    yield out;
                                }
                                case "host.exec" -> hostExec(a);
                                case "git.commit" -> commit(a);
                                case "file.getAttachment" -> getAttachment(a);
                                case "file.pull" -> pull(a);
                                default -> file(method.substring("file.".length()), a);
                            });
        } catch (RpcException e) {
            throw new HostError(AgentBindings.errorText(e));
        }
    }

    /**
     * {@code ws.file.getAttachment} on the machine: the bytes come from the
     * backend ({@code file.attachmentData}, in pieces), the copy lands in the
     * checkout.
     */
    private Object getAttachment(Map<?, ?> a) {
        String id = AgentBindings.reqStr(a, "attachmentId", "attachmentId is required");
        String destDir = AgentBindings.optStr(a, "destDir");
        try {
            return RemoteAttachments.copy(
                    checkout,
                    destDir,
                    offset -> {
                        var args = new LinkedHashMap<String, Object>();
                        args.put("attachmentId", id);
                        args.put("offset", offset);
                        args.put("length", RemoteAttachments.MAX_LINK_ATTACHMENT_CHUNK_BYTES);
                        try {
                            return head.call(RemoteRouting.ATTACHMENT_DATA_METHOD, args);
                        } catch (HostError e) {
                            throw new HostError("invalid params: " + e.getMessage());
                        }
                    });
        } catch (RpcException e) {
            throw new HostError(e.code() == RpcException.INVALID_PARAMS ? "invalid params: " + e.getMessage() : AgentBindings.errorText(e));
        }
    }

    /**
     * {@code ws.file.pull} on the machine: {@code to} is checked against the
     * checkout first, then each piece comes from the backend with the internal
     * {@code file.pullData} frame.
     */
    private Object pull(Map<?, ?> a) {
        String from = AgentBindings.reqStr(a, "fromAgentId", "fromAgentId and path are required");
        String path = AgentBindings.reqStr(a, "path", "fromAgentId and path are required");
        String to = AgentBindings.optStr(a, "to");
        return CheckoutTransfer.pullInto(
                checkout,
                to == null ? path : to,
                from.equals(agentId) ? path : null,
                CheckoutTransfer.MAX_PULL_BYTES,
                (offset, transferId) -> {
                    var args = new LinkedHashMap<String, Object>();
                    args.put("fromAgentId", from);
                    args.put("path", path);
                    if (transferId != null) {
                        args.put("transferId", transferId);
                    }
                    args.put("offset", offset);
                    args.put("length", CheckoutTransfer.MAX_PIECE_BYTES);
                    Object got = head.call(RemoteRouting.PULL_DATA_METHOD, args);
                    var piece = Piece.of(got);
                    if (piece == null) {
                        throw CheckoutTransfer.mismatch("the backend sent a malformed piece");
                    }
                    return piece;
                });
    }

    private Object rpc(String method, Map<String, Object> params) {
        return runtime.router.call(method, params, null);
    }

    private Map<String, Object> wsParams() {
        var p = new LinkedHashMap<String, Object>();
        p.put("workspaceId", workspaceId);
        return p;
    }

    /**
     * {@code ws.file.*} as a local agent's binding shapes it, in the checkout
     * (no change tracking here).
     */
    private Object file(String method, Map<?, ?> a) {
        var p = wsParams();
        switch (method) {
            case "read" -> {
                p.put("path", AgentBindings.reqStr(a, "path", "path is required"));
                return rpc("file.read", p);
            }
            case "write" -> {
                p.put("path", AgentBindings.reqStr(a, "path", "path and content are required"));
                p.put("content", AgentBindings.reqStr(a, "content", "path and content are required"));
                return rpc("file.write", p);
            }
            case "list" -> {
                String path = AgentBindings.optStr(a, "path");
                p.put("path", path == null ? "." : path);
                return rpc("file.list", p);
            }
            case "delete", "mkdir" -> {
                p.put("path", AgentBindings.reqStr(a, "path", "path is required"));
                return rpc("file." + method, p);
            }
            case "rename" -> {
                p.put("oldPath", AgentBindings.reqStr(a, "oldPath", "Both oldPath and newPath are required"));
                p.put("newPath", AgentBindings.reqStr(a, "newPath", "Both oldPath and newPath are required"));
                return rpc("file.rename", p);
            }
            default -> throw new HostError("host: unknown method `file." + method + "`");
        }
    }

    private Object hostExec(Map<?, ?> a) {
        var args = new LinkedHashMap<Object, Object>(a);
        if (a.get("secretEnv") != null) {
            if (secrets == null) {
                // Below nodeProtocol 14 neither side holds a remote agent's secrets.
                throw new HostError("host: secretEnv is unavailable — " + AgentBindings.SECRET_REQUESTS_UNAVAILABLE);
            }
            return SecretRequests.execWith(args, secrets, SecretRequests::remoteUnavailable,
                    x -> runtime.hostExec.runForWorkspace(workspaceId, x));
        }
        args.remove("secretEnv");
        return runtime.hostExec.runForWorkspace(workspaceId, args);
    }

    /**
     * {@code ws.git.commit} in the checkout, behind the backend's auto-commit
     * gate unless the user asked, then pushed to the backend.
     */
    private Object commit(Map<?, ?> a) {
        String message = AgentBindings.reqStr(a, "message", "message is required");
        String root = AgentBindings.optStr(a, "gitRootId");
        if (root != null && !SkillService.rustTrim(root).isEmpty()) {
            throw new HostError(RemoteRouting.GIT_ROOTS_MESSAGE);
        }
        boolean userRequested = Boolean.TRUE.equals(a.get("userRequested"));
        if (!userRequested) {
            Object policy = head.call(RemoteRouting.COMMIT_POLICY_METHOD, null);
            if (!(policy instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("autoCommit")))) {
                throw new HostError(GitService.AUTO_COMMIT_DISABLED_MSG);
            }
        }
        List<String> files = AgentBindings.optVecStr(a, "files");
        var out = commitIn(checkout, message, files);
        out.put("pushed", push.getAsBoolean());
        return out;
    }

    /**
     * Commits the named {@code files} (only those paths, even when other
     * changes are staged), or every change. Without a git identity in the
     * checkout a fixed agent identity is used.
     */
    static Map<String, Object> commitIn(Path worktree, String message, List<String> files) {
        boolean named = files != null && !files.isEmpty();
        var add = new ArrayList<String>(named ? List.of("add", "--") : List.of("add", "-A"));
        if (named) {
            add.addAll(files);
        }
        checked(worktree, add);
        var diff = new ArrayList<String>(List.of("diff", "--cached", "--quiet"));
        if (named) {
            diff.add("--");
            diff.addAll(files);
        }
        if (gitOut(worktree, diff.toArray(String[]::new)) != null) {
            throw new HostError("invalid params: nothing to commit");
        }
        var commit = new ArrayList<String>();
        if (gitOut(worktree, "config", "user.email") == null) {
            commit.addAll(List.of("-c", "user.name=Intent remote agent", "-c", "user.email=remote-agent@intent.invalid"));
        }
        commit.addAll(List.of("commit", "--quiet", "-m", message));
        if (named) {
            // intentd commits the whole index here, so files the agent staged
            // earlier ride along; a named commit takes only its paths.
            commit.add("--");
            commit.addAll(files);
        }
        checked(worktree, commit);
        String hash = checked(worktree, List.of("rev-parse", "HEAD")).strip();
        String changed = checked(worktree, List.of("diff-tree", "--root", "--no-commit-id", "--name-only", "-r", "HEAD"));
        var list = new ArrayList<Object>();
        for (String line : changed.split("\n")) {
            if (!line.isBlank()) {
                list.add(line);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("hash", hash);
        out.put("files", list);
        out.put("fileCount", (long) list.size());
        return out;
    }

    private static String checked(Path worktree, List<String> args) {
        var r = git(worktree, args.toArray(String[]::new));
        if (r.code != 0) {
            throw new HostError("invalid params: git "
                    + (args.isEmpty() ? "" : args.getFirst())
                    + " failed: "
                    + r.err.strip());
        }
        return r.out;
    }

    private record Out(int code, String out, String err) {}

    /** {@code git -C worktree args}: stdout when it exits 0, else null. */
    static String gitOut(Path worktree, String... args) {
        var r = git(worktree, args);
        return r.code == 0 ? r.out : null;
    }

    private static Out git(Path worktree, String... args) {
        var argv = new ArrayList<String>(List.of("git", "-C", worktree.toString()));
        argv.addAll(List.of(args));
        try {
            var pb = new ProcessBuilder(argv);
            pb.environment().put("GIT_TERMINAL_PROMPT", "0");
            Process p = pb.start();
            p.getOutputStream().close();
            byte[] errBytes;
            String out;
            try (var es = p.getErrorStream()) {
                var outF = CompletableFuture.supplyAsync(() -> {
                    try {
                        return new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                    } catch (IOException e) {
                        return "";
                    }
                });
                errBytes = es.readAllBytes();
                out = outF.join();
            }
            if (!p.waitFor(120, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return new Out(-1, out, "timed out");
            }
            return new Out(p.exitValue(), out, new String(errBytes, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new HostError("internal error: git could not run: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new HostError("internal error: interrupted");
        }
    }
}
