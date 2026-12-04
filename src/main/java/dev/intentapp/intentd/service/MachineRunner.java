package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Predicate;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.McpBridge;
import dev.intentapp.intentd.mcp.McpConfig;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AcpSession.Activity;
import dev.intentapp.intentd.service.NodeGit.Remote;
import dev.intentapp.intentd.service.NodeGit.Sessions;
import dev.intentapp.intentd.service.NodeWorkspaceApi.Forwarder;
import dev.intentapp.intentd.service.ProviderLaunch.Launch;

/**
 * The agents one backend (one executor credential) runs on this machine
 * (node-link.md "Journal and acknowledgements", "Launch and agent
 * lifecycle", "Stop acknowledgement"): the per-credential journal under
 * {@code <data>/executor/<credentialId>/} (appended and fsynced before it is
 * sent, truncated on ack, replayed after the hello's {@code ackedSeq}),
 * launches (fetch the base commit over {@code /node/git} into a bare cache,
 * a detached worktree, the provider's ACP session), prompts, cancels and
 * stops with their acknowledgements, and the {@code head} / {@code wip}
 * pushes after each turn.
 *
 * <p>Remote agents create no workspace or agent rows here. Each agent gets
 * its own workspace MCP server ({@link NodeWorkspaceApi}).
 */
final class MachineRunner {
    static final String NOT_RUNNING = "node-agent-not-running";
    static final String BUSY = "node-agent-busy";
    static final String PROVIDER = "node-provider-unavailable";
    static final String CHECKOUT = "node-checkout-failed";
    static final String START = "node-agent-start-failed";

    final String credentialId;
    private final Path dir;
    private final Path journalFile;
    private final Path helperDir;
    private final Path gitSocket;
    final Sessions git = new Sessions();
    private final Function<String, Object> setting;
    private final Predicate<String> providerDisabled;
    private final AgentRuntime runtime;
    private final String binary;

    /** The machine's forwarded calls waiting for the backend's {@code response}. */
    private final Map<String, CompletableFuture<Map<?, ?>>> calls = new ConcurrentHashMap<>();

    private volatile NodeLink link;
    private long seq;
    private final List<Map<String, Object>> pending = new ArrayList<>();
    final Map<String, Hosted> agents = new ConcurrentHashMap<>();

    /** One hosted agent. */
    static final class Hosted {
        final String agentId;
        final String workspaceId;
        volatile Process process;
        volatile AcpConnection conn;
        volatile String sessionId;
        volatile Path checkout;
        volatile boolean turnRunning;
        volatile boolean stopping;
        volatile String turnId;

        /** The launch's {@code agentFeatures} snapshot, gating its workspace API. */
        volatile Map<?, ?> agentFeatures = Map.of();

        volatile boolean isSubAgent;
        volatile boolean compactToolDescriptions;
        volatile String harnessVersion;
        volatile McpBridge bridge;

        Hosted(String agentId, String workspaceId) {
            this.agentId = agentId;
            this.workspaceId = workspaceId;
        }
    }

    /**
     * Longest Unix socket path in bytes ({@code sun_path} holds 104 bytes on
     * macOS, 108 on Linux).
     */
    static final int MAX_SOCKET_PATH = System.getProperty("os.name", "")
            .toLowerCase(Locale.ROOT)
            .contains("mac")
            ? 103 : 107;

    /**
     * Per-user runtime files: {@code $XDG_RUNTIME_DIR} when absolute, else
     * {@code /tmp}.
     */
    static Path runtimeBase() {
        String x = System.getenv("XDG_RUNTIME_DIR");
        return x != null && x.startsWith("/")
                ? Path.of(x)
                : Path.of("/tmp");
    }

    /**
     * The credential's git helper socket: beside its root in {@code
     * executorDir} when that path fits a Unix socket address; otherwise in the
     * user's private {@code intentd-<uid>} directory under {@code runtimeBase},
     * named by a hash of the executor dir and the credential id. The socket is
     * unauthenticated, so that directory must be the user's own and closed to
     * group and others.
     */
    static Path gitSocketPath(Path executorDir, String credential, Path runtimeBase) throws IOException {
        Path beside = executorDir.resolve(credential.substring(0, Math.min(12, credential.length())) + ".sock");
        if (beside.toString().getBytes(StandardCharsets.UTF_8).length <= MAX_SOCKET_PATH) {
            return beside;
        }
        // The executor dir was just created by this process, so its owner is the user running intentd.
        int uid = (Integer) Files.getAttribute(executorDir, "unix:uid");
        Path dir = runtimeBase.resolve("intentd-" + uid);
        try {
            Files.createDirectory(dir, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (FileAlreadyExistsException ignored) {
            // checked below
        }
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS) || (Integer) Files.getAttribute(dir, "unix:uid", LinkOption.NOFOLLOW_LINKS) != uid) {
            throw new IOException("socket directory " + dir + " must be a directory owned by the user running intentd");
        }
        if (((Integer) Files.getAttribute(dir, "unix:mode", LinkOption.NOFOLLOW_LINKS) & 077) != 0) {
            throw new IOException("socket directory " + dir + " must not be accessible to group or others (chmod 700)");
        }
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            sha.update(executorDir.toString().getBytes(StandardCharsets.UTF_8));
            sha.update((byte) 0);
            sha.update(credential.getBytes(StandardCharsets.UTF_8));
            Path socket = dir.resolve(HexFormat.of().formatHex(sha.digest(), 0, 8) + ".sock");
            if (socket.toString().getBytes(StandardCharsets.UTF_8).length > MAX_SOCKET_PATH) {
                throw new IOException("the executor's git socket path " + socket + " is longer than a Unix socket allows (" + MAX_SOCKET_PATH + " bytes); use a shorter XDG_RUNTIME_DIR");
            }
            return socket;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    MachineRunner(Path dataDir, String credentialId, Function<String, Object> setting,
                  Predicate<String> providerDisabled, String binary, AgentRuntime runtime)
            throws IOException {
        this.runtime = runtime;
        this.binary = binary;
        this.credentialId = credentialId;
        this.dir = dataDir.resolve("executor").resolve(credentialId);
        this.setting = setting;
        this.providerDisabled = providerDisabled;
        Files.createDirectories(dir);
        this.journalFile = dir.resolve("journal.jsonl");
        this.helperDir = dir.resolve("bin");
        Files.createDirectories(helperDir);
        Path helper = helperDir.resolve("git-remote-intent");
        Files.writeString(helper, "#!/bin/sh\nexec '" + binary.replace("'", "'\\''") + "' git-remote-intent \"$@\"\n");
        helper.toFile().setExecutable(true, true);
        this.gitSocket = gitSocketPath(dataDir.resolve("executor"), credentialId, runtimeBase());
        NodeGit.serveHelpers(gitSocket, url -> git);
        if (Files.exists(journalFile)) {
            for (String line : Files.readAllLines(journalFile)) {
                if (!line.isBlank() && Json.parse(line) instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    var record = (Map<String, Object>) m;
                    pending.add(record);
                    seq = Math.max(seq, Long.parseLong((String) record.get("seq")));
                }
            }
        }
    }

    // ---- journal -----------------------------------------------------------------------------------

    /** Appends and fsyncs a record, then sends it on the live link. */
    synchronized void journal(Hosted agent, String turnId, Map<String, Object> body) {
        var record = new LinkedHashMap<String, Object>();
        record.put("type", "journal");
        record.put("seq", Long.toString(++seq));
        record.put("agentId", agent.agentId);
        record.put("workspaceId", agent.workspaceId);
        if (turnId != null) {
            record.put("turnId", turnId);
        }
        record.put("recordedAt", Ids.now());
        record.put("body", body);
        try (var ch = FileChannel.open(journalFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ch.write(ByteBuffer.wrap((Json.write(record) + "\n").getBytes(StandardCharsets.UTF_8)));
            ch.force(true);
        } catch (IOException e) {
            // Kept in memory; the next rewrite persists it.
        }
        pending.add(record);
        var l = link;
        if (l != null) {
            l.send(record);
        }
    }

    /** {@code ack}: every record through {@code through} is ingested. */
    synchronized void ack(long through) {
        if (pending.removeIf(r -> Long.parseLong((String) r.get("seq")) <= through)) {
            rewrite();
        }
    }

    private void rewrite() {
        try {
            var sb = new StringBuilder();
            for (var r : pending) {
                sb.append(Json.write(r)).append('\n');
            }
            Path tmp = dir.resolve("journal.jsonl.tmp");
            Files.writeString(tmp, sb.toString());
            Files.move(tmp, journalFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException ignored) {
            // The records stay in memory.
        }
    }

    /**
     * A new bound link: replay every record after {@code ackedSeq}, then {@code
     * replayComplete}.
     */
    synchronized void attach(NodeLink l, long ackedSeq) {
        link = l;
        ack(ackedSeq);
        for (var r : pending) {
            l.send(r);
        }
        var done = new LinkedHashMap<String, Object>();
        done.put("type", "replayComplete");
        done.put("throughSeq", Long.toString(seq));
        l.send(done);
    }

    void detach(NodeLink l) {
        synchronized (this) {
            if (link == l) {
                link = null;
            }
        }
        for (var id : List.copyOf(calls.keySet())) {
            var f = calls.remove(id);
            if (f != null) {
                f.complete(Map.of("lost", true));
            }
        }
    }

    /** The backend's answer to a forwarded call. */
    private void response(Map<String, Object> f) {
        if (f.get("requestId") instanceof String id && f.get("outcome") instanceof Map<?, ?> outcome) {
            var pending = calls.remove(id);
            if (pending != null) {
                pending.complete(outcome);
            }
        }
    }

    /**
     * Forwards one {@code workspace_api} frame of {@code agentId} to the backend
     * as a {@code workspace.call} link request and waits for its answer within
     * the call's budget.
     */
    Object forward(String agentId, String method, Object args) {
        NodeLink l = link;
        if (l == null) {
            throw new HostError("node-link-unavailable: head is not connected to this node; try again shortly");
        }
        Duration left = WorkspaceMcpServer.remainingBudget();
        long timeoutMs = Math.max(1000, (left != null ? left : WorkspaceMcpServer.defaultTimeout()).toMillis());
        String id = UUID.randomUUID().toString();
        var answer = new CompletableFuture<Map<?, ?>>();
        calls.put(id, answer);
        var params = new LinkedHashMap<String, Object>();
        params.put("method", method);
        params.put("args", args);
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "request");
        frame.put("requestId", id);
        frame.put("agentId", agentId);
        frame.put("method", RemoteRouting.CALL_METHOD);
        frame.put("params", params);
        frame.put("timeoutMs", timeoutMs);
        try {
            if (!l.send(frame)) {
                throw new HostError("the call did not reach head: node-link-frame-too-large or the link closed");
            }
            Map<?, ?> outcome;
            try {
                outcome = answer.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                var cancel = new LinkedHashMap<String, Object>();
                cancel.put("type", "cancelRequest");
                cancel.put("requestId", id);
                l.send(cancel);
                throw new HostError("the call did not reach head: timed out");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new HostError("the call did not reach head: interrupted");
            } catch (ExecutionException e) {
                throw new HostError("the call did not reach head: " + e.getCause());
            }
            if (outcome.containsKey("ok")) {
                return outcome.get("ok");
            }
            if (outcome.get("err") instanceof Map<?, ?> err && err.get("message") instanceof String message) {
                throw new HostError(message);
            }
            throw new HostError("the call did not reach head: the link closed");
        } finally {
            calls.remove(id);
        }
    }

    int protocol() {
        NodeLink l = link;
        return l == null ? 0 : l.protocol;
    }

    List<String> running() {
        return agents.values()
                     .stream()
                     .filter(a -> a.process != null && a.process.isAlive())
                     .map(a -> a.agentId)
                     .sorted()
                     .toList();
    }

    // ---- frames ------------------------------------------------------------------------------------

    /**
     * Handles one agent frame from the backend; false when the type is not an
     * agent frame.
     */
    boolean onFrame(NodeLink l, Map<String, Object> frame) {
        switch ((String) frame.get("type")) {
            case "launch" -> launch(frame);
            case "prompt" -> prompt(frame);
            case "cancel" -> {
                var a = agents.get(String.valueOf(frame.get("agentId")));
                if (a != null && a.conn != null && a.sessionId != null) {
                    AcpSession.cancel(a.conn, a.sessionId);
                }
            }
            case "stop" -> stop(l, frame);
            case "ack" -> ack(Executor.counter(frame.get("seq")));
            case "response" -> response(frame);
            default -> {
                return false;
            }
        }
        return true;
    }

    private static Map<String, Object> body(String kind) {
        var b = new LinkedHashMap<String, Object>();
        b.put("kind", kind);
        return b;
    }

    private void exited(Hosted a, Integer exitCode, String error) {
        var b = body("exited");
        if (exitCode != null) {
            b.put("exitCode", (long) exitCode);
        }
        if (error != null) {
            b.put("error", error);
        }
        journal(a, null, b);
    }

    private void launch(Map<String, Object> f) {
        if (!(f.get("agentId") instanceof String agentId)
                || !(f.get("workspaceId") instanceof String ws)
                || !(f.get("provider") instanceof String provider)
                || !(f.get("baseCommit") instanceof String base)
                || !(f.get("repoKey") instanceof String repoKey)
                || !Remote.valid(agentId)
                || !Remote.valid(ws)
                || !repoKey.matches("[A-Za-z0-9_.-]{1,128}")
                || !base.matches("[0-9a-f]{40}|[0-9a-f]{64}")) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        var old = agents.get(agentId);
        if (old != null && old.process != null && old.process.isAlive()) {
            old.process.destroyForcibly();
        }
        var a = new Hosted(agentId, ws);
        a.agentFeatures = f.get("agentFeatures") instanceof Map<?, ?> af ? af : Map.of();
        a.isSubAgent = Boolean.TRUE.equals(f.get("isSubAgent"));
        a.compactToolDescriptions = Boolean.TRUE.equals(f.get("compactToolDescriptions"));
        a.harnessVersion = f.get("harnessVersion") instanceof String hv ? hv : null;
        agents.put(agentId, a);
        String model = f.get("model") instanceof String m ? m : null;
        String effort = f.get("reasoningEffort") instanceof String e ? e : null;
        boolean known = "mock".equals(provider) || ProviderService.provider(provider) != null;
        if (!known || providerDisabled.test(provider)) {
            exited(a, null, PROVIDER + ": provider \"" + provider + "\" is not available on this machine (unknown or disabled)");
            return;
        }
        Thread.ofVirtual()
                .name("machine-launch-" + agentId)
                .start(() -> {
                    try {
                        a.checkout = checkout(ws, agentId, base, repoKey);
                    } catch (IOException | RuntimeException e) {
                        exited(a, null, CHECKOUT + ": " + e.getMessage());
                        return;
                    }
                    try {
                        spawn(a, provider, model, effort);
                    } catch (RuntimeException | AcpConnection.Failure e) {
                        if (a.process != null) {
                            a.process.destroyForcibly();
                        }
                        exited(a, null, START + ": " + e.getMessage());
                        return;
                    }
                    var started = body("started");
                    started.put("baseCommit", base);
                    journal(a, null, started);
                });
    }

    private Map<String, String> gitEnv() {
        var env = new LinkedHashMap<String, String>();
        env.put("PATH", helperDir + ":" + System.getenv().getOrDefault("PATH", "/usr/bin:/bin"));
        env.put(NodeGit.SOCKET_ENV, gitSocket.toString());
        env.put("GIT_CONFIG_NOSYSTEM", "1");
        env.put("GIT_CONFIG_GLOBAL", "/dev/null");
        env.put("GIT_TERMINAL_PROMPT", "0");
        env.put("HOME", System.getProperty("user.home"));
        return env;
    }

    private void git(Path cwd, String... args) throws IOException {
        var argv = new ArrayList<String>(List.of("git", "-c", "protocol.allow=never", "-c", "protocol.intent.allow=always", "-c",
                "core.hooksPath=/dev/null"));
        argv.addAll(List.of(args));
        var pb = new ProcessBuilder(argv)
                .directory(cwd.toFile())
                .redirectErrorStream(true);
        pb.environment().clear();
        pb.environment().putAll(gitEnv());
        Process p = pb.start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        try {
            if (!p.waitFor(300, TimeUnit.SECONDS) || p.exitValue() != 0) {
                p.destroyForcibly();
                String last = out.strip();
                int nl = last.lastIndexOf('\n');
                throw new IOException("git "
                        + args[0]
                        + " failed: "
                        + (nl >= 0 ? last.substring(nl + 1) : last));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        }
    }

    /**
     * Fetches the agent's base into the repository cache and makes its worktree
     * at {@code base}.
     */
    Path checkout(String ws, String agentId, String base,
                  String repoKey)
            throws IOException {
        Path cache = dir.resolve("cache").resolve(repoKey + ".git");
        if (!Files.isDirectory(cache)) {
            Files.createDirectories(cache.getParent());
            git(cache.getParent(), "init", "-q", "--bare",
                    cache.toString());
        }
        String url = new Remote(ws, agentId).url();
        String prefix = "refs/intent/ws/" + ws + "/agents/" + agentId + "/";
        git(cache, "fetch", "-q", "--no-tags", url,
                "+" + prefix + "base:" + prefix + "base");
        Path checkout = dir.resolve("agents")
                           .resolve(agentId)
                           .resolve("checkout");
        if (Files.isDirectory(checkout.resolve(".git")) || Files.isRegularFile(checkout.resolve(".git"))) {
            return checkout;
        }
        Files.createDirectories(checkout.getParent());
        git(cache, "worktree", "add", "-q", "--detach",
                checkout.toString(), base);
        Path tmp = checkout.getParent().resolve("tmp");
        Files.createDirectories(tmp);
        Files.setPosixFilePermissions(tmp, PosixFilePermissions.fromString("rwx------"));
        return checkout;
    }

    private void spawn(Hosted a, String provider, String model,
                       String effort)
            throws AcpConnection.Failure {
        List<String> argv;
        Map<String, String> env = new LinkedHashMap<>(System.getenv());
        if ("mock".equals(provider)) {
            String script = System.getenv("MOCK_AGENT_SCRIPT_PATH");
            if (script == null) {
                throw new IllegalStateException("mock provider requires MOCK_AGENT_SCRIPT_PATH");
            }
            argv = List.of("node", script);
        } else {
            String policy = setting.apply("remoteAgents.permission") instanceof String s && s.equals("denyAll")
                    ? "deny"
                    : "allow";
            Launch launch;
            try {
                launch = ProviderLaunch.build(provider, model, effort, a.checkout, policy, setting,
                        null);
            } catch (ProviderLaunch.Failure e) {
                throw new IllegalStateException(e.getMessage());
            }
            argv = launch.argv;
            env = new LinkedHashMap<>(launch.env);
        }
        Path tmp = a.checkout.getParent().resolve("tmp");
        env.put("TMPDIR", tmp.toString());
        env.put("TMP", tmp.toString());
        env.put("TEMP", tmp.toString());
        var pb = new ProcessBuilder(argv).directory(a.checkout.toFile());
        pb.environment().clear();
        pb.environment().putAll(env);
        try {
            a.process = pb.start();
        } catch (IOException e) {
            throw new IllegalStateException("failed to spawn provider: " + e.getMessage());
        }
        a.conn = new AcpConnection(a.process.getOutputStream(), a.process.getInputStream(), a.process.getErrorStream(),
                List.of());
        a.conn.onNotification(n -> {
            if ("session/update".equals(n.get("method"))) {
                var b = body("notification");
                b.put("notification", n.get("params"));
                journal(a, a.turnId, b);
            }
        });
        a.conn.onRequest(r -> onRequest(a, r));
        AgentRuntime.initialize(a.conn);
        try {
            a.conn.request("authenticate", Map.of("methodId", "none"));
        } catch (AcpConnection.Failure ignored) {
            // Providers without authenticate.
        }
        var created = AcpSession.newSession(a.conn, a.checkout.toString(), startMcp(a), null);
        a.sessionId = (String) created.get("sessionId");
        Process p = a.process;
        p.onExit().thenRun(() -> {
            var bridge = a.bridge;
            if (bridge != null && a.process == p) {
                a.bridge = null;
                bridge.close();
            }
            if (!a.stopping && a.process == p) {
                exited(a, p.exitValue(), null);
            }
        });
    }

    /**
     * The agent's workspace MCP server over its checkout and the link, gated
     * like a local agent's by the launch's feature snapshot (no secrets below
     * nodeProtocol 14), and the {@code session/new} entries pointing at it.
     */
    private List<Object> startMcp(Hosted a) {
        Map<?, ?> af = a.agentFeatures;
        var features = Features.of(k -> k.equals("secretRequests") ? Boolean.FALSE : af.get(k));
        var bindings = new NodeWorkspaceApi(a.workspaceId, a.checkout, new Forwarder() {
            @Override
            public Object call(String method, Object args) {
                return forward(a.agentId, method, args);
            }

            @Override
            public int protocol() {
                return MachineRunner.this.protocol();
            }
        },
                        runtime,
                        () -> push(a));
        var server = new WorkspaceMcpServer(
                Version.DAEMON,
                false,
                features,
                a.isSubAgent,
                List.of(),
                false,
                a.compactToolDescriptions,
                AgentRuntime.v310Docs(a.harnessVersion),
                WorkspaceMcpServer.defaultTimeout(),
                () -> bindings)
                .machineModels(false);
        McpBridge bridge;
        try {
            bridge = McpBridge.serve(server::handle, McpBridge.effectiveDispatchTimeout(server.timeout()));
        } catch (IOException e) {
            throw new IllegalStateException("mcp bridge bind failed: " + FileService.ioText(e));
        }
        var old = a.bridge;
        a.bridge = bridge;
        if (old != null) {
            old.close();
        }
        return McpConfig.toAcpSession(McpConfig.workspaceServers(binary, bridge.connectAddr(), bridge.authToken()));
    }

    /**
     * Provider requests: permissions by {@code remoteAgents.permission}, files
     * inside the checkout.
     */
    private void onRequest(Hosted a, Incoming r) {
        try {
            if (r.method().equals("session/request_permission")) {
                boolean deny = "denyAll".equals(setting.apply("remoteAgents.permission"));
                String chosen = null;
                if (r.params() instanceof Map<?, ?> p && p.get("options") instanceof List<?> options) {
                    for (String want : deny ? List.of("reject_once", "reject_always") : List.of("allow_always", "allow_once")) {
                        for (Object o : options) {
                            if (chosen == null && o instanceof Map<?, ?> opt && want.equals(opt.get("kind"))) {
                                chosen = String.valueOf(opt.get("optionId"));
                            }
                        }
                    }
                }
                var outcome = new LinkedHashMap<String, Object>();
                if (chosen == null) {
                    outcome.put("outcome", "cancelled");
                } else {
                    outcome.put("outcome", "selected");
                    outcome.put("optionId", chosen);
                }
                a.conn.respondResult(r.id(), Map.of("outcome", outcome));
                return;
            }
            if ((r.method().equals("fs/read_text_file") || r.method().equals("fs/write_text_file"))
                    && r.params() instanceof Map<?, ?> p
                    && p.get("path") instanceof String path) {
                Path target = Path.of(path)
                        .toAbsolutePath()
                        .normalize();
                if (!target.startsWith(a.checkout)) {
                    a.conn.respondError(r.id(), -32603, "filesystem error: path is outside workspace scope: " + path, null);
                    return;
                }
                try {
                    if (r.method().equals("fs/read_text_file")) {
                        a.conn.respondResult(r.id(), Map.of("content", Files.readString(target)));
                    } else {
                        Files.createDirectories(target.getParent());
                        Files.writeString(target, String.valueOf(p.get("content")));
                        a.conn.respondResult(r.id(), new LinkedHashMap<String, Object>());
                    }
                } catch (IOException e) {
                    a.conn.respondError(r.id(), -32603, "filesystem error: " + e.getMessage(), null);
                }
                return;
            }
            a.conn.respondError(r.id(), -32601, "method not found: " + r.method(), null);
        } catch (AcpConnection.Failure ignored) {
            // The provider went away.
        }
    }

    private void prompt(Map<String, Object> f) {
        String agentId = String.valueOf(f.get("agentId"));
        String turnId = f.get("turnId") instanceof String t ? t : null;
        if (turnId == null || !(f.get("prompt") instanceof List<?> blocks)) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        var a = agents.get(agentId);
        if (a == null
                || a.process == null
                || !a.process.isAlive()
                || a.sessionId == null) {
            var ghost = a != null ? a : new Hosted(agentId, String.valueOf(f.get("workspaceId")));
            var b = body("turnEnded");
            b.put("stopReason", "error");
            b.put("error", NOT_RUNNING + ": the agent is not running on this machine");
            if (a != null) {
                journal(ghost, turnId, b);
            }
            return;
        }
        synchronized (a) {
            if (a.turnRunning) {
                var b = body("turnEnded");
                b.put("stopReason", "error");
                b.put("error", BUSY + ": a turn is already running");
                journal(a, turnId, b);
                return;
            }
            a.turnRunning = true;
            a.turnId = turnId;
        }
        @SuppressWarnings("unchecked")
        var prompt = (List<Object>) blocks;
        Thread.ofVirtual()
                .name("machine-turn-" + agentId)
                .start(() -> {
                    var b = body("turnEnded");
                    try {
                        var outcome = AcpSession.prompt(a.conn, a.sessionId, prompt, new Activity());
                        b.put("stopReason", outcome.stopReason());
                    } catch (AcpConnection.Failure e) {
                        b.put("stopReason", "error");
                        b.put("error", "node-turn-failed: " + e.getMessage());
                    } finally {
                        synchronized (a) {
                            a.turnRunning = false;
                        }
                    }
                    push(a);
                    journal(a, turnId, b);
                    synchronized (a) {
                        a.turnId = null;
                    }
                });
    }

    /**
     * After a turn: push {@code head} (the checkout's HEAD) and a {@code wip}
     * commit of its tree.
     */
    boolean push(Hosted a) {
        if (a.checkout == null) {
            return false;
        }
        String prefix = "refs/intent/ws/" + a.workspaceId + "/agents/" + a.agentId + "/";
        String url = new Remote(a.workspaceId, a.agentId).url();
        try {
            git(a.checkout, "push", "-q", "--force", url,
                    "HEAD:" + prefix + "head");
            Path index = a.checkout.getParent().resolve("wip.index");
            var env = gitEnv();
            env.put("GIT_INDEX_FILE", index.toString());
            String tree = run(a.checkout, env, "git", "add", "-A") == null ? null : run(a.checkout, env, "git", "write-tree");
            if (tree != null) {
                var cenv = new LinkedHashMap<String, String>(env);
                cenv.put("GIT_AUTHOR_NAME", "Intent");
                cenv.put("GIT_AUTHOR_EMAIL", "noreply@intent.invalid");
                cenv.put("GIT_COMMITTER_NAME", "Intent");
                cenv.put("GIT_COMMITTER_EMAIL", "noreply@intent.invalid");
                String commit = run(a.checkout, cenv, "git", "commit-tree", tree.strip(),
                        "-p", "HEAD", "-m", "wip");
                if (commit != null) {
                    git(a.checkout, "push", "-q", "--force", url,
                            commit.strip() + ":" + prefix + "wip");
                }
            }
            return true;
        } catch (IOException ignored) {
            // The next turn pushes again.
            return false;
        }
    }

    private static String run(Path cwd, Map<String, String> env, String... argv) {
        try {
            var pb = new ProcessBuilder(argv).directory(cwd.toFile());
            pb.environment().clear();
            pb.environment().putAll(env);
            pb.redirectError(Redirect.DISCARD);
            Process p = pb.start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return p.waitFor() == 0 ? out : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private void stop(NodeLink l, Map<String, Object> f) {
        String agentId = String.valueOf(f.get("agentId"));
        String stopId = String.valueOf(f.get("stopId"));
        var a = agents.get(agentId);
        boolean running = a != null && a.process != null && a.process.isAlive();
        if (running) {
            a.stopping = true;
            a.process.destroy();
            try {
                if (!a.process.waitFor(5, TimeUnit.SECONDS)) {
                    a.process.destroyForcibly();
                    a.process.waitFor(5, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exited(a, a.process.isAlive() ? null : a.process.exitValue(),
                    null);
        }
        var ack = new LinkedHashMap<String, Object>();
        ack.put("type", "stopAck");
        ack.put("stopId", stopId);
        ack.put("agentId", agentId);
        ack.put("outcome", running ? "stopped" : "not-running");
        l.send(ack);
    }

    /** Revocation: every agent of this credential stops. */
    void stopAll() {
        for (var a : agents.values()) {
            if (a.process != null && a.process.isAlive()) {
                a.stopping = true;
                a.process.destroyForcibly();
            }
        }
    }
}
