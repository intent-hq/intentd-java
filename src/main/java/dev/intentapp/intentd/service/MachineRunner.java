package dev.intentapp.intentd.service;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.ProcessBuilder.Redirect;
import java.lang.System.Logger.Level;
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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.McpBridge;
import dev.intentapp.intentd.mcp.McpConfig;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.pty.Scrollback.Chunk;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AcpSession.Activity;
import dev.intentapp.intentd.service.CheckoutTransfer.PieceRequest;
import dev.intentapp.intentd.service.CheckoutTransfer.PieceSource;
import dev.intentapp.intentd.service.CompleteOnce.OneShotFailure;
import dev.intentapp.intentd.service.CompleteOnce.Unavailable;
import dev.intentapp.intentd.service.NodeGit.Remote;
import dev.intentapp.intentd.service.NodeGit.Sessions;
import dev.intentapp.intentd.service.NodeWorkspaceApi.Forwarder;
import dev.intentapp.intentd.service.ProfileEnv.AccountDirMissing;
import dev.intentapp.intentd.service.ProviderLaunch.Launch;
import dev.intentapp.intentd.service.SecretRequests.StreamingSecretRedactor;
import dev.intentapp.intentd.service.SkillCatalog.Environment;
import dev.intentapp.intentd.service.SkillService.Meta;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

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
    static final String PROFILE = "node-profile-unavailable";

    /**
     * {@code codes::CAPACITY}: the machine's process cap or memory budget
     * refused the launch.
     */
    static final String CAPACITY = "node-capacity";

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

    // ---- secrets on the machine (nodeProtocol 14) ----
    static final int SECRETS_PROTOCOL = 14;
    static final String SECRET_AGENT_NOT_ON_LEASE = "agent-not-on-lease";
    static final String SECRET_INVALID_PARAMS = "invalid-params";

    /** The bound backend's {@code headSession}: a new one drops every secret. */
    private String headSession;

    /** The lease agents of the newest bound hello. */
    private final Set<String> leaseAgents = ConcurrentHashMap.newKeySet();

    /** Agents launched since this process started. */
    private final Set<String> launched = ConcurrentHashMap.newKeySet();

    /** Agents that ended here for good: a later {@code secretPut} is refused. */
    private final Set<String> ended = ConcurrentHashMap.newKeySet();

    // ---- forge token on the machine (nodeProtocol 15) ----
    static final int FORGE_TOKEN_PROTOCOL = 15;
    static final String FORGE_TOKEN_INVALID = "forge-token-invalid";
    static final Pattern FORGE_REMOTE = Pattern.compile("https://github\\.com/[A-Za-z0-9._-]+/[A-Za-z0-9._-]+\\.git");

    /**
     * The backend's GitHub token for this credential, in memory only; null when
     * none is held.
     */
    private volatile String forgeToken;

    /**
     * nodeProtocol 24: the backend's GitLab instance root and token for this
     * credential, in memory only; null when none is held.
     */
    private volatile String gitlabForgeRoot;

    private volatile String gitlabForgeToken;

    /** nodeProtocol 25: callback to mint a delegated single-use node invite. */
    private volatile BiFunction<String, String, Map<String, Object>> nodeInviteCreator;

    void useNodeInviteCreator(BiFunction<String, String, Map<String, Object>> creator) {
        this.nodeInviteCreator = creator;
    }

    // ---- workspace homes (nodeProtocol 19) ----
    static final int HOMES_PROTOCOL = 19;
    static final long HOME_WATCH_MS = 2_000;

    /** The homes this machine holds, by homeId. */
    final Map<String, Hosted> homes = new ConcurrentHashMap<>();

    /**
     * #4510: home-sharing agents kept across plain stops so scriptStart
     * resolves their home checkout.
     */
    final Map<String, String> agentHomes = new ConcurrentHashMap<>();

    /** The homes of the newest bound hello's {@code leaseHomes}. */
    private final Set<String> leaseHomes = ConcurrentHashMap.newKeySet();

    /**
     * Per-home open/push/stop locks and stop locks, plus the bare-cache lock
     * (#4631).
     */
    private final TrackedLocks homeOpenLocks = new TrackedLocks();

    private final TrackedLocks homeStopLocks = new TrackedLocks();
    private final TrackedLock cacheLock = new TrackedLock();

    /**
     * Lock with tracked holder and waiters for {@code
     * system.status.runnerWaits} (#4631).
     */
    static final class TrackedLock {
        private static final AtomicLong NEXT_WAITER = new AtomicLong();

        record Entry(String op, long sinceNanos) {}

        private final ReentrantLock mutex = new ReentrantLock();
        private volatile Entry holder;
        private final Map<Long, Entry> waiters = new ConcurrentHashMap<>();

        AutoCloseable lock(String op) {
            if (mutex.isHeldByCurrentThread()) {
                return () -> {};
            }
            if (!mutex.tryLock()) {
                long id = NEXT_WAITER.incrementAndGet();
                waiters.put(id, new Entry(op, System.nanoTime()));
                try {
                    mutex.lock();
                } finally {
                    waiters.remove(id);
                }
            }
            holder = new Entry(op, System.nanoTime());
            return () -> {
                holder = null;
                mutex.unlock();
            };
        }

        boolean isIdle() {
            return holder == null && waiters.isEmpty() && !mutex.isLocked();
        }

        Map<String, Object> snapshot(long nowNanos) {
            Entry h = holder;
            var wList = new ArrayList<Map<String, Object>>();
            for (Entry w : waiters.values()) {
                var wm = new LinkedHashMap<String, Object>();
                wm.put("op", w.op());
                wm.put("waitedMs", Math.max(0L, (nowNanos - w.sinceNanos()) / 1_000_000L));
                wList.add(wm);
            }
            if (h == null && wList.isEmpty()) {
                return null;
            }
            wList.sort(Comparator.comparingLong((Map<String, Object> m) -> (Long) m.get("waitedMs"))
                    .reversed());
            var out = new LinkedHashMap<String, Object>();
            if (h != null) {
                var hm = new LinkedHashMap<String, Object>();
                hm.put("op", h.op());
                hm.put("heldMs", Math.max(0L, (nowNanos - h.sinceNanos()) / 1_000_000L));
                out.put("holder", hm);
            }
            out.put("waiters", wList);
            return out;
        }
    }

    static final class TrackedLocks {
        private final Map<String, TrackedLock> locks = new ConcurrentHashMap<>();

        AutoCloseable lock(String homeId, String op) {
            locks.entrySet().removeIf(e -> !e.getKey().equals(homeId) && e.getValue().isIdle());
            return locks.computeIfAbsent(homeId, k -> new TrackedLock()).lock(op);
        }

        List<Map<String, Object>> snapshot(String kind, long nowNanos) {
            var out = new ArrayList<Map<String, Object>>();
            for (var e : locks.entrySet()) {
                var state = e.getValue().snapshot(nowNanos);
                if (state != null) {
                    var row = new LinkedHashMap<String, Object>();
                    row.put("homeId", e.getKey());
                    row.put("lock", kind);
                    row.putAll(state);
                    out.add(row);
                }
            }
            out.sort(Comparator.comparing(m -> String.valueOf(m.get("homeId"))));
            return out;
        }
    }

    /** What this runner waits on now ({@code system.status.runnerWaits}, #4631). */
    Map<String, Object> waits(String backend) {
        long now = System.nanoTime();
        var launches = new ArrayList<Map<String, Object>>();
        for (Hosted a : agents.values()) {
            if (a.isHome || a.launchReady || a.launchStage == null) {
                continue;
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("agentId", a.agentId);
            row.put("workspaceId", a.workspaceId);
            row.put("stage", a.launchStage);
            if (a.ownerIsHome && a.owner != null) {
                row.put("homeId", a.owner);
            }
            row.put("waitedMs", Math.max(0L, (now - a.launchSinceNanos) / 1_000_000L));
            row.put("stageMs", Math.max(0L, (now - a.launchStageSinceNanos) / 1_000_000L));
            launches.add(row);
        }
        launches.sort(Comparator.comparingLong((Map<String, Object> m) -> (Long) m.get("waitedMs"))
                .reversed());
        var homeLocks = new ArrayList<Map<String, Object>>(homeOpenLocks.snapshot("home", now));
        homeLocks.addAll(homeStopLocks.snapshot("stop", now));
        var out = new LinkedHashMap<String, Object>();
        out.put("backend", backend);
        out.put("launches", launches);
        out.put("homeLocks", homeLocks);
        var cache = cacheLock.snapshot(now);
        if (cache != null) {
            out.put("cacheLock", cache);
        }
        return out;
    }

    void adoptLeaseHomes(Object lease) {
        leaseHomes.clear();
        if (lease instanceof List<?> rows) {
            for (Object o : rows) {
                if (o instanceof Map<?, ?> m && m.get("homeId") instanceof String id) {
                    leaseHomes.add(id);
                }
            }
        }
    }

    boolean allowHomes() {
        return !Boolean.FALSE.equals(setting.apply("remoteAgents.allowHomes"));
    }

    static boolean validHomeOpen(Map<String, Object> f) {
        return Set.of("type", "requestId", "workspaceId", "homeId", "baseCommit", "repoKey",
                        "checkout", "restore")
                        .containsAll(f.keySet())
                && f.get("requestId") instanceof String
                && f.get("workspaceId") instanceof String ws
                && Remote.valid(ws)
                && f.get("homeId") instanceof String id
                && Remote.valid(id)
                && f.get("baseCommit") instanceof String base
                && base.matches("[0-9a-f]{40}|[0-9a-f]{64}")
                && f.get("repoKey") instanceof String key
                && key.matches("[A-Za-z0-9_.-]{1,128}")
                && f.get("checkout") instanceof Map<?, ?>;
    }

    private static Map<String, Object> homeReply(Map<String, Object> f, String type) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", type);
        reply.put("requestId", f.get("requestId"));
        reply.put("workspaceId", f.get("workspaceId"));
        reply.put("homeId", f.get("homeId"));
        return reply;
    }

    /**
     * {@code homeOpen}: make the workspace checkout owned by no agent, answer
     * {@code ready} once it exists (after {@code setupStarted} when a setup
     * script runs, after {@code setupFinished skipped} otherwise), then run
     * the setup. A held home answers {@code ready} at once.
     */
    @SuppressWarnings("unchecked")
    private void homeOpen(NodeLink l, Map<String, Object> f) {
        String homeId = (String) f.get("homeId");
        String ws = (String) f.get("workspaceId");
        var reply = homeReply(f, "homeOpenReply");
        if (!allowHomes()) {
            reply.put("outcome", "failed");
            reply.put("error", "node-home-unsupported: this machine does not hold workspace homes");
            l.send(reply);
            return;
        }
        leaseHomes.add(homeId);
        try (var ignored = homeOpenLocks.lock(homeId, "open")) {
            var held = homes.get(homeId);
            if (held != null && held.checkout != null && Files.isDirectory(held.checkout)) {
                reply.put("outcome", "ready");
                l.send(reply);
                return;
            }
            var h = new Hosted(homeId, ws);
            h.isHome = true;
            Path checkout;
            try {
                checkout = checkoutHome(ws, homeId, (String) f.get("baseCommit"),
                        (String) f.get("repoKey"), h);
                if (f.get("restore") instanceof Map<?, ?> restore && restore.get("wip") instanceof String wip) {
                    restoreHomeWip(ws, homeId, h, checkout, wip);
                }
            } catch (IOException | RuntimeException e) {
                reply.put("outcome", "failed");
                reply.put("error", CHECKOUT + ": " + e.getMessage());
                l.send(reply);
                return;
            }
            h.checkout = checkout;
            homes.put(homeId, h);
            startHomeEvents();
            var spec = (Map<String, Object>) f.get("checkout");
            var setup = spec.get("setup") instanceof Map<?, ?> sm ? (Map<String, Object>) sm : null;
            Path state = checkout.getParent().resolve("setup.state");
            if (setup == null) {
                finishSetup(h, state, "skipped", null, null);
                reply.put("outcome", "ready");
                l.send(reply);
            } else {
                runSetup(h, setup, state,
                        () -> {
                            reply.put("outcome", "ready");
                            l.send(reply);
                        });
            }
            watchHome(h);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Make the bare repository cache {@code cache} unless it exists; concurrent
     * opens of the same repository (a home open and a launch, or two home
     * opens) make it once.
     */
    private void ensureBare(Path cache) throws IOException {
        try (var ignored = cacheLock.lock("init")) {
            if (!Files.isDirectory(cache)) {
                Files.createDirectories(cache.getParent());
                git(cache.getParent(), "init", "-q", "--bare",
                        cache.toString());
            }
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(e);
        }
    }

    private Path checkoutHome(String ws, String homeId, String base,
            String repoKey, Hosted h)
            throws IOException {
        Path cache = dir.resolve("cache").resolve(repoKey + ".git");
        ensureBare(cache);
        var remote = Remote.home(ws, homeId, null);
        String prefix = remote.prefix();
        git(cache, "fetch", "-q", "--no-tags", remote.url(),
                "+" + prefix + "head:" + prefix + "head");
        h.cache = cache;
        Path checkout = dir.resolve("homes")
                           .resolve(homeId)
                           .resolve("checkout");
        if (Files.isDirectory(checkout.resolve(".git")) || Files.isRegularFile(checkout.resolve(".git"))) {
            return checkout;
        }
        Files.createDirectories(checkout.getParent());
        git(cache, "worktree", "add", "-q", "--detach",
                checkout.toString(), base);
        return checkout;
    }

    /**
     * {@code homeOpen.restore.wip}: the new checkout gets the old home's
     * uncommitted work (home/wip, a commit whose tree is its working tree) as
     * unstaged changes over {@code home/head}. A wip that does not apply leaves
     * the checkout at its head; the backup stays in the hub's {@code home/wip}.
     */
    private void restoreHomeWip(String ws, String homeId, Hosted h,
            Path checkout, String wip) {
        if (!wip.matches("[0-9a-f]{40}|[0-9a-f]{64}")) {
            return;
        }
        try {
            var remote = Remote.home(ws, homeId, null);
            String prefix = remote.prefix();
            git(h.cache, "fetch", "-q", "--no-tags", remote.url(),
                    "+" + prefix + "wip:" + prefix + "wip");
            git(checkout, "read-tree", "-u", "--reset", wip);
            git(checkout, "reset", "-q");
        } catch (IOException | RuntimeException e) {
            System.getLogger("intentd.machine").log(Level.WARNING, "the home's uncommitted work did not apply: " + e.getMessage());
        }
    }

    /**
     * Pushes {@code home/head} about 2 s after HEAD moves (a commit in the home
     * checkout).
     */
    private void watchHome(Hosted h) {
        Thread.ofVirtual()
                .name("home-watch-" + h.agentId)
                .start(() -> {
                    String last = headOf(h.checkout);
                    while (homes.get(h.agentId) == h) {
                        try {
                            Thread.sleep(HOME_WATCH_MS);
                        } catch (InterruptedException e) {
                            return;
                        }
                        String now = headOf(h.checkout);
                        if (now != null && !now.equals(last)) {
                            last = now;
                            push(h);
                        }
                    }
                });
    }

    private String headOf(Path checkout) {
        if (checkout == null) {
            return null;
        }
        String head = run(checkout, gitEnv(), "git", "rev-parse", "--verify",
                "-q", "HEAD");
        return head == null ? null : head.strip();
    }

    /**
     * Resolves the filesystem root for {@code GET}/{@code HEAD /node/media} on
     * a leased workspace home (#4763).
     */
    Path resolveHomeMediaRoot(String homeId, String gitRootRel) {
        var h = homes.get(homeId);
        if (h == null || h.checkout == null || !leaseHomes.contains(h.agentId)) {
            return null;
        }
        Path base = h.checkout.toAbsolutePath().normalize();
        if (gitRootRel == null || gitRootRel.isEmpty()) {
            return base;
        }
        try {
            Path rel = Path.of(gitRootRel);
            if (rel.isAbsolute()) {
                return null;
            }
            for (Path part : rel) {
                if ("..".equals(part.toString())) {
                    return null;
                }
            }
            Path resolved = base.resolve(rel).toRealPath();
            Path realBase = base.toRealPath();
            return resolved.startsWith(realBase) ? resolved : null;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    /** The wire methods a home answers for the orchestrator ({@code HomeMethod}). */
    static final Set<String> HOME_METHODS = Set.of(
            "accept-changes.execute",
            "accept-changes.getStatus",
            "accept-changes.prepare",
            "file.list",
            "file.tree",
            "file.read",
            "file.readChunk",
            "file.stat",
            "file.exists",
            "file.write",
            "file.mkdir",
            "file.rename",
            "file.delete",
            "file.getAttachmentInfo",
            "file.placeAttachment",
            "file.attachmentUpload.begin",
            "file.attachmentUpload.chunk",
            "file.attachmentUpload.commit",
            "file.attachmentUpload.abort",
            "git.status",
            "git.changes",
            "git.diffs",
            "git.numstat",
            "git.commits",
            "git.commitDetails",
            "git.showFile",
            "git.showFileChunk",
            "git.branchDiff",
            "git.branchStatus",
            "git.checkMergeConflicts",
            "git.getBranches",
            "git.stage",
            "git.unstage",
            "git.stageHunk",
            "git.unstageHunk",
            "git.discard",
            "git.agentCommit",
            "git.createBranch",
            "git.checkoutBranch",
            "git.renameBranch",
            "git.pull",
            "git.fetch",
            "file-tracking.getChanges",
            "file-tracking.getAgentLocks",
            "file-tracking.loadCommits",
            "file-tracking.stage",
            "file-tracking.unstage",
            "search.inFiles",
            "search.fileNames",
            "search.codebase",
            "host.exec");

    /** Home calls that change the checkout: a debounced home/wip push follows. */
    static final Set<String> HOME_WRITES = Set.of(
            "accept-changes.execute",
            "file.write",
            "file.mkdir",
            "file.rename",
            "file.delete",
            "git.stage",
            "git.unstage",
            "git.stageHunk",
            "git.unstageHunk",
            "git.discard",
            "git.checkoutBranch",
            "git.pull",
            "file.placeAttachment");

    /**
     * {@code homeCall}: the wire method of that name, answered against the
     * home checkout (the workspace row is the home's, the file root is its
     * checkout); one {@code homeCallReply}.
     */
    @SuppressWarnings("unchecked")
    private void homeCall(NodeLink l, Map<String, Object> f) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "homeCallReply");
        reply.put("requestId", f.get("requestId"));
        String method = (String) f.get("method");
        var h = homes.get(String.valueOf(f.get("homeId")));
        if (h == null
                || !h.workspaceId.equals(f.get("workspaceId"))
                || h.checkout == null
                || !leaseHomes.contains(h.agentId)) {
            reply.put("outcome", "err");
            reply.put("error", Map.of("code", (long) RpcException.INVALID_PARAMS, "message", "node-home-unknown: this machine does not hold the home"));
            l.send(reply);
            return;
        }
        if (!HOME_METHODS.contains(method)) {
            reply.put("outcome", "err");
            reply.put(
                    "error",
                    Map.of("code", (long) RpcException.METHOD_NOT_FOUND, "message",
                            "Method not found: " + method));
            l.send(reply);
            return;
        }
        var params = new LinkedHashMap<String, Object>((Map<String, Object>) f.get("params"));
        params.put("workspaceId", h.workspaceId);
        // Point 7: a git root of the home, by its path in the home checkout.
        String[] gitRoot = null;
        if (params.containsKey("gitRootPath")) {
            Object rel = params.remove("gitRootPath");
            if (!(params.get("gitRootId") instanceof String rootId) || rootId.isBlank() || !(rel instanceof String relPath)) {
                reply.put("outcome", "err");
                reply.put("error", Map.of("code", (long) RpcException.INVALID_PARAMS, "message", "invalid params: gitRootPath needs a gitRootId"));
                l.send(reply);
                return;
            }
            Path base = safeReal(h.checkout.toAbsolutePath().normalize());
            Path root = base.resolve(relPath).normalize();
            boolean dotGit = false;
            for (Path part : Path.of(relPath)) {
                dotGit |= part.toString().equals(".git");
            }
            if (Path.of(relPath).isAbsolute()
                    || dotGit
                    || !root.startsWith(base)
                    || !safeReal(root).startsWith(base)) {
                reply.put("outcome", "err");
                reply.put("error", Map.of("code", (long) RpcException.INVALID_PARAMS, "message", "invalid params: gitRootPath is outside the home checkout"));
                l.send(reply);
                return;
            }
            if (!Files.exists(root.resolve(".git"))) {
                reply.put("outcome", "err");
                reply.put(
                        "error",
                        Map.of("code", (long) RpcException.INVALID_PARAMS, "message", "home-root-missing: the home checkout has no git repository at " + (relPath.isEmpty() ? "its root" : relPath),
                                "data", Map.of("code", "home-root-missing")));
                l.send(reply);
                return;
            }
            gitRoot = new String[] {rootId, root.toString()};
        }
        String[] boundRoot = gitRoot;
        String[] identity = identityOf(params.remove("gitIdentity"));
        var cols = new LinkedHashMap<String, Object>();
        cols.put("id", h.workspaceId);
        cols.put("title", "home");
        cols.put("status", "active");
        cols.put("worktree_path", h.checkout.toString());
        cols.put("repository_path", h.checkout.toString());
        cols.put("plain_folder", 0L);
        var row = new WorkspaceRow(cols);
        try {
            var scope = ScopedValue.where(Store.HOME_ROW, row)
                    .where(FileService.CHECKOUT_ROOT, h.checkout.toString())
                    .where(GitCommit.IDENTITY, identity);
            if (boundRoot != null) {
                scope = scope.where(GitService.HOME_GIT_ROOT, boundRoot);
            }
            Object result = scope.call(() -> runtime.router.call(method, params, null));
            if (method.equals("git.agentCommit")) {
                // The commit is pushed before the reply; a failed push still answers, with backupPending.
                boolean pushed = push(h);
                if (!pushed && result instanceof Map<?, ?> m) {
                    var copy = new LinkedHashMap<String, Object>((Map<String, Object>) m);
                    copy.put("backupPending", true);
                    result = copy;
                }
            } else if (method.equals("accept-changes.execute")) {
                if (result instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("success"))) {
                    push(h);
                }
            } else if (HOME_WRITES.contains(method)) {
                scheduleHomePush(h);
            }
            reply.put("outcome", "ok");
            reply.put("result", result);
        } catch (RpcException e) {
            System.getLogger("intentd.homes").log(Level.DEBUG, "home call " + method + " failed", e);
            reply.put("outcome", "err");
            var err = new LinkedHashMap<String, Object>();
            err.put("code", (long) e.code());
            err.put("message", e.getMessage());
            if (e.data() != null) {
                err.put("data", e.data());
            }
            reply.put("error", err);
        } catch (Exception e) {
            reply.put("outcome", "err");
            reply.put(
                    "error",
                    Map.of("code", (long) RpcException.INTERNAL, "message",
                            "internal error: " + e.getMessage()));
        }
        if (NodeLink.encode(reply).length > NodeLink.MAX_FRAME_BYTES) {
            reply.remove("result");
            reply.put("outcome", "err");
            reply.put(
                    "error",
                    Map.of("code", (long) RpcException.INTERNAL, "message", "home-reply-too-large: the result does not fit one link frame",
                            "data", Map.of("code", "home-reply-too-large")));
        }
        l.send(reply);
    }

    /** A {@code GitIdentity} with both members non-empty, or null. */
    static String[] identityOf(Object raw) {
        if (raw instanceof Map<?, ?> m
                && m.get("name") instanceof String n
                && m.get("email") instanceof String e
                && !n.isEmpty()
                && !e.isEmpty()) {
            return new String[] {n, e};
        }
        return null;
    }

    // ---- terminals on the home ----

    /** The machine's PTYs for home terminals. */
    private volatile PtyHost ptys;

    /**
     * Unacknowledged home terminal output kept per terminal (node-link.md
     * "Terminals on the home").
     */
    static final long PTY_UNACKED_MAX_BYTES = 4L * 1024 * 1024;

    /**
     * A home terminal: the local PTY id, the next output seq and the output the
     * backend has not acknowledged, kept for a resend after a bind (at most
     * 4 MiB: past that the PTY's reader waits for acks, so the program blocks
     * instead of losing output).
     */
    static final class HomePty {
        final long ptyId;
        long nextSeq;
        final ArrayDeque<Map<String, Object>> unacked = new ArrayDeque<>();
        final ArrayDeque<Integer> sizes = new ArrayDeque<>();
        long unackedBytes;
        boolean closed;

        HomePty(long ptyId) {
            this.ptyId = ptyId;
        }

        /** {@code ptyAck}: drop every frame up to {@code seq}. */
        synchronized void ack(long seq) {
            while (!unacked.isEmpty() && unacked.peekFirst().get("seq") instanceof Long s && s <= seq) {
                unacked.pollFirst();
                unackedBytes -= sizes.pollFirst();
            }
            notifyAll();
        }

        synchronized void close() {
            closed = true;
            notifyAll();
        }
    }

    /** Home terminals by the orchestrator's terminalId. */
    private final Map<String, HomePty> homePtys = new ConcurrentHashMap<>();

    /** The home of each home terminal. */
    private final Map<String, String> ptyHomes = new ConcurrentHashMap<>();

    /** The agent of each own-checkout agent terminal (nodeProtocol 29, #4645). */
    private final Map<String, String> ptyAgents = new ConcurrentHashMap<>();

    /**
     * {@code homeStop} (reason retired): stop the home's terminals and the
     * agents sharing its checkout, push the home refs once (authorized by the
     * backend's record), remove the checkout and ack.
     */
    private void homeStop(NodeLink l, Map<String, Object> f) {
        String homeId = String.valueOf(f.get("homeId"));
        var ack = new LinkedHashMap<String, Object>();
        ack.put("type", "homeStopAck");
        ack.put("stopId", f.get("stopId"));
        ack.put("workspaceId", f.get("workspaceId"));
        ack.put("homeId", homeId);
        try (var stopGuard = homeStopLocks.lock(homeId, "stop");
             var openGuard = homeOpenLocks.lock(homeId, "stop")) {
            var h = homes.get(homeId);
            if (h != null) {
                for (var e : ptyHomes.entrySet()) {
                    if (e.getValue().equals(homeId)) {
                        var state = homePtys.get(e.getKey());
                        if (state != null) {
                            try {
                                ptys().signal(state.ptyId, "kill");
                            } catch (RuntimeException ignored) {
                                // already ending
                            }
                        }
                    }
                }
                for (var sharer : List.copyOf(agents.values())) {
                    if (sharer.ownerIsHome
                            && homeId.equals(sharer.owner)
                            && sharer.process != null
                            && sharer.process.isAlive()) {
                        sharer.stopping = true;
                        killScript(sharer.process);
                        exited(sharer, sharer.process.isAlive() ? null : sharer.process.exitValue(),
                                null);
                    }
                }
                // The home's script runs end with it.
                String runOwner = homeOwner(h.workspaceId, homeId);
                for (var run : List.copyOf(scripts.values())) {
                    if (run.agentId().equals(runOwner) && scripts.remove(run.key(), run)) {
                        killScript(run.process());
                    }
                }
                if (!"moved".equals(f.get("reason"))) {
                    push(h);
                } else if (f.get("orphanedAt") instanceof String at && at.matches("[A-Za-z0-9_-]{1,64}") && h.checkout != null) {
                    // A moved home pushes its leftover checkout once to home/orphaned/<at>/{head,wip}.
                    try {
                        String head = headOf(h.checkout);
                        String wip;
                        synchronized (h.pushLock) {
                            wip = pushRepoTo(
                                    h.checkout,
                                    Remote.home(h.workspaceId, homeId, null),
                                    h.checkout.getParent().resolve("wip.index"),
                                    Map.of(),
                                    "orphaned/" + at + "/head",
                                    "orphaned/" + at + "/wip");
                        }
                        var orphaned = new LinkedHashMap<String, Object>();
                        if (head != null) {
                            orphaned.put("head", head);
                        }
                        if (wip != null) {
                            orphaned.put("wip", wip);
                        }
                        ack.put("orphaned", orphaned);
                    } catch (IOException e) {
                        // The checkout stays: the next resend tries again.
                        ack.put("outcome", "failed");
                        l.send(ack);
                        return;
                    }
                }
                homes.remove(homeId);
                agentHomes.values().removeIf(homeId::equals);
                if (h.cache != null && h.checkout != null) {
                    try {
                        git(h.cache, "worktree", "remove", "--force", h.checkout.toString());
                    } catch (IOException ignored) {
                        // deleted below
                    }
                }
                if (h.cache != null && run(h.cache, gitEnv(), "git", "rev-parse", "--verify",
                        "-q", "refs/heads/intent/home/" + homeId)
                        != null) {
                    // The home's GitHub branch goes with its checkout (nodeProtocol 23).
                    try {
                        git(h.cache, "branch", "-D", "intent/home/" + homeId);
                    } catch (IOException ignored) {
                        // a stale branch stays in the cache
                    }
                }
                deleteTree(dir.resolve("homes").resolve(homeId));
            }
            leaseHomes.remove(homeId);
            ack.put("outcome", "removed");
            l.send(ack);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private PtyHost ptys() {
        var p = ptys;
        if (p == null) {
            synchronized (this) {
                if (ptys == null) {
                    var shared = PtyHost.shared;
                    ptys = shared != null ? shared : new PtyHost();
                }
                p = ptys;
            }
        }
        return p;
    }

    private static Map<String, Object> ptyExited(String terminalId, Long code, String error) {
        var f = new LinkedHashMap<String, Object>();
        f.put("type", "ptyExited");
        f.put("terminalId", terminalId);
        if (code != null) {
            f.put("exitCode", code);
        }
        if (error != null) {
            f.put("error", error);
        }
        return f;
    }

    /**
     * {@code ptyOpen}: the user's shell (or {@code command}) in the home
     * checkout under this machine's user; each output chunk as a numbered
     * {@code ptyOutput} kept until acknowledged (resent after a bind, at most
     * 4 MiB before the reader waits), the end as {@code ptyExited}.
     */
    @SuppressWarnings("unchecked")
    private void ptyOpen(NodeLink l, Map<String, Object> f) {
        String terminalId = String.valueOf(f.get("terminalId"));
        String workspaceId = String.valueOf(f.get("workspaceId"));
        boolean exec = "exec".equals(f.get("mode"));
        String homeId = f.get("homeId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String agentId = f.get("agentId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        boolean machineTarget = Boolean.TRUE.equals(f.get("machine"));
        int targets = (homeId != null ? 1 : 0)
                + (agentId != null ? 1 : 0)
                + (machineTarget ? 1 : 0);
        if (targets != 1
                || (exec && homeId == null)
                || ((agentId != null || machineTarget) && protocol() < Executor.PTY_TARGETS_PROTOCOL)) {
            l.send(ptyExited(terminalId, null, "node-pty-target-invalid"));
            return;
        }
        Path baseDir;
        String ownerHome = null;
        String ownerAgent = null;
        if (homeId != null) {
            var h = homes.get(homeId);
            if (h == null || !h.workspaceId.equals(workspaceId) || h.checkout == null) {
                l.send(ptyExited(terminalId, null, "node-home-unknown"));
                return;
            }
            baseDir = h.checkout;
            ownerHome = h.agentId;
        } else if (agentId != null) {
            var a = agents.get(agentId);
            if (a == null
                    || !a.workspaceId.equals(workspaceId)
                    || a.checkout == null
                    || !Files.isDirectory(a.checkout)) {
                l.send(ptyExited(terminalId, null, "node-agent-unknown"));
                return;
            }
            baseDir = a.checkout;
            if (a.ownerIsHome && a.owner != null) {
                ownerHome = a.owner;
            } else {
                ownerAgent = a.agentId;
            }
        } else {
            Path userHome = PathUtils.homeDir();
            if (userHome == null || !Files.isDirectory(userHome)) {
                l.send(ptyExited(terminalId, null, "node-pty-start-failed: the machine user has no home directory"));
                return;
            }
            baseDir = userHome;
        }
        Path cwd = baseDir;
        if (f.get("cwd") instanceof String rel && !rel.isEmpty()) {
            Path at = baseDir.resolve(rel).normalize();
            if (Path.of(rel).isAbsolute() || !at.startsWith(baseDir) || !Files.isDirectory(at)) {
                l.send(ptyExited(terminalId, null, "node-pty-invalid-cwd"));
                return;
            }
            cwd = at;
        }
        String command = f.get("command") instanceof String c ? c : null;
        String shell = System.getenv().getOrDefault("SHELL", "/bin/sh");
        var spec = exec || command != null
                ? new Spec(workspaceId, "/bin/sh")
                : new Spec(workspaceId, shell);
        // A home's exec run is a host.exec, anything else a terminal (workload containment).
        spec.workload = exec ? Kind.HOST_EXEC : Kind.TERMINAL;
        if (exec || command != null) {
            spec.args = List.of("-c", exec ? "exec " + command : command);
        } else {
            spec.args = TerminalService.loginArgs(shell);
        }
        spec.cwd = cwd.toString();
        var env = new ArrayList<Entry<String, String>>();
        env.add(Map.entry("TERM", "xterm-256color"));
        if (f.get("env") instanceof List<?> rows) {
            for (Object o : rows) {
                if (o instanceof Map<?, ?> m && m.get("key") instanceof String k && m.get("value") instanceof String v) {
                    env.add(Map.entry(k, v));
                }
            }
        }
        spec.env = env;
        spec.rows = f.get("rows") instanceof Long r ? (int) (long) r : 24;
        spec.cols = f.get("cols") instanceof Long c ? (int) (long) c : 80;
        var pty = ptys();
        long id;
        try {
            id = pty.spawn(spec);
        } catch (RuntimeException e) {
            l.send(ptyExited(terminalId, null, "node-pty-start-failed: " + e.getMessage()));
            return;
        }
        var state = new HomePty(id);
        homePtys.put(terminalId, state);
        if (ownerHome != null) {
            ptyHomes.put(terminalId, ownerHome);
        }
        if (ownerAgent != null) {
            ptyAgents.put(terminalId, ownerAgent);
        }
        // Runs on this PTY's reader: waiting here stops reading the PTY until acks arrive.
        Consumer<Chunk> listener = chunk -> {
            var out = new LinkedHashMap<String, Object>();
            out.put("type", "ptyOutput");
            out.put("terminalId", terminalId);
            int size = chunk.bytes().length;
            synchronized (state) {
                while (!state.closed && !state.unacked.isEmpty() && state.unackedBytes + size > PTY_UNACKED_MAX_BYTES) {
                    try {
                        state.wait(1000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                out.put("seq", state.nextSeq++);
                out.put("data", Base64.getEncoder().encodeToString(chunk.bytes()));
                if (!state.closed) {
                    state.unacked.addLast(out);
                    state.sizes.addLast(size);
                    state.unackedBytes += size;
                }
            }
            var now = link;
            if (now != null) {
                now.send(out);
            }
        };
        var backlog = pty.attach(id, listener);
        if (backlog.bytes().length > 0) {
            listener.accept(backlog);
        }
        Thread.ofVirtual()
                .name("home-pty-" + terminalId)
                .start(
                        () -> {
                            var exit = pty.waitExit(id, PtyHost.OUTPUT_EOF_WAIT, false);
                            // The exit goes out before the terminal is forgotten, so a late ptyAck is not
                            // answered with node-pty-unknown ahead of it.
                            var now = link;
                            if (now != null) {
                                now.send(
                                        ptyExited(
                                                terminalId,
                                                exit != null && exit.observed()
                                                        ? (long) exit.code()
                                                        : null,
                                                null));
                            }
                            homePtys.remove(terminalId);
                            ptyHomes.remove(terminalId);
                            ptyAgents.remove(terminalId);
                            state.close();
                            pty.kill(id);
                        });
    }

    /**
     * {@code ptyInput} / {@code ptyResize} / {@code ptyKill} / {@code ptyAck};
     * an unknown terminal answers node-pty-unknown.
     */
    private void ptyControl(NodeLink l, Map<String, Object> f) {
        String terminalId = String.valueOf(f.get("terminalId"));
        var state = homePtys.get(terminalId);
        if (state == null) {
            l.send(ptyExited(terminalId, null, "node-pty-unknown"));
            return;
        }
        var pty = ptys();
        try {
            switch ((String) f.get("type")) {
                case "ptyInput" -> pty.write(state.ptyId, Base64.getDecoder().decode(String.valueOf(f.get("data"))));
                case "ptyResize" -> pty.resize(state.ptyId, (int) (long) (Long) f.get("rows"),
                        (int) (long) (Long) f.get("cols"));
                case "ptyKill" -> pty.signal(state.ptyId, "kill");
                default -> {
                    if (f.get("seq") instanceof Long seq) {
                        state.ack(seq);
                    }
                }
            }
        } catch (RuntimeException e) {
            // The terminal is ending; its ptyExited follows.
        }
    }

    /**
     * {@code setupRetry}: the setup again in the agent's own kept checkout;
     * {@code started} once {@code setupStarted} is journaled, or {@code refused}.
     */
    @SuppressWarnings("unchecked")
    private void setupRetry(NodeLink l, Map<String, Object> f) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "setupRetryReply");
        reply.put("requestId", f.get("requestId"));
        reply.put("agentId", f.get("agentId"));
        var a = agents.get(String.valueOf(f.get("agentId")));
        if (a == null || a.checkout == null || a.setupResult == null) {
            reply.put("outcome", "refused");
            reply.put("error", "node-setup-retry-not-running: the agent does not run here, or its launch has not settled its setup");
            l.send(reply);
            return;
        }
        if (a.owner != null) {
            reply.put("outcome", "refused");
            reply.put("error", "node-setup-retry-shared: the agent works in another checkout; only its owner runs the setup");
            l.send(reply);
            return;
        }
        if ("running".equals(a.setupResult)) {
            // A retry under way: join it.
            reply.put("outcome", "started");
            reply.put("startedAt", a.setupStartedAt);
            l.send(reply);
            return;
        }
        if (!"failed".equals(a.setupResult)) {
            reply.put("outcome", "refused");
            reply.put("error", "node-setup-retry-not-failed: the checkout's setup is " + a.setupResult);
            l.send(reply);
            return;
        }
        var setup = (Map<String, Object>) f.get("setup");
        Path state = a.checkout.getParent().resolve("setup.state");
        a.setupSeq = 0;
        Thread.ofVirtual()
                .name("setup-retry-" + a.agentId)
                .start(() -> runSetup(a, setup, state,
                        () -> {
                            reply.put("outcome", "started");
                            reply.put("startedAt", a.setupStartedAt);
                            l.send(reply);
                        }));
    }

    /**
     * The agent's own retry waits for the run (SetupRetryOutcome) up to {@code
     * waitMs}.
     */
    Map<String, Object> awaitSetup(String agentId, long waitMs) {
        var a = agents.get(agentId);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0, waitMs));
        while (a != null && "running".equals(a.setupResult) && System.nanoTime() < deadline) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                break;
            }
        }
        var out = new LinkedHashMap<String, Object>();
        if (a == null) {
            out.put("state", "running");
            return out;
        }
        out.put("state",
                "running".equals(a.setupResult)
                        ? "running"
                        : "completed".equals(a.setupResult) ? "completed" : "failed");
        if (!"running".equals(a.setupResult)) {
            if (a.setupExitCode != null) {
                out.put("exitCode", a.setupExitCode);
            }
            if (a.setupError != null) {
                out.put("error", a.setupError);
            }
            if (a.setupFinishedAt != null) {
                out.put("finishedAt", a.setupFinishedAt);
            }
        }
        if (a.setupStartedAt != null) {
            out.put("startedAt", a.setupStartedAt);
        }
        synchronized (a.setupTail) {
            out.put("output", a.setupTail.toString());
        }
        return out;
    }

    /** A debounced home/wip push after a home call that writes. */
    private void scheduleHomePush(Hosted h) {
        long at = System.nanoTime();
        h.writeAt = at;
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(2_000);
            } catch (InterruptedException e) {
                return;
            }
            if (h.writeAt == at) {
                push(h);
            }
        });
    }

    /** {@code homePush}: both home refs now, one answer within 60 s. */
    private void homePush(NodeLink l, Map<String, Object> f) {
        var reply = homeReply(f, "homePushReply");
        var h = homes.get(String.valueOf(f.get("homeId")));
        if (h == null || !h.workspaceId.equals(f.get("workspaceId"))) {
            reply.put("outcome", "failed");
            reply.put("error", "node-home-unknown");
        } else {
            var pushed = CompletableFuture.supplyAsync(() -> push(h),
                    r -> Thread.ofVirtual().start(r));
            boolean ok;
            try {
                ok = pushed.get(FINAL_PUSH_MS, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                ok = false;
            }
            reply.put("outcome", ok ? "pushed" : "failed");
            if (ok) {
                String head = headOf(h.checkout);
                if (head != null) {
                    reply.put("head", head);
                }
                if (h.lastWip != null) {
                    reply.put("wip", h.lastWip);
                }
            } else {
                reply.put("error", "node-push-failed: the home checkout could not be pushed in time");
            }
        }
        l.send(reply);
    }

    // ---- quick actions on the machine (nodeProtocol 18) ----
    static final int QUICK_ACTIONS_PROTOCOL = 18;

    /** A running one-shot: its process once spawned, and whether it was cancelled. */
    private static final class OneShotRun {
        volatile Process process;
        volatile boolean cancelled;
        volatile NodeLink link;
    }

    private final Map<String, OneShotRun> oneShots = new ConcurrentHashMap<>();

    static boolean validOneShot(Map<String, Object> f) {
        if (!Set.of("type", "requestId", "operation", "input", "profileEnv", "timeoutMs").containsAll(f.keySet())
                || !(f.get("requestId") instanceof String)
                || !(f.get("operation") instanceof String op)
                || !(f.get("input") instanceof Map<?, ?> in)
                || !(f.get("timeoutMs") instanceof Number t)
                || t.longValue() <= 0
                || t.doubleValue() != Math.floor(t.doubleValue())) {
            return false;
        }
        if (f.get("profileEnv") != null) {
            if (!(f.get("profileEnv") instanceof Map<?, ?> pe)
                    || !Set.of("providerRef", "fingerprint", "env").equals(pe.keySet())
                    || !(pe.get("providerRef") instanceof String)
                    || !(pe.get("fingerprint") instanceof String)
                    || !(pe.get("env") instanceof List<?> env)) {
                return false;
            }
            for (Object e : env) {
                if (!(e instanceof Map<?, ?> em)
                        || !Set.of("key", "value").equals(em.keySet())
                        || !(em.get("key") instanceof String)
                        || em.get("value") != null && !(em.get("value") instanceof String)) {
                    return false;
                }
            }
        }
        switch (op) {
            case "complete" -> {
                if (!Set.of("providerId", "prompt", "systemPrompt", "model", "effort").containsAll(in.keySet())
                        || !(in.get("providerId") instanceof String)
                        || !(in.get("prompt") instanceof String)
                        || in.get("systemPrompt") != null && !(in.get("systemPrompt") instanceof String)
                        || in.get("model") != null && !(in.get("model") instanceof String)) {
                    return false;
                }
                if (in.get("effort") != null) {
                    if (!(in.get("effort") instanceof Map<?, ?> ef)
                            || !Set.of("requested", "saved").containsAll(ef.keySet())
                            || !(ef.get("saved") instanceof List<?> saved)
                            || !saved.stream().allMatch(String.class::isInstance)
                            || ef.get("requested") != null && !(ef.get("requested") instanceof String)) {
                        return false;
                    }
                }
                return true;
            }
            case "enhance" -> {
                return Set.of("prompt", "mode", "model").containsAll(in.keySet())
                        && in.get("prompt") instanceof String
                        && (in.get("mode") instanceof String mode && (mode.equals("enhance") || mode.equals("layout")))
                        && (in.get("model") == null || in.get("model") instanceof String);
            }
            default -> {
                return false;
            }
        }
    }

    private static Map<String, Object> oneShotReply(String requestId, String outcome, String code,
            String message) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "oneShotReply");
        reply.put("requestId", requestId);
        reply.put("outcome", outcome);
        if (code != null) {
            reply.put("error", Map.of("code", code, "message", message));
        }
        return reply;
    }

    /**
     * {@code oneShot}: this machine's own one-shot route for the provider, no
     * agent, session or journal record; one {@code oneShotReply}.
     */
    private void oneShot(NodeLink l, Map<String, Object> f) {
        String requestId = (String) f.get("requestId");
        @SuppressWarnings("unchecked")
        var in = (Map<String, Object>) f.get("input");
        long timeoutMs = Math.min(((Number) f.get("timeoutMs")).longValue(), CompleteOnce.MAX_TIMEOUT_MS);
        var run = new OneShotRun();
        run.link = l;
        long cap = setting.apply("agents.maxConcurrentAdapters") instanceof Number n ? Math.max(1, n.longValue()) : 4;
        synchronized (oneShots) {
            if (oneShots.size() >= cap) {
                l.send(oneShotReply(requestId, "unavailable", "no-capacity", "this machine is running " + cap + " provider adapters; try again later"));
                return;
            }
            oneShots.put(requestId, run);
        }
        Map<String, Object> reply;
        try {
            reply = runOneShot(requestId, f, in, timeoutMs, run);
        } finally {
            oneShots.remove(requestId);
        }
        if (run.cancelled) {
            reply = oneShotReply(requestId, "cancelled", null, null);
        }
        if (!l.isClosed()) {
            l.send(reply);
        }
    }

    private Map<String, Object> runOneShot(String requestId, Map<String, Object> f, Map<String, Object> in,
            long timeoutMs, OneShotRun run) {
        var service = runtime.service;
        var once = service == null ? null : service.completeOnce;
        if (f.get("operation").equals("enhance")) {
            return oneShotReply(requestId, "unavailable", "cli-missing", "auggie --print is not available on this machine");
        }
        String providerId = (String) in.get("providerId");
        if (once == null || !CompleteOnce.ACP_ONE_SHOT_PROVIDERS.contains(providerId)) {
            return oneShotReply(requestId, "unavailable", "cli-missing", "completeOnce is not supported for the resolved provider: " + providerId);
        }
        if (providerDisabled.test(providerId)) {
            return oneShotReply(requestId, "unavailable", "provider-disabled", "provider \"" + providerId + "\" is not enabled on this machine");
        }
        if (in.get("effort") instanceof Map<?, ?> effort && effort.get("requested") instanceof String requested && !SkillService.rustTrim(requested).isEmpty()) {
            // This port's one-shot route sets no effort; saved values are skipped as unsupported.
            return oneShotReply(requestId, "failed", "effort-unsupported", "invalid params: reasoningEffort " + Json.write(requested) + " is not supported by this machine's one-shot path");
        }
        ProfileEnv profile = null;
        if (f.get("profileEnv") != null) {
            var wire = ProfileEnv.fromNodeWire(f.get("profileEnv"));
            if (wire == null) {
                return oneShotReply(requestId, "failed", "adapter-failed", "the selected provider profile's environment could not be read; no other account was used");
            }
            try {
                profile = wire.forNode(PathUtils.homeDir()).withApiKeyHome(PathUtils.homeDir());
            } catch (AccountDirMissing e) {
                return oneShotReply(requestId, "failed", "adapter-failed", e.getMessage());
            }
        }
        try {
            String text = once.machineRun(
                    providerId,
                    (String) in.get("model"),
                    (String) in.get("prompt"),
                    (String) in.get("systemPrompt"),
                    timeoutMs,
                    p -> {
                        run.process = p;
                        if (run.cancelled) {
                            p.destroyForcibly();
                        }
                    },
                    profile);
            var reply = oneShotReply(requestId, "ok", null, null);
            reply.put("text", text);
            return reply;
        } catch (Unavailable u) {
            return oneShotReply(requestId, "unavailable", "cli-missing", u.getMessage());
        } catch (OneShotFailure e) {
            if ("timeout".equals(e.kind)) {
                return oneShotReply(requestId, "failed", "timeout", "timed out after " + timeoutMs + "ms");
            }
            return oneShotReply(requestId, "failed", "adapter-failed", String.valueOf(e.getMessage()));
        } catch (RuntimeException e) {
            return oneShotReply(requestId, "failed", "adapter-failed", String.valueOf(e.getMessage()));
        }
    }

    /**
     * {@code oneShotCancel}: ends the run, which answers cancelled; unknown ids
     * are ignored.
     */
    private void cancelOneShot(String requestId) {
        var run = oneShots.get(requestId);
        if (run != null) {
            run.cancelled = true;
            var p = run.process;
            if (p != null) {
                p.destroyForcibly();
            }
        }
    }

    // ---- checkout files (nodeProtocol 16) ----
    static final int CHECKOUT_FILES_PROTOCOL = 16;

    /** Snapshots of the agents' checkout files for pulls by other agents. */
    private volatile PieceSource pulls;

    private PieceSource pulls() {
        var p = pulls;
        if (p == null) {
            synchronized (this) {
                if (pulls == null) {
                    Path staging = dir.resolve("pulls");
                    CheckoutTransfer.deleteTree(staging);
                    pulls = new PieceSource(staging);
                }
                p = pulls;
            }
        }
        return p;
    }

    /**
     * {@code checkoutRead}: one piece of an agent's checkout, for an agent on
     * the lease whose checkout exists (a sharer reads its owner's).
     */
    private void checkoutRead(NodeLink l, Map<String, Object> f) {
        String requestId = (String) f.get("requestId");
        String agentId = (String) f.get("agentId");
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "checkoutReadReply");
        reply.put("requestId", requestId);
        reply.put("agentId", agentId);
        try {
            boolean onLease = !ended.contains(agentId) && (leaseAgents.contains(agentId) || launched.contains(agentId));
            var a = agents.get(agentId);
            Path checkout = null;
            if (a != null) {
                checkout = a.owner != null && agents.get(a.owner) != null
                        ? agents.get(a.owner).checkout
                        : a.checkout;
            }
            if (checkout == null) {
                Path own = dir.resolve("agents")
                              .resolve(agentId)
                              .resolve("checkout");
                checkout = Files.isDirectory(own) ? own : null;
            }
            if (!onLease || checkout == null || !Files.isDirectory(checkout)) {
                throw CheckoutTransfer.refused("source-unavailable", "the agent has no checkout on this machine");
            }
            long offset = ((Number) f.get("offset")).longValue();
            long length = ((Number) f.get("length")).longValue();
            var piece = pulls().read(
                    agentId,
                    checkout,
                    new PieceRequest((String) f.get("path"), offset, length,
                            (String) f.get("transferId")));
            reply.put("outcome", "ok");
            reply.put("piece", piece.toMap());
        } catch (RpcException e) {
            reply.put("outcome", "failed");
            reply.put("error", e.getMessage());
        } catch (RuntimeException e) {
            reply.put("outcome", "failed");
            reply.put("error", "file-pull-source-unavailable: the snapshot could not be read");
        }
        l.send(reply);
    }

    static boolean validCheckoutRead(Map<String, Object> f) {
        return Set.of("type", "requestId", "agentId", "path", "transferId", "offset",
                        "length")
                        .containsAll(f.keySet())
                && f.get("requestId") instanceof String
                && f.get("agentId") instanceof String
                && f.get("path") instanceof String
                && (f.get("transferId") == null || f.get("transferId") instanceof String)
                && f.get("offset") instanceof Number off
                && off.doubleValue() == Math.floor(off.doubleValue())
                && off.longValue() >= 0
                && f.get("length") instanceof Number len
                && len.doubleValue() == Math.floor(len.doubleValue())
                && len.longValue() >= 1
                && len.longValue() <= CheckoutTransfer.MAX_PIECE_BYTES;
    }

    /** Each agent's secret values, in memory only (guarded by itself). */
    private final Map<String, TreeMap<String, String>> held = new HashMap<>();

    /** One hosted agent. */
    static final class Hosted {
        final String agentId;
        final String workspaceId;
        volatile Process process;
        volatile AcpConnection conn;
        volatile String sessionId;
        volatile Path checkout;
        volatile boolean turnRunning;
        long cancelSeq;
        volatile boolean stopping;
        volatile String turnId;

        /** The launch's {@code agentFeatures} snapshot, gating its workspace API. */
        volatile Map<?, ?> agentFeatures = Map.of();

        volatile boolean isSubAgent;
        volatile boolean compactToolDescriptions;
        volatile String harnessVersion;
        volatile McpBridge bridge;

        /** The bare repository cache the checkout is a worktree of. */
        volatile Path cache;

        /** The prepared checkout's pins (nodeProtocol 10), parents first. */
        volatile List<Object> pins = List.of();

        volatile long setupSeq;

        /**
         * Whether this launch made the checkout (only then does it report fetch
         * progress).
         */
        volatile boolean checkoutFresh = true;

        volatile Process setupProcess;

        /** The launch's {@code mcpProxies} (nodeProtocol 11) and their listeners. */
        volatile List<Object> mcpProxies = List.of();

        /**
         * nodeProtocol 13: the agent whose checkout this agent works in, or
         * null for its own.
         */
        volatile String owner;

        /**
         * One push of a checkout at a time, whichever agent's turn or stop
         * started it.
         */
        final Object pushLock = new Object();

        /**
         * The skills catalog for the first prompt of the current provider
         * session, or null.
         */
        volatile String skillCatalog;

        /** {@code launch.forge}: remoteUrl and branch (nodeProtocol 15), or null. */
        volatile Map<String, String> forge;

        /**
         * The first turn's notice block (the remote preamble, then the checkout
         * and GitHub branch notes), or null once taken.
         */
        volatile String forgeNote;

        /**
         * {@code launch.newMachine}: the machine name when the last run was
         * elsewhere.
         */
        volatile String newMachine;

        /** {@code launch.resumedFromDisk}: the machine started again from its disk. */
        volatile boolean resumedFromDisk;

        /**
         * #4235: explicit flag on {@code LaunchCommand} to reload a recorded
         * provider session from disk.
         */
        volatile boolean reloadSession;

        /**
         * nodeProtocol 27: whether this live session advertised {@code
         * _session/steering}.
         */
        volatile boolean steerable;

        /**
         * nodeProtocol 26: generation of the live provider connection for
         * background workers.
         */
        volatile String workerConnectionGeneration;

        /**
         * A workspace home (nodeProtocol 19): {@code agentId} is the homeId,
         * the checkout is the workspace's.
         */
        volatile boolean isHome;

        /** A sharing agent's owner is a home ({@code owner} holds the homeId). */
        volatile boolean ownerIsHome;

        /**
         * The last setup run's result, timing and failure (the retry and its
         * outcome).
         */
        volatile String setupResult;

        volatile String setupStartedAt;

        volatile String setupFinishedAt;

        volatile Long setupExitCode;

        /** Launch progress until {@code started} or {@code exited} (#4631). */
        volatile long launchSinceNanos;

        volatile String launchStage;
        volatile long launchStageSinceNanos;
        volatile boolean launchReady;

        void startLaunch(String initialStage) {
            long now = System.nanoTime();
            launchSinceNanos = now;
            launchStage = initialStage;
            launchStageSinceNanos = now;
            launchReady = false;
        }

        void enterStage(String stage) {
            if (!Objects.equals(launchStage, stage)) {
                launchStage = stage;
                launchStageSinceNanos = System.nanoTime();
            }
        }

        void markLaunchReady() {
            launchReady = true;
            launchStage = null;
        }

        volatile String setupError;

        /** The last 4 KiB of the current setup run's output. */
        final StringBuilder setupTail = new StringBuilder();

        /** {@code launch.sessionMeta.new}: the provider session _meta, or null. */
        volatile Map<String, Object> sessionMeta;

        /** {@code launch.gitIdentity}: name and email, or null. */
        volatile String[] gitIdentity;

        /** {@code launch.profileEnv} resolved on this machine, or null. */
        volatile ProfileEnv profile;

        /** A home's last pushed wip commit. */
        volatile String lastWip;

        /** When a home call last wrote (the debounce of its wip push). */
        volatile long writeAt;

        /** {@code launch.forgeFetch.remoteUrl} (nodeProtocol 17), or null. */
        volatile String forgeFetch;

        /**
         * {@code launch.forgeModules} / {@code forgeFetchModules}: the
         * {@code (moduleKey, remoteUrl)} of each submodule on GitHub, for
         * {@link #seedFromForge}.
         */
        volatile List<String[]> forgeSeedModules = List.of();

        /**
         * {@code launch.warm}: the repository's warm script and refresh hours,
         * or null.
         */
        volatile Warm warm;

        /** The agent's own forge helper socket and its path. */
        volatile Closeable forgeSocket;

        volatile Path forgeSocketPath;

        final List<McpBridge> proxyBridges = new CopyOnWriteArrayList<>();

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
        NodeGit.serveHelpers(gitSocket, url -> git, this::forgeCredential);
        try {
            seq = Math.max(seq, Long.parseLong(Files.readString(dir.resolve("journal.seq"))
                    .strip()));
        } catch (IOException | NumberFormatException ignored) {
            // No saved seq yet.
        }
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

    // ---- file and git events of a home (nodeProtocol 19) -------------------------------------------------

    static final Set<String> HOME_EVENT_TYPES = Set.of("file:changed", "file:created", "file:deleted", "git:commit", "git:pull", "changes:git-status");
    static final int HOME_EVENTS_MAX = 256;

    /** Events waiting per homeId (oldest first). */
    private final Map<String, ArrayDeque<Map<String, Object>>> homeEvents = new ConcurrentHashMap<>();

    /** The last git status signature sent per homeId (cleared at each bind). */
    private final Map<String, String> homeStatus = new ConcurrentHashMap<>();

    private volatile boolean homeEventsStarted;

    /**
     * Relay the home's events: the machine's own events for a home's workspace
     * (home calls give git:commit, git:pull and changes:git-status), and a
     * changes:git-status when the home checkout's git status changes (polled;
     * this port has no file watcher). At most one homeEvents per home every 250
     * ms.
     */
    private void startHomeEvents() {
        synchronized (this) {
            if (homeEventsStarted || runtime == null || runtime.events == null) {
                return;
            }
            homeEventsStarted = true;
        }
        runtime.events.listen(event -> {
            if (!(event.get("type") instanceof String type) || !HOME_EVENT_TYPES.contains(type) || event.get("sessionId") != null) {
                // Agent session events travel as they do for any remote agent.
                return;
            }
            for (var h : homes.values()) {
                if (h.workspaceId.equals(event.get("workspaceId")) && h.checkout != null) {
                    var e = new LinkedHashMap<String, Object>();
                    e.put("type", type);
                    e.put("data", event.get("data"));
                    homeEvents.computeIfAbsent(h.agentId, k -> new ArrayDeque<>()).add(e);
                }
            }
        });
        Thread.ofVirtual()
                .name("home-events")
                .start(() -> {
                    long tick = 0;
                    while (true) {
                        try {
                            Thread.sleep(250);
                        } catch (InterruptedException e) {
                            return;
                        }
                        tick++;
                        for (var h : List.copyOf(homes.values())) {
                            if (h.checkout == null) {
                                continue;
                            }
                            if (tick % 8 == 0 || !homeStatus.containsKey(h.agentId)) {
                                pollHomeStatus(h);
                            }
                            flushHomeEvents(h);
                        }
                        homeEvents.keySet().removeIf(id -> !homes.containsKey(id));
                    }
                });
    }

    private void pollHomeStatus(Hosted h) {
        try {
            String sig = run(h.checkout, gitEnv(), "git", "status", "--porcelain=v2",
                    "--branch");
            if (sig == null || sig.equals(homeStatus.get(h.agentId))) {
                return;
            }
            homeStatus.put(h.agentId, sig);
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", h.workspaceId);
            Map<String, Object> st;
            try {
                st = GitStatus.toWire(GitStatus.status(h.checkout));
            } catch (RpcException e) {
                st = GitStatus.emptyWire();
            }
            data.put("status", st);
            var e = new LinkedHashMap<String, Object>();
            e.put("type", "changes:git-status");
            e.put("data", data);
            homeEvents.computeIfAbsent(h.agentId, k -> new ArrayDeque<>()).add(e);
        } catch (RuntimeException e) {
            // The next poll tries again.
        }
    }

    private void flushHomeEvents(Hosted h) {
        var q = homeEvents.get(h.agentId);
        var l = link;
        if (q == null || q.isEmpty()) {
            return;
        }
        if (l == null || l.isClosed() || protocol() < HOMES_PROTOCOL) {
            // Events that arrive while no link is bound are dropped.
            q.clear();
            return;
        }
        var drained = new ArrayList<Map<String, Object>>();
        synchronized (q) {
            while (!q.isEmpty()) {
                drained.add(q.poll());
            }
        }
        // Within one frame only the latest changes:git-status.
        Map<String, Object> status = null;
        var files = new ArrayList<Map<String, Object>>();
        var others = new ArrayList<Map<String, Object>>();
        for (var e : drained) {
            String type = (String) e.get("type");
            if (type.equals("changes:git-status")) {
                status = e;
            } else if (type.startsWith("file:")) {
                files.add(e);
            } else {
                others.add(e);
            }
        }
        var out = new ArrayList<Map<String, Object>>(others);
        int room = HOME_EVENTS_MAX
                - out.size()
                - (status == null ? 0 : 1);
        if (files.size() > room) {
            // As the watcher's own burst summary.
            int creates = 0;
            int deletes = 0;
            int modifies = 0;
            for (var f : files) {
                switch ((String) f.get("type")) {
                    case "file:created" -> creates++;
                    case "file:deleted" -> deletes++;
                    default -> modifies++;
                }
            }
            var data = new LinkedHashMap<String, Object>();
            data.put("path", ".");
            data.put("relativePath", ".");
            data.put("action", "modify");
            data.put("burst", true);
            data.put("affectedCount", (long) files.size());
            data.put("creates", (long) creates);
            data.put("deletes", (long) deletes);
            data.put("modifies", (long) modifies);
            out.add(new LinkedHashMap<>(Map.of("type", "file:changed", "data", data)));
        } else {
            out.addAll(files);
        }
        if (status != null) {
            out.add(status);
        }
        while (out.size() > HOME_EVENTS_MAX) {
            out.removeFirst();
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "homeEvents");
        frame.put("workspaceId", h.workspaceId);
        frame.put("homeId", h.agentId);
        frame.put("events", out);
        l.send(frame);
    }

    // ---- journal -----------------------------------------------------------------------------------

    /** Appends and fsyncs a record, then sends it on the live link. */
    synchronized void journal(Hosted agent, String turnId, Map<String, Object> body) {
        var record = new LinkedHashMap<String, Object>();
        record.put("type", "journal");
        record.put("seq", Long.toString(++seq));
        record.put(agent.isHome ? "homeId" : "agentId", agent.agentId);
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
            // The journal is truncated on acks, so the last seq is kept beside it: after a restart the
            // numbering continues and the backend does not drop new records as already ingested.
            Path seqTmp = dir.resolve("journal.seq.tmp");
            Files.writeString(seqTmp, Long.toString(seq));
            Files.move(seqTmp, dir.resolve("journal.seq"), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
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
    /**
     * Before any frame of a new link: a different or missing {@code
     * headSession} (the backend restarted, or an older one) drops every secret
     * this credential holds; the hello's lease agents may receive secrets.
     */
    void adoptHead(Object session, Object lease, int protocol) {
        String s = session instanceof String x ? x : null;
        if (protocol < FORGE_TOKEN_PROTOCOL) {
            forgeToken = null;
        }
        if (protocol < Executor.GITLAB_FORGE_PROTOCOL) {
            gitlabForgeRoot = null;
            gitlabForgeToken = null;
        }
        synchronized (held) {
            if (s == null || !s.equals(headSession)) {
                held.clear();
                forgeToken = null;
                gitlabForgeRoot = null;
                gitlabForgeToken = null;
            }
            headSession = s;
        }
        leaseAgents.clear();
        if (lease instanceof List<?> ids) {
            for (Object id : ids) {
                if (id instanceof String agentId) {
                    leaseAgents.add(agentId);
                }
            }
        }
    }

    /** The credential became inactive: every secret goes. */
    void dropSecrets() {
        forgeToken = null;
        gitlabForgeRoot = null;
        gitlabForgeToken = null;
        synchronized (held) {
            held.clear();
        }
    }

    /**
     * {@code agentId} ended here for good: its secrets go, and no new one is
     * taken.
     */
    private void endSecrets(String agentId) {
        ended.add(agentId);
        var p = pulls;
        if (p != null) {
            p.forget(agentId);
        }
        synchronized (held) {
            held.remove(agentId);
        }
    }

    /**
     * The held forge token for {@code host}, or null (the helper socket's
     * answer). Supports {@code github.com} and (nodeProtocol 24) an exact
     * match against the held GitLab instance root.
     */
    String forgeCredential(String host) {
        if (host == null) {
            return null;
        }
        if ("github.com".equalsIgnoreCase(host)) {
            return forgeToken;
        }
        String root = gitlabForgeRoot;
        if (root != null && root.equalsIgnoreCase(host)) {
            return gitlabForgeToken;
        }
        return null;
    }

    /**
     * nodeProtocol 24: whether {@code root} is a valid GitLab instance root
     * ({@code gitlab.com} or {@code host[:port][/path]}), not {@code github.com}.
     */
    static boolean gitlabRootValid(String root) {
        if (root == null
                || root.isEmpty()
                || root.length() > 2048
                || root.equalsIgnoreCase("github.com")) {
            return false;
        }
        if (root.contains("://") || root.startsWith("/") || root.endsWith("/")) {
            return false;
        }
        for (int i = 0; i < root.length(); i++) {
            char c = root.charAt(i);
            if (Character.isWhitespace(c) || Character.isISOControl(c) || "@?#%\\".indexOf(c) >= 0) {
                return false;
            }
        }
        String[] parts = root.split("/", -1);
        String authority = parts[0];
        if (authority.isEmpty()) {
            return false;
        }
        int colon = authority.lastIndexOf(':');
        if (colon >= 0 && !authority.endsWith("]")) {
            String portStr = authority.substring(colon + 1);
            try {
                int port = Integer.parseInt(portStr);
                if (port < 1 || port > 65535) {
                    return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
            if (colon == 0) {
                return false;
            }
        }
        for (int i = 1; i < parts.length; i++) {
            if (parts[i].isEmpty() || ".".equals(parts[i]) || "..".equals(parts[i])) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a git credential request's {@code host} and optional {@code path}
     * belong to the exact GitLab instance {@code gitlabRoot}.
     */
    static boolean gitlabRootMatches(String gitlabRoot, String host, String path) {
        if (!gitlabRootValid(gitlabRoot) || host == null || host.isEmpty()) {
            return false;
        }
        int slash = gitlabRoot.indexOf('/');
        String rootAuth = slash < 0 ? gitlabRoot : gitlabRoot.substring(0, slash);
        String rootPath = slash < 0 ? "" : gitlabRoot.substring(slash + 1);
        if (!host.equalsIgnoreCase(rootAuth)) {
            return false;
        }
        if (rootPath.isEmpty()) {
            return true;
        }
        if (path == null) {
            return false;
        }
        String cleanPath = path.startsWith("/") ? path.substring(1) : path;
        return cleanPath.equals(rootPath) || cleanPath.startsWith(rootPath + "/");
    }

    /**
     * {@code forgeToken}: hold the backend's token, or drop it on null; the
     * reply never carries a value. Null for a malformed frame.
     */
    Map<String, Object> forgeFrame(Map<String, Object> f) {
        if (!Set.of("type", "requestId", "host", "token").containsAll(f.keySet())
                || !f.containsKey("token")
                || !(f.get("requestId") instanceof String requestId)
                || !(f.get("host") instanceof String host)
                || f.get("token") != null && !(f.get("token") instanceof String)) {
            return null;
        }
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "forgeTokenReply");
        reply.put("requestId", requestId);
        String token = (String) f.get("token");
        if (token != null && !usableForgeToken(token)) {
            reply.put("outcome", "failed");
            reply.put("error", FORGE_TOKEN_INVALID);
            return reply;
        }
        if (host.equals("github.com")) {
            forgeToken = token;
            reply.put("outcome", "ok");
            return reply;
        }
        if (protocol() >= Executor.GITLAB_FORGE_PROTOCOL && gitlabRootValid(host)) {
            if (token == null) {
                if (host.equalsIgnoreCase(gitlabForgeRoot)) {
                    gitlabForgeRoot = null;
                    gitlabForgeToken = null;
                }
            } else {
                gitlabForgeRoot = host.toLowerCase(Locale.ROOT);
                gitlabForgeToken = token;
            }
            reply.put("outcome", "ok");
            return reply;
        }
        reply.put("outcome", "failed");
        reply.put("error", FORGE_TOKEN_INVALID);
        return reply;
    }

    static boolean usableForgeToken(String token) {
        return !token.isEmpty() && token.getBytes(StandardCharsets.UTF_8).length <= SecretRequests.MAX_VALUE_BYTES && token.codePoints().noneMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c) || Character.isSpaceChar(c));
    }

    /** One of the agent's held values, or null. */
    String heldSecret(String agentId, String name) {
        synchronized (held) {
            var m = held.get(agentId);
            return m == null ? null : m.get(name);
        }
    }

    /**
     * The one {@code secretReply} of a secret frame, or null for a malformed
     * frame (its content is never echoed).
     */
    Map<String, Object> secretFrame(Map<String, Object> f) {
        String type = (String) f.get("type");
        var allowed = switch (type) {
            case "secretPut" -> Set.of("type", "requestId", "agentId", "name", "value");
            case "secretForget" -> Set.of("type", "requestId", "agentId", "name");
            default -> Set.of("type", "requestId", "agentId");
        };
        if (!allowed.containsAll(f.keySet())
                || !(f.get("requestId") instanceof String requestId)
                || !(f.get("agentId") instanceof String agentId)
                || type.equals("secretPut") && (!(f.get("name") instanceof String) || !(f.get("value") instanceof String))
                || type.equals("secretForget") && f.get("name") != null && !(f.get("name") instanceof String)) {
            return null;
        }
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "secretReply");
        reply.put("requestId", requestId);
        reply.put("agentId", agentId);
        reply.put("outcome", "ok");
        boolean onLease = !ended.contains(agentId) && (leaseAgents.contains(agentId) || launched.contains(agentId));
        synchronized (held) {
            switch (type) {
                case "secretPut" -> {
                    String name = (String) f.get("name");
                    String value = (String) f.get("value");
                    if (!onLease) {
                        reply.put("outcome", "failed");
                        reply.put("error", SECRET_AGENT_NOT_ON_LEASE);
                    } else if (!validSecret(name, value)) {
                        reply.put("outcome", "failed");
                        reply.put("error", SECRET_INVALID_PARAMS);
                    } else {
                        held.computeIfAbsent(agentId, k -> new TreeMap<>()).put(name, value);
                    }
                }
                case "secretForget" -> {
                    var m = held.get(agentId);
                    boolean forgotten;
                    if (f.get("name") instanceof String name) {
                        forgotten = m != null && m.remove(name) != null;
                        if (m != null && m.isEmpty()) {
                            held.remove(agentId);
                        }
                    } else {
                        forgotten = m != null && !m.isEmpty();
                        held.remove(agentId);
                    }
                    reply.put("forgotten", forgotten);
                }
                default -> {
                    var m = held.get(agentId);
                    reply.put("names",
                            m == null ? List.of() : List.copyOf(m.keySet()));
                }
            }
        }
        return reply;
    }

    private static boolean validSecret(String name, String value) {
        try {
            SecretRequests.validateName(name);
        } catch (RuntimeException e) {
            return false;
        }
        int bytes = value.getBytes(StandardCharsets.UTF_8).length;
        return bytes >= 1 && bytes <= SecretRequests.MAX_VALUE_BYTES;
    }

    synchronized void attach(NodeLink l, long ackedSeq) {
        link = l;
        // After each bind every open home sends a fresh changes:git-status (node-link.md "File and git events of a home").
        homeStatus.clear();
        startHomeEvents();
        // A backend that acknowledged more than this machine remembers (a lost journal) still gets new seqs.
        seq = Math.max(seq, ackedSeq);
        ack(ackedSeq);
        for (var r : pending) {
            l.send(r);
        }
        // Home terminal output the backend has not acknowledged, in order (it drops a seq it already has).
        for (var t : homePtys.values()) {
            synchronized (t) {
                for (var frame : t.unacked) {
                    l.send(frame);
                }
            }
        }
        var done = new LinkedHashMap<String, Object>();
        done.put("type", "replayComplete");
        done.put("throughSeq", Long.toString(seq));
        l.send(done);
    }

    void detach(NodeLink l) {
        // A one-shot of a lost link is reaped; its reply has nowhere to go.
        for (var run : oneShots.values()) {
            if (run.link == l) {
                run.cancelled = true;
                var p = run.process;
                if (p != null) {
                    p.destroyForcibly();
                }
            }
        }
        synchronized (this) {
            if (link == l) {
                link = null;
            }
        }
        stopScripts(l);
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
        Duration left = WorkspaceMcpServer.remainingBudget();
        return forward(agentId, method, args, Math.max(1000, (left != null ? left : WorkspaceMcpServer.defaultTimeout()).toMillis()));
    }

    /** {@link #forward(String, String, Object)} with an explicit link budget. */
    Object forward(String agentId, String method, Object args,
                   long timeoutMs) {
        NodeLink l = link;
        if (l == null) {
            throw new HostError("node-link-unavailable: head is not connected to this node; try again shortly");
        }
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
            case "skills" -> {
                if (l.protocol < SKILLS_PROTOCOL || !(frame.get("queryId") instanceof String queryId) || frame.size() != 2) {
                    return false;
                }
                // Before an agent's first start only user skills exist (no checkout yet).
                var reply = new LinkedHashMap<String, Object>();
                reply.put("type", "skillsReply");
                reply.put("queryId", queryId);
                reply.put("skills", skillRows(SkillService.discoverSync(null, null)));
                l.send(reply);
            }
            case "cancel" -> {
                var a = agents.get(String.valueOf(frame.get("agentId")));
                if (a != null) {
                    synchronized (a) {
                        a.cancelSeq++;
                    }
                    if (a.conn != null && a.sessionId != null) {
                        AcpSession.cancel(a.conn, a.sessionId);
                    }
                }
            }
            case "stop" -> stop(l, frame);
            case "homeOpen" -> {
                if (l.protocol < HOMES_PROTOCOL || !validHomeOpen(frame)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("home-open")
                        .start(() -> homeOpen(l, frame));
            }
            case "homeStop" -> {
                if (l.protocol < HOMES_PROTOCOL || !(frame.get("stopId") instanceof String) || !(frame.get("homeId") instanceof String)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("home-stop")
                        .start(() -> homeStop(l, frame));
            }
            case "ptyOpen" -> {
                if (l.protocol < HOMES_PROTOCOL || !(frame.get("terminalId") instanceof String) || !(frame.get("homeId") instanceof String)) {
                    return false;
                }
                // Synchronous: input that follows on the control lane finds the terminal.
                ptyOpen(l, frame);
            }
            case "ptyInput", "ptyResize", "ptyKill", "ptyAck" -> {
                if (l.protocol < HOMES_PROTOCOL || !(frame.get("terminalId") instanceof String)) {
                    return false;
                }
                ptyControl(l, frame);
            }
            case "setupRetry" -> {
                if (l.protocol < 22 || !Set.of("type", "requestId", "agentId", "setup").equals(frame.keySet()) || !(frame.get("setup") instanceof Map<?, ?>)) {
                    return false;
                }
                setupRetry(l, frame);
            }
            case "homeCall" -> {
                if (l.protocol < HOMES_PROTOCOL
                        || !Set.of("type", "requestId", "workspaceId", "homeId", "method", "params",
                                "timeoutMs")
                                .containsAll(frame.keySet())
                        || !(frame.get("requestId") instanceof String)
                        || !(frame.get("method") instanceof String)
                        || !(frame.get("params") instanceof Map<?, ?>)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("home-call")
                        .start(() -> homeCall(l, frame));
            }
            case "homeCallCancel" -> {
                if (l.protocol < HOMES_PROTOCOL) {
                    return false;
                }
                // A home call runs to its end; its late answer is dropped by the backend.
            }
            case "homePush" -> {
                if (l.protocol < HOMES_PROTOCOL || !Set.of("type", "requestId", "workspaceId", "homeId").equals(frame.keySet())) {
                    return false;
                }
                Thread.ofVirtual().start(() -> homePush(l, frame));
            }
            case "oneShot" -> {
                if (l.protocol < QUICK_ACTIONS_PROTOCOL || !validOneShot(frame)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("one-shot")
                        .start(() -> oneShot(l, frame));
            }
            case "oneShotCancel" -> {
                if (l.protocol < QUICK_ACTIONS_PROTOCOL || frame.size() != 2 || !(frame.get("requestId") instanceof String requestId)) {
                    return false;
                }
                cancelOneShot(requestId);
            }
            case "checkoutRead" -> {
                if (l.protocol < CHECKOUT_FILES_PROTOCOL || !validCheckoutRead(frame)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("checkout-read")
                        .start(() -> checkoutRead(l, frame));
            }
            case "forgeToken" -> {
                if (l.protocol < FORGE_TOKEN_PROTOCOL) {
                    return false;
                }
                var reply = forgeFrame(frame);
                if (reply == null) {
                    l.close(1008, "node-link-frame-invalid");
                } else {
                    l.send(reply);
                }
            }
            case "secretPut", "secretForget", "secretList" -> {
                if (l.protocol < SECRETS_PROTOCOL) {
                    return false;
                }
                var reply = secretFrame(frame);
                if (reply == null) {
                    l.close(1008, "node-link-frame-invalid");
                } else {
                    l.send(reply);
                }
            }
            case "ack" -> ack(Executor.counter(frame.get("seq")));
            case "response" -> response(frame);
            case "pushWip" -> {
                if (l.protocol < SUB_AGENT_CHECKOUT_PROTOCOL || !(frame.get("requestId") instanceof String requestId) || !(frame.get("agentId") instanceof String target)) {
                    return false;
                }
                Thread.ofVirtual().start(
                        () -> {
                            var reply = new LinkedHashMap<String, Object>();
                            reply.put("type", "pushWipReply");
                            reply.put("requestId", requestId);
                            reply.put("agentId", target);
                            var hosted = agents.get(target);
                            if (hosted == null || hosted.checkout == null) {
                                reply.put("outcome", "skipped");
                            } else {
                                var pushed = CompletableFuture.supplyAsync(() -> push(hosted),
                                        r -> Thread.ofVirtual().start(r));
                                boolean ok;
                                try {
                                    ok = pushed.get(FINAL_PUSH_MS, TimeUnit.MILLISECONDS);
                                } catch (Exception e) {
                                    ok = false;
                                }
                                reply.put("outcome", ok ? "pushed" : "failed");
                                if (!ok) {
                                    reply.put("error", "node-push-failed: the checkout could not be pushed in time");
                                }
                            }
                            l.send(reply);
                        });
            }
            case "scriptStart" -> {
                if (l.protocol < RemoteRouting.SCRIPT_PROTOCOL) {
                    return false;
                }
                scriptStart(l, frame);
            }
            case "scriptStop" -> {
                if (l.protocol < RemoteRouting.SCRIPT_PROTOCOL) {
                    return false;
                }
                scriptStop(l, frame);
            }
            case "nodeInvite" -> {
                if (l.protocol < Executor.NODE_INVITE_PROTOCOL || !(frame.get("requestId") instanceof String requestId)) {
                    return false;
                }
                String label = frame.get("label") instanceof String s ? s : null;
                var creator = nodeInviteCreator;
                Thread.ofVirtual()
                        .name("node-invite-" + requestId)
                        .start(() -> {
                            Map<String, Object> reply;
                            if (creator == null) {
                                reply = new LinkedHashMap<>();
                                reply.put("type", "nodeInviteReply");
                                reply.put("requestId", requestId);
                                reply.put("outcome", "refused");
                                reply.put("error", "node-invite-failed");
                            } else {
                                reply = creator.apply(requestId, label);
                            }
                            l.send(reply);
                        });
            }
            case "workerStop" -> {
                if (l.protocol < Executor.AGENT_WORKERS_PROTOCOL
                        || !(frame.get("requestId") instanceof String requestId)
                        || !(frame.get("agentId") instanceof String target)
                        || !(frame.get("connectionGeneration") instanceof String gen)
                        || !(frame.get("sessionId") instanceof String sid)
                        || !(frame.get("asyncTaskId") instanceof String taskId)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("worker-stop-" + target)
                        .start(
                                () -> {
                                    var reply = new LinkedHashMap<String, Object>();
                                    reply.put("type", "workerStopReply");
                                    reply.put("requestId", requestId);
                                    var hosted = agents.get(target);
                                    if (hosted == null
                                            || hosted.conn == null
                                            || hosted.sessionId == null
                                            || !hosted.sessionId.equals(sid)
                                            || (hosted.workerConnectionGeneration != null && !hosted.workerConnectionGeneration.equals(gen))) {
                                        reply.put("stopped", false);
                                        reply.put("error", "worker session no longer active");
                                        l.send(reply);
                                        return;
                                    }
                                    try {
                                        var params = new LinkedHashMap<String, Object>();
                                        params.put("sessionId", sid);
                                        params.put("asyncTaskId", taskId);
                                        hosted.conn.request(AgentWorkers.STOP_METHOD, params);
                                        reply.put("stopped", true);
                                    } catch (Exception e) {
                                        reply.put("stopped", false);
                                        reply.put("error", e.getMessage() != null ? e.getMessage() : "worker stop failed");
                                    }
                                    l.send(reply);
                                });
            }
            case "steer" -> {
                if (l.protocol < Executor.STEERING_PROTOCOL
                        || !(frame.get("requestId") instanceof String requestId)
                        || !(frame.get("agentId") instanceof String target)
                        || !(frame.get("prompt") instanceof List<?> prompt)) {
                    return false;
                }
                Thread.ofVirtual()
                        .name("remote-steer-" + target)
                        .start(() -> {
                            // nodeProtocol 28: cache steer replies by requestId so a resent steer never injects twice.
                            if (l.protocol >= Executor.STEER_RESEND_PROTOCOL) {
                                var created = new CompletableFuture<Map<String, Object>>();
                                var existing = steerReplies.putIfAbsent(requestId, created);
                                if (existing != null) {
                                    try {
                                        l.send(existing.get(20, TimeUnit.SECONDS));
                                    } catch (Exception ignored) {
                                        // Original steer timed out or interrupted.
                                    }
                                    return;
                                }
                                if (steerReplies.size() > 256) {
                                    steerReplies.keySet()
                                                .stream()
                                                .limit(64)
                                                .forEach(steerReplies::remove);
                                }
                                var reply = executeSteer(requestId, target, prompt);
                                created.complete(reply);
                                l.send(reply);
                                return;
                            }
                            l.send(executeSteer(requestId, target, prompt));
                        });
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    private final Map<String, CompletableFuture<Map<String, Object>>> steerReplies = new ConcurrentHashMap<>();

    private Map<String, Object> executeSteer(String requestId, String target, List<?> prompt) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "steerReply");
        reply.put("requestId", requestId);
        var hosted = agents.get(target);
        if (hosted == null
                || hosted.conn == null
                || hosted.sessionId == null
                || !hosted.steerable) {
            reply.put("injected", false);
            reply.put("error", "agent is not steerable");
            return reply;
        }
        try {
            var params = new LinkedHashMap<String, Object>();
            params.put("sessionId", hosted.sessionId);
            params.put("prompt", prompt);
            params.put("_meta", Map.of("steering", Map.of("idleBehavior", "promptRequired")));
            var res = hosted.conn.request(AgentRuntime.STEERING_METHOD, params);
            boolean injected = res instanceof Map<?, ?> rm && ("injected".equals(rm.get("outcome")) || Boolean.TRUE.equals(rm.get("injected")));
            reply.put("injected", injected);
            if (!injected) {
                reply.put("error", "steering was not injected");
            }
        } catch (Exception e) {
            reply.put("injected", false);
            reply.put("error", e.getMessage() != null ? e.getMessage() : "steer failed");
        }
        return reply;
    }

    private static Map<String, Object> body(String kind) {
        var b = new LinkedHashMap<String, Object>();
        b.put("kind", kind);
        return b;
    }

    /** The shared registry's key of this binding's agent ({@code Scoped::key}). */
    private String admissionKey(String agentId) {
        return "executor:" + credentialId + ":" + agentId;
    }

    private void exited(Hosted a, Integer exitCode, String error) {
        a.markLaunchReady();
        if (runtime != null && agents.get(a.agentId) == a) {
            runtime.releaseRemote(admissionKey(a.agentId));
        }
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
        launched.add(agentId);
        var old = agents.get(agentId);
        if (old != null && old.process != null && old.process.isAlive()) {
            // The relaunch replaces it: its exit is not this launch's exit.
            old.stopping = true;
            old.process.destroyForcibly();
        }
        Map<String, Object> prepared = null;
        String preparedError = null;
        if (f.containsKey("checkout")) {
            if (protocol() < PREPARED_CHECKOUT_PROTOCOL) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            prepared = preparedCheckout(f.get("checkout"));
            preparedError = pinPathError(prepared);
        }
        List<Object> proxies = List.of();
        if (f.containsKey("mcpProxies")) {
            if (protocol() < MCP_PROXY_PROTOCOL || !(f.get("mcpProxies") instanceof List<?> list)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            for (Object o : list) {
                if (!(o instanceof Map<?, ?> m)
                        || m.size() != 2
                        || !(m.get("name") instanceof String n)
                        || n.isEmpty()
                        || !(m.get("serverId") instanceof String sid)
                        || sid.isEmpty()) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
            }
            proxies = new ArrayList<>(list);
        }
        Map<String, String> forge = null;
        if (f.containsKey("forge")) {
            if (protocol() < FORGE_TOKEN_PROTOCOL
                    || !(f.get("forge") instanceof Map<?, ?> fm)
                    || !(fm.get("remoteUrl") instanceof String remoteUrl)
                    || !(fm.get("branch") instanceof String branch)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            if (fm.containsKey("gitlab")) {
                if (protocol() < Executor.GITLAB_FORGE_PROTOCOL
                        || fm.size() != 3
                        || !(fm.get("gitlab") instanceof String glRoot)
                        || !gitlabRootValid(glRoot)) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
                forge = Map.of("remoteUrl", remoteUrl, "branch", branch, "gitlab",
                        glRoot.toLowerCase(Locale.ROOT));
            } else {
                if (fm.size() != 2) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
                forge = Map.of("remoteUrl", remoteUrl, "branch", branch);
            }
        }
        String forgeFetch = null;
        if (f.containsKey("forgeFetch")) {
            if (protocol() < SUB_AGENT_FETCH_PROTOCOL
                    || !(f.get("forgeFetch") instanceof Map<?, ?> ff)
                    || ff.size() != 1
                    || !(ff.get("remoteUrl") instanceof String fetchUrl)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            forgeFetch = fetchUrl;
        }
        Warm warm = null;
        if (f.get("warm") != null) {
            // Needs no protocol: an older machine ignores it. The body is closed.
            if (!(f.get("warm") instanceof Map<?, ?> wm)
                    || wm.size() != 2
                    || !(wm.get("script") instanceof String script)
                    || !(wm.get("refreshHours") instanceof Number hours)
                    || hours.longValue() < 0
                    || hours.longValue() > 0xFFFF_FFFFL
                    || hours.doubleValue() != hours.longValue()) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            warm = new Warm(script, hours.longValue());
        }
        var a = new Hosted(agentId, ws);
        a.mcpProxies = proxies;
        a.warm = warm;
        a.agentFeatures = f.get("agentFeatures") instanceof Map<?, ?> af ? af : Map.of();
        a.isSubAgent = Boolean.TRUE.equals(f.get("isSubAgent"));
        a.compactToolDescriptions = Boolean.TRUE.equals(f.get("compactToolDescriptions"));
        a.harnessVersion = f.get("harnessVersion") instanceof String hv ? hv : null;
        a.gitIdentity = identityOf(f.get("gitIdentity"));
        // Any protocol: a launch on another machine than the last, or after a disk resume.
        a.newMachine = f.get("newMachine") instanceof String nm && !nm.isEmpty()
                ? nm
                : null;
        a.resumedFromDisk = Boolean.TRUE.equals(f.get("resumedFromDisk"));
        a.reloadSession = f.containsKey("reloadSession") ? Boolean.TRUE.equals(f.get("reloadSession")) : a.resumedFromDisk;
        if (f.containsKey("sessionMeta")) {
            // nodeProtocol 21: passed unchanged as _meta on session/new.
            if (protocol() < 21
                    || !(f.get("sessionMeta") instanceof Map<?, ?> sm)
                    || !Set.of("new", "load").containsAll(sm.keySet())
                    || sm.get("new") != null && !(sm.get("new") instanceof Map<?, ?>)
                    || sm.get("load") != null && !(sm.get("load") instanceof Map<?, ?>)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            @SuppressWarnings("unchecked")
            var fresh = (Map<String, Object>) sm.get("new");
            a.sessionMeta = fresh;
        }
        agents.put(agentId, a);
        if (forge != null) {
            boolean homeRef = f.get("checkoutOf") instanceof Map<?, ?>;
            if (homeRef && protocol() < 23) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            if (a.isSubAgent
                    || f.get("checkoutOf") != null && !homeRef
                    || !FORGE_REMOTE.matcher(forge.get("remoteUrl")).matches()
                    || !validBranch(forge.get("branch"))) {
                exited(a, null, CHECKOUT + ": the launch's forge branch or remote is not usable");
                return;
            }
            a.forge = forge;
        }
        if (forgeFetch != null) {
            if (forge != null || !a.isSubAgent || !FORGE_REMOTE.matcher(forgeFetch).matches()) {
                exited(a, null, CHECKOUT + ": the launch's forge fetch remote is not usable");
                return;
            }
            a.forgeFetch = forgeFetch;
        }
        a.forgeSeedModules = forgeModules(f.get(a.forge != null ? "forgeModules" : "forgeFetchModules"));
        String model = f.get("model") instanceof String m ? m : null;
        String effort = f.get("reasoningEffort") instanceof String e ? e : null;
        boolean known = "mock".equals(provider) || ProviderService.provider(provider) != null;
        if (!known || providerDisabled.test(provider)) {
            exited(a, null, PROVIDER + ": provider \"" + provider + "\" is not available on this machine (unknown or disabled)");
            return;
        }
        if (f.get("profileEnv") != null) {
            // node_profile: parsed strictly, account folders expanded against this machine's home
            // and required to exist; the error never renders a value.
            var wire = ProfileEnv.fromNodeWire(f.get("profileEnv"));
            if (wire == null) {
                exited(a, null, PROFILE + ": the selected provider profile's environment could not be read; no other account was used");
                return;
            }
            try {
                a.profile = wire.forNode(PathUtils.homeDir()).withApiKeyHome(PathUtils.homeDir());
            } catch (AccountDirMissing e) {
                exited(a, null, PROFILE + ": " + e.getMessage());
                return;
            }
        }
        // Node capacity: the machine's own limits (process cap and memory budget), shared with its local
        // agents. Refused at once, never queued; the backend retries at the agent's next prompt.
        var refusal = runtime == null ? null : runtime.admitRemote(admissionKey(agentId));
        if (refusal != null) {
            String detail = "memory".equals(refusal.get("limit")) ? ((Long) refusal.get("chargedMemoryBytes")) / (1024 * 1024) + " of " + ((Long) refusal.get("memoryBudgetBytes")) / (1024 * 1024) + " MiB agent memory in use" : refusal.get("runningAgents") + " of " + refusal.get("agentCap") + " agents running";
            var b = body("exited");
            b.put("error", CAPACITY + ": " + detail);
            if (protocol() >= 6) {
                b.put("failure", Map.of("code", CAPACITY, "data", refusal));
            }
            agents.remove(agentId, a);
            journal(a, null, b);
            return;
        }
        if (f.get("checkoutOf") instanceof Map<?, ?> homeRef) {
            // A home-sharing agent (nodeProtocol 19): it works in that home checkout.
            if (protocol() < HOMES_PROTOCOL
                    || homeRef.size() != 2
                    || !(homeRef.get("homeId") instanceof String homeId)
                    || !(homeRef.get("workspaceId") instanceof String)
                    || !Remote.valid(homeId)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            var home = homes.get(homeId);
            if (prepared != null
                    || home == null
                    || home.checkout == null
                    || !Files.isDirectory(home.checkout)) {
                exited(a, null, CHECKOUT + ": the home " + homeId + " is not on this machine");
                return;
            }
            a.owner = homeId;
            a.ownerIsHome = true;
            a.checkout = home.checkout;
            a.startLaunch("homeSetup");
            agentHomes.put(agentId, homeId);
            Thread.ofVirtual()
                    .name("machine-launch-" + agentId)
                    .start(
                            () -> {
                                // A launch that arrives while the home's setup runs waits for setupFinished.
                                while (home.setupProcess != null) {
                                    try {
                                        Thread.sleep(200);
                                    } catch (InterruptedException e) {
                                        a.markLaunchReady();
                                        return;
                                    }
                                }
                                if (a.forge != null) {
                                    applyHomeForge(a, home);
                                }
                                firstTurnNotice(a, false);
                                a.enterStage("provider");
                                try {
                                    spawn(a, provider, model, effort);
                                } catch (RuntimeException | AcpConnection.Failure e) {
                                    if (a.process != null) {
                                        a.process.destroyForcibly();
                                    }
                                    exited(a, null, START + ": " + e.getMessage());
                                    return;
                                }
                                a.markLaunchReady();
                                var started = body("started");
                                started.put("baseCommit", base);
                                journal(a, null, started);
                            });
            return;
        }
        if (f.containsKey("checkoutOf")) {
            if (protocol() < SUB_AGENT_CHECKOUT_PROTOCOL || !(f.get("checkoutOf") instanceof String ownerId) || !Remote.valid(ownerId)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            var owner = agents.get(ownerId);
            if (prepared != null) {
                exited(a, null, CHECKOUT + ": a launch cannot carry both checkout and checkoutOf");
                return;
            }
            if (owner == null || owner.checkout == null || !Files.isDirectory(owner.checkout)) {
                exited(a, null, CHECKOUT + ": the checkout of agent " + ownerId + " is not on this machine");
                return;
            }
            // A shared checkout: no fetch, no worktree, no setup; the owner's pins come along.
            a.owner = ownerId;
            a.checkout = owner.checkout;
            a.pins = owner.pins;
            a.startLaunch("checkout");
            Thread.ofVirtual()
                    .name("machine-launch-" + agentId)
                    .start(
                            () -> {
                                if (a.forgeFetch != null) {
                                    applyForgeFetch(a);
                                }
                                a.enterStage("provider");
                                try {
                                    spawn(a, provider, model, effort);
                                } catch (RuntimeException | AcpConnection.Failure e) {
                                    if (a.process != null) {
                                        a.process.destroyForcibly();
                                    }
                                    exited(a, null, START + ": " + e.getMessage());
                                    return;
                                }
                                a.markLaunchReady();
                                var started = body("started");
                                started.put("baseCommit", base);
                                journal(a, null, started);
                            });
            return;
        }
        final Map<String, Object> spec = prepared;
        final String specError = preparedError;
        a.startLaunch("checkout");
        Thread.ofVirtual()
                .name("machine-launch-" + agentId)
                .start(
                        () -> {
                            Path agentDir = dir.resolve("agents").resolve(agentId);
                            Path setupState = agentDir.resolve("setup.state");
                            String prior = readState(setupState);
                            boolean fresh;
                            try {
                                if (spec != null && "pending".equals(prior)) {
                                    // A checkout made before an interrupted first setup is made again.
                                    deleteTree(agentDir.resolve("checkout"));
                                }
                                fresh = !Files.isDirectory(agentDir.resolve("checkout"));
                                if (spec != null && fresh) {
                                    Files.createDirectories(agentDir);
                                    writeState(setupState, "pending");
                                }
                                a.setupSeq = 0;
                                boolean report = spec != null;
                                Path cache = dir.resolve("cache").resolve(repoKey + ".git");
                                long before = 0;
                                long fetchStarted = System.nanoTime();
                                if (fresh) {
                                    seedFromForge(a, repoKey, base, spec, report);
                                    if (report) {
                                        progress(a, "Fetching the checkout\u2026");
                                    }
                                    before = objectBytes(cache);
                                    fetchStarted = System.nanoTime();
                                }
                                a.checkout = checkout(ws, agentId, base, repoKey);
                                if (fresh && report) {
                                    progress(a, "Fetched "
                                            + size(Math.max(0, objectBytes(cache) - before))
                                            + " from the backend in "
                                            + (System.nanoTime() - fetchStarted) / 1_000_000_000L
                                            + "s");
                                }
                                a.checkoutFresh = fresh;
                            } catch (IOException | RuntimeException e) {
                                exited(a, null, CHECKOUT + ": " + e.getMessage());
                                return;
                            }
                            if (spec != null) {
                                try {
                                    if (specError != null) {
                                        throw new IOException(specError);
                                    }
                                    checkoutModules(a, ws, agentId, spec);
                                    if (fresh && a.warm != null) {
                                        copyWarm(a, repoKey, spec);
                                    }
                                } catch (IOException | RuntimeException e) {
                                    // A failed checkout is removed, so the next launch starts fresh; setup does not run.
                                    deleteTree(agentDir.resolve("checkout"));
                                    a.checkout = null;
                                    exited(a, null, CHECKOUT + ": " + e.getMessage());
                                    return;
                                }
                                if (fresh) {
                                    buildWarm(a, base, repoKey, spec);
                                }
                                @SuppressWarnings("unchecked")
                                var setup = spec.get("setup") instanceof Map<?, ?> sm ? (Map<String, Object>) sm : null;
                                if (fresh || "pending".equals(prior)) {
                                    if (setup != null) {
                                        runSetup(a, setup, setupState);
                                    } else {
                                        finishSetup(a, setupState, "skipped", null, null);
                                    }
                                } else if ("running".equals(prior) || prior == null) {
                                    if (setup != null || "running".equals(prior)) {
                                        finishSetup(a, setupState, "failed", null, "node-setup-interrupted: the setup of this checkout did not finish");
                                    } else {
                                        finishSetup(a, setupState, "skipped", null, null);
                                    }
                                }
                            }
                            if (a.forge != null) {
                                applyForge(a);
                            }
                            firstTurnNotice(a, spec != null && spec.get("setup") instanceof Map<?, ?>);
                            if (a.forgeFetch != null) {
                                applyForgeFetch(a);
                            }
                            a.enterStage("provider");
                            try {
                                spawn(a, provider, model, effort);
                            } catch (RuntimeException | AcpConnection.Failure e) {
                                if (a.process != null) {
                                    a.process.destroyForcibly();
                                }
                                exited(a, null, START + ": " + e.getMessage());
                                return;
                            }
                            a.markLaunchReady();
                            // Skills on the machine (nodeProtocol 12): the user roots here and the project roots in the
                            // checkout; the catalog joins the first prompt, and a 12+ link journals the rows first.
                            var skills = SkillService.discoverForPrompt(a.checkout);
                            String catalog = SkillCatalog.build(skills, Environment.of(provider, null)).text();
                            a.skillCatalog = SkillService.rustTrim(catalog).isEmpty() ? null : catalog;
                            if (protocol() >= SKILLS_PROTOCOL) {
                                var report = body("skills");
                                report.put("skills", skillRows(skills));
                                journal(a, null, report);
                            }
                            var started = body("started");
                            started.put("baseCommit", base);
                            journal(a, null, started);
                        });
    }

    // ---- forge (node-link.md "Forge token on the machine", rule 8) --------------------------------------

    static boolean validBranch(String branch) {
        if (branch.isEmpty() || branch.startsWith("-")) {
            return false;
        }
        try {
            var p = new ProcessBuilder("git", "check-ref-format", "--branch", branch)
                    .redirectErrorStream(true)
                    .start();
            p.getInputStream().readAllBytes();
            return p.waitFor() == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    static String forgeBranch(String agentId) {
        return "intent/" + agentId;
    }

    /**
     * The agent-local branch {@code intent/<agentId>} at the checked-out
     * commit, and the worktree-scoped origin and upstream, so a plain {@code
     * git push} updates the workspace branch on GitHub.
     */
    /**
     * Forge in a home (nodeProtocol 23): the shared home checkout changes as
     * little as it can. A detached HEAD with no operation in progress and no
     * {@code intent/home/<homeId>} branch gets that branch at HEAD (files and
     * index unchanged); the branch gets the worktree-scoped origin and
     * upstream. A failure is logged and never fails the launch.
     */
    private void applyHomeForge(Hosted a, Hosted home) {
        String local = "intent/home/" + home.agentId;
        String remoteUrl = a.forge.get("remoteUrl");
        String branch = a.forge.get("branch");
        Path checkout = home.checkout;
        try {
            boolean detached = run(checkout, gitEnv(), "git", "symbolic-ref", "-q",
                    "HEAD")
                    == null;
            String gitDir = run(checkout, gitEnv(), "git", "rev-parse", "--absolute-git-dir");
            boolean busy = false;
            if (gitDir != null) {
                Path g = Path.of(gitDir.strip());
                for (String marker : List.of("rebase-merge", "rebase-apply", "MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD")) {
                    busy |= Files.exists(g.resolve(marker));
                }
            }
            boolean exists = run(checkout, gitEnv(), "git", "rev-parse", "--verify",
                    "-q", "refs/heads/" + local)
                    != null;
            if (detached && !busy && !exists) {
                git(checkout, "checkout", "-q", "-b", local);
            }
            writeForgeConfig(checkout, local, remoteUrl, branch);
            String current = run(checkout, gitEnv(), "git", "symbolic-ref", "-q",
                    "--short", "HEAD");
            boolean onBranch = current != null && current.strip().equals(local);
            a.forgeNote = onBranch ? "This home checkout is on the branch "
                    + local
                    + ", whose upstream is "
                    + branch
                    + " on "
                    + remoteUrl
                    + " (origin). A plain git push updates "
                    + branch
                    + " on GitHub; pass --head "
                    + branch
                    + " to gh pr create."
                    : "This home checkout is not on "
                    + local
                    + ". Push with git push -u origin <name> from your branch, or git push "
                    + remoteUrl
                    + " HEAD:"
                    + branch
                    + "; pass --head "
                    + branch
                    + " to gh pr create.";
        } catch (IOException e) {
            System.getLogger("intentd.machine").log(Level.WARNING, "forge in the home failed: " + e.getMessage());
            a.forgeNote = "To publish your work, push with git push "
                          + remoteUrl
                          + " HEAD:"
                          + branch
                          + " and pass --head "
                          + branch
                          + " to gh pr create.";
        }
    }

    /** intentd's {@code REMOTE_LONG_COMMANDS_HINT}. */
    static final String REMOTE_LONG_COMMANDS_HINT = "On a remote machine, run anything over 30 s with `ws.script.start`; shell background jobs never wake you.";

    /**
     * {@code first_turn_notice}: what the first turn is told about its
     * checkout, as one notice, or null.
     */
    static String checkoutNotice(String newMachine, boolean resumedFromDisk, boolean setup) {
        var parts = new ArrayList<String>();
        if (resumedFromDisk && newMachine == null) {
            parts.add("This machine was stopped and started again from its disk. Your checkout, its uncommitted changes and your home folder were kept. Running processes, terminals and scripts stopped: start again the ones you still need. Software installed outside your home folder may be gone.");
        }
        if (newMachine != null) {
            parts.add("You're on a new machine (" + newMachine + "). Your conversation and your saved work (commits and uncommitted changes from your last push) were restored. Anything else from your previous machine is gone: installed tools, caches, running processes, and files outside your checkout. " + (setup ? "The workspace setup script ran again here; redo only the setup you did yourself." : "Re-run any setup you need."));
        }
        return parts.isEmpty() ? null : "Note from Intent: " + String.join("\n\n", parts);
    }

    /**
     * The first turn's notice block ({@code first_turn_preamble}): the remote
     * long-commands hint, then the checkout notice and the branch note.
     */
    private static void firstTurnNotice(Hosted a, boolean setup) {
        String notices = Stream.of(checkoutNotice(a.newMachine, a.resumedFromDisk, setup), a.forgeNote)
                .filter(Objects::nonNull)
                .reduce((x, y) -> x + "\n\n" + y)
                .orElse(null);
        a.forgeNote = "<system>"
                      + REMOTE_LONG_COMMANDS_HINT
                      + "</system>"
                      + (notices == null ? "" : "\n\n" + notices);
    }

    private void applyForge(Hosted a) {
        String local = forgeBranch(a.agentId);
        String remoteUrl = a.forge.get("remoteUrl");
        String branch = a.forge.get("branch");
        try {
            git(a.checkout, "checkout", "-q", "-B", local, "HEAD");
            writeForgeConfig(a.checkout, local, remoteUrl, branch);
            a.forgeNote = "This checkout is on the branch "
                          + local
                          + ", whose upstream is "
                          + branch
                          + " on "
                          + remoteUrl
                          + " (origin). A plain git push updates "
                          + branch
                          + " on GitHub; pass --head "
                          + branch
                          + " to gh pr create. Other agents of this workspace may push to "
                          + branch
                          + " too: on a non-fast-forward reject, pull or rebase.";
        } catch (IOException e) {
            System.getLogger("intentd.machine").log(Level.WARNING, "forge setup failed for " + a.agentId + ": " + e.getMessage());
            a.forgeNote = "To publish your work, push with git push "
                          + remoteUrl
                          + " HEAD:"
                          + branch
                          + " and pass --head "
                          + branch
                          + " to gh pr create.";
        }
    }

    private void writeForgeConfig(Path checkout, String local, String remoteUrl,
            String branch)
            throws IOException {
        enableWorktreeConfig(checkout);
        git(checkout, "config", "--worktree", "remote.origin.url", remoteUrl);
        git(checkout, "config", "--worktree", "remote.origin.fetch", "+refs/heads/*:refs/remotes/origin/*");
        git(checkout, "config", "--worktree", "push.default", "upstream");
        String branchRemote = "branch." + local + ".remote";
        String branchMerge = "branch." + local + ".merge";
        git(checkout, "config", "--local", "--replace-all", branchRemote, "origin");
        unsetWorktreeConfig(checkout, branchRemote);
        git(checkout, "config", "--local", "--replace-all", branchMerge,
                "refs/heads/" + branch);
        unsetWorktreeConfig(checkout, branchMerge);
    }

    private void unsetWorktreeConfig(Path checkout, String key) throws IOException {
        var argv = new ArrayList<String>(
                List.of("git", "-c", "protocol.allow=never", "-c", "protocol.intent.allow=always", "-c",
                        "core.hooksPath=/dev/null", "config", "--worktree", "--unset-all", key));
        var pb = new ProcessBuilder(argv)
                .directory(checkout.toFile())
                .redirectErrorStream(true);
        pb.environment().clear();
        pb.environment().putAll(gitEnv());
        Process p = pb.start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        try {
            if (!p.waitFor(300, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                throw new IOException("git config timed out");
            }
            int code = p.exitValue();
            // git-config exits 5 when trying to unset a key that is not present.
            if (code != 0 && code != 5) {
                String last = out.strip();
                int nl = last.lastIndexOf('\n');
                throw new IOException("git config failed: " + (nl >= 0 ? last.substring(nl + 1) : last));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        }
    }

    static final int SUB_AGENT_FETCH_PROTOCOL = 17;

    /**
     * A sub-agent's GitHub fetch through the backend: an {@code origin} (when
     * the checkout has none, worktree-scoped, no upstream) and its own helper
     * socket, which opens only its forge remote.
     */
    private void applyForgeFetch(Hosted a) {
        try {
            String url = run(a.checkout, gitEnv(), "git", "config", "--get",
                    "remote.origin.url");
            if (url == null || url.isBlank()) {
                enableWorktreeConfig(a.checkout);
                git(a.checkout, "config", "--worktree", "remote.origin.url", a.forgeFetch);
                git(a.checkout, "config", "--worktree", "remote.origin.fetch", "+refs/heads/*:refs/remotes/origin/*");
            }
        } catch (IOException e) {
            System.getLogger("intentd.machine").log(Level.WARNING, "forge fetch origin failed for " + a.agentId + ": " + e.getMessage());
        }
        closeForgeSocket(a);
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            sha.update((credentialId + "\0" + a.agentId).getBytes(StandardCharsets.UTF_8));
            Path socket = gitSocket.resolveSibling("f" + HexFormat.of()
                    .formatHex(sha.digest())
                    .substring(0, 11)
                    + ".sock");
            a.forgeSocket = NodeGit.serveForgeHelpers(socket, git,
                    new Remote(a.workspaceId, a.agentId, null, true).url());
            a.forgeSocketPath = socket;
        } catch (IOException | NoSuchAlgorithmException e) {
            System.getLogger("intentd.machine").log(Level.WARNING, "forge helper socket failed for " + a.agentId + ": " + e.getMessage());
        }
    }

    private static void closeForgeSocket(Hosted a) {
        var old = a.forgeSocket;
        a.forgeSocket = null;
        a.forgeSocketPath = null;
        if (old != null) {
            try {
                old.close();
            } catch (IOException ignored) {
                // gone already
            }
        }
    }

    /**
     * The spawn environment's forge part: {@code GH_TOKEN} for every agent
     * while the machine holds a token, and for an agent with {@code forge}
     * the only github.com credential helper, which asks this intentd for the
     * live token.
     */
    private void forgeEnv(Hosted a, Map<String, String> env) {
        String token = forgeToken;
        if (token != null) {
            env.put("GH_TOKEN", token);
        }
        String glToken = gitlabForgeToken;
        String glRoot = gitlabForgeRoot;
        if (glToken != null && glRoot != null) {
            env.put("GITLAB_TOKEN", glToken);
            env.put("GITLAB_HOST", glRoot);
        }
        if (a.forge != null && (a.owner == null || a.ownerIsHome)) {
            String forgeGlRoot = a.forge.get("gitlab");
            if (forgeGlRoot != null) {
                String entry = "credential.https://"
                        + forgeGlRoot
                        + ".helper=!"
                        + GitCredential.shQuote(binary)
                        + " git-credential --node --socket "
                        + GitCredential.shQuote(gitSocket.toString())
                        + " --gitlab-root "
                        + GitCredential.shQuote(forgeGlRoot);
                env.put(GitCredential.GIT_CONFIG_PARAMETERS,
                        GitCredential.configParameters(System.getenv(GitCredential.GIT_CONFIG_PARAMETERS), List.of("credential.https://" + forgeGlRoot + ".helper=", entry)));
            } else {
                String entry = GitCredential.GITHUB_HELPER_KEY
                        + "=!"
                        + GitCredential.shQuote(binary)
                        + " git-credential --node --socket "
                        + GitCredential.shQuote(gitSocket.toString());
                env.put(GitCredential.GIT_CONFIG_PARAMETERS,
                        GitCredential.configParameters(System.getenv(GitCredential.GIT_CONFIG_PARAMETERS), GitCredential.githubHelperEntries(entry, List.of())));
            }
        }
        if (a.forgeFetch != null && a.forgeSocketPath != null) {
            // git fetch / push of the GitHub URLs go to the agent's forge remote through its own socket.
            String forgeUrl = new Remote(a.workspaceId, a.agentId, null, true).url();
            String repoPath = a.forgeFetch.substring("https://github.com/".length());
            env.put(
                    GitCredential.GIT_CONFIG_PARAMETERS,
                    GitCredential.configParameters(env.get(GitCredential.GIT_CONFIG_PARAMETERS),
                            List.of("url." + forgeUrl + ".insteadOf=" + a.forgeFetch, "url." + forgeUrl + ".insteadOf=git@github.com:" + repoPath)));
            env.put("PATH", helperDir + ":" + env.getOrDefault("PATH", "/usr/bin:/bin"));
            env.put(NodeGit.SOCKET_ENV, a.forgeSocketPath.toString());
        }
    }

    // ---- skills on the machine (node-link.md "Skills on the machine (nodeProtocol 12)") ------------

    static final int SKILLS_PROTOCOL = 12;
    static final int SUB_AGENT_CHECKOUT_PROTOCOL = 13;

    /** {@code MachineSkill} rows: the skill.list rows, paths on this machine. */
    static List<Object> skillRows(List<Meta> skills) {
        var rows = new ArrayList<Object>();
        for (var m : skills) {
            rows.add(m.toWire());
        }
        return rows;
    }

    // ---- user MCP servers (node-link.md "User MCP servers (nodeProtocol 11)") ---------------------

    static final int MCP_PROXY_PROTOCOL = 11;

    /**
     * A proxied frame's link budget: the backend's 10-minute tool call plus
     * room for the gates and the reply.
     */
    static final Duration MCP_PROXY_LINK_TIMEOUT = Duration.ofSeconds(630);

    private static final List<String> MCP_SUPPORTED_VERSIONS = List.of("2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05");
    private static final String MCP_META_PROTOCOL_VERSION = "io.modelcontextprotocol/protocolVersion";
    private static final String MCP_META_SERVER_INFO = "io.modelcontextprotocol/serverInfo";

    /**
     * A dual-era MCP proxy listener (#4789): answers {@code server/discover},
     * {@code initialize}, and {@code ping} itself, sends {@code tools/list} and
     * {@code tools/call} to the backend, refuses everything else. A failed
     * {@code tools/call} is an error tool result the agent can read; a failed
     * {@code tools/list} is a JSON-RPC error.
     */
    @SuppressWarnings("unchecked")
    private Object proxyHandle(Hosted a, String name, String serverId,
            Object message) {
        if (!(message instanceof Map<?, ?> m) || !(m.get("method") instanceof String method) || !m.containsKey("id")) {
            return null;
        }
        Object id = m.get("id");
        var params = m.get("params") instanceof Map<?, ?> pm ? pm : Map.of();
        String modernVersion = params.get("_meta") instanceof Map<?, ?> meta && meta.get(MCP_META_PROTOCOL_VERSION) instanceof String v
                ? v
                : null;
        if (modernVersion != null && !MCP_SUPPORTED_VERSIONS.contains(modernVersion)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("supported", new ArrayList<Object>(MCP_SUPPORTED_VERSIONS));
            data.put("requested", modernVersion);
            var e = new LinkedHashMap<String, Object>();
            e.put("code", -32022L);
            e.put("message", "Unsupported protocol version");
            e.put("data", data);
            var r = new LinkedHashMap<String, Object>();
            r.put("jsonrpc", "2.0");
            r.put("id", id);
            r.put("error", e);
            return r;
        }
        boolean isModern = "2026-07-28".equals(modernVersion);
        try {
            return switch (method) {
                case "server/discover" -> {
                    var result = new LinkedHashMap<String, Object>();
                    result.put("resultType", "complete");
                    result.put("supportedVersions", new ArrayList<Object>(MCP_SUPPORTED_VERSIONS));
                    result.put("capabilities", Map.of("tools", Map.of("listChanged", false)));
                    result.put("_meta", Map.of(MCP_META_SERVER_INFO, Map.of("name", name, "version", Version.DAEMON)));
                    result.put("ttlMs", 3_600_000L);
                    result.put("cacheScope", "private");
                    yield rpcResult(id, result);
                }
                case "initialize" -> {
                    var result = new LinkedHashMap<String, Object>();
                    result.put("protocolVersion", params.get("protocolVersion") instanceof String v ? v : "2024-11-05");
                    result.put("capabilities", Map.of("tools", new LinkedHashMap<String, Object>()));
                    result.put("serverInfo", Map.of("name", name, "version", Version.DAEMON));
                    yield rpcResult(id, result);
                }
                case "ping" -> rpcResult(id, new LinkedHashMap<String, Object>());
                case "tools/list" -> {
                    Object res = forward(a.agentId, RemoteRouting.MCP_PROXY_LIST_TOOLS_METHOD, Map.of("serverId", serverId),
                            Duration.ofSeconds(45).toMillis());
                    if (isModern && res instanceof Map<?, ?> rm) {
                        var copy = new LinkedHashMap<String, Object>((Map<String, Object>) rm);
                        stampProxyModern(copy, name, true);
                        res = copy;
                    }
                    yield rpcResult(id, res);
                }
                case "tools/call" -> {
                    var args = new LinkedHashMap<String, Object>();
                    args.put("serverId", serverId);
                    args.put("name", params.get("name"));
                    args.put("arguments",
                            params.get("arguments") == null ? new LinkedHashMap<String, Object>() : params.get("arguments"));
                    try {
                        Object res = forward(a.agentId, RemoteRouting.MCP_PROXY_CALL_TOOL_METHOD,
                                args, MCP_PROXY_LINK_TIMEOUT.toMillis());
                        if (isModern && res instanceof Map<?, ?> rm) {
                            var copy = new LinkedHashMap<String, Object>((Map<String, Object>) rm);
                            stampProxyModern(copy, name, false);
                            res = copy;
                        }
                        yield rpcResult(id, res);
                    } catch (HostError e) {
                        var result = new LinkedHashMap<String, Object>();
                        result.put("content", List.of(Map.of("type", "text", "text", e.getMessage())));
                        result.put("isError", true);
                        if (isModern) {
                            stampProxyModern(result, name, false);
                        }
                        yield rpcResult(id, result);
                    }
                }
                default -> rpcError(id, -32601, "Method not found: " + method);
            };
        } catch (HostError e) {
            return rpcError(id, -32603, e.getMessage());
        }
    }

    @SuppressWarnings("unchecked")
    private static void stampProxyModern(Map<String, Object> result, String name, boolean cacheable) {
        result.putIfAbsent("resultType", "complete");
        var meta = result.get("_meta") instanceof Map<?, ?> existing ? new LinkedHashMap<String, Object>((Map<String, Object>) existing) : new LinkedHashMap<String, Object>();
        meta.put(MCP_META_SERVER_INFO, Map.of("name", name, "version", Version.DAEMON));
        result.put("_meta", meta);
        if (cacheable) {
            result.putIfAbsent("ttlMs", 3_600_000L);
            result.putIfAbsent("cacheScope", "private");
        }
    }

    private static Map<String, Object> rpcResult(Object id, Object result) {
        var r = new LinkedHashMap<String, Object>();
        r.put("jsonrpc", "2.0");
        r.put("id", id);
        r.put("result", result);
        return r;
    }

    private static Map<String, Object> rpcError(Object id, long code, String message) {
        var r = new LinkedHashMap<String, Object>();
        r.put("jsonrpc", "2.0");
        r.put("id", id);
        r.put("error", Map.of("code", code, "message", message));
        return r;
    }

    // ---- prepared checkout (node-link.md "Prepared checkout (nodeProtocol 10)") ------------------

    static final int PREPARED_CHECKOUT_PROTOCOL = 10;
    static final long SETUP_TIMEOUT_SECS = 30 * 60;

    /**
     * The closed {@code launch.checkout} member; a bad shape is {@code
     * node-link-protocol}.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> preparedCheckout(Object raw) {
        if (!(raw instanceof Map<?, ?> m) || !(m.get("submodules") instanceof List<?> subs)) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        for (Object k : m.keySet()) {
            if (!k.equals("submodules") && !k.equals("setup")) {
                throw new IllegalArgumentException("node-link-protocol");
            }
        }
        for (Object o : subs) {
            if (!(o instanceof Map<?, ?> pin)
                    || pin.size() != 4
                    || !(pin.get("path") instanceof String)
                    || !(pin.get("name") instanceof String)
                    || !(pin.get("commit") instanceof String c)
                    || !c.matches("[0-9a-f]{40}|[0-9a-f]{64}")
                    || !(pin.get("moduleKey") instanceof String key)
                    || !Remote.valid(key)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
        }
        if (m.get("setup") != null) {
            if (!(m.get("setup") instanceof Map<?, ?> setup)
                    || !(setup.get("script") instanceof String)
                    || !(setup.get("branchName") instanceof String)
                    || !(setup.get("sourceBranch") instanceof String)
                    || setup.get("timeoutSecs") != null && !(setup.get("timeoutSecs") instanceof Long)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
            for (Object k : setup.keySet()) {
                if (!List.of("script", "branchName", "sourceBranch", "timeoutSecs").contains(k)) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
            }
        }
        return (Map<String, Object>) m;
    }

    /**
     * A pin path that is empty, absolute, has an empty, "." or ".." segment,
     * repeats, or comes before its parent.
     */
    static String pinPathError(Map<String, Object> spec) {
        var seen = new HashSet<String>();
        for (Object o : (List<?>) spec.get("submodules")) {
            String path = (String) ((Map<?, ?>) o).get("path");
            boolean bad = path.isEmpty() || path.startsWith("/") || !seen.add(path);
            for (String seg : path.split("/", -1)) {
                bad |= seg.isEmpty() || seg.equals(".") || seg.equals("..");
            }
            for (String other : seen) {
                if (!other.equals(path) && other.startsWith(path + "/")) {
                    bad = true;
                }
            }
            if (bad) {
                return "invalid submodule path " + path;
            }
        }
        return null;
    }

    /**
     * Each pin, parents first: fetch its base over its module remote into a
     * per-module bare cache, check it, add a detached worktree at its path,
     * and mark it active in its parent's own worktree config.
     */
    private void checkoutModules(Hosted a, String ws, String agentId,
            Map<String, Object> spec)
            throws IOException {
        var pins = (List<?>) spec.get("submodules");
        long seq = a.setupSeq;
        var done = new ArrayList<String>();
        for (Object o : pins) {
            var pin = (Map<?, ?>) o;
            String path = (String) pin.get("path");
            String key = (String) pin.get("moduleKey");
            String commit = (String) pin.get("commit");
            if (a.checkoutFresh) {
                // A kept checkout's output is its setup's: only a fresh one reports progress.
                setupOutput(a, seq++, "Fetching " + path + "\u2026\n");
            }
            Path cache = dir.resolve("modules").resolve(key + ".git");
            ensureBare(cache);
            var remote = new Remote(ws, agentId, key);
            String ref = remote.prefix() + "base";
            try {
                git(cache, "fetch", "-q", "--no-tags", remote.url(),
                        "+" + ref + ":" + ref);
            } catch (IOException e) {
                throw new IOException(path + ": " + e.getMessage());
            }
            String fetched = run(cache, gitEnv(), "git", "rev-parse", ref);
            if (fetched == null || !fetched.strip().equals(commit)) {
                throw new IOException(path + ": the fetched base is not the pinned commit");
            }
            Path target = a.checkout.resolve(path);
            String parentPath = "";
            for (String d : done) {
                if (path.startsWith(d + "/") && d.length() > parentPath.length()) {
                    parentPath = d;
                }
            }
            Path parent = parentPath.isEmpty() ? a.checkout : a.checkout.resolve(parentPath);
            if (!Files.exists(target.resolve(".git"))) {
                Files.createDirectories(target);
                try (var list = Files.list(target)) {
                    if (list.findAny().isPresent()) {
                        throw new IOException(path + ": the submodule path is not empty");
                    }
                }
                try {
                    git(cache, "worktree", "add", "-q", "--detach",
                            target.toString(), commit);
                } catch (IOException e) {
                    throw new IOException(path + ": " + e.getMessage());
                }
            }
            String name = (String) pin.get("name");
            try {
                enableWorktreeConfig(parent);
                git(parent, "config", "--worktree", "submodule." + name + ".active", "true");
                git(parent, "config", "--worktree", "submodule." + name + ".fetchRecurseSubmodules", "false");
                git(parent, "config", "--worktree", "fetch.recurseSubmodules", "false");
            } catch (IOException e) {
                throw new IOException(path + ": " + e.getMessage());
            }
            done.add(path);
        }
        a.pins = new ArrayList<>(pins);
        a.setupSeq = seq;
    }

    /**
     * Turns on per-worktree config in the repository behind {@code worktree}.
     * The machine's caches are bare, so {@code core.bare} moves to the main
     * worktree's own config first (git's rule for extensions.worktreeConfig);
     * otherwise every linked worktree reads core.bare=true and git refuses to
     * work in the checkout.
     */
    private void enableWorktreeConfig(Path worktree) throws IOException {
        String common = run(worktree, gitEnv(), "git", "rev-parse", "--path-format=absolute",
                "--git-common-dir");
        if (common == null) {
            throw new IOException("not a git checkout: " + worktree);
        }
        Path repo = Path.of(common.strip());
        if ("true".equals(String.valueOf(run(repo, gitEnv(), "git", "config", "--get", "extensions.worktreeConfig"))
                .strip())) {
            return;
        }
        String bare = run(
                repo,
                gitEnv(),
                "git",
                "config",
                "--file",
                repo.resolve("config").toString(),
                "--get",
                "core.bare");
        git(
                repo,
                "config",
                "--file",
                repo.resolve("config").toString(),
                "extensions.worktreeConfig",
                "true");
        if (bare != null) {
            git(
                    repo,
                    "config",
                    "--file",
                    repo.resolve("config").toString(),
                    "--unset",
                    "core.bare");
            git(
                    repo,
                    "config",
                    "--file",
                    repo.resolve("config.worktree").toString(),
                    "core.bare",
                    bare.strip());
        }
    }

    /**
     * {@code setupOutput} on the script lane: progress lines and the setup
     * script's output.
     */
    private void setupOutput(Hosted a, long seq, String data) {
        var l = link;
        if (l != null) {
            var f = new LinkedHashMap<String, Object>();
            f.put("type", "setupOutput");
            if (a.isHome) {
                f.put("workspaceId", a.workspaceId);
                f.put("homeId", a.agentId);
            } else {
                f.put("agentId", a.agentId);
            }
            f.put("seq", seq);
            f.put("data", data);
            l.send(f);
        }
    }

    /**
     * Runs the workspace setup script in the checkout, journaling setupStarted
     * / setupFinished.
     */
    private void runSetup(Hosted a, Map<String, Object> setup, Path state) {
        runSetup(a, setup, state, () -> {});
    }

    private void runSetup(Hosted a, Map<String, Object> setup, Path state,
                          Runnable afterStarted) {
        writeState(state, "running");
        var started = body("setupStarted");
        started.put("startedAt", Ids.now());
        a.setupStartedAt = (String) started.get("startedAt");
        a.setupResult = "running";
        synchronized (a.setupTail) {
            a.setupTail.setLength(0);
        }
        journal(a, null, started);
        afterStarted.run();
        long timeout = setup.get("timeoutSecs") instanceof Long t && t > 0
                ? t
                : SETUP_TIMEOUT_SECS;
        Path file;
        try {
            file = Files.createTempFile(a.checkout.getParent(), "setup-", ".sh");
            Files.writeString(file, (String) setup.get("script"));
        } catch (IOException e) {
            finishSetup(a, state, "failed", null, "node-setup-failed: " + e.getMessage());
            return;
        }
        Process p;
        try {
            var pb = new ProcessBuilder(Workloads.wrap(Kind.SCRIPT, List.of("/bin/sh", "-c", SetupService.SETUP_SCRIPT_WRAPPER, "sh", file.toString())))
                    .directory(a.checkout.toFile())
                    .redirectErrorStream(true);
            for (var e : ScriptRuns.envOverlay(a.checkout, Map.of())) {
                pb.environment().put(e.getKey(), e.getValue());
            }
            pb.environment().put("MAIN_CHECKOUT", a.checkout.toString());
            pb.environment().put("WORKTREE_PATH", a.checkout.toString());
            pb.environment().put("BRANCH_NAME", (String) setup.get("branchName"));
            pb.environment().put("SOURCE_BRANCH", (String) setup.get("sourceBranch"));
            p = pb.start();
            p.getOutputStream().close();
        } catch (IOException e) {
            finishSetup(a, state, "failed", null, "node-setup-failed: " + e.getMessage());
            return;
        }
        a.setupProcess = p;
        var reader = Thread.ofVirtual().start(() -> {
            char[] buf = new char[SCRIPT_CHUNK / 3];
            try (var in = new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8)) {
                int n;
                while ((n = in.read(buf)) > 0) {
                    String chunk = new String(buf, 0, n);
                    setupOutput(a, a.setupSeq++, chunk);
                    synchronized (a.setupTail) {
                        a.setupTail.append(chunk);
                        if (a.setupTail.length() > 4096) {
                            a.setupTail.delete(0, a.setupTail.length() - 4096);
                        }
                    }
                }
            } catch (IOException e) {
                // The process went away.
            }
        });
        try {
            boolean exited = p.waitFor(timeout, TimeUnit.SECONDS);
            if (!exited) {
                killScript(p);
                reader.join(2_000);
                finishSetup(a, state, "failed", null, "node-setup-timeout: the setup script ran past " + timeout + " s");
                return;
            }
            reader.join(2_000);
            if (a.stopping) {
                // A stop during setup leaves the result unrecorded; the next launch records it interrupted.
                return;
            }
            int code = p.exitValue();
            finishSetup(a, state, code == 0 ? "completed" : "failed",
                    (long) code, null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            a.setupProcess = null;
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    private void finishSetup(Hosted a, Path state, String result,
            Long exitCode, String error) {
        a.setupResult = result;
        a.setupFinishedAt = Ids.now();
        a.setupExitCode = exitCode;
        a.setupError = error;
        var b = body("setupFinished");
        b.put("state", result);
        if (exitCode != null) {
            b.put("exitCode", exitCode);
        }
        if (error != null) {
            b.put("error", error);
        }
        b.put("finishedAt", Ids.now());
        writeState(state, "done");
        journal(a, null, b);
    }

    private static String readState(Path state) {
        try {
            return Files.readString(state).strip();
        } catch (IOException e) {
            return null;
        }
    }

    private static void writeState(Path state, String value) {
        try {
            Files.createDirectories(state.getParent());
            Files.writeString(state, value);
        } catch (IOException ignored) {
            // The next launch treats it as unrecorded.
        }
    }

    private static void deleteTree(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        } catch (IOException ignored) {
            // best effort
        }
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

    // ---- warm checkouts (node-link "Warm checkouts", intentd 91e4b736d) ----

    /** {@code launch.warm}. */
    record Warm(String script, long refreshHours) {}

    /**
     * {@code warm::BYTE_COPY_ENV}: test seam, copy bytes where the disk cannot
     * copy on write.
     */
    static final String WARM_BYTE_COPY_ENV = "INTENTD_NODE_WARM_BYTE_COPY";

    static final long WARM_TIMEOUT_SECONDS = 3600;
    static final int WARM_TAIL_CHARS = 4 * 1024;

    /**
     * The repositories whose warm template is being built: one build per
     * repository at a time.
     */
    private final Set<String> warmBuilds = ConcurrentHashMap.newKeySet();

    /** A rebuild deletes an old template only while no copy reads it. */
    private final ReentrantReadWriteLock warmLock = new ReentrantReadWriteLock();

    private Path warmDir(String repoKey) {
        return dir.resolve("cache").resolve(repoKey + ".warm");
    }

    private static boolean warmByteCopy() {
        return "1".equals(System.getenv(WARM_BYTE_COPY_ENV));
    }

    private static String sha256Hex(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<?, ?> readJson(Path file) {
        try {
            return Json.parse(Files.readString(file)) instanceof Map<?, ?> m ? m : null;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code warm_state}: the published template's build folder, script hash
     * and build time, or null.
     */
    private Map<?, ?> warmState(String repoKey) {
        var state = readJson(warmDir(repoKey).resolve("state.json"));
        if (state == null
                || !(state.get("build") instanceof String build)
                || !build.matches("[A-Za-z0-9_.-]{1,128}")
                || build.startsWith(".")
                || !(state.get("scriptSha256") instanceof String)
                || !(state.get("builtAt") instanceof Number)) {
            return null;
        }
        return state;
    }

    /**
     * {@code warm_supported}: copy on write works from the caches to {@code
     * checkouts}.
     */
    private boolean warmSupported(Path checkouts) {
        if (warmByteCopy()) {
            return true;
        }
        Path root = dir.resolve("cache");
        try {
            Files.createDirectories(root);
            Files.createDirectories(checkouts);
        } catch (IOException e) {
            return false;
        }
        return RepoCache.cowSupported(root, checkouts);
    }

    /** {@code warm_build_due}. */
    private boolean warmBuildDue(String repoKey, Warm warm) {
        long maxAge = Math.max(1, warm.refreshHours()) * 3600;
        long now = System.currentTimeMillis() / 1000;
        String hash = sha256Hex(warm.script());
        var failed = readJson(warmDir(repoKey).resolve("failed.json"));
        if (failed != null
                && hash.equals(failed.get("scriptSha256"))
                && failed.get("failedAt") instanceof Number at
                && Math.max(0, now - at.longValue()) < maxAge) {
            return false;
        }
        var state = warmState(repoKey);
        if (state == null) {
            return true;
        }
        return !hash.equals(state.get("scriptSha256")) || Math.max(0, now - ((Number) state.get("builtAt")).longValue()) >= maxAge;
    }

    /**
     * The pins of a prepared checkout spec, as {@code {path, moduleKey, commit,
     * name}}.
     */
    private static List<String[]> specPins(Map<String, Object> spec) {
        var out = new ArrayList<String[]>();
        if (spec != null && spec.get("submodules") instanceof List<?> pins) {
            for (Object o : pins) {
                if (o instanceof Map<?, ?> pin) {
                    out.add(
                            new String[] {
                                (String) pin.get("path"),
                                (String) pin.get("moduleKey"),
                                (String) pin.get("commit"),
                                (String) pin.get("name")
                            });
                }
            }
        }
        return out;
    }

    private static boolean nestedIn(String path, String root) {
        return path.startsWith(root + "/");
    }

    /**
     * {@code copy_warm}: give the new checkout the warm template's ignored
     * build output. Without a template, or when the disk cannot copy on
     * write, setup runs without it.
     */
    private void copyWarm(Hosted a, String repoKey, Map<String, Object> spec) {
        Path checkouts = a.checkout.getParent();
        if (checkouts == null || !warmSupported(checkouts)) {
            return;
        }
        long started = System.nanoTime();
        try {
            int dirs = warmCopy(repoKey, a.checkout, specPins(spec));
            if (dirs > 0) {
                progress(a, "Copied the warm build output in " + (System.nanoTime() - started) / 1_000_000_000L + "s");
            }
        } catch (IOException | RuntimeException e) {
            System.getLogger("intentd.node-git").log(Level.WARNING, "node: could not copy the warm build output: " + e.getMessage());
            progress(a, "Could not copy the warm build output; setup runs without it");
        }
    }

    /**
     * {@code warm_copy}: the number of ignored directories copied, 0 without a
     * template.
     */
    int warmCopy(String repoKey, Path worktree, List<String[]> pins) throws IOException {
        warmLock.readLock().lock();
        try {
            var state = warmState(repoKey);
            if (state == null) {
                return 0;
            }
            Path template = warmDir(repoKey).resolve((String) state.get("build"));
            if (!Files.isDirectory(template)) {
                return 0;
            }
            var roots = new ArrayList<String>();
            roots.add("");
            for (String[] pin : pins) {
                roots.add(pin[0]);
            }
            var wanted = new ArrayList<String>();
            for (String root : roots) {
                Path from = root.isEmpty() ? template : template.resolve(root);
                Path to = root.isEmpty() ? worktree : worktree.resolve(root);
                if (!Files.exists(from.resolve(".git")) || !Files.exists(to.resolve(".git"))) {
                    continue;
                }
                byte[] listing = gitBytes(from, null, "ls-files", "-z", "--others", "--ignored",
                        "--exclude-standard", "--directory");
                if (listing == null) {
                    throw new IOException("node-git-failed: list the warm template's ignored files in \"" + root + "\"");
                }
                var candidates = new ArrayList<String[]>();
                for (String entry : new String(listing, StandardCharsets.UTF_8).split("\0")) {
                    if (!entry.endsWith("/")) {
                        continue;
                    }
                    String d = entry.substring(0, entry.length() - 1);
                    if (d.isEmpty() || Stream.of(d.split("/", -1)).anyMatch(part -> part.isEmpty() || part.equals(".") || part.equals(".."))) {
                        continue;
                    }
                    String path = root.isEmpty() ? d : root + "/" + d;
                    boolean deeper = false;
                    for (String[] pin : pins) {
                        if (!pin[0].equals(root)
                                && (root.isEmpty() || nestedIn(pin[0], root))
                                && (path.equals(pin[0]) || nestedIn(path, pin[0]))) {
                            deeper = true;
                            break;
                        }
                    }
                    if (!deeper) {
                        candidates.add(new String[] {d, path});
                    }
                }
                if (candidates.isEmpty()) {
                    continue;
                }
                var input = new StringBuilder();
                for (String[] c : candidates) {
                    input.append(c[0]).append("/\0");
                }
                byte[] checked = gitBytes(to, input.toString().getBytes(StandardCharsets.UTF_8),
                        "check-ignore", "--stdin", "-z");
                if (checked == null) {
                    throw new IOException("node-git-failed: check the checkout's ignore rules");
                }
                var ignored = new HashSet<String>();
                for (String entry : new String(checked, StandardCharsets.UTF_8).split("\0")) {
                    if (entry.endsWith("/")) {
                        ignored.add(entry.substring(0, entry.length() - 1));
                    }
                }
                for (String[] c : candidates) {
                    if (ignored.contains(c[0])) {
                        wanted.add(c[1]);
                    }
                }
            }
            int dirs = 0;
            for (String path : wanted) {
                int slash = path.lastIndexOf('/');
                if (slash > 0) {
                    ensureNoSymlink(worktree, path.substring(0, slash));
                }
                Path target = worktree.resolve(path);
                if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                Files.createDirectories(target.getParent());
                copyDir(template.resolve(path), target);
                dirs++;
            }
            return dirs;
        } finally {
            warmLock.readLock().unlock();
        }
    }

    /** No component of {@code rel} under {@code root} is a symlink. */
    private static void ensureNoSymlink(Path root, String rel) throws IOException {
        Path at = root;
        for (String part : rel.split("/")) {
            at = at.resolve(part);
            if (Files.isSymbolicLink(at)) {
                throw new IOException("node-git-failed: " + rel + " goes through a symlink");
            }
        }
    }

    /** {@code copy_dir}: on write, or bytes under {@link #WARM_BYTE_COPY_ENV}. */
    private static void copyDir(Path from, Path to) throws IOException {
        String out = runCp(List.of("cp", "-a", "--reflink=always", from.toString(),
                to.toString()));
        if (out == null) {
            return;
        }
        deleteTree(to);
        if (!warmByteCopy()) {
            throw new IOException("copy on write failed: " + out);
        }
        String bytes = runCp(List.of("cp", "-a", from.toString(), to.toString()));
        if (bytes != null) {
            deleteTree(to);
            throw new IOException("copy failed: " + bytes);
        }
    }

    /** Null on success, else cp's output. */
    private static String runCp(List<String> argv) throws IOException {
        Process p = new ProcessBuilder(argv)
                .redirectErrorStream(true)
                .start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
        try {
            return p.waitFor() == 0 ? null : out;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted");
        }
    }

    /**
     * One git command's stdout, with {@code input} on stdin; null when it fails
     * (check-ignore's 1 is "none").
     */
    private byte[] gitBytes(Path cwd, byte[] input, String... args) {
        var argv = new ArrayList<String>(List.of("git", "-c", "core.hooksPath=/dev/null"));
        argv.addAll(List.of(args));
        try {
            var pb = new ProcessBuilder(argv)
                    .directory(cwd.toFile())
                    .redirectError(Redirect.DISCARD);
            pb.environment().clear();
            pb.environment().putAll(gitEnv());
            Process p = pb.start();
            var writer = Thread.ofVirtual().start(() -> {
                try (var os = p.getOutputStream()) {
                    if (input != null) {
                        os.write(input);
                    }
                } catch (IOException ignored) {
                    // git exited
                }
            });
            byte[] out = p.getInputStream().readAllBytes();
            int code = p.waitFor();
            writer.join(1000);
            boolean checkIgnore = args.length > 0 && args[0].equals("check-ignore");
            return code == 0 || checkIgnore && code == 1
                    ? out
                    : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * {@code build_warm}: after a new checkout with a warm script, build the
     * repository's warm template in the background when one is due, at the
     * agent's base and pins. One build per repository at a time; the agent
     * never waits for it.
     */
    private void buildWarm(Hosted a, String base, String repoKey,
                           Map<String, Object> spec) {
        Warm warm = a.warm;
        if (warm == null || a.owner != null || a.isHome) {
            return;
        }
        if (!warmBuilds.add(repoKey)) {
            return;
        }
        var pins = specPins(spec);
        Path checkouts = a.checkout.getParent();
        Thread.ofVirtual()
                .name("machine-warm-" + repoKey)
                .start(() -> {
                    try {
                        if (!warmBuildDue(repoKey, warm) || checkouts == null || !warmSupported(checkouts)) {
                            return;
                        }
                        long started = System.nanoTime();
                        if (warmBuild(repoKey, base, pins, warm.script())) {
                            System.getLogger("intentd.node-git").log(Level.INFO, "node: built a warm template for " + repoKey + " in " + (System.nanoTime() - started) / 1_000_000_000L + "s");
                        }
                    } catch (IOException | RuntimeException e) {
                        System.getLogger("intentd.node-git").log(Level.WARNING, "node: could not build a warm template for " + repoKey + ": " + e.getMessage());
                    } finally {
                        warmBuilds.remove(repoKey);
                    }
                });
    }

    /**
     * {@code warm_build}: add a template worktree at {@code base} with its
     * modules, run the script there, and publish it when it succeeds; a
     * failure keeps the previous template and records failed.json. Every
     * other build folder is renamed aside under the write lock, then deleted.
     */
    boolean warmBuild(String repoKey, String base, List<String[]> pins,
                      String script)
            throws IOException {
        Path cache = dir.resolve("cache").resolve(repoKey + ".git");
        Path wdir = warmDir(repoKey);
        Files.createDirectories(wdir);
        String build = "b"
                + System.currentTimeMillis()
                + String.format("%06d", System.nanoTime() % 1_000_000L)
                + "-"
                + ProcessHandle.current().pid();
        Path template = wdir.resolve(build);
        boolean published;
        IOException added = null;
        try {
            warmTemplate(cache, base, pins, template);
        } catch (IOException e) {
            added = e;
        }
        long now = System.currentTimeMillis() / 1000;
        if (added == null && runWarm(template, script)) {
            var state = new LinkedHashMap<String, Object>();
            state.put("build", build);
            state.put("scriptSha256", sha256Hex(script));
            state.put("builtAt", now);
            writeJson(wdir, "state.json", state);
            Files.deleteIfExists(wdir.resolve("failed.json"));
            published = true;
        } else {
            if (added != null) {
                System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not add the warm template: " + added.getMessage());
            }
            var failed = new LinkedHashMap<String, Object>();
            failed.put("scriptSha256", sha256Hex(script));
            failed.put("failedAt", now);
            writeJson(wdir, "failed.json", failed);
            published = false;
        }
        var keepState = warmState(repoKey);
        String keep = keepState == null ? null : (String) keepState.get("build");
        var old = new ArrayList<Path>();
        warmLock.writeLock().lock();
        try (var entries = Files.list(wdir)) {
            for (Path entry : entries.toList()) {
                String name = entry.getFileName().toString();
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS) || name.equals(keep)) {
                    continue;
                }
                if (name.startsWith(".old-")) {
                    old.add(entry);
                    continue;
                }
                Path aside = wdir.resolve(".old-" + name);
                try {
                    Files.move(entry, aside);
                    old.add(aside);
                } catch (IOException e) {
                    System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not set an old warm template aside: " + e.getMessage());
                }
            }
        } finally {
            warmLock.writeLock().unlock();
        }
        for (Path path : old) {
            deleteTree(path);
        }
        // The deleted templates' worktree records go.
        run(cache, gitEnv(), "git", "worktree", "prune");
        for (String[] pin : pins) {
            Path module = dir.resolve("modules").resolve(pin[1] + ".git");
            if (Files.isDirectory(module)) {
                run(module, gitEnv(), "git", "worktree", "prune");
            }
        }
        return published;
    }

    /**
     * {@code warm_template}: the template's worktree at {@code base} and its
     * modules at their pins.
     */
    private void warmTemplate(Path cache, String base, List<String[]> pins,
            Path template)
            throws IOException {
        git(cache, "worktree", "add", "--quiet", "--detach",
                template.toString(), base);
        for (String[] pin : pins) {
            String path = pin[0];
            ensureNoSymlink(template, path);
            String parentPath = "";
            for (String[] other : pins) {
                if (nestedIn(path, other[0]) && other[0].length() > parentPath.length()) {
                    parentPath = other[0];
                }
            }
            Path parent = parentPath.isEmpty() ? template : template.resolve(parentPath);
            String rel = parentPath.isEmpty() ? path : path.substring(parentPath.length() + 1);
            String staged = run(parent, gitEnv(), "git", "ls-files", "--stage",
                    "--", ":(literal)" + rel);
            if (staged == null) {
                throw new IOException("git ls-files failed in " + parent);
            }
            if (!staged.startsWith("160000 ")) {
                continue;
            }
            Path module = dir.resolve("modules").resolve(pin[1] + ".git");
            Path target = template.resolve(path);
            if (Files.exists(target)) {
                Files.delete(target);
            }
            git(module, "worktree", "add", "--quiet", "--detach",
                    target.toString(), pin[2]);
            enableWorktreeConfig(parent);
            git(parent, "config", "--worktree", "submodule." + pin[3] + ".active", "true");
            git(parent, "config", "--worktree", "submodule." + pin[3] + ".fetchRecurseSubmodules", "false");
            git(parent, "config", "--worktree", "fetch.recurseSubmodules", "false");
        }
    }

    /** Written aside, then renamed over. */
    private static void writeJson(Path wdir, String name, Map<String, Object> value) throws IOException {
        Path staged = wdir.resolve("." + name + ".tmp");
        Files.writeString(staged, Json.write(value));
        Files.move(staged, wdir.resolve(name), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    /**
     * {@code setup::run_warm}: the warm script in the template {@code dir},
     * with the setup script's shell and environment and
     * {@code INTENT_REPO_CACHE_WARM=1}, in its own process group, for at most
     * an hour. The script file is written beside {@code dir}. Returns whether
     * it exited with 0.
     */
    private boolean runWarm(Path dir, String script) {
        Path file = dir.getParent().resolve(".warm-" + UUID.randomUUID() + ".sh");
        try {
            Files.writeString(file, script);
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rwx------"));
        } catch (IOException e) {
            System.getLogger("intentd.node-git").log(Level.WARNING, "node: could not write the warm script: " + e.getMessage());
            return false;
        }
        var tail = new StringBuilder();
        boolean ok = false;
        boolean timedOut = false;
        try {
            var vars = new LinkedHashMap<String, String>();
            vars.put("WORKTREE_PATH", dir.toString());
            vars.put("INTENT_REPO_CACHE_WARM", "1");
            vars.put("INTENT_REMOTE_MACHINE", "1");
            var overlay = ScriptRuns.envOverlay(dir, vars);
            var pb = new ProcessBuilder(Workloads.wrap(Kind.CACHE_WARM, List.of("/bin/sh", "-c", SetupService.SETUP_SCRIPT_WRAPPER, "sh", file.toString())))
                    .directory(dir.toFile())
                    .redirectErrorStream(true);
            ScriptRuns.scrubbedExcept(overlay).forEach(pb.environment()::remove);
            for (var e : overlay) {
                pb.environment().put(e.getKey(), e.getValue());
            }
            pb.environment().remove(NodeGit.SOCKET_ENV);
            Process p = pb.start();
            p.getOutputStream().close();
            var reader = Thread.ofVirtual().start(() -> {
                char[] buf = new char[4096];
                try (var in = new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8)) {
                    int n;
                    while ((n = in.read(buf)) > 0) {
                        synchronized (tail) {
                            tail.append(buf, 0, n);
                            if (tail.length() > WARM_TAIL_CHARS) {
                                tail.delete(0, tail.length() - WARM_TAIL_CHARS);
                            }
                        }
                    }
                } catch (IOException e) {
                    // the process went away
                }
            });
            if (!p.waitFor(WARM_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                timedOut = true;
            } else {
                ok = p.exitValue() == 0;
            }
            killScript(p);
            reader.join(2_000);
        } catch (IOException e) {
            System.getLogger("intentd.node-git").log(Level.WARNING, "node: could not start the warm script: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // best effort
            }
        }
        if (!ok) {
            String output;
            synchronized (tail) {
                output = tail.toString().strip();
            }
            System.getLogger("intentd.node-git").log(Level.WARNING, "node: the warm script failed (timedOut=" + timedOut + "): " + output + "; the machine keeps its previous warm template");
        }
        return ok;
    }

    /**
     * {@code forge::SEED_REF}: GitHub's default branch in a machine cache,
     * outside every agent's prefix.
     */
    static final String SEED_REF = "refs/intent/forge-seed/HEAD";

    /** {@code forge::SEED_TIMEOUT}. */
    static final long SEED_TIMEOUT_SECONDS = 300;

    /**
     * {@code forge::GIT_BASE_ENV}: another host than {@code
     * https://github.com/}; the token is then not offered.
     */
    static final String GIT_BASE_ENV = "INTENTD_GITHUB_GIT_BASE_URL";

    /** One setup-output progress line (a launch with a prepared checkout). */
    private void progress(Hosted a, String line) {
        setupOutput(a, a.setupSeq++, line + "\n");
    }

    /**
     * {@code launch.forgeModules} / {@code forgeFetchModules}: each
     * {@code {path, moduleKey, remoteUrl}} on GitHub; anything else is
     * ignored (a machine from before ignores the member).
     */
    static List<String[]> forgeModules(Object raw) {
        var out = new ArrayList<String[]>();
        if (raw instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> m
                        && m.get("moduleKey") instanceof String key
                        && m.get("remoteUrl") instanceof String url
                        && FORGE_REMOTE.matcher(url).matches()) {
                    out.add(new String[] {key, url});
                }
            }
        }
        return List.copyOf(out);
    }

    /**
     * {@code CheckoutCache::seed} (intentd fec8cc1f1): before a new checkout
     * fetches from head, fetch GitHub's default branch into each cache (the
     * superproject's and each pinned submodule's with a GitHub URL) that
     * lacks the commit it is about to check out, all at once, so head then
     * sends only what that branch lacks. A failure only means head sends
     * that repository whole.
     */
    private void seedFromForge(Hosted a, String repoKey, String base,
            Map<String, Object> spec, boolean report) {
        String url = a.forge != null ? a.forge.get("remoteUrl") : a.forgeFetch;
        if (url == null) {
            return;
        }
        var wanted = new ArrayList<String[]>();
        wanted.add(new String[] {dir.resolve("cache")
                .resolve(repoKey + ".git")
                .toString(),
                url, base
            });
        if (spec != null && spec.get("submodules") instanceof List<?> pins) {
            for (Object o : pins) {
                if (o instanceof Map<?, ?> pin && pin.get("moduleKey") instanceof String key && pin.get("commit") instanceof String commit) {
                    for (String[] m : a.forgeSeedModules) {
                        if (m[0].equals(key)) {
                            wanted.add(new String[] {dir.resolve("modules")
                                    .resolve(key + ".git")
                                    .toString(),
                                    m[1], commit
                                });
                            break;
                        }
                    }
                }
            }
        }
        boolean isGitLab = a.forge != null && a.forge.get("gitlab") != null;
        String forgeName = isGitLab ? "GitLab" : "GitHub";
        String rawToken = isGitLab ? gitlabForgeToken : forgeToken;
        String token = rawToken != null && usableForgeToken(rawToken)
                ? rawToken
                : null;
        long started = System.nanoTime();
        int failed = 0;
        var fetches = new ArrayList<Future<Boolean>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (String[] w : wanted) {
                Path cache = Path.of(w[0]);
                if (Files.isDirectory(cache)) {
                    if (run(cache, gitEnv(), "git", "cat-file", "-e",
                            w[2] + "^{commit}")
                            != null) {
                        continue;
                    }
                } else {
                    try {
                        ensureBare(cache);
                    } catch (IOException e) {
                        System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not create a cache to seed: " + e.getMessage());
                        failed++;
                        continue;
                    }
                }
                if (fetches.isEmpty() && report) {
                    progress(a, "Fetching from " + forgeName + "\u2026");
                }
                fetches.add(pool.submit(() -> seedFetch(cache, w[1], token)));
            }
            int fetched = 0;
            for (var f : fetches) {
                try {
                    if (f.get()) {
                        fetched++;
                    } else {
                        failed++;
                    }
                } catch (ExecutionException e) {
                    failed++;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failed++;
                }
            }
            if (report && fetched > 0) {
                progress(a, "Fetched from " + forgeName + " in " + (System.nanoTime() - started) / 1_000_000_000L + "s");
            }
        }
        if (report && failed > 0) {
            progress(a, "Could not fetch from GitHub; fetching it from the backend");
        }
    }

    /**
     * {@code forge::seed}: one bounded fetch of GitHub's default branch into
     * {@link #SEED_REF}.
     */
    private boolean seedFetch(Path cache, String url, String token) {
        String gitBase = System.getenv(GIT_BASE_ENV);
        if (gitBase != null && !gitBase.isEmpty()) {
            url = url.replaceFirst(Pattern.quote("https://github.com/"), Matcher.quoteReplacement(gitBase));
            token = null;
        }
        var argv = new ArrayList<String>(List.of("git", "-C", cache.toString(), "-c", "core.hooksPath=/dev/null"));
        if (token != null) {
            argv.addAll(List.of("-c", "credential.https://github.com.helper=", "-c", GitHub.TOKEN_HELPER_CONFIG));
        }
        argv.addAll(
                List.of(
                        "-c",
                        "http.lowSpeedLimit=1024",
                        "-c",
                        "http.lowSpeedTime=30",
                        "fetch",
                        "--quiet",
                        "--no-tags",
                        "--no-write-fetch-head",
                        "--no-recurse-submodules",
                        "--no-auto-gc",
                        url,
                        "+HEAD:" + SEED_REF));
        try {
            var pb = new ProcessBuilder(argv)
                    .directory(cache.toFile())
                    .redirectErrorStream(true);
            pb.environment().clear();
            pb.environment().putAll(gitEnv());
            if (token != null) {
                pb.environment().put(GitHub.TOKEN_ENV, token);
            }
            Process p = pb.start();
            var drain = Thread.ofVirtual().start(() -> {
                try {
                    p.getInputStream().transferTo(OutputStream.nullOutputStream());
                } catch (IOException ignored) {
                    // the process is gone
                }
            });
            if (!p.waitFor(SEED_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not seed a cache from GitHub: the GitHub fetch timed out");
                return false;
            }
            drain.join(1000);
            if (p.exitValue() != 0) {
                System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not seed a cache from GitHub: git fetch exited " + p.exitValue());
                return false;
            }
            return true;
        } catch (IOException e) {
            System.getLogger("intentd.node-git").log(Level.WARNING, "node git: could not seed a cache from GitHub: " + e.getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** The size of {@code cache}'s object store, in bytes. */
    static long objectBytes(Path cache) {
        Path objects = cache.resolve("objects");
        if (!Files.isDirectory(objects)) {
            return 0;
        }
        try (var walk = Files.walk(objects)) {
            return walk.filter(Files::isRegularFile)
                       .mapToLong(x -> {
                           try {
                               return Files.size(x);
                           } catch (IOException e) {
                               return 0;
                           }
                       })
                       .sum();
        } catch (IOException | UncheckedIOException e) {
            return 0;
        }
    }

    /** {@code checkout::size}: bytes for a progress line. */
    static String size(long bytes) {
        long mib = 1L << 20;
        if (bytes < mib) {
            return (bytes + 1023) / 1024 + " KiB";
        }
        long tenths = bytes * 10 / mib;
        return tenths / 10 + "." + tenths % 10 + " MiB";
    }

    /**
     * Fetches the agent's base into the repository cache and makes its worktree
     * at {@code base}.
     */
    Path checkout(String ws, String agentId, String base,
                  String repoKey)
            throws IOException {
        Path cache = dir.resolve("cache").resolve(repoKey + ".git");
        ensureBare(cache);
        String url = new Remote(ws, agentId).url();
        String prefix = "refs/intent/ws/" + ws + "/agents/" + agentId + "/";
        git(cache, "fetch", "-q", "--no-tags", url,
                "+" + prefix + "base:" + prefix + "base");
        Path checkout = dir.resolve("agents")
                           .resolve(agentId)
                           .resolve("checkout");
        var hosted = agents.get(agentId);
        if (hosted != null) {
            hosted.cache = cache;
        }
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
            if (a.profile != null) {
                a.profile.applyTo(env);
            }
        } else {
            String policy = setting.apply("remoteAgents.permission") instanceof String s && s.equals("denyAll")
                    ? "deny"
                    : "allow";
            Launch launch;
            try {
                launch = ProviderLaunch.build(provider, model, effort, a.checkout, policy, setting,
                        null, null, null, a.profile);
            } catch (ProviderLaunch.Failure e) {
                throw new IllegalStateException(e.getMessage());
            }
            argv = launch.argv;
            env = new LinkedHashMap<>(launch.env);
        }
        // The agent's own temp folder, in its own agent directory (a sharing agent's too).
        Path tmp = dir.resolve("agents")
                      .resolve(a.agentId)
                      .resolve("tmp");
        try {
            Files.createDirectories(tmp);
        } catch (IOException ignored) {
            // The provider starts without it.
        }
        env.put("TMPDIR", tmp.toString());
        env.put("TMP", tmp.toString());
        env.put("TEMP", tmp.toString());
        forgeEnv(a, env);
        var identity = a.gitIdentity;
        if (identity != null) {
            // Intent's launch wiring: over inherited values, never written to git config.
            env.put("GIT_AUTHOR_NAME", identity[0]);
            env.put("GIT_COMMITTER_NAME", identity[0]);
            env.put("GIT_AUTHOR_EMAIL", identity[1]);
            env.put("GIT_COMMITTER_EMAIL", identity[1]);
        }
        var pb = new ProcessBuilder(Workloads.wrap(Kind.AGENT, argv)).directory(a.checkout.toFile());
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
                Object paramsObj = n.get("params");
                if (protocol() >= Executor.AGENT_WORKERS_PROTOCOL
                        && paramsObj instanceof Map<?, ?> pm
                        && pm.get("update") instanceof Map<?, ?> upd
                        && upd.get("sessionUpdate") instanceof String su
                        && AgentWorkers.WORKER_UPDATES.contains(su)
                        && a.workerConnectionGeneration != null) {
                    var wb = body("workerEvent");
                    wb.put("connectionGeneration", a.workerConnectionGeneration);
                    wb.put("sessionId", pm.get("sessionId") instanceof String sid ? sid : a.sessionId);
                    wb.put("update", upd);
                    wb.put("receivedAtMs", System.currentTimeMillis());
                    journal(a, a.turnId, wb);
                }
                var b = body("notification");
                b.put("notification", paramsObj);
                journal(a, a.turnId, b);
            }
        });
        a.conn.onRequest(r -> onRequest(a, r));
        boolean wantWorkers = protocol() >= Executor.AGENT_WORKERS_PROTOCOL;
        var init = AgentRuntime.initialize(a.conn, wantWorkers);
        boolean steerSupported = init != null
                && init.get("_meta") instanceof Map<?, ?> meta
                && meta.get("steering") instanceof Map<?, ?> st
                && Boolean.TRUE.equals(st.get("supported"));
        a.steerable = steerSupported;
        try {
            a.conn.request("authenticate", Map.of("methodId", "none"));
        } catch (AcpConnection.Failure ignored) {
            // Providers without authenticate.
        }
        var mcp = startMcp(a);
        String loadedSession = null;
        if (a.reloadSession) {
            String recorded = readRecordedSessionId(a.agentId);
            if (recorded != null) {
                try {
                    AcpSession.loadSession(a.conn, recorded, a.checkout.toString(), mcp, a.sessionMeta);
                    loadedSession = recorded;
                } catch (AcpConnection.Failure ignored) {
                    // Fall back to a fresh session if the recorded session cannot be reloaded.
                }
            }
        }
        if (loadedSession != null) {
            a.sessionId = loadedSession;
        } else {
            var created = AcpSession.newSession(a.conn, a.checkout.toString(), mcp, a.sessionMeta);
            a.sessionId = (String) created.get("sessionId");
        }
        if (a.sessionId != null) {
            writeRecordedSessionId(a.agentId, a.sessionId);
        }
        if (wantWorkers && a.sessionId != null) {
            String gen = UUID.randomUUID().toString();
            a.workerConnectionGeneration = gen;
            var wsBody = body("workerSession");
            wsBody.put("connectionGeneration", gen);
            wsBody.put("sessionId", a.sessionId);
            if (init != null && init.get("agentInfo") instanceof Map<?, ?> info) {
                if (info.get("name") instanceof String name) {
                    wsBody.put("adapterName", name);
                }
                if (info.get("version") instanceof String ver) {
                    wsBody.put("adapterVersion", ver);
                }
            }
            wsBody.put("asyncTasksSupported", true);
            journal(a, null, wsBody);
        }
        if (protocol() >= Executor.STEERING_PROTOCOL) {
            var stBody = body("steering");
            stBody.put("supported", steerSupported);
            journal(a, null, stBody);
        }
        Process p = a.process;
        p.onExit().thenRun(() -> {
            var bridge = a.bridge;
            if (bridge != null && a.process == p) {
                a.bridge = null;
                bridge.close();
                for (var proxyBridge : a.proxyBridges) {
                    proxyBridge.close();
                }
                a.proxyBridges.clear();
            }
            if (!a.stopping && a.process == p) {
                exited(a, p.exitValue(), null);
            } else if (a.process == p && runtime != null && agents.get(a.agentId) == a) {
                runtime.releaseRemote(admissionKey(a.agentId));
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
        boolean secretsOn = protocol() >= SECRETS_PROTOCOL;
        var features = Features.of(k -> k.equals("secretRequests") && !secretsOn
                ? Boolean.FALSE
                : af.get(k));
        boolean secretEnv = features.secretRequests() && features.hostExec() && !a.isSubAgent;
        var bindings = new NodeWorkspaceApi(
                a.workspaceId,
                a.checkout,
                new Forwarder() {
                    @Override
                    public Object call(String method, Object args) {
                        return forward(a.agentId, method, args);
                    }

                    @Override
                    public int protocol() {
                        return MachineRunner.this.protocol();
                    }

                    @Override
                    public Map<String, Object> awaitSetup(long waitMs) {
                        return MachineRunner.this.awaitSetup(a.agentId, waitMs);
                    }
                },
                runtime,
                () -> push(a),
                a.agentId,
                secretEnv ? name -> heldSecret(a.agentId, name) : null,
                a.gitIdentity);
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
                .machineModels(false)
                .renamableSpecHelp(AgentRuntime.renamableSpecHelp(a.harnessVersion));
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
        var servers = McpConfig.workspaceServers(binary, bridge.connectAddr(), bridge.authToken());
        // nodeProtocol 11: the user's MCP servers, each a local proxy whose tools/list and tools/call run in the backend's hub.
        for (Object o : a.mcpProxies) {
            var proxy = (Map<?, ?>) o;
            String name = (String) proxy.get("name");
            String serverId = (String) proxy.get("serverId");
            if (servers.containsKey(name)) {
                continue;
            }
            McpBridge pb;
            try {
                pb = McpBridge.serve(message -> proxyHandle(a, name, serverId, message), MCP_PROXY_LINK_TIMEOUT.plusSeconds(30));
            } catch (IOException e) {
                continue;
            }
            a.proxyBridges.add(pb);
            var entry = McpConfig.workspaceServers(binary, pb.connectAddr(), pb.authToken()).get("workspace-mcp");
            servers.put(name, entry);
        }
        return McpConfig.toAcpSession(servers);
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
        long acceptedCancel;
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
            acceptedCancel = a.cancelSeq;
        }
        @SuppressWarnings("unchecked")
        var prompt = (List<Object>) blocks;
        Thread.ofVirtual()
                .name("machine-turn-" + agentId)
                .start(() -> {
                    var b = body("turnEnded");
                    try {
                        boolean cancelledBeforeProvider;
                        synchronized (a) {
                            cancelledBeforeProvider = a.cancelSeq != acceptedCancel;
                        }
                        if (cancelledBeforeProvider) {
                            b.put("stopReason", "cancelled");
                        } else {
                            List<Object> turnBlocks = prompt;
                            String catalog = a.skillCatalog;
                            String forgeNote = a.forgeNote;
                            if (catalog != null || forgeNote != null) {
                                // The machine's skills catalog and the GitHub branch note ride the first prompt of each
                                // provider session.
                                a.skillCatalog = null;
                                a.forgeNote = null;
                                turnBlocks = new ArrayList<Object>();
                                if (forgeNote != null) {
                                    turnBlocks.add(Map.of("type", "text", "text", forgeNote));
                                }
                                if (catalog != null) {
                                    turnBlocks.add(Map.of("type", "text", "text", catalog));
                                }
                                turnBlocks.addAll(prompt);
                            }
                            var outcome = AcpSession.prompt(a.conn, a.sessionId, turnBlocks, new Activity());
                            b.put("stopReason", outcome.stopReason());
                            if (outcome.usage() != null) {
                                b.put("usage", outcome.usage());
                            }
                            if (outcome.meta() != null) {
                                b.put("meta", outcome.meta());
                            }
                        }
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
    boolean push(Hosted agent) {
        // A sharing agent has no refs of its own: its checkout is pushed to the owner's.
        Hosted a = agent.owner != null && (agent.ownerIsHome ? homes.get(agent.owner) : agents.get(agent.owner)) instanceof Hosted owner
                ? owner
                : agent;
        if (a.checkout == null) {
            return false;
        }
        if (a.isHome) {
            try (var ignored = homeOpenLocks.lock(a.agentId, "push")) {
                synchronized (a.pushLock) {
                    return pushChecked(a);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        synchronized (a.pushLock) {
            return pushChecked(a);
        }
    }

    private boolean pushChecked(Hosted a) {
        try {
            // Leaves first (nodeProtocol 10): each pinned submodule, deepest first, then the superproject,
            // whose wip tree names each submodule's wip commit.
            var gitlinks = new LinkedHashMap<String, String>();
            var pins = new ArrayList<Object>(a.pins);
            Collections.reverse(pins);
            for (Object o : pins) {
                var pin = (Map<?, ?>) o;
                String path = (String) pin.get("path");
                Path at = a.checkout.resolve(path);
                if (!Files.exists(at.resolve(".git"))) {
                    continue;
                }
                var remote = new Remote(a.workspaceId, a.agentId, (String) pin.get("moduleKey"));
                String wip = pushRepo(
                        at,
                        remote,
                        a.checkout.getParent().resolve("wip-" + pin.get("moduleKey") + ".index"),
                        Map.of());
                if (wip != null) {
                    gitlinks.put(path, wip);
                }
            }
            String wip = pushRepo(
                    a.checkout,
                    a.isHome ? Remote.home(a.workspaceId, a.agentId, null) : new Remote(a.workspaceId, a.agentId),
                    a.checkout.getParent().resolve("wip.index"),
                    gitlinks);
            if (a.isHome) {
                // Each push of the home checkout is journaled for lastBackupAt.
                a.lastWip = wip;
                var pushed = body("homePushed");
                String head = headOf(a.checkout);
                if (head != null) {
                    pushed.put("head", head);
                }
                if (wip != null) {
                    pushed.put("wip", wip);
                }
                journal(a, null, pushed);
            }
            return true;
        } catch (IOException ignored) {
            // The next turn pushes again.
            return false;
        }
    }

    /**
     * Pushes {@code head} (HEAD) and a {@code wip} commit of the working tree;
     * the wip commit or null.
     */
    private String pushRepo(Path workdir, Remote remote, Path index,
                            Map<String, String> gitlinks)
            throws IOException {
        return pushRepoTo(workdir, remote, index, gitlinks, "head", "wip");
    }

    /**
     * {@link #pushRepo} to the refs {@code headName} and {@code wipName} under
     * the remote's prefix.
     */
    private String pushRepoTo(Path workdir, Remote remote, Path index,
            Map<String, String> gitlinks, String headName, String wipName)
            throws IOException {
        String prefix = remote.prefix();
        String url = remote.url();
        git(workdir, "push", "-q", "--force", url,
                "HEAD:" + prefix + headName);
        var env = gitEnv();
        env.put("GIT_INDEX_FILE", index.toString());
        if (run(workdir, env, "git", "add", "-A") == null) {
            return null;
        }
        for (var link : gitlinks.entrySet()) {
            run(workdir, env, "git", "update-index", "--cacheinfo",
                    "160000," + link.getValue() + "," + link.getKey());
        }
        String tree = run(workdir, env, "git", "write-tree");
        if (tree == null) {
            return null;
        }
        // A clean tree's wip is HEAD itself (intentd node_git push_repository): no new commit, so an idle
        // agent leaves nothing the remotes do not hold.
        String headTree = run(workdir, env, "git", "rev-parse", "--verify", "HEAD^{tree}");
        String commit;
        if (headTree != null && headTree.strip().equals(tree.strip())) {
            commit = run(workdir, env, "git", "rev-parse", "--verify", "HEAD^{commit}");
        } else {
            var cenv = new LinkedHashMap<String, String>(env);
            cenv.put("GIT_AUTHOR_NAME", "Intent");
            cenv.put("GIT_AUTHOR_EMAIL", "noreply@intent.invalid");
            cenv.put("GIT_COMMITTER_NAME", "Intent");
            cenv.put("GIT_COMMITTER_EMAIL", "noreply@intent.invalid");
            commit = run(workdir, cenv, "git", "commit-tree", tree.strip(),
                    "-p", "HEAD", "-m", "wip");
        }
        if (commit == null) {
            return null;
        }
        git(workdir, "push", "-q", "--force", url,
                commit.strip() + ":" + prefix + wipName);
        return commit.strip();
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

    /**
     * Protocol 9: a final stop pushes the agent's work, then removes its
     * checkout.
     */
    static final int FINAL_STOP_PROTOCOL = 9;

    static final long FINAL_PUSH_MS = 60_000;
    static final long PLAIN_EXIT_PUSH_MS = 20_000;

    private String readRecordedSessionId(String agentId) {
        try {
            Path f = dir.resolve("agents")
                        .resolve(agentId)
                        .resolve("session.json");
            if (!Files.isRegularFile(f)) {
                return null;
            }
            if (Json.parse(Files.readString(f)) instanceof Map<?, ?> m && m.get("sessionId") instanceof String sid && !sid.isBlank()) {
                return sid;
            }
        } catch (Exception ignored) {
            // Unreadable or absent session record.
        }
        return null;
    }

    private void writeRecordedSessionId(String agentId, String sessionId) {
        try {
            Path f = dir.resolve("agents")
                        .resolve(agentId)
                        .resolve("session.json");
            Files.createDirectories(f.getParent());
            Files.writeString(f, Json.write(Map.of("sessionId", sessionId)));
        } catch (Exception ignored) {
            // Best-effort session persistence for node restart recovery.
        }
    }

    private void stop(NodeLink l, Map<String, Object> f) {
        String agentId = String.valueOf(f.get("agentId"));
        String stopId = String.valueOf(f.get("stopId"));
        boolean fin = f.containsKey("final");
        if (fin && (!Boolean.TRUE.equals(f.get("final")) || l.protocol < FINAL_STOP_PROTOCOL)) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        if (fin) {
            agentHomes.remove(agentId);
            endSecrets(agentId);
            var gone = agents.get(agentId);
            if (gone != null) {
                closeForgeSocket(gone);
            }
            stopScriptsOf(agentId, l);
            // An owner's final stop first stops every agent that shares its checkout, as a plain stop does.
            for (var sharer : List.copyOf(agents.values())) {
                if (agentId.equals(sharer.owner)) {
                    stopScriptsOf(sharer.agentId, l);
                    if (sharer.process != null && sharer.process.isAlive()) {
                        sharer.stopping = true;
                        killScript(sharer.process);
                        exited(sharer, sharer.process.isAlive() ? null : sharer.process.exitValue(),
                                null);
                    }
                    sharer.checkout = null;
                }
            }
        }
        var a = agents.get(agentId);
        boolean running = a != null && a.process != null && a.process.isAlive();
        var setupProcess = a == null ? null : a.setupProcess;
        if (setupProcess != null) {
            a.stopping = true;
            killScript(setupProcess);
        }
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
        String finalPush = null;
        if (fin) {
            if (a == null || a.checkout == null) {
                finalPush = "skipped";
            } else {
                var pushed = CompletableFuture.supplyAsync(() -> push(a),
                        r -> Thread.ofVirtual().start(r));
                try {
                    finalPush = pushed.get(FINAL_PUSH_MS, TimeUnit.MILLISECONDS) ? "pushed" : "failed";
                } catch (Exception e) {
                    finalPush = "failed";
                }
                if (a.owner != null) {
                    // A sharing agent's final stop removes only its own directory, never the shared checkout.
                    deleteTree(dir.resolve("agents").resolve(agentId));
                } else if (!removeCheckout(a)) {
                    // No ack: the backend's resend retries the whole final stop.
                    return;
                }
            }
            agents.remove(agentId);
        } else if (a != null && a.checkout != null) {
            // #4225: on plain stop, schedule a background home backup for home-sharing agents
            // without blocking stopAck, and bound standalone plain-stop exit pushes to PLAIN_EXIT_PUSH_MS.
            if (a.ownerIsHome) {
                var home = homes.get(a.owner);
                if (home != null) {
                    Thread.ofVirtual()
                            .name("home-backup-" + home.agentId)
                            .start(() -> push(home));
                }
            } else {
                var pushed = CompletableFuture.supplyAsync(() -> push(a),
                        r -> Thread.ofVirtual().start(r));
                try {
                    pushed.get(PLAIN_EXIT_PUSH_MS, TimeUnit.MILLISECONDS);
                } catch (Exception ignored) {
                    // Bounded plain-stop exit push; never block stopAck beyond PLAIN_EXIT_PUSH_MS.
                }
            }
        }
        var ack = new LinkedHashMap<String, Object>();
        ack.put("type", "stopAck");
        ack.put("stopId", stopId);
        ack.put("agentId", agentId);
        ack.put("outcome", running ? "stopped" : "not-running");
        if (finalPush != null) {
            ack.put("finalPush", finalPush);
        }
        l.send(ack);
    }

    /**
     * Removes the agent's worktree from its cache and deletes its directory;
     * false when it stays.
     */
    private boolean removeCheckout(Hosted a) {
        for (var e : ptyAgents.entrySet()) {
            if (a.agentId.equals(e.getValue())) {
                var state = homePtys.get(e.getKey());
                if (state != null) {
                    try {
                        ptys().signal(state.ptyId, "kill");
                    } catch (RuntimeException ignored) {
                        // already ending
                    }
                }
            }
        }
        Path checkout = a.checkout;
        if (a.cache != null) {
            try {
                git(a.cache, "worktree", "remove", "--force", checkout.toString());
            } catch (IOException e) {
                // Deleted below; the prune drops the stale worktree entry.
            }
            try {
                // The agent-local GitHub branch goes with its checkout (nodeProtocol 15).
                String localBranch = forgeBranch(a.agentId);
                if (run(a.cache, gitEnv(), "git", "rev-parse", "--verify",
                        "-q", "refs/heads/" + localBranch)
                        != null) {
                    git(a.cache, "branch", "-D", localBranch);
                }
                run(a.cache, gitEnv(), "git", "config", "--local",
                        "--remove-section", "branch." + localBranch);
            } catch (IOException e) {
                // A stale branch stays in the cache.
            }
        }
        Path agentDir = checkout.getParent();
        try {
            if (Files.exists(agentDir)) {
                try (var walk = Files.walk(agentDir)) {
                    for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(p);
                    }
                }
            }
            if (a.cache != null) {
                git(a.cache, "worktree", "prune");
            }
        } catch (IOException e) {
            return !Files.exists(checkout);
        }
        a.checkout = null;
        return true;
    }

    /** Revocation: every agent of this credential stops. */
    void stopAll() {
        for (var a : agents.values()) {
            if (a.process != null && a.process.isAlive()) {
                a.stopping = true;
                a.process.destroyForcibly();
            }
        }
        stopScripts(null);
    }

    // ---- saved scripts (node-link.md "Saved scripts (nodeProtocol 8)") ---------------------------

    /** Largest {@code data} of one {@code scriptOutput} frame. */
    static final int SCRIPT_CHUNK = 64 * 1024;

    /** How long a stopped script's group gets after SIGTERM before SIGKILL. */
    static final long SCRIPT_GRACE_MS = 5_000;

    /**
     * One script process: its triple, the link it was started on, and the
     * process.
     */
    private record ScriptRun(String agentId, String scriptId, String spawnId,
            NodeLink link, Process process) {
        String key() {
            return agentId + "\u0000" + scriptId + "\u0000" + spawnId;
        }
    }

    private final Map<String, ScriptRun> scripts = new ConcurrentHashMap<>();

    private static Path safeReal(Path p) {
        try {
            return p.toRealPath();
        } catch (IOException e) {
            return p;
        }
    }

    /**
     * The owner key of a home run (nodeProtocol 19): it never collides with an
     * agent id.
     */
    static String homeOwner(String ws, String homeId) {
        return "\u0001home\u0000" + ws + "\u0000" + homeId;
    }

    private static Map<String, Object> scriptFrame(String type, String agentId, String scriptId,
            String spawnId) {
        var f = new LinkedHashMap<String, Object>();
        f.put("type", type);
        if (agentId.startsWith("\u0001home\u0000")) {
            // A home run's frames carry workspaceId + homeId instead of agentId.
            String[] parts = agentId.split("\u0000", -1);
            f.put("workspaceId", parts[1]);
            f.put("homeId", parts[2]);
        } else {
            f.put("agentId", agentId);
        }
        f.put("scriptId", scriptId);
        f.put("spawnId", spawnId);
        return f;
    }

    private static void scriptRefused(NodeLink l, String agentId, String scriptId,
            String spawnId, String error) {
        var f = scriptFrame("scriptExited", agentId, scriptId, spawnId);
        f.put("error", error);
        l.send(f);
    }

    @SuppressWarnings("unchecked")
    private void scriptStart(NodeLink l, Map<String, Object> f) {
        for (Object k : f.keySet()) {
            if (!List.of("type", "agentId", "workspaceId", "homeId", "scriptId", "spawnId",
                    "command", "mode", "cwd", "env", "secretEnv")
                    .contains(k)) {
                throw new IllegalArgumentException("node-link-protocol");
            }
        }
        boolean homeRun = f.containsKey("workspaceId") || f.containsKey("homeId");
        if (homeRun
                && (f.containsKey("agentId")
                        || protocol() < HOMES_PROTOCOL
                        || !(f.get("workspaceId") instanceof String)
                        || !(f.get("homeId") instanceof String))) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        String owner = homeRun
                ? homeOwner((String) f.get("workspaceId"), (String) f.get("homeId"))
                : f.get("agentId") instanceof String ag ? ag : null;
        if (owner == null
                || !(f.get("scriptId") instanceof String scriptId)
                || !(f.get("spawnId") instanceof String spawnId)
                || !(f.get("command") instanceof String command)
                || !("command".equals(f.get("mode")) || "service".equals(f.get("mode")))
                || f.get("cwd") != null && !(f.get("cwd") instanceof String)
                || f.get("env") != null && !(f.get("env") instanceof List<?>)
                || f.get("secretEnv") != null && !(f.get("secretEnv") instanceof List<?>)) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        var env = new ArrayList<String[]>();
        if (f.get("env") instanceof List<?> list) {
            for (Object o : list) {
                if (!(o instanceof Map<?, ?> e)
                        || e.size() != 2
                        || !(e.get("key") instanceof String k)
                        || !(e.get("value") instanceof String v)) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
                env.add(new String[] {k, v});
            }
        }
        var secretEnv = new ArrayList<String[]>();
        if (f.get("secretEnv") instanceof List<?> list) {
            for (Object o : list) {
                if (!(o instanceof Map<?, ?> e)
                        || e.size() != 2
                        || !(e.get("variable") instanceof String varName)
                        || !(e.get("secretName") instanceof String secretName)) {
                    throw new IllegalArgumentException("node-link-protocol");
                }
                secretEnv.add(new String[] {varName, secretName});
            }
        }
        String agentId = owner;
        var a = homeRun ? homes.get((String) f.get("homeId")) : agents.get(agentId);
        Path checkout = a == null ? null : a.checkout;
        if (!homeRun && (checkout == null || !Files.isDirectory(checkout))) {
            String mappedHome = agentHomes.get(agentId);
            if (mappedHome != null) {
                var h = homes.get(mappedHome);
                if (h != null) {
                    checkout = h.checkout;
                }
            }
        }
        if (checkout == null || !Files.isDirectory(checkout)) {
            scriptRefused(l, agentId, scriptId, spawnId,
                    homeRun ? "node-script-agent-unknown: the home has no checkout on this machine" : "node-script-agent-unknown: the agent has no checkout on this machine");
            return;
        }
        Path cwd = checkout;
        if (f.get("cwd") instanceof String rel && !rel.isEmpty()) {
            Path r = Path.of(rel);
            Path full = checkout.resolve(r).normalize();
            if (r.isAbsolute() || !full.startsWith(checkout)) {
                scriptRefused(l, agentId, scriptId, spawnId, "node-script-invalid-cwd: " + rel + " is not inside the agent's checkout");
                return;
            }
            cwd = full;
        }
        // The shell and environment the daemon gives its own saved scripts, with the frame's env over it in order.
        String shell = ScriptRuns.defaultShell();
        var argv = new ArrayList<String>(List.of(shell));
        argv.addAll(ScriptRuns.shellArgs(shell, command));
        var scriptEnv = new LinkedHashMap<String, String>();
        for (var e : env) {
            scriptEnv.put(e[0], e[1]);
        }
        StreamingSecretRedactor redactor = null;
        if (!secretEnv.isEmpty()) {
            if (!"command".equals(f.get("mode"))) {
                scriptRefused(l, agentId, scriptId, spawnId, "node-script-start-failed: secretEnv is only supported on command-mode scripts, not service scripts");
                return;
            }
            if (homeRun) {
                scriptRefused(l, agentId, scriptId, spawnId, "node-script-start-failed: secretEnv on scriptStart requires an agent-owned run");
                return;
            }
            var resolved = new LinkedHashMap<String, String>();
            for (String[] pair : secretEnv) {
                String val = heldSecret(agentId, pair[1]);
                if (val == null) {
                    var exited = scriptFrame("scriptExited", agentId, scriptId, spawnId);
                    exited.put("error", AgentBindings.errorText(SecretRequests.remoteUnavailable(pair[1])));
                    l.send(exited);
                    return;
                }
                resolved.put(pair[1], val);
            }
            for (String[] pair : secretEnv) {
                scriptEnv.put(pair[0], resolved.get(pair[1]));
            }
            redactor = new StreamingSecretRedactor(resolved);
        }
        var overlay = ScriptRuns.envOverlay(cwd, scriptEnv);
        var pb = new ProcessBuilder(Workloads.wrap(Kind.SCRIPT, argv))
                .directory(cwd.toFile())
                .redirectErrorStream(true);
        ScriptRuns.scrubbedExcept(overlay).forEach(pb.environment()::remove);
        for (var e : overlay) {
            pb.environment().put(e.getKey(), e.getValue());
        }
        Process process;
        try {
            process = pb.start();
        } catch (IOException e) {
            scriptRefused(l, agentId, scriptId, spawnId, "node-script-start-failed: " + e.getMessage());
            return;
        }
        try {
            process.getOutputStream().close();
        } catch (IOException ignored) {
            // No stdin for a script.
        }
        var run = new ScriptRun(agentId, scriptId, spawnId, l, process);
        scripts.put(run.key(), run);
        var started = scriptFrame("scriptStarted", agentId, scriptId, spawnId);
        started.put("pid", process.pid());
        l.send(started);
        var outputRedactor = redactor;
        Thread.ofVirtual()
                .name("machine-script-" + scriptId)
                .start(() -> {
                    long seq = 0;
                    if (outputRedactor != null) {
                        byte[] buf = new byte[SCRIPT_CHUNK / 3];
                        try (var in = process.getInputStream()) {
                            int n;
                            while ((n = in.read(buf)) > 0) {
                                byte[] filtered = outputRedactor.push(Arrays.copyOf(buf, n));
                                if (filtered.length > 0) {
                                    var out = scriptFrame("scriptOutput", agentId, scriptId, spawnId);
                                    out.put("seq", seq++);
                                    out.put("data", new String(filtered, StandardCharsets.UTF_8));
                                    l.send(out);
                                }
                            }
                        } catch (IOException e) {
                            // The process went away.
                        }
                        byte[] tail = outputRedactor.finish();
                        if (tail.length > 0) {
                            var out = scriptFrame("scriptOutput", agentId, scriptId, spawnId);
                            out.put("seq", seq++);
                            out.put("data", new String(tail, StandardCharsets.UTF_8));
                            l.send(out);
                        }
                    } else {
                        // At most 3 bytes per UTF-16 unit here, so a frame's data stays within SCRIPT_CHUNK bytes.
                        char[] buf = new char[SCRIPT_CHUNK / 3];
                        try (var in = new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8)) {
                            int n;
                            while ((n = in.read(buf)) > 0) {
                                String text = new String(buf, 0, n);
                                var out = scriptFrame("scriptOutput", agentId, scriptId, spawnId);
                                out.put("seq", seq++);
                                out.put("data", text);
                                l.send(out);
                            }
                        } catch (IOException e) {
                            // The process went away.
                        }
                    }
                    int code;
                    try {
                        code = process.waitFor();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (scripts.remove(run.key(), run)) {
                        var exited = scriptFrame("scriptExited", agentId, scriptId, spawnId);
                        exited.put("exitCode", (long) code);
                        l.send(exited);
                    }
                });
    }

    private void scriptStop(NodeLink l, Map<String, Object> f) {
        boolean homeRun = f.get("workspaceId") instanceof String && f.get("homeId") instanceof String && !f.containsKey("agentId");
        String owner = homeRun
                ? homeOwner((String) f.get("workspaceId"), (String) f.get("homeId"))
                : f.get("agentId") instanceof String ag ? ag : null;
        if (f.size() != (homeRun ? 5 : 4)
                || owner == null
                || !(owner instanceof String agentId)
                || !(f.get("scriptId") instanceof String scriptId)
                || !(f.get("spawnId") instanceof String spawnId)) {
            throw new IllegalArgumentException("node-link-protocol");
        }
        var run = scripts.remove(agentId + "\u0000" + scriptId + "\u0000" + spawnId);
        if (run == null) {
            var exited = scriptFrame("scriptExited", agentId, scriptId, spawnId);
            exited.put("exitCode", -1L);
            exited.put("error", "node-script-not-running: no running process of this script run on this machine");
            l.send(exited);
            return;
        }
        Thread.ofVirtual().start(() -> {
            Integer code = killScript(run.process());
            var exited = scriptFrame("scriptExited", agentId, scriptId, spawnId);
            if (code != null) {
                exited.put("exitCode", (long) code);
            } else {
                exited.put("exitCode", -1L);
                exited.put("error", "node-script-not-running: the process did not exit after SIGKILL");
            }
            l.send(exited);
        });
    }

    /**
     * SIGTERM to the process and its descendants, then SIGKILL after the grace;
     * the observed exit code.
     */
    private static Integer killScript(Process p) {
        var tree = new ArrayList<ProcessHandle>(p.descendants()
                .toList());
        tree.add(p.toHandle());
        tree.forEach(ProcessHandle::destroy);
        try {
            if (!p.waitFor(SCRIPT_GRACE_MS, TimeUnit.MILLISECONDS)) {
                tree.forEach(ProcessHandle::destroyForcibly);
                if (!p.waitFor(SCRIPT_GRACE_MS, TimeUnit.MILLISECONDS)) {
                    return null;
                }
            }
            tree.forEach(ProcessHandle::destroyForcibly);
            return p.exitValue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * Stops an agent's script runs as by {@code scriptStop}, each with its
     * {@code scriptExited}.
     */
    private void stopScriptsOf(String agentId, NodeLink l) {
        for (var run : List.copyOf(scripts.values())) {
            if (run.agentId().equals(agentId) && scripts.remove(run.key(), run)) {
                Integer code = killScript(run.process());
                var exited = scriptFrame("scriptExited", run.agentId(), run.scriptId(),
                        run.spawnId());
                exited.put("exitCode", code == null ? -1L : (long) code);
                if (code == null) {
                    exited.put("error", "node-script-not-running: the process did not exit after SIGKILL");
                }
                l.send(exited);
            }
        }
    }

    /**
     * Stops every script started on {@code link} (null: every script): no
     * script outlives its link.
     */
    void stopScripts(NodeLink link) {
        for (var run : List.copyOf(scripts.values())) {
            if (link == null || run.link() == link) {
                if (scripts.remove(run.key(), run)) {
                    Thread.ofVirtual().start(() -> killScript(run.process()));
                }
            }
        }
    }
}
