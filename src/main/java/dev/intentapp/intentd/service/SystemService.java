package dev.intentapp.intentd.service;

import java.lang.System.Logger.Level;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.regex.Pattern;

import com.sun.management.OperatingSystemMXBean;
import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Clients.Identity;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.WssController;

/**
 * {@code client.hello} (§5.17), {@code system.status} and {@code
 * system.shutdown}.
 */
public final class SystemService {
    /** The startup attempt id, minted once per daemon process. */
    static final String STARTUP_ATTEMPT = UUID.randomUUID().toString();

    /** When startup began (class initialization, early in boot). */
    private static final long STARTED_NANOS = System.nanoTime();

    /**
     * The startup span, fixed when the RPC surface is registered (the daemon is
     * then ready).
     */
    private static volatile long READY_MS;

    private final Store store;
    private final IntSupplier clientCount;
    private final Runnable shutdown;
    private final WssController wss;
    private final SelfSignedCert cert;
    private final long startedAtMillis = System.currentTimeMillis();

    public SystemService(Store store, IntSupplier clientCount, Runnable shutdown,
                         WssController wss, SelfSignedCert cert) {
        this.store = store;
        this.clientCount = clientCount;
        this.shutdown = shutdown;
        this.wss = wss;
        this.cert = cert;
    }

    private volatile Consumer<Map<String, Object>> statusExtras;

    /** Adds fields to {@code system.status} (the agent memory tree and budget). */
    public void useStatusExtras(Consumer<Map<String, Object>> extras) {
        this.statusExtras = extras;
    }

    public void register(Router router) {
        READY_MS = (System.nanoTime() - STARTED_NANOS) / 1_000_000;
        router.register("client.hello", this::hello);
        // Startup status (§3.6): this daemon listens only once ready, so every snapshot is terminal.
        router.register(
                "system.startupStatus",
                (p, c) -> {
                    if (!p.raw().isEmpty()) {
                        throw new RpcException(RpcException.INVALID_PARAMS, "Invalid params", null);
                    }
                    var snapshot = new LinkedHashMap<String, Object>();
                    snapshot.put("startupStatus", 1L);
                    snapshot.put("daemonVersion", Version.DAEMON);
                    snapshot.put("attemptId", STARTUP_ATTEMPT);
                    snapshot.put("phase", "ready");
                    snapshot.put("elapsedMs", READY_MS);
                    snapshot.put("phaseElapsedMs", 0L);
                    snapshot.put("progressAgeMs", 0L);
                    return snapshot;
                });
        router.register("system.status", (p, c) -> status(c));
        router.register("system.requestUpdate", (p, c) -> requestUpdate(p));
        router.register("system.shutdown",
                (p, c) -> {
                    if (!c.isLocal()) {
                        throw new RpcException(RpcException.UNAUTHORIZED, "system.shutdown is UDS-only", null);
                    }
                    Thread.ofVirtual().start(shutdown);
                    return Map.of("ok", true);
                });
    }

    private volatile Clients clients;
    private volatile BrowserTabs browserTabs;
    private volatile Presence presence;

    public void usePresence(Presence presence) {
        this.presence = presence;
    }

    /**
     * The reverse registry a hello binds into, and the tab registry its
     * superseded-id rehome moves.
     */
    public void useClients(Clients clients, BrowserTabs browserTabs) {
        this.clients = clients;
        this.browserTabs = browserTabs;
    }

    /**
     * {@code client.hello} ({@code client.rs} {@code handle}): an omitted
     * {@code clientId} mints a fresh UUID; the row's name, capabilities and
     * device triple are replaced (omitted fields clear), open tabs of
     * superseded ids are re-homed, then the connection's identity binds into
     * the registry.
     */
    private Map<String, Object> hello(Params p, Connection connection) {
        Map<String, Object> raw = p.raw();
        // Qualified review monitoring is planned and not advertised (PROTOCOL client.hello,
        // "qualified monitor attachment"): any connectionRole asks for a monitor attachment, which
        // production never admits, so the hello is refused as intentd refuses it.
        if (raw.containsKey("connectionRole")) {
            throw new RpcException(RpcException.INVALID_PARAMS, "monitor attachment requires a current acknowledged source connection", null);
        }
        Object presented = raw.get("clientId");
        if (presented != null && !(presented instanceof String)) {
            throw new RpcException(RpcException.INVALID_PARAMS, "clientId must be a string", Map.of("code", "invalid-params"));
        }
        String clientId = presented instanceof String s ? s : UUID.randomUUID().toString();
        String name = raw.get("name") instanceof String s ? s : null;
        String hostname = raw.get("hostname") instanceof String s ? s : null;
        String prettyHostname = raw.get("prettyHostname") instanceof String s ? s : null;
        String deviceKind = raw.get("deviceKind") instanceof String s ? s : null;
        Object capabilities = raw.get("capabilities");
        String caps = capabilities == null ? null : Json.write(capabilities);
        String id = clientId;
        try {
            store.tx(db -> {
                store.helloClient(db, id, name, caps, hostname, prettyHostname,
                        deviceKind, Ids.now());
                return null;
            });
        } catch (RuntimeException e) {
            throw new RpcException(RpcException.INTERNAL, e.getMessage(), null);
        }
        BrowserTabs tabs = browserTabs;
        if (tabs != null) {
            try {
                tabs.rehomeSuperseded(clientId);
            } catch (RuntimeException e) {
                System.getLogger("intentd.clients").log(Level.WARNING, "client.hello: rehoming browser tabs from superseded client ids failed", e);
            }
        }
        if (connection != null) {
            connection.setClientId(clientId);
        }
        Clients registry = clients;
        if (registry != null) {
            var identity = new Identity(
                    clientId,
                    name,
                    capabilities == null ? new LinkedHashMap<String, Object>() : capabilities,
                    hostname,
                    prettyHostname,
                    deviceKind);
            // As intentd's connection task: the identity binds (and the connection is online)
            // before the reply, so the next request on this connection sees it.
            registry.bind(connection, identity);
            Presence pr = presence;
            if (pr != null) {
                pr.connect(connection, identity.clientId(), store.primaryPrincipalId());
            }
        }

        var result = new LinkedHashMap<String, Object>();
        result.put("clientId", clientId);
        result.put("protocolVersion", Version.PROTOCOL);
        result.put("server", server());
        return result;
    }

    private volatile Path dataDir;

    /** The data directory, for the sitter pidfile path in update errors. */
    public void useDataDir(Path dataDir) {
        this.dataDir = dataDir;
    }

    /**
     * {@code SemVer} release: MAJOR.MINOR.PATCH, optional pre-release, no build
     * metadata here.
     */
    private static final Pattern SEMVER = Pattern.compile("(0|[1-9]\\d*)\\.(0|[1-9]\\d*)\\.(0|[1-9]\\d*)(-(0|[1-9]\\d*|\\d*[A-Za-z-][0-9A-Za-z-]*)(\\.(0|[1-9]\\d*|\\d*[A-Za-z-][0-9A-Za-z-]*))*)?");

    /**
     * {@code system.requestUpdate} (§5.7): this daemon is never supervised
     * by intentd-sitter, so an update request fails as intentd's does
     * without a supervising sitter, and exact-version updates are
     * unsupported.
     */
    private Object requestUpdate(Params p) {
        Map<String, Object> raw = p.raw();
        Function<String, RpcException> invalid = m -> new RpcException(RpcException.INVALID_PARAMS, m, Map.of("code", "invalid-params"));
        if (!raw.keySet()
                .stream()
                .allMatch("targetVersion"::equals)
                || raw.containsKey("targetVersion") && !(raw.get("targetVersion") instanceof String)) {
            throw invalid.apply("expected optional targetVersion string");
        }
        if (raw.get("targetVersion") instanceof String target) {
            if (target.length() > 128 || !SEMVER.matcher(target).matches()) {
                throw invalid.apply("targetVersion must be a release semver without prefix or build metadata");
            }
            throw new RpcException(RpcException.INTERNAL, "exact-version updates are not supported", null);
        }
        String pidPath = (dataDir == null ? Path.of(".") : dataDir).resolve("sitter")
                .resolve("sitter.pid")
                .toString();
        throw new RpcException(RpcException.INTERNAL, "daemon is not supervised by intentd-sitter (pid in " + pidPath + " is not the daemon's parent)", null);
    }

    private static Map<String, Object> server() {
        var server = new LinkedHashMap<String, Object>();
        server.put("locality", "local");
        server.put("hasDisplay", false);
        server.put("osArch", osArch());
        server.put("version", Version.DAEMON);
        server.put("implementation", "intentd-java");
        server.put("protocolVersion", Version.PROTOCOL);
        // Exact integer flags, in intentd's order, for the contracts this port serves whole.
        // Not advertised: localWhisper (no in-process engine).
        var capabilities = new LinkedHashMap<String, Object>();
        for (String k : List.of(
                "desktopControl",
                "discussionConversations",
                "discussionMessageActions",
                "discussionReactions",
                "discussionAgentMessaging",
                "discussionAgentActivity",
                "discussionPrincipalMentions",
                "discussionManagement")) {
            capabilities.put(k, 1L);
        }
        // §6.9: every snapshot+delta channel (note, task, comment, agent, workspace, chat) is served.
        capabilities.put("liveState", true);
        // event-stream-recovery: lossRecovery leases, events.lost barriers and events.fence.
        capabilities.put("eventStreamRecovery", 1L);
        for (String k : List.of(
                "collaborationIdentity",
                "hostMembership",
                "workspaceMembershipEvents",
                "workspaceGuestRoles",
                "invitationAccountSearch",
                "personalPairing",
                "authenticatedDevices",
                "gitlabCheckout",
                "gitlabCheckoutRepoConfig",
                "gitlabCheckoutOwnerAvatar",
                "repositoryContext",
                "repositorySelection",
                "nativeReview",
                "nativeReviewCompanion",
                "gitlabChildGitPolicy",
                "repositoryResourceRead",
                "repositoryResourcePages",
                "agentRetire",
                "scriptLifecycle")) {
            capabilities.put(k, 1L);
        }
        capabilities.put("scriptMonitors", 2L);
        for (String k : List.of(
                "scriptActiveLists",
                "scriptAutoStartInPlace",
                // Queue rows, processing rows and human messages carry submissionIds and mergeEligible.
                "submissionCorrelation",
                "prWorkspaceLookup",
                "agentWorkers",
                "noteTruncatedRead",
                "workspaceLabels",
                "secretRequests",
                "workspaceAutoArchiveOptOut",
                "mediaStream",
                "messageBlockPages",
                "boundedReads",
                "agentPlugins",
                "intentApps",
                "intentAppPackages",
                "intentAppsWorkspaceRead",
                "intentAppsPrivileged",
                "sessionImport",
                "conversationGoal",
                "agentSteer",
                "agentCompact",
                "agentHandOff",
                "scriptOutputCursor")) {
            capabilities.put(k, 1L);
        }
        capabilities.put("agentIsolation", 2L);
        capabilities.put("repoCreate", 1L);
        capabilities.put("workspaceLineage", 1L);
        // Only daemon-composed sends carry a cross-workspace sender (intentd b4f475614, §5.17).
        capabilities.put("lineageSenderVerified", 1L);
        capabilities.put("chiefAttachments", 1L);
        capabilities.put("startupStatus", 1L);
        // Daemon-to-daemon remote agents (nodeProtocol 7) and node invite claims; workspace.create accepts
        // initialAgent.placement (remoteInitialAgent).
        capabilities.put("remoteMachines", 1L);
        capabilities.put("remoteInitialAgent", 1L);
        capabilities.put("remoteMachineClaim", 1L);
        capabilities.put("machineOrder", 1L);
        capabilities.put("machineStrategy", 1L);
        capabilities.put("remoteMachineModels", 1L);
        capabilities.put("remoteLinkTraffic", 1L);
        // Cloud machines (E2B, Northflank and the other providers): several named entries, and the
        // provider-neutral placement target "cloud".
        capabilities.put("cloudMachines", 1L);
        capabilities.put("cloudMachineEntries", 1L);
        capabilities.put("cloudMachineProviders", 1L);
        capabilities.put("remoteScripts", 1L);
        capabilities.put("remoteAgentSkills", 1L);
        capabilities.put("remoteSetupRetry", 1L);
        capabilities.put("machineTransfer", 1L);
        capabilities.put("isolatedPlacement", 1L);
        capabilities.put("specialistProjectOnly", 1L);
        if (!DaemonMode.orchestrator()) {
            capabilities.put("localRunners", 1L);
            capabilities.put("providerAuthFlow", 1L);
        }
        if (DaemonMode.orchestrator()) {
            // Only an orchestrator keeps workspaces' files on homes.
            capabilities.put("workspaceHomes", 1L);
            // Terminals on other machines and sandboxes (nodes.md "Terminal targets", #4645).
            capabilities.put("terminalTargets", 1L);
        }
        server.put("capabilities", capabilities);
        return server;
    }

    private Map<String, Object> status(Connection connection) {
        var runtime = Runtime.getRuntime();
        var m = new LinkedHashMap<String, Object>();
        m.put("running", true);
        boolean wssUp = wss.isRunning();
        m.put("listenMode", wssUp ? "both" : "uds");
        m.put("transports", wssUp ? List.of("uds", "wss") : List.of("uds"));
        m.put("port", wssUp ? wss.server().port() : null);
        m.put("clients", clientCount.getAsInt() + wss.server().clientCount());
        m.put("fingerprint", cert.fingerprint());
        m.put("localIps", wssUp ? wss.server().binds() : List.of());
        String tc = wss.tcAddress();
        if (tc != null) {
            m.put("tcAddress", tc);
        }
        m.put("hostname", HOSTNAME);
        m.put("agents", 0);
        m.put("busyAgents", 0);
        m.put("version", Version.DAEMON);
        m.put("implementation", "intentd-java");
        m.put("uptimeSeconds", (System.currentTimeMillis() - startedAtMillis) / 1000);
        m.put("protocolVersion", Version.PROTOCOL);
        m.put("updateSupported", false);
        var host = new LinkedHashMap<String, Object>();
        host.put("os", HOST_OS);
        host.put("arch", HOST_ARCH);
        host.put("hasDisplay", false);
        host.put("locality",
                connection != null && connection.isLocal()
                        ? "local"
                        : "remote");
        m.put("host", host);
        m.put("pid", PID);
        m.put("memoryBytes", runtime.totalMemory() - runtime.freeMemory());
        Double hostCpu = sampleHostCpuPercent();
        if (hostCpu != null) {
            m.put("hostCpuPercent", hostCpu);
        }
        double[] loadAvg = sampleLoadAverage();
        if (loadAvg != null) {
            var la = new LinkedHashMap<String, Object>();
            la.put("one", loadAvg[0]);
            la.put("five", loadAvg[1]);
            la.put("fifteen", loadAvg[2]);
            m.put("loadAverage", la);
        }
        m.put("nativeImage", System.getProperty("org.graalvm.nativeimage.imagecode") != null);
        m.put("workloadContainment", Workloads.status());
        var extra = statusExtras;
        if (extra != null) {
            extra.accept(m);
        }
        long[] disk = workspacesDisk;
        if (disk != null) {
            // Presence-detected: absent until the first sample, never null or 0.
            m.put("workspacesDiskAvailableBytes", disk[0]);
            m.put("workspacesDiskTotalBytes", disk[1]);
        }
        return m;
    }

    /**
     * The latest {@code (available, total)} sample of the workspaces-root
     * volume, or null.
     */
    private volatile long[] workspacesDisk;

    /**
     * Whole-host CPU usage across all cores ({@code [0.0, 100.0]}) for
     * {@code system.status.hostCpuPercent} (#4784); returns {@code null} when
     * unavailable or invalid.
     */
    private static Double sampleHostCpuPercent() {
        var bean = ManagementFactory.getOperatingSystemMXBean();
        if (bean instanceof OperatingSystemMXBean os) {
            double load = os.getCpuLoad();
            if (!Double.isFinite(load) || load < 0.0) {
                return null;
            }
            double pct = Math.min(100.0, load * 100.0);
            return pct == 0.0 ? 0.0 : pct;
        }
        return null;
    }

    /**
     * {@code spawn_workspaces_disk_sampler} (intentd 1f181fe82): one sample
     * now, then every 30 s, of the volume holding the workspaces root that
     * {@code workspace.create} provisions under (resolved once at boot), so
     * {@code system.status} never touches the file system.
     */
    public void useWorkspacesRoot(Path root) {
        if (root == null) {
            return;
        }
        Runnable sample = () -> {
            var v = StorageService.sampleVolume(root);
            workspacesDisk = v == null ? null : new long[] {v.available(), v.total()};
        };
        sample.run();
        Thread.ofVirtual()
                .name("workspaces-disk-sampler")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(30_000);
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            sample.run();
                        } catch (RuntimeException e) {
                            // keep the last sample
                        }
                    }
                });
    }

    private static final String HOST_OS = hostOs();
    private static final String HOST_ARCH = hostArch();
    private static final String HOSTNAME = resolveHostname();
    private static final long PID = ProcessHandle.current().pid();
    private static volatile long cachedLoadAvgNanos;
    private static volatile double[] cachedLoadAvg;

    private static String hostOs() {
        String os = System.getProperty("os.name", "unknown").toLowerCase();
        if (os.startsWith("mac")) {
            return "macos";
        }
        if (os.startsWith("windows")) {
            return "windows";
        }
        if (os.startsWith("linux")) {
            return "linux";
        }
        return os;
    }

    private static String hostArch() {
        String arch = System.getProperty("os.arch", "unknown");
        if (arch.equals("amd64")) {
            return "x86_64";
        }
        return arch;
    }

    private static String resolveHostname() {
        try {
            String name = InetAddress.getLocalHost().getHostName();
            if (name != null && !name.isBlank()) {
                return name;
            }
        } catch (Exception ignored) {
        }
        return "localhost";
    }

    private static String osArch() {
        String os = System.getProperty("os.name", "unknown").toLowerCase();
        if (os.startsWith("mac")) {
            os = "darwin";
        } else if (os.startsWith("windows")) {
            os = "win32";
        }
        String arch = System.getProperty("os.arch", "unknown");
        if (arch.equals("amd64")) {
            arch = "x86_64";
        }
        if (arch.equals("aarch64") && os.equals("darwin")) {
            arch = "arm64";
        }
        return os + "/" + arch;
    }

    /**
     * Host 1-, 5-, and 15-minute load averages, or null when
     * unavailable/invalid (#4179). Cached for 1 second so rapid
     * {@code system.status} polls avoid per-call {@code /proc/loadavg} reads.
     */
    private static double[] sampleLoadAverage() {
        long now = System.nanoTime();
        long prev = cachedLoadAvgNanos;
        if (prev != 0 && now - prev < 1_000_000_000L) {
            return cachedLoadAvg;
        }
        double[] fresh = readLoadAverage();
        cachedLoadAvg = fresh;
        cachedLoadAvgNanos = now;
        return fresh;
    }

    private static double[] readLoadAverage() {
        String os = System.getProperty("os.name", "").toLowerCase();
        if (os.startsWith("windows")) {
            return null;
        }
        try {
            Path procLoad = Path.of("/proc/loadavg");
            if (Files.isReadable(procLoad)) {
                String[] parts = Files.readString(procLoad)
                        .trim()
                        .split("\\s+");
                if (parts.length >= 3) {
                    double one = Double.parseDouble(parts[0]);
                    double five = Double.parseDouble(parts[1]);
                    double fifteen = Double.parseDouble(parts[2]);
                    if (Double.isFinite(one)
                            && one >= 0.0
                            && Double.isFinite(five)
                            && five >= 0.0
                            && Double.isFinite(fifteen)
                            && fifteen >= 0.0) {
                        return new double[] {one, five, fifteen};
                    }
                }
            }
        } catch (Exception ignored) {
            // Fall through to null.
        }
        return null;
    }
}
