package dev.intentapp.intentd.service;

import java.lang.System.Logger.Level;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntSupplier;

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
        router.register("system.status", (p, c) -> status());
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

    private static Map<String, Object> server() {
        var server = new LinkedHashMap<String, Object>();
        server.put("locality", "local");
        server.put("hasDisplay", false);
        server.put("osArch", osArch());
        server.put("version", Version.DAEMON);
        server.put("implementation", "intentd-java");
        server.put("protocolVersion", Version.PROTOCOL);
        // Exact integer flags, in intentd's order, for the contracts this port serves whole.
        // Not advertised (not ported or not complete): liveState,
        // eventStreamRecovery, the multiplayer and pairing flags, repositoryContext,
        // repositorySelection, nativeReview*, repositoryResource*, gitlab*,
        // submissionCorrelation and remoteAgentSkills.
        var capabilities = new LinkedHashMap<String, Object>();
        for (String k : List.of(
                "desktopControl",
                "discussionConversations",
                "discussionMessageActions",
                "discussionReactions",
                "discussionAgentMessaging",
                "discussionAgentActivity",
                "discussionPrincipalMentions",
                "discussionManagement",
                "collaborationIdentity",
                "agentRetire",
                "scriptLifecycle")) {
            capabilities.put(k, 1L);
        }
        capabilities.put("scriptMonitors", 2L);
        for (String k : List.of(
                "scriptActiveLists",
                "scriptAutoStartInPlace",
                "prWorkspaceLookup",
                "agentWorkers",
                "noteTruncatedRead",
                "workspaceLabels",
                "secretRequests",
                "workspaceAutoArchiveOptOut",
                "messageBlockPages",
                "boundedReads",
                "agentPlugins",
                "intentApps",
                "intentAppPackages",
                "intentAppsPrivileged",
                "sessionImport",
                "conversationGoal",
                "agentSteer",
                "scriptOutputCursor")) {
            capabilities.put(k, 1L);
        }
        capabilities.put("agentIsolation", 2L);
        capabilities.put("repoCreate", 1L);
        capabilities.put("workspaceLineage", 1L);
        capabilities.put("startupStatus", 1L);
        server.put("capabilities", capabilities);
        return server;
    }

    private Map<String, Object> status() {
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
        m.put("agents", 0);
        m.put("version", Version.DAEMON);
        m.put("implementation", "intentd-java");
        m.put("uptimeSeconds", (System.currentTimeMillis() - startedAtMillis) / 1000);
        m.put("protocolVersion", Version.PROTOCOL);
        m.put("pid", ProcessHandle.current().pid());
        m.put("memoryBytes", runtime.totalMemory() - runtime.freeMemory());
        m.put("nativeImage", System.getProperty("org.graalvm.nativeimage.imagecode") != null);
        return m;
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
}
