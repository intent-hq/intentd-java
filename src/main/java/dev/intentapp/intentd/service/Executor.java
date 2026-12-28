package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.System.Logger.Level;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.LinkTraffic.Peer;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.Message;
import dev.intentapp.intentd.transport.WsServer.NodeEndpoints;
import dev.intentapp.intentd.transport.WssController;

/**
 * The machine side of daemon-to-daemon remote agents (nodes.md "Machine
 * methods: executor credentials", "Node invites and claim"; node-link.md
 * "Daemon-to-daemon executor link"): owner-only {@code executor.mint /
 * list / revoke / invite.create}; the anonymous {@code /node/claim}
 * exchange; and the {@code /node/link} bind (one binding per credential,
 * persisted before the welcome), heartbeats and capability reports.
 *
 * <p>Tokens and invite secrets are 32 random bytes in hex, returned once;
 * only their SHA-256 is stored.
 */
public final class Executor implements NodeEndpoints {
    /** The link versions this daemon speaks. */
    static final int PROTOCOL_MIN = 7;

    static final int PROTOCOL_MAX = 30;
    static final int GITLAB_FORGE_PROTOCOL = 24;
    static final int NODE_INVITE_PROTOCOL = 25;
    static final int AGENT_WORKERS_PROTOCOL = 26;
    static final int STEERING_PROTOCOL = 27;
    static final int STEER_RESEND_PROTOCOL = 28;
    static final int PTY_TARGETS_PROTOCOL = 29;
    static final long DEFAULT_EXPIRES_SECS = 86_400;
    static final long MIN_EXPIRES_SECS = 300;
    static final long MAX_EXPIRES_SECS = 604_800;

    private final Store store;
    private final AgentService agents;
    private final SettingsService settings;
    private final SelfSignedCert cert;
    private final WssController wss;

    /** The live link per credential. */
    private final Map<String, NodeLink> links = new ConcurrentHashMap<>();

    /** The agents each credential's backend runs here. */
    private final Map<String, MachineRunner> runners = new ConcurrentHashMap<>();

    /**
     * Cached backend names by credential id for {@code
     * system.status.runnerWaits}.
     */
    private final Map<String, String> backendNames = new ConcurrentHashMap<>();

    /** The binding each live link was accepted under. */
    private final Map<String, Map<String, Object>> bindings = new ConcurrentHashMap<>();

    private Path dataDir;

    /** Where per-credential journals and checkouts live. */
    public void useDataDir(Path dataDir) {
        this.dataDir = dataDir;
    }

    /**
     * #4178: resolves {@code remoteAgents.workDir} (expanding leading {@code ~})
     * when configured and valid, falling back to {@code dataDir}.
     */
    Path resolveWorkDir() {
        Object configured = settings == null ? null : settings.effective("remoteAgents.workDir");
        if (configured instanceof String raw && !raw.isBlank()) {
            String trimmed = raw.strip();
            if (trimmed.equals("~") || trimmed.startsWith("~/")) {
                String home = System.getProperty("user.home");
                if (home != null && !home.isBlank()) {
                    trimmed = trimmed.equals("~") ? home : home + trimmed.substring(1);
                }
            }
            try {
                Path p = Path.of(trimmed)
                        .toAbsolutePath()
                        .normalize();
                if (!p.toString().isBlank()) {
                    return p;
                }
            } catch (Exception ignored) {
                // Fall back to dataDir if invalid path.
            }
        }
        return dataDir;
    }

    MachineRunner runner(String credentialId) {
        return runners.computeIfAbsent(credentialId, id -> {
            try {
                Path baseDir = resolveWorkDir();
                var r = new MachineRunner(baseDir, id, settings::effective, agents::providerDisabled,
                        AgentRuntime.bridgeExe(), agents.runtime);
                r.useNodeInviteCreator(this::createDelegatedInvite);
                return r;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    /**
     * nodeProtocol 25: mint a short-lived single-use {@code intent://node}
     * invite on behalf of an authorized backend during machine transfer.
     */
    Map<String, Object> createDelegatedInvite(String requestId, String label) {
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "nodeInviteReply");
        reply.put("requestId", requestId);
        if (DaemonMode.orchestrator()) {
            reply.put("outcome", "refused");
            reply.put("error", "node-invite-orchestrator-mode");
            return reply;
        }
        try {
            var routes = routes();
            @SuppressWarnings("unchecked")
            List<String> hosts = (List<String>) routes.get("hosts");
            String tc = (String) routes.get("tcAddress");
            if (hosts.isEmpty() && tc == null) {
                reply.put("outcome", "refused");
                reply.put("error", "node-invite-no-route");
                return reply;
            }
            String secret = randomToken();
            String id = "ni-" + UUID.randomUUID();
            String created = Ids.now();
            String expires = Ids.iso(Instant.now().plusSeconds(MIN_EXPIRES_SECS));
            store.tx(db -> store.exec(db, "INSERT INTO node_invite (id, secret_hash, label, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
                    id, Sharing.hashSecret(secret), label, created, expires));
            var link = new StringBuilder("intent://node?v=1&host=");
            link.append(String.join(",",
                    hosts.stream()
                         .map(Executor::encode)
                         .toList()));
            link.append("&port=")
                .append(routes.get("port"))
                .append("&fp=")
                .append(encode((String) routes.get("fingerprint")))
                .append("&invite=")
                .append(encode(id))
                .append("&secret=")
                .append(encode(secret));
            if (tc != null) {
                link.append("&tc=").append(encode(tc));
            }
            reply.put("outcome", "created");
            reply.put("uri", link.toString());
            return reply;
        } catch (Exception e) {
            reply.put("outcome", "refused");
            reply.put("error", "node-invite-failed");
            return reply;
        }
    }

    public Executor(Store store, AgentService agents, SettingsService settings,
                    SelfSignedCert cert, WssController wss) {
        this.store = store;
        this.agents = agents;
        this.settings = settings;
        this.cert = cert;
        this.wss = wss;
    }

    public void register(Router router) {
        router.register("executor.mint", (p, c) -> mint(p, c));
        router.register("executor.list", (p, c) -> list(c));
        router.register("executor.revoke", (p, c) -> revoke(p, c));
        router.register("executor.invite.create", (p, c) -> inviteCreate(p, c));
        wss.server().useNodeEndpoints(this);
        startIdlePurgeLoop();
    }

    /**
     * #4301: periodically purges idle remote runner checkouts and workspace homes
     * older than {@code remoteAgents.purgeIdleAfterDays} (default 7, 0 = off).
     */
    private void startIdlePurgeLoop() {
        Thread.ofVirtual()
                .name("executor-idle-purge")
                .start(() -> {
                    try {
                        Thread.sleep(5 * 60_000L);
                    } catch (InterruptedException e) {
                        return;
                    }
                    while (true) {
                        try {
                            purgeIdleWorkspaces();
                        } catch (Exception e) {
                            System.getLogger(Executor.class.getName()).log(Level.WARNING, "idle runner workspace purge failed: " + e.getMessage());
                        }
                        try {
                            Thread.sleep(60 * 60_000L);
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                });
    }

    void purgeIdleWorkspaces() {
        Object raw = settings == null ? null : settings.effective("remoteAgents.purgeIdleAfterDays");
        long days = raw instanceof Number n ? n.longValue() : 7L;
        if (days <= 0) {
            return;
        }
        Path base = resolveWorkDir();
        if (base == null || !Files.isDirectory(base)) {
            return;
        }
        Instant cutoff = Instant.now().minusSeconds(days * 86_400L);
        var activeHomes = new HashSet<String>();
        for (var r : runners.values()) {
            activeHomes.addAll(r.homes.keySet());
        }
        try (var creds = Files.list(base)) {
            for (Path credDir : creds.toList()) {
                if (!Files.isDirectory(credDir)) {
                    continue;
                }
                purgeStaleChildren(credDir.resolve("checkouts"), cutoff, Set.of());
                purgeStaleChildren(credDir.resolve("homes"), cutoff, activeHomes);
            }
        } catch (IOException ignored) {
            // Best-effort sweep.
        }
    }

    private static void purgeStaleChildren(Path parent, Instant cutoff, Set<String> activeNames) {
        if (!Files.isDirectory(parent)) {
            return;
        }
        try (var entries = Files.list(parent)) {
            for (Path entry : entries.toList()) {
                if (!Files.isDirectory(entry)) {
                    continue;
                }
                String name = entry.getFileName().toString();
                if (activeNames.contains(name)) {
                    continue;
                }
                try {
                    if (Files.getLastModifiedTime(entry)
                            .toInstant()
                            .isBefore(cutoff)) {
                        try (var walk = Files.walk(entry)) {
                            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                                try {
                                    Files.deleteIfExists(p);
                                } catch (IOException ignored) {
                                }
                            });
                        }
                    }
                } catch (IOException ignored) {
                    // Best-effort per entry.
                }
            }
        } catch (IOException ignored) {
            // Best-effort per parent.
        }
    }

    // ---- shared helpers ---------------------------------------------------------------------------

    static String randomToken() {
        byte[] b = new byte[32];
        new SecureRandom().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }

    /** {@code require_machine_owner}: the local seat or an owner connection. */
    static void requireOwner(Connection c, String what) {
        if (c == null || c.principalId() != null) {
            throw RpcException.forbidden(what + " requires the machine owner");
        }
    }

    static String textParam(Map<String, Object> p, String name, boolean required) {
        Object v = p.get(name);
        if (v == null) {
            if (required) {
                throw RpcException.invalidParams(name + " is required");
            }
            return null;
        }
        if (!(v instanceof String s)) {
            throw RpcException.invalidParams(name + " must be a string");
        }
        if (s.strip().isEmpty() || s.getBytes(StandardCharsets.UTF_8).length > 128) {
            throw RpcException.invalidParams(name + " must be 1-128 UTF-8 bytes and not blank");
        }
        return s;
    }

    /** {@code AgentPlatform::host}. */
    static Map<String, Object> platform() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
        var m = new LinkedHashMap<String, Object>();
        m.put("os", os.contains("mac") ? "macos" : "linux");
        m.put("arch",
                arch.equals("amd64") || arch.equals("x86_64")
                        ? "x86_64"
                        : "aarch64");
        return m;
    }

    /**
     * The machine's routes: name, port, hosts, tcAddress and fingerprint;
     * listener-down when off.
     */
    Map<String, Object> routes() {
        if (!wss.isRunning()) {
            throw new RpcException(RpcException.INTERNAL, "unsupported: TCP listener is not running — ensure the WSS listener is enabled (server.wsApi.enabled) and started successfully " + "(check daemon logs for bind errors, e.g. port already in use) before pairing",
                    Map.of("code", "listener-down"));
        }
        var r = new LinkedHashMap<String, Object>();
        r.put("name", HostAddresses.hostname());
        r.put("port", wss.server().port());
        r.put("hosts", HostAddresses.pairingHosts(wss.server().binds()));
        r.put("tcAddress", Sharing.tcAddress());
        r.put("fingerprint", cert.fingerprint());
        return r;
    }

    /** The {@code machine} object of a mint or claim. */
    private Map<String, Object> machine(Map<String, Object> routes) {
        var m = new LinkedHashMap<String, Object>();
        m.put("daemonId", store.daemonId());
        m.put("name", routes.get("name"));
        m.put("platform", platform());
        m.put("port", routes.get("port"));
        m.put("hosts", routes.get("hosts"));
        if (routes.get("tcAddress") != null) {
            m.put("tcAddress", routes.get("tcAddress"));
        }
        m.put("fingerprint", routes.get("fingerprint"));
        return m;
    }

    // ---- executor.* --------------------------------------------------------------------------------

    private Object mint(Params params, Connection c) {
        requireOwner(c, "executor.mint");
        DaemonMode.refuse("executor.mint");
        var p = params.raw();
        String backendId = textParam(p, "backendId", true);
        String backendName = textParam(p, "backendName", true);
        String fingerprint = textParam(p, "backendFingerprint", false);
        var routes = routes();
        String token = randomToken();
        String id = UUID.randomUUID().toString();
        store.tx(db -> store.exec(db, "INSERT INTO executor_credential (id, token_hash, backend_id, backend_name, backend_fingerprint, created_at) " + "VALUES (?, ?, ?, ?, ?, ?)",
                id, Sharing.hashSecret(token), backendId, backendName, fingerprint, Ids.now()));
        var out = new LinkedHashMap<String, Object>();
        out.put("credentialId", id);
        out.put("token", token);
        out.put("machine", machine(routes));
        return out;
    }

    private Object list(Connection c) {
        requireOwner(c, "executor.list");
        var claimed = new LinkedHashMap<String, String>();
        var backends = new ArrayList<Map<String, Object>>();
        var invites = new ArrayList<Map<String, Object>>();
        String now = Ids.now();
        store.tx(db -> {
            for (var r : store.rows(db, "SELECT credential_id, id FROM node_invite WHERE credential_id IS NOT NULL")) {
                claimed.put((String) r.get("credential_id"), (String) r.get("id"));
            }
            for (var r : store.rows(db, "SELECT * FROM executor_credential WHERE revoked_at IS NULL ORDER BY created_at, id")) {
                var row = new LinkedHashMap<String, Object>();
                String id = (String) r.get("id");
                row.put("credentialId", id);
                row.put("backendId", r.get("backend_id"));
                row.put("backendName", r.get("backend_name"));
                if (r.get("backend_fingerprint") != null) {
                    row.put("backendFingerprint", r.get("backend_fingerprint"));
                }
                row.put("createdAt", r.get("created_at"));
                if (r.get("last_used_at") != null) {
                    row.put("lastUsedAt", r.get("last_used_at"));
                }
                var link = links.get(id);
                row.put("connected", link != null && !link.isClosed());
                row.put("runningAgents", 0);
                if (claimed.containsKey(id)) {
                    row.put("inviteId", claimed.get(id));
                }
                backends.add(row);
            }
            for (var r : store.rows(db, "SELECT * FROM node_invite WHERE used_at IS NULL AND revoked_at IS NULL ORDER BY created_at, id")) {
                if (((String) r.get("expires_at")).compareTo(now) > 0) {
                    invites.add(inviteJson(r));
                }
            }
            return null;
        });
        var out = new LinkedHashMap<String, Object>();
        out.put("backends", backends);
        out.put("invites", invites);
        return out;
    }

    static Map<String, Object> inviteJson(Map<String, Object> r) {
        var row = new LinkedHashMap<String, Object>();
        row.put("inviteId", r.get("id"));
        if (r.get("label") != null) {
            row.put("label", r.get("label"));
        }
        row.put("createdAt", r.get("created_at"));
        row.put("expiresAt", r.get("expires_at"));
        return row;
    }

    private Object revoke(Params params, Connection c) {
        requireOwner(c, "executor.revoke");
        var p = params.raw();
        Object credential = p.get("credentialId");
        Object invite = p.get("inviteId");
        if (credential != null && invite != null
                || credential == null && invite == null) {
            throw RpcException.invalidParams("exactly one of credentialId and inviteId is required");
        }
        if (invite != null) {
            if (!(invite instanceof String id) || id.isEmpty()) {
                throw RpcException.invalidParams("inviteId is required");
            }
            boolean known = store.tx(db -> {
                store.exec(db, "UPDATE node_invite SET revoked_at = ? WHERE id = ? AND used_at IS NULL AND revoked_at IS NULL",
                        Ids.now(), id);
                return !store.rows(db, "SELECT 1 FROM node_invite WHERE id = ?", id).isEmpty();
            });
            if (!known) {
                throw notFound("node invite " + id);
            }
            return Map.of("ok", true);
        }
        if (!(credential instanceof String id) || id.isEmpty()) {
            throw RpcException.invalidParams("credentialId is required");
        }
        boolean known = store.tx(db -> {
            store.exec(db, "UPDATE executor_credential SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL",
                    Ids.now(), id);
            return !store.rows(db, "SELECT 1 FROM executor_credential WHERE id = ?", id).isEmpty();
        });
        if (!known) {
            throw notFound("executor credential " + id);
        }
        var link = links.remove(id);
        if (link != null) {
            link.close(1008, "credential revoked");
        }
        var runner = runners.get(id);
        if (runner != null) {
            runner.dropSecrets();
            runner.stopAll();
        }
        return Map.of("ok", true);
    }

    static RpcException notFound(String what) {
        return new RpcException(RpcException.INVALID_PARAMS, "not found: " + what, Map.of("code", "not-found"));
    }

    private Object inviteCreate(Params params, Connection c) {
        requireOwner(c, "executor.invite.create");
        DaemonMode.refuse("executor.invite.create");
        var p = params.raw();
        String label = textParam(p, "label", false);
        long secs = DEFAULT_EXPIRES_SECS;
        if (p.get("expiresInSecs") != null) {
            if (!(p.get("expiresInSecs") instanceof Long n) || n < MIN_EXPIRES_SECS || n > MAX_EXPIRES_SECS) {
                throw RpcException.invalidParams("expiresInSecs must be an integer from " + MIN_EXPIRES_SECS + " to " + MAX_EXPIRES_SECS);
            }
            secs = n;
        }
        String host = textParam(p, "host", false);
        if (host != null) {
            host = host.strip();
            if (host.chars().anyMatch(ch -> "/?#@ ,&".indexOf(ch) >= 0 || Character.isISOControl(ch))) {
                throw RpcException.invalidParams("host must be an IP address or a host name");
            }
        }
        var routes = routes();
        @SuppressWarnings("unchecked")
        List<String> hosts = host != null
                ? List.of(host)
                : (List<String>) routes.get("hosts");
        String tc = (String) routes.get("tcAddress");
        if (hosts.isEmpty() && tc == null) {
            throw new RpcException(RpcException.INTERNAL, "This machine has no address another backend can dial: turn on the Tailcat tunnel or listen on a network interface, or name a host.",
                    Map.of("code", "no-route"));
        }
        String secret = randomToken();
        String id = "ni-" + UUID.randomUUID();
        String created = Ids.now();
        String expires = Ids.iso(Instant.now().plusSeconds(secs));
        String fexpires = expires;
        store.tx(db -> store.exec(db, "INSERT INTO node_invite (id, secret_hash, label, created_at, expires_at) VALUES (?, ?, ?, ?, ?)",
                id, Sharing.hashSecret(secret), label, created, fexpires));
        var link = new StringBuilder("intent://node?v=1&host=");
        link.append(String.join(",",
                hosts.stream()
                     .map(Executor::encode)
                     .toList()));
        link.append("&port=")
            .append(routes.get("port"))
            .append("&fp=")
            .append(encode((String) routes.get("fingerprint")))
            .append("&invite=")
            .append(encode(id))
            .append("&secret=")
            .append(encode(secret));
        if (tc != null) {
            link.append("&tc=").append(encode(tc));
        }
        var invite = new LinkedHashMap<String, Object>();
        invite.put("inviteId", id);
        if (label != null) {
            invite.put("label", label);
        }
        invite.put("createdAt", created);
        invite.put("expiresAt", expires);
        var out = new LinkedHashMap<String, Object>();
        out.put("invite", invite);
        out.put("secret", secret);
        out.put("uri", link.toString());
        out.put("hosts", hosts);
        out.put("port", routes.get("port"));
        out.put("fingerprint", routes.get("fingerprint"));
        if (tc != null) {
            out.put("tcAddress", tc);
        }
        return out;
    }

    /**
     * {@code node_invite::encode}: unreserved bytes and {@code :} stay; the
     * rest is %XX.
     */
    static String encode(String value) {
        var out = new StringBuilder();
        for (byte b : value.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xFF;
            if (c >= 'A' && c <= 'Z'
                    || c >= 'a' && c <= 'z'
                    || c >= '0' && c <= '9'
                    || c == '-'
                    || c == '.'
                    || c == '_'
                    || c == '~'
                    || c == ':') {
                out.append((char) c);
            } else {
                out.append('%').append(String.format("%02X", c));
            }
        }
        return out.toString();
    }

    // ---- /node/claim -------------------------------------------------------------------------------

    static boolean claimText(Object v) {
        return v instanceof String s
                && !s.strip().isEmpty()
                && s.getBytes(StandardCharsets.UTF_8).length <= 128
                && s.chars().noneMatch(Character::isISOControl);
    }

    /** A {@code ProtocolRange} (closed), or null. */
    static int[] range(Object raw) {
        if (!(raw instanceof Map<?, ?> m)
                || m.size() != 2
                || !(m.get("min") instanceof Long min)
                || !(m.get("max") instanceof Long max)
                || min < 0
                || max < 0
                || min > 0xFFFFFFFFL
                || max > 0xFFFFFFFFL) {
            return null;
        }
        return new int[] {(int) (long) min, (int) (long) max};
    }

    /** {@code highest_common}, or -1. */
    static int highestCommon(int[] ours, int[] peer) {
        int v = Math.min(ours[1], peer[1]);
        return ours[0] <= v
                        && v <= ours[1]
                        && peer[0] <= v
                        && v <= peer[1]
                ? v
                : -1;
    }

    static Map<String, Object> ourRange() {
        var m = new LinkedHashMap<String, Object>();
        m.put("min", (long) PROTOCOL_MIN);
        m.put("max", (long) PROTOCOL_MAX);
        return m;
    }

    @Override
    public void serveClaim(NodeSocket socket) {
        try {
            Message m = socket.read();
            if (m == null) {
                return;
            }
            Map<String, Object> reply = m.opcode() == NodeSocket.OP_TEXT ? decideClaim(m.text()) : refused("node-link-protocol");
            socket.sendText(Json.write(reply));
            socket.close(1000, "");
        } catch (IOException e) {
            socket.close(1001, "");
        } catch (RuntimeException e) {
            socket.close(1011, "");
        }
    }

    static Map<String, Object> refused(String code) {
        var m = new LinkedHashMap<String, Object>();
        m.put("type", "claimRefused");
        m.put("code", code);
        return m;
    }

    private Map<String, Object> decideClaim(String text) {
        Object parsed;
        try {
            parsed = Json.parse(text);
        } catch (RuntimeException e) {
            return refused("node-link-protocol");
        }
        if (!(parsed instanceof Map<?, ?> f) || !"claim".equals(f.get("type"))) {
            return refused("node-link-protocol");
        }
        for (Object k : f.keySet()) {
            if (!List.of("type", "inviteId", "secret", "backendId", "backendName", "backendFingerprint",
                    "protocol")
                    .contains(k)) {
                return refused("node-link-protocol");
            }
        }
        int[] peer = range(f.get("protocol"));
        if (!(f.get("inviteId") instanceof String inviteId)
                || !(f.get("secret") instanceof String secret)
                || peer == null
                || f.containsKey("backendFingerprint") && f.get("backendFingerprint") != null && !(f.get("backendFingerprint") instanceof String)) {
            return refused("node-link-protocol");
        }
        Object fp = f.get("backendFingerprint");
        if (!claimText(f.get("backendId"))
                || !claimText(f.get("backendName"))
                || fp != null && !claimText(fp)
                || inviteId.isEmpty()
                || secret.isEmpty()) {
            return refused("node-link-protocol");
        }
        String backendId = (String) f.get("backendId");
        String backendName = (String) f.get("backendName");
        Map<String, Object> routes;
        try {
            routes = routes();
        } catch (RpcException e) {
            return refused("node-link-unavailable");
        }
        String daemonId = store.daemonId();
        String late = backendId.equals(daemonId)
                ? "node-invite-self"
                : highestCommon(new int[] {PROTOCOL_MIN, PROTOCOL_MAX}, peer) < 0 ? "node-link-version" : null;
        String token = randomToken();
        String credentialId = UUID.randomUUID().toString();
        String secretHash = Sharing.hashSecret(secret);
        String[] expiresAt = new String[1];
        String outcome = store.tx(
                db -> {
                    var r = store.rows(db, "SELECT * FROM node_invite WHERE id = ?", inviteId);
                    if (r.isEmpty() || !MessageDigest.isEqual(((String) r.getFirst().get("secret_hash"))
                            .getBytes(StandardCharsets.UTF_8),
                            secretHash.getBytes(StandardCharsets.UTF_8))) {
                        return "node-invite-invalid";
                    }
                    var invite = r.getFirst();
                    String now = Ids.now();
                    if (invite.get("revoked_at") != null) {
                        return "node-invite-revoked";
                    }
                    if (invite.get("used_at") != null) {
                        return "node-invite-used";
                    }
                    if (((String) invite.get("expires_at")).compareTo(now) <= 0) {
                        expiresAt[0] = (String) invite.get("expires_at");
                        return "node-invite-expired";
                    }
                    if (late != null) {
                        return late;
                    }
                    store.exec(db, "INSERT INTO executor_credential (id, token_hash, backend_id, backend_name, backend_fingerprint, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                            credentialId, Sharing.hashSecret(token), backendId, backendName, fp, now);
                    int spent = store.exec(db, "UPDATE node_invite SET used_at = ?, used_by_backend_id = ?, credential_id = ? WHERE id = ? AND used_at IS NULL AND revoked_at IS NULL", now, backendId, credentialId, inviteId);
                    if (spent != 1) {
                        throw new IllegalStateException("node-invite-used");
                    }
                    return null;
                });
        if (outcome != null) {
            var reply = refused(outcome);
            if (expiresAt[0] != null) {
                reply.put("expiresAt", expiresAt[0]);
            }
            if (outcome.equals("node-link-version")) {
                reply.put("machineVersion", Version.DAEMON);
                reply.put("protocol", ourRange());
            }
            return reply;
        }
        var reply = new LinkedHashMap<String, Object>();
        reply.put("type", "claimed");
        reply.put("credentialId", credentialId);
        reply.put("token", token);
        reply.put("machine", machine(routes));
        reply.put("machineVersion", Version.DAEMON);
        reply.put("protocol", ourRange());
        return reply;
    }

    // ---- /node/link --------------------------------------------------------------------------------

    @Override
    public String admit(String token) {
        String hash = Sharing.hashSecret(token);
        return store.tx(
                db -> {
                    var r = store.rows(db, "SELECT id FROM executor_credential WHERE token_hash = ? AND revoked_at IS NULL", hash);
                    if (r.isEmpty()) {
                        return null;
                    }
                    String id = (String) r.getFirst().get("id");
                    store.exec(db, "UPDATE executor_credential SET last_used_at = ? WHERE id = ?", Ids.now(), id);
                    return id;
                });
    }

    /** A closed {@code LeaseBinding}, or null. */
    static Map<String, Object> binding(Object raw) {
        if (!(raw instanceof Map<?, ?> m) || m.size() != 4) {
            return null;
        }
        for (String k : List.of("headId", "nodeId", "leaseId", "generation")) {
            if (!(m.get(k) instanceof String)) {
                return null;
            }
        }
        if (counter(m.get("generation")) < 0) {
            return null;
        }
        @SuppressWarnings("unchecked")
        var b = (Map<String, Object>) m;
        return b;
    }

    /** A canonical decimal counter, or -1. */
    static long counter(Object raw) {
        if (!(raw instanceof String s)
                || s.isEmpty()
                || s.length() > 20
                || !s.chars().allMatch(Character::isDigit)
                || s.length() > 1 && s.startsWith("0")) {
            return -1;
        }
        try {
            return Long.parseUnsignedLong(s) < 0 ? Long.MAX_VALUE : Long.parseLong(s);
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private volatile LinkTraffic traffic;

    /**
     * The owner's link-traffic capture, which records the links backends hold
     * to this machine.
     */
    public void useTraffic(LinkTraffic traffic) {
        this.traffic = traffic;
    }

    /**
     * The capture's peer for a credential's links: its backend, by daemon id
     * and name.
     */
    private Peer trafficPeer(String credentialId) {
        var rows = store.tx(db -> store.rows(db, "SELECT backend_id, backend_name FROM executor_credential WHERE id = ?", credentialId));
        return rows.isEmpty() ? new Peer("backend", "?", null) : new Peer("backend", (String) rows.getFirst().get("backend_id"),
                (String) rows.getFirst().get("backend_name"));
    }

    @Override
    public void serveLink(String credentialId, NodeSocket socket) {
        Map<String, Object> hello;
        var t = traffic;
        Peer tp = t == null ? null : trafficPeer(credentialId);
        socket.readTimeout(10_000);
        try {
            Message m = socket.read();
            if (m == null) {
                return;
            }
            hello = NodeLink.decode(m.data());
            if (t != null && hello != null) {
                t.observe(tp, "in", hello, m.data().length);
            }
            if (m.opcode() != NodeSocket.OP_BINARY || hello == null || !"hello".equals(hello.get("type"))) {
                socket.close(1008, "node-link-protocol");
                return;
            }
        } catch (SocketTimeoutException e) {
            socket.close(1008, "node-link-timeout");
            return;
        } catch (IOException e) {
            socket.close(1001, "");
            return;
        }
        if (DaemonMode.orchestrator()) {
            // An orchestrator never runs agents for another backend: every bind is refused after the token
            // (the hello is read first, so the backend gets the close reason, not a broken pipe).
            socket.close(1008, "node-link-orchestrator-mode");
            return;
        }
        int[] peer = range(hello.get("protocol"));
        var binding = binding(hello.get("binding"));
        if (peer == null
                || binding == null
                || !(hello.get("intentdVersion") instanceof String)
                || counter(hello.get("ackedSeq")) < 0) {
            socket.close(1008, "node-link-protocol");
            return;
        }
        int protocol = highestCommon(new int[] {PROTOCOL_MIN, PROTOCOL_MAX}, peer);
        if (protocol < 0) {
            socket.close(1008, "node-link-version-mismatch: " + PROTOCOL_MAX);
            return;
        }
        String nodeId = store.daemonId();
        String refusal;
        synchronized (links) {
            try {
                refusal = store.tx(
                        db -> {
                            var cred = store.rows(db, "SELECT backend_id FROM executor_credential WHERE id = ? AND revoked_at IS NULL", credentialId);
                            if (cred.isEmpty()) {
                                return "node-link-unauthorized";
                            }
                            if (!nodeId.equals(binding.get("nodeId"))) {
                                return "node-link-wrong-node";
                            }
                            if (!cred.getFirst()
                                     .get("backend_id")
                                     .equals(binding.get("headId"))) {
                                return "node-link-other-head";
                            }
                            var cur = store.rows(db, "SELECT * FROM executor_binding WHERE credential_id = ?", credentialId);
                            if (!cur.isEmpty()) {
                                var current = cur.getFirst();
                                if (!current.get("head_id").equals(binding.get("headId"))) {
                                    return "node-link-other-head";
                                }
                                long had = Long.parseLong((String) current.get("generation"));
                                if (counter(binding.get("generation")) <= had) {
                                    return "node-link-stale: " + had;
                                }
                            }
                            store.exec(
                                    db,
                                    "INSERT INTO executor_binding (credential_id, head_id, node_id, lease_id, generation, bound_at) VALUES (?, ?, ?, ?, ?, ?) " + "ON CONFLICT(credential_id) DO UPDATE SET head_id = excluded.head_id, node_id = excluded.node_id, lease_id = excluded.lease_id, " + "generation = excluded.generation, bound_at = excluded.bound_at",
                                    credentialId,
                                    binding.get("headId"),
                                    binding.get("nodeId"),
                                    binding.get("leaseId"),
                                    binding.get("generation"),
                                    Ids.now());
                            return null;
                        });
            } catch (RuntimeException e) {
                System.getLogger("intentd.executor").log(Level.WARNING, "node link: binding store failed", e);
                refusal = "node-link-binding-store";
            }
            if (refusal != null) {
                socket.close(1008, refusal);
                return;
            }
            var older = links.remove(credentialId);
            if (older != null) {
                older.close(1001, "binding replaced");
            }
            var routes = routes();
            var welcome = new LinkedHashMap<String, Object>();
            welcome.put("type", "welcome");
            welcome.put("protocol", (long) protocol);
            welcome.put("nodeId", nodeId);
            MachineRunner runner;
            try {
                runner = runner(credentialId);
            } catch (RuntimeException e) {
                System.getLogger("intentd.executor").log(Level.WARNING, "node link: machine runner failed", e);
                socket.close(1008, "node-link-binding-store");
                return;
            }
            welcome.put("runningAgents", runner.running());
            welcome.put("capabilities", capabilities());
            welcome.put("hosts", routes.get("hosts"));
            if (routes.get("tcAddress") != null) {
                welcome.put("tcAddress", routes.get("tcAddress"));
            }
            try {
                byte[] encoded = NodeLink.encode(welcome);
                socket.sendBinary(encoded);
                if (t != null) {
                    t.observe(tp, "out", welcome, encoded.length);
                }
            } catch (IOException e) {
                socket.close(1001, "");
                return;
            }
            var link = new NodeLink(socket, protocol);
            if (t != null) {
                link.tap(t, tp);
            }
            link.onFrame(frame -> {
                if (!runner.onFrame(link, frame)) {
                    onFrame(link, frame);
                }
            });
            link.onClose(() -> {
                links.remove(credentialId, link);
                runner.detach(link);
            });
            links.put(credentialId, link);
            bindings.put(credentialId, binding);
            runner.adoptHead(hello.get("headSession"), hello.get("leaseAgents"), protocol);
            runner.adoptLeaseHomes(hello.get("leaseHomes"));
            link.start();
            runner.attach(link, counter(hello.get("ackedSeq")));
        }
    }

    private void onFrame(NodeLink link, Map<String, Object> frame) {
        switch ((String) frame.get("type")) {
            case "capabilities" -> {
                var reply = new LinkedHashMap<String, Object>();
                reply.put("type", "capabilitiesReply");
                reply.put("capabilities", capabilities());
                link.send(reply);
            }
            default -> link.close(1008, "node-link-protocol");
        }
    }

    @Override
    public boolean gitBinding(String credentialId, Map<String, String> headers) {
        var b = bindings.get(credentialId);
        var link = links.get(credentialId);
        return b != null
                && link != null
                && !link.isClosed()
                && b.get("headId").equals(headers.get("x-intent-head-id"))
                && b.get("nodeId").equals(headers.get("x-intent-node-id"))
                && b.get("leaseId").equals(headers.get("x-intent-lease-id"))
                && b.get("generation").equals(headers.get("x-intent-generation"));
    }

    @Override
    public void serveGit(String credentialId, NodeSocket socket) {
        runner(credentialId).git.attach(socket);
    }

    @Override
    public void serveMedia(String credentialId, String method, Map<String, String> headers,
                           OutputStream out)
            throws IOException {
        String homeId = headers.get("x-intent-home-id");
        String rawPath = headers.get("x-intent-path");
        if (homeId == null
                || homeId.isEmpty()
                || rawPath == null
                || rawPath.isEmpty()) {
            out.write("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            return;
        }
        String relPath = MediaService.percentDecodeHeader(rawPath);
        if (relPath == null) {
            out.write("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            return;
        }
        String rawGitRoot = headers.get("x-intent-git-root");
        String gitRootRel = null;
        if (rawGitRoot != null && !rawGitRoot.isEmpty()) {
            gitRootRel = MediaService.percentDecodeHeader(rawGitRoot);
            if (gitRootRel == null) {
                out.write("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                out.flush();
                return;
            }
        }
        Path root = runner(credentialId).resolveHomeMediaRoot(homeId, gitRootRel);
        if (root == null) {
            out.write("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
            return;
        }
        MediaService.serveNodeMediaHttp(out, method, headers, root, relPath,
                () -> {
                    var rows = store.tx(db -> store.rows(db, "SELECT revoked_at FROM executor_credential WHERE id = ?", credentialId));
                    return rows.isEmpty() || rows.getFirst().get("revoked_at") != null;
                });
    }

    // ---- capabilities ------------------------------------------------------------------------------

    /**
     * {@code MachineCapabilities}: platform, version, capacity, host resources
     * and enabled providers.
     */
    Map<String, Object> capabilities() {
        var caps = new LinkedHashMap<String, Object>();
        caps.put("platform", platform());
        caps.put("intentdVersion", Version.DAEMON);
        var capacity = new LinkedHashMap<String, Object>();
        capacity.put("runningAgents", (long) agents.runtime.registrySize());
        // The process registry's cap: agents.maxConcurrent, else the RAM-based default.
        capacity.put("agentCap", (long) agents.runtime.processCap());
        // remote_capacity_facts: the budget's charge and host headroom, and the idle local processes a
        // launch could take back (none while a local spawn waits).
        var tree = agents.runtime.tree;
        Long charged = tree == null || tree.budgetBytes <= 0
                ? null
                : tree.chargedNow();
        capacity.put("chargedMemoryBytes", charged == null ? 0L : charged);
        if (tree != null && tree.budgetBytes > 0) {
            capacity.put("memoryBudgetBytes", tree.budgetBytes);
        }
        int reclaimable = agents.runtime.idleLocalCount();
        if (reclaimable > 0) {
            capacity.put("reclaimableAgents", (long) reclaimable);
        }
        var sample = tree == null || tree.budgetBytes <= 0
                ? null
                : tree.last();
        if (sample != null) {
            capacity.put("hostMemoryShort", sample.available() == null || sample.available() < tree.hostReserveBytes);
        }
        caps.put("capacity", capacity);
        var resources = resources();
        if (resources != null) {
            caps.put("resources", resources);
        }
        var providers = new ArrayList<Map<String, Object>>();
        var disabled = new ArrayList<String>();
        for (var p : ProviderService.PROVIDERS) {
            String id = (String) p.get("id");
            if (agents.providerDisabled(id)) {
                if (!disabled.contains(id)) {
                    disabled.add(id);
                }
                continue;
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("id", id);
            row.put("visible", !Boolean.FALSE.equals(p.get("visible")));
            row.put("status", "unknown");
            row.put("models", List.of());
            var effortLevels = extractModelEffortLevels(p);
            if (!effortLevels.isEmpty()) {
                row.put("modelEffortLevels", effortLevels);
            }
            row.put("modelsStale", true);
            providers.add(row);
        }
        caps.put("providers", providers);
        // nodeProtocol 19: whether this machine holds workspace homes (remoteAgents.allowHomes).
        caps.put("homes", !Boolean.FALSE.equals(settings == null ? null : settings.effective("remoteAgents.allowHomes")));
        if (!disabled.isEmpty()) {
            caps.put("disabledProviders", disabled);
        }
        caps.put("observedAt", Ids.now());
        return caps;
    }

    /**
     * #4463: extracts non-empty, trimmed, unique effortLevels per model
     * id/modelId.
     */
    static Map<String, List<String>> extractModelEffortLevels(Map<String, Object> source) {
        var out = new LinkedHashMap<String, List<String>>();
        if (source == null || !(source.get("models") instanceof List<?> models)) {
            return out;
        }
        for (Object item : models) {
            if (!(item instanceof Map<?, ?> m)) {
                continue;
            }
            String modelId = m.get("id") instanceof String s && !s.isBlank()
                    ? s.strip()
                    : m.get("modelId") instanceof String s2 && !s2.isBlank()
                            ? s2.strip()
                            : null;
            if (modelId == null || !(m.get("effortLevels") instanceof List<?> rawLevels)) {
                continue;
            }
            var levels = new ArrayList<String>();
            for (Object lv : rawLevels) {
                if (lv instanceof String s) {
                    String t = s.strip();
                    if (!t.isEmpty() && !levels.contains(t)) {
                        levels.add(t);
                    }
                }
            }
            if (!levels.isEmpty()) {
                out.put(modelId, levels);
            }
        }
        return out;
    }

    /** {@code resources} from {@code /proc} (Linux); null elsewhere. */
    static Map<String, Object> resources() {
        try {
            long total = -1;
            long available = -1;
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                if (line.startsWith("MemTotal:")) {
                    total = Long.parseLong(line.replaceAll("\\D", "")) * 1024;
                } else if (line.startsWith("MemAvailable:")) {
                    available = Long.parseLong(line.replaceAll("\\D", "")) * 1024;
                }
            }
            if (total < 0 || available < 0) {
                return null;
            }
            var r = new LinkedHashMap<String, Object>();
            r.put("memoryUsedBytes", Math.max(0, total - available));
            r.put("memoryTotalBytes", total);
            String[] load = Files.readString(Path.of("/proc/loadavg")).split(" ");
            int cpus = Runtime.getRuntime().availableProcessors();
            r.put("loadAveragePercent", Math.round(Double.parseDouble(load[0]) / cpus * 100));
            return r;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code executor.list}'s {@code connected}: whether the credential's
     * backend has a link open.
     */
    boolean connected(String credentialId) {
        var link = links.get(credentialId);
        return link != null && !link.isClosed();
    }

    private String backendName(String credentialId) {
        return backendNames.computeIfAbsent(credentialId, id -> {
            try {
                var rows = store.tx(db -> store.rows(db, "SELECT backend_name FROM executor_credential WHERE id = ?", id));
                if (!rows.isEmpty() && rows.getFirst().get("backend_name") instanceof String name && !name.isBlank()) {
                    return name;
                }
            } catch (RuntimeException ignored) {
                // Fall back to credential id.
            }
            return id;
        });
    }

    /**
     * What each backend's runner waits on now ({@code
     * system.status.runnerWaits}, #4631). Returns null in orchestrator mode (no
     * backend agents run here).
     */
    public List<Map<String, Object>> runnerWaits() {
        if (DaemonMode.orchestrator()) {
            return null;
        }
        var out = new ArrayList<Map<String, Object>>();
        for (var e : runners.entrySet()) {
            out.add(e.getValue().waits(backendName(e.getKey())));
        }
        out.sort(Comparator.comparing(m -> String.valueOf(m.get("backend"))));
        return out;
    }
}
