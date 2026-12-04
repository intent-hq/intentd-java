package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.DialException;
import dev.intentapp.intentd.transport.NodeSocket.Message;

/**
 * The backend side of daemon-to-daemon remote agents (nodes.md "Backend
 * methods: exposed machines", "Node invites and claim"): owner-only {@code
 * remoteMachines.backendInfo / list / add / claim / remove / refresh}.
 * {@code add} probes before it saves (route race over the direct hosts, the
 * certificate pin, the token, the bind and the welcome's capabilities); the
 * token goes to the secret store under {@code remoteMachines.<id>.token},
 * never the row. Changes are announced as {@code remoteMachine:changed}.
 *
 * <p>Port differences: no tailcat route (the tunnel is not ported), so a
 * machine with only a {@code tcAddress} is unreachable; the probe and
 * refresh links close when done instead of staying connected for 10
 * minutes.
 */
public final class RemoteMachines {
    static final int ATTEMPT_MS = 3_000;
    static final int TOTAL_MS = 10_000;
    static final int MAX_TEXT_BYTES = 256;
    static final int MAX_HOSTS = 32;

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;
    private final Executor executor;
    private final String headSession = UUID.randomUUID().toString();
    private final Map<String, Object> lifecycle = new ConcurrentHashMap<>();

    public RemoteMachines(Store store, EventBus events, SecretStore secrets,
                          Executor executor) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
        this.executor = executor;
    }

    public void register(Router router) {
        router.register("remoteMachines.backendInfo",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.backendInfo");
                    return backendInfo();
                });
        router.register("remoteMachines.list",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.list");
                    return list();
                });
        router.register("remoteMachines.add",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.add");
                    return addMachine(addParams(p.raw()));
                });
        router.register("remoteMachines.claim",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.claim");
                    return claim(p);
                });
        router.register("remoteMachines.remove",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.remove");
                    return remove(p.raw());
                });
        router.register("remoteMachines.refresh",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.refresh");
                    return refresh(p.raw());
                });
    }

    // ---- errors ------------------------------------------------------------------------------------

    static RpcException coded(boolean internal, String code, String message,
            Map<String, Object> extra) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", code);
        data.putAll(extra);
        return new RpcException(internal ? RpcException.INTERNAL : RpcException.INVALID_PARAMS, message, data);
    }

    record Attempt(String route, String error) {
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("route", route);
            m.put("error", error);
            return m;
        }
    }

    /** Why a connect failed. */
    static final class ConnectFailure extends Exception {
        enum Kind {
            UNREACHABLE,
            REVOKED,
            UPDATE,
            ORCHESTRATOR
        }

        final Kind kind;
        final List<Attempt> attempts;
        final Integer peer;

        ConnectFailure(Kind kind, List<Attempt> attempts, Integer peer) {
            super(kind.name(), null, false, false);
            this.kind = kind;
            this.attempts = attempts;
            this.peer = peer;
        }

        RpcException error(String name) {
            var attempts = this.attempts
                    .stream()
                    .map(Attempt::json)
                    .toList();
            return switch (kind) {
                case UNREACHABLE -> coded(true, "machine-unreachable", "Could not reach " + name + " on any of its routes.",
                        Map.of("attempts", attempts));
                case REVOKED -> coded(true, "machine-revoked", name + " no longer accepts this backend's credential; let this backend run agents on it again.",
                        Map.of("attempts", attempts));
                case UPDATE -> updateRequired(name, null, peer);
                case ORCHESTRATOR -> coded(false, "machine-orchestrator", name + " is now an orchestrator and no longer runs agents for other backends. Pair with it to use it as a backend.",
                        Map.of());
            };
        }
    }

    /** {@code machine-update-required}; {@code update} names the older side. */
    static RpcException updateRequired(String name, String machineVersion, Integer peer) {
        boolean machine = peer == null || peer < Executor.PROTOCOL_MIN;
        String mv = machineVersion == null ? "an older version" : machineVersion;
        String message = machine ? "Update Intent on "
                + name
                + " (it runs "
                + mv
                + "; this backend needs "
                + Version.DAEMON
                + " or newer)."
                : "Update Intent on this backend (it runs "
                + Version.DAEMON
                + "; "
                + name
                + " needs "
                + mv
                + " or newer).";
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "machine-update-required");
        data.put("machineVersion", mv);
        data.put("backendVersion", Version.DAEMON);
        data.put("update", machine ? "machine" : "backend");
        return new RpcException(RpcException.INVALID_PARAMS, message, data);
    }

    // ---- backendInfo / list --------------------------------------------------------------------------

    private Map<String, Object> backendInfo() {
        var info = new LinkedHashMap<String, Object>();
        info.put("backendId", store.daemonId());
        info.put("backendName", backendName());
        try {
            info.put("fingerprint", executor.routes().get("fingerprint"));
        } catch (RpcException e) {
            // No listener: no fingerprint.
        }
        return info;
    }

    String backendName() {
        String name = HostAddresses.hostname();
        return name == null || name.isBlank()
                ? "Intent backend"
                : name.strip();
    }

    private Map<String, Object> list() {
        var machines = new ArrayList<Map<String, Object>>();
        for (var row : store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine ORDER BY added_at, id"))) {
            machines.add(machineJson(row));
        }
        return Map.of("machines", machines);
    }

    /** {@code RemoteMachine} on the wire. */
    static Map<String, Object> machineJson(Map<String, Object> row) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", row.get("id"));
        m.put("name", row.get("name"));
        if (row.get("platform_json") != null) {
            m.put("platform", Json.parse((String) row.get("platform_json")));
        }
        m.put("hosts", Json.parse((String) row.get("hosts_json")));
        m.put("port", row.get("port"));
        if (row.get("tc_address") != null) {
            m.put("tcAddress", row.get("tc_address"));
        }
        m.put("fingerprint", row.get("fingerprint"));
        m.put("state", row.get("state"));
        m.put("runningAgents", 0L);
        if (row.get("capabilities_json") != null) {
            m.put("capabilities", Json.parse((String) row.get("capabilities_json")));
        }
        if (row.get("observed_at") != null) {
            m.put("observedAt", row.get("observed_at"));
        }
        m.put("addedAt", row.get("added_at"));
        if (row.get("last_connected_at") != null) {
            m.put("lastConnectedAt", row.get("last_connected_at"));
        }
        if (row.get("node_protocol") != null) {
            m.put("nodeProtocol", row.get("node_protocol"));
        }
        return m;
    }

    private void publish(Map<String, Object> data) {
        events.publish("remoteMachine:changed", "", data);
    }

    // ---- add -----------------------------------------------------------------------------------------

    record AddParams(
            String machineId,
            String name,
            List<String> hosts,
            int port,
            String tcAddress,
            String fingerprint,
            String credentialId,
            String token) {}

    static String text(Map<String, Object> p, String name, boolean required) {
        Object v = p.get(name);
        if (v == null) {
            if (required) {
                throw RpcException.invalidParams(name + " is required");
            }
            return null;
        }
        if (v instanceof String s && !s.strip().isEmpty() && s.getBytes(StandardCharsets.UTF_8).length <= MAX_TEXT_BYTES) {
            return s;
        }
        throw RpcException.invalidParams(name + " must be a non-blank string of at most " + MAX_TEXT_BYTES + " bytes");
    }

    static AddParams addParams(Map<String, Object> p) {
        String machineId = text(p, "machineId", true);
        if (!machineId.chars().allMatch(ch ->
                ch < 128
                        && (Character.isLetterOrDigit(ch)
                                || ch == '-'
                                || ch == '_'
                                || ch == '.'))) {
            throw RpcException.invalidParams("machineId must be letters, digits, '-', '_' or '.'");
        }
        String name = text(p, "name", true);
        if (name.getBytes(StandardCharsets.UTF_8).length > 128 || name.chars().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("name must be 1-128 UTF-8 bytes without control characters");
        }
        if (!(p.get("hosts") instanceof List<?> rawHosts)) {
            throw RpcException.invalidParams("hosts must be an array of strings");
        }
        if (rawHosts.size() > MAX_HOSTS) {
            throw RpcException.invalidParams("hosts must list at most " + MAX_HOSTS + " hosts");
        }
        var hosts = new ArrayList<String>();
        for (Object h : rawHosts) {
            if (!(h instanceof String s)
                    || s.strip().isEmpty()
                    || s.getBytes(StandardCharsets.UTF_8).length > MAX_TEXT_BYTES
                    || s.chars().anyMatch(ch -> "/?#@ ".indexOf(ch) >= 0)) {
                throw RpcException.invalidParams("each host must be a host name or address");
            }
            hosts.add(s.strip());
        }
        if (!(p.get("port") instanceof Long port) || port < 1 || port > 65535) {
            throw RpcException.invalidParams("port must be 1-65535");
        }
        String tc = text(p, "tcAddress", false);
        if (hosts.isEmpty() && tc == null) {
            throw RpcException.invalidParams("hosts or tcAddress must give at least one route");
        }
        String fingerprint = text(p, "fingerprint", true);
        String credentialId = text(p, "credentialId", true);
        if (!(p.get("token") instanceof String token)) {
            throw RpcException.invalidParams("token is required");
        }
        return new AddParams(machineId, name, hosts, (int) (long) port, tc,
                fingerprint, credentialId, token);
    }

    static String account(String machineId) {
        return "remoteMachines." + machineId + ".token";
    }

    static boolean sameFingerprint(String a, String b) {
        return a.replace(":", "").equalsIgnoreCase(b.replace(":", ""));
    }

    /** {@code add_machine}: probe, then save the row, token and lease. */
    Map<String, Object> addMachine(AddParams p) {
        synchronized (lifecycle.computeIfAbsent(p.machineId(), k -> new Object())) {
            var prev = store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE id = ?", p.machineId()));
            var previous = prev.isEmpty() ? null : prev.getFirst();
            byte[] pin = NodeSocket.parsePin(p.fingerprint());
            if (pin == null) {
                throw coded(true, "machine-unreachable", "Could not reach " + p.name() + " on any of its routes.",
                        Map.of("attempts", List.of(new Attempt("none", "node-link-config").json())));
            }
            boolean keep = previous != null && previous.get("credential_id").equals(p.credentialId());
            String leaseId = keep ? (String) previous.get("lease_id") : UUID.randomUUID().toString();
            long[] generation = {keep ? Long.parseLong((String) previous.get("generation")) : 0};
            Linked linked;
            try {
                linked = connect(
                        p.machineId(),
                        p.hosts(),
                        p.port(),
                        pin,
                        p.token(),
                        () -> {
                            generation[0]++;
                            if (keep) {
                                store.tx(db -> store.exec(db, "UPDATE exposed_machine SET generation = ? WHERE id = ?", Long.toString(generation[0]), p.machineId()));
                            }
                            return hello(p.machineId(), leaseId, generation[0]);
                        });
            } catch (ConnectFailure f) {
                var kind = f.kind == ConnectFailure.Kind.REVOKED ? ConnectFailure.Kind.UNREACHABLE : f.kind;
                throw new ConnectFailure(kind, f.attempts, f.peer).error(p.name());
            }
            linked.socket().close(1000, "");
            var welcome = linked.welcome();
            @SuppressWarnings("unchecked")
            var caps = (Map<String, Object>) welcome.get("capabilities");
            List<?> wHosts = welcome.get("hosts") instanceof List<?> l ? l : List.of();
            String wTc = welcome.get("tcAddress") instanceof String s ? s : null;
            List<?> hosts = wHosts.isEmpty() && wTc == null
                    ? p.hosts()
                    : wHosts;
            String tc = wTc != null
                    ? wTc
                    : p.tcAddress() != null
                            ? p.tcAddress()
                            : previous != null && sameFingerprint((String) previous.get("fingerprint"), p.fingerprint())
                                    ? (String) previous.get("tc_address")
                                    : null;
            String now = Ids.now();
            try {
                secrets.store(account(p.machineId()), p.token());
            } catch (IOException e) {
                throw RpcException.internal("cannot store the machine token: " + e.getMessage());
            }
            String added = previous != null ? (String) previous.get("added_at") : now;
            String replaced = previous != null && !keep
                    ? (String) previous.get("credential_id")
                    : null;
            store.tx(
                    db -> store.exec(
                            db,
                            "INSERT INTO exposed_machine (id, name, hosts_json, port, tc_address, fingerprint, credential_id, platform_json, "
                                    + "capabilities_json, observed_at, state, added_at, last_connected_at, node_protocol, lease_id, generation) "
                                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'disconnected', ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, "
                                    + "hosts_json = excluded.hosts_json, port = excluded.port, tc_address = excluded.tc_address, fingerprint = excluded.fingerprint, "
                                    + "credential_id = excluded.credential_id, platform_json = excluded.platform_json, capabilities_json = excluded.capabilities_json, "
                                    + "observed_at = excluded.observed_at, state = excluded.state, last_connected_at = excluded.last_connected_at, "
                                    + "node_protocol = excluded.node_protocol, lease_id = excluded.lease_id, generation = excluded.generation",
                            p.machineId(),
                            p.name(),
                            Json.write(hosts),
                            p.port(),
                            tc,
                            p.fingerprint(),
                            p.credentialId(),
                            Json.write(caps.get("platform")),
                            Json.write(caps),
                            caps.get("observedAt"),
                            added,
                            now,
                            welcome.get("protocol"),
                            leaseId,
                            Long.toString(generation[0])));
            var row = store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE id = ?", p.machineId())).getFirst();
            var machine = machineJson(row);
            publish(Map.of("machine", machine));
            var out = new LinkedHashMap<String, Object>();
            out.put("machine", machine);
            if (replaced != null) {
                out.put("replacedCredentialId", replaced);
            }
            return out;
        }
    }

    Map<String, Object> hello(String machineId, String leaseId, long generation) {
        var binding = new LinkedHashMap<String, Object>();
        binding.put("headId", store.daemonId());
        binding.put("nodeId", machineId);
        binding.put("leaseId", leaseId);
        binding.put("generation", Long.toString(generation));
        var hello = new LinkedHashMap<String, Object>();
        hello.put("type", "hello");
        hello.put("protocol", Executor.ourRange());
        hello.put("intentdVersion", Version.DAEMON);
        hello.put("binding", binding);
        hello.put("ackedSeq", "0");
        hello.put("headSession", headSession);
        return hello;
    }

    // ---- connect ------------------------------------------------------------------------------------

    record Linked(NodeSocket socket, Map<String, Object> welcome, String route) {}

    interface HelloSource {
        Map<String, Object> next();
    }

    static String authority(String host, int port) {
        return host.contains(":") && !host.startsWith("[")
                ? "[" + host + "]:" + port
                : host + ":" + port;
    }

    /**
     * The direct hosts that accept TCP within one attempt, in the order they
     * answer.
     */
    static List<Object[]> race(List<String> hosts, int port) {
        var out = new ArrayList<Object[]>();
        if (hosts.isEmpty()) {
            return out;
        }
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var cs = new ExecutorCompletionService<Object[]>(pool);
            for (String h : hosts) {
                cs.submit(() -> {
                    try (var s = new Socket()) {
                        s.connect(new InetSocketAddress(h.replace("[", "").replace("]", ""), port), ATTEMPT_MS);
                        return new Object[] {h, true};
                    } catch (IOException e) {
                        return new Object[] {h, false};
                    }
                });
            }
            for (int i = 0; i < hosts.size(); i++) {
                try {
                    Future<Object[]> f = cs.poll(ATTEMPT_MS + 500, TimeUnit.MILLISECONDS);
                    if (f == null) {
                        break;
                    }
                    out.add(f.get());
                } catch (Exception e) {
                    break;
                }
            }
        }
        return out;
    }

    /** {@code connect}: race the direct routes and bind on the first that links. */
    Linked connect(String machineId, List<String> hosts, int port,
                   byte[] pin, String token, HelloSource hello)
            throws ConnectFailure {
        var attempts = new ArrayList<Attempt>();
        long deadline = System.currentTimeMillis() + TOTAL_MS;
        for (Object[] r : race(hosts, port)) {
            String host = (String) r[0];
            String label = authority(host, port);
            if (!(Boolean) r[1]) {
                attempts.add(new Attempt(label, "node-link-unavailable"));
                continue;
            }
            if (System.currentTimeMillis() >= deadline) {
                break;
            }
            Object code = dialOnce(
                    host.replace("[", "").replace("]", ""),
                    port,
                    pin,
                    token,
                    machineId,
                    hello.next(),
                    attempts,
                    label);
            if (code instanceof Linked linked) {
                return linked;
            }
        }
        if (attempts.isEmpty()) {
            attempts.add(new Attempt("none", "node-link-unavailable"));
        }
        if (attempts.stream().anyMatch(a -> a.error().equals("node-link-unauthorized"))) {
            throw new ConnectFailure(ConnectFailure.Kind.REVOKED, attempts, null);
        }
        throw new ConnectFailure(ConnectFailure.Kind.UNREACHABLE, attempts, null);
    }

    /** One dial and bind: the {@link Linked} link, else the attempt's code. */
    private Object dialOnce(
            String host,
            int port,
            byte[] pin,
            String token,
            String machineId,
            Map<String, Object> hello,
            List<Attempt> attempts,
            String label)
            throws ConnectFailure {
        NodeSocket socket;
        try {
            socket = NodeSocket.dial(host, port, pin, "/node/link", token,
                    Map.of(), ATTEMPT_MS, NodeLink.MAX_FRAME_BYTES);
        } catch (DialException e) {
            attempts.add(new Attempt(label, e.code));
            return e.code;
        }
        String code;
        try {
            socket.readTimeout(ATTEMPT_MS * 3);
            socket.sendBinary(NodeLink.encode(hello));
            Message m = socket.read();
            if (m == null) {
                String reason = socket.closeReason();
                int colon = reason.indexOf(':');
                code = colon >= 0 ? reason.substring(0, colon) : reason;
                if (code.equals("node-link-version-mismatch")) {
                    Integer peer = null;
                    try {
                        peer = Integer.parseInt(reason.substring(colon + 1).replaceAll("\\D", ""));
                    } catch (RuntimeException ignored) {
                        // No number.
                    }
                    throw new ConnectFailure(ConnectFailure.Kind.UPDATE, attempts, peer);
                }
                if (code.equals("node-link-orchestrator-mode")) {
                    throw new ConnectFailure(ConnectFailure.Kind.ORCHESTRATOR, attempts, null);
                }
                if (!List.of("node-link-stale", "node-link-other-head", "node-link-unauthorized", "node-link-wrong-node", "node-link-binding-store").contains(code)) {
                    code = "node-link-protocol";
                }
            } else {
                var welcome = NodeLink.decode(m.data());
                if (welcome == null
                        || !"welcome".equals(welcome.get("type"))
                        || !(welcome.get("protocol") instanceof Long v)
                        || v < Executor.PROTOCOL_MIN
                        || v > Executor.PROTOCOL_MAX
                        || !(welcome.get("capabilities") instanceof Map)) {
                    code = "node-link-protocol";
                } else if (!machineId.equals(welcome.get("nodeId"))) {
                    code = "node-link-wrong-node";
                } else {
                    socket.readTimeout(0);
                    return new Linked(socket, welcome, label);
                }
            }
        } catch (SocketTimeoutException e) {
            code = "node-link-timeout";
        } catch (IOException e) {
            code = "node-link-unavailable";
        }
        socket.close(1000, "");
        attempts.add(new Attempt(label, code));
        return code;
    }

    // ---- refresh ------------------------------------------------------------------------------------

    private Map<String, Object> refresh(Map<String, Object> p) {
        String machineId = text(p, "machineId", true);
        synchronized (lifecycle.computeIfAbsent(machineId, k -> new Object())) {
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE id = ?", machineId));
            if (rows.isEmpty()) {
                throw coded(false, "not-found", "No exposed machine has id " + machineId + ".", Map.of());
            }
            var row = rows.getFirst();
            String name = (String) row.get("name");
            String token = secrets.load(account(machineId));
            byte[] pin = NodeSocket.parsePin((String) row.get("fingerprint"));
            if (token == null || pin == null) {
                setState(machineId, "unreachable");
                throw coded(true, "machine-unreachable", "Could not reach " + name + " on any of its routes.",
                        Map.of("attempts", List.of(new Attempt("none", "node-link-config").json())));
            }
            @SuppressWarnings("unchecked")
            var hosts = (List<String>) Json.parse((String) row.get("hosts_json"));
            long[] generation = {Long.parseLong((String) row.get("generation"))};
            Linked linked;
            try {
                linked = connect(
                        machineId,
                        hosts,
                        (int) (long) (Long) row.get("port"),
                        pin,
                        token,
                        () -> {
                            generation[0]++;
                            store.tx(db -> store.exec(db, "UPDATE exposed_machine SET generation = ? WHERE id = ?", Long.toString(generation[0]), machineId));
                            return hello(machineId, (String) row.get("lease_id"), generation[0]);
                        });
            } catch (ConnectFailure f) {
                setState(machineId, switch (f.kind) {
                    case REVOKED -> "revoked";
                    case UPDATE -> "update-required";
                    default -> "unreachable";
                });
                throw f.error(name);
            }
            Map<String, Object> caps;
            try {
                linked.socket().readTimeout(15_000);
                linked.socket().sendBinary(NodeLink.encode(Map.of("type", "capabilities")));
                caps = null;
                while (caps == null) {
                    Message m = linked.socket().read();
                    var frame = m == null ? null : NodeLink.decode(m.data());
                    if (frame == null) {
                        throw new IOException("closed");
                    }
                    if ("heartbeat".equals(frame.get("type"))) {
                        linked.socket().sendBinary(NodeLink.encode(Map.of("type", "heartbeatReply", "nonce", frame.get("nonce"))));
                    } else if ("capabilitiesReply".equals(frame.get("type")) && frame.get("capabilities") instanceof Map<?, ?> c) {
                        @SuppressWarnings("unchecked")
                        var cm = (Map<String, Object>) c;
                        caps = cm;
                    }
                }
            } catch (IOException e) {
                linked.socket().close(1000, "");
                String code = e instanceof SocketTimeoutException ? "node-link-timeout" : "node-link-closed";
                throw coded(
                        true,
                        "machine-unreachable",
                        code.equals("node-link-timeout") ? name + " is connected but did not report its capabilities in time; a machine that just started can take a few minutes for its first report, so try again shortly." : "The link to " + name + " failed (" + code + ") before it reported its capabilities; try again.",
                        Map.of("attempts", List.of(new Attempt(linked.route(), code).json())));
            }
            linked.socket().close(1000, "");
            var welcome = linked.welcome();
            List<?> wHosts = welcome.get("hosts") instanceof List<?> l ? l : List.of();
            String wTc = welcome.get("tcAddress") instanceof String s ? s : null;
            Map<String, Object> fcaps = caps;
            store.tx(
                    db ->
                            store.exec(
                                    db,
                                    "UPDATE exposed_machine SET capabilities_json = ?, platform_json = ?, observed_at = ?, state = 'disconnected', " + "last_connected_at = ?, node_protocol = ?, hosts_json = CASE WHEN ? THEN hosts_json ELSE ? END, tc_address = COALESCE(?, tc_address) WHERE id = ?",
                                    Json.write(fcaps),
                                    Json.write(fcaps.get("platform")),
                                    fcaps.get("observedAt"),
                                    Ids.now(),
                                    welcome.get("protocol"),
                                    wHosts.isEmpty() && wTc == null
                                            ? 1
                                            : 0,
                                    Json.write(wHosts),
                                    wTc,
                                    machineId));
            var machine = machineJson(store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE id = ?", machineId))
                    .getFirst());
            publish(Map.of("machine", machine));
            return Map.of("machine", machine);
        }
    }

    private void setState(String machineId, String state) {
        store.tx(db -> store.exec(db, "UPDATE exposed_machine SET state = ? WHERE id = ?", state, machineId));
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM exposed_machine WHERE id = ?", machineId));
        if (!rows.isEmpty()) {
            publish(Map.of("machine", machineJson(rows.getFirst())));
        }
    }

    // ---- remove -------------------------------------------------------------------------------------

    private Map<String, Object> remove(Map<String, Object> p) {
        String machineId = text(p, "machineId", true);
        Object stop = p.get("stopAgents");
        if (stop != null && !(stop instanceof Boolean)) {
            throw RpcException.invalidParams("stopAgents must be a boolean");
        }
        synchronized (lifecycle.computeIfAbsent(machineId, k -> new Object())) {
            var rows = store.tx(db -> store.rows(db, "SELECT credential_id FROM exposed_machine WHERE id = ?", machineId));
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", true);
            if (rows.isEmpty()) {
                return out;
            }
            try {
                secrets.delete(account(machineId));
            } catch (IOException | RuntimeException e) {
                // Best effort: the row goes either way.
            }
            store.tx(db -> store.exec(db, "DELETE FROM exposed_machine WHERE id = ?", machineId));
            var removed = new LinkedHashMap<String, Object>();
            removed.put("machineId", machineId);
            removed.put("removed", true);
            publish(removed);
            out.put("credentialId", rows.getFirst().get("credential_id"));
            return out;
        }
    }

    // ---- claim --------------------------------------------------------------------------------------

    record NodeLinkUri(List<String> hosts, int port, String fingerprint,
                       String inviteId, String secret, String tc) {}

    /** {@code NodeInviteLink::parse}. */
    static NodeLinkUri parseLink(String uri) {
        String u = uri.strip();
        if (!u.startsWith("intent://node?")) {
            return null;
        }
        var values = new LinkedHashMap<String, String>();
        for (String pair : u.substring("intent://node?".length()).split("&", -1)) {
            int eq = pair.indexOf('=');
            if (eq < 0) {
                return null;
            }
            String k = pair.substring(0, eq);
            if (!List.of("v", "host", "port", "fp", "invite", "secret",
                    "tc")
                    .contains(k)) {
                continue;
            }
            if (values.put(k, pair.substring(eq + 1)) != null) {
                return null;
            }
        }
        try {
            if (!"1".equals(values.get("v"))) {
                return null;
            }
            var hosts = new ArrayList<String>();
            for (String h : values.getOrDefault("host", "").split(",")) {
                if (!h.isEmpty()) {
                    hosts.add(decode(h));
                }
            }
            int port = Integer.parseInt(values.get("port"));
            if (port < 1 || port > 65535) {
                return null;
            }
            String fp = values.get("fp") == null ? null : decode(values.get("fp"));
            String invite = values.get("invite") == null ? null : decode(values.get("invite"));
            String secret = values.get("secret") == null ? null : decode(values.get("secret"));
            String tc = values.get("tc") == null ? null : decode(values.get("tc"));
            if (fp == null
                    || fp.isEmpty()
                    || invite == null
                    || invite.isEmpty()
                    || secret == null
                    || secret.isEmpty()
                    || tc != null && tc.isEmpty()
                    || hosts.isEmpty() && tc == null) {
                return null;
            }
            return new NodeLinkUri(hosts, port, fp, invite, secret, tc);
        } catch (RuntimeException e) {
            return null;
        }
    }

    static String decode(String s) {
        return URLDecoder.decode(s.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    static RpcException invalidLink() {
        return coded(false, "invalid-node-link", "That is not a valid intent://node link. On the machine, run `intentd pair --node` for a new one.",
                Map.of());
    }

    static RpcException claimUnreachable(List<Attempt> attempts, boolean spent) {
        return coded(
                true,
                "machine-unreachable",
                spent ? "The machine stopped answering during the claim, so the link may be used up. On the machine, run `intentd pair --node` for a new one." : "Could not reach the machine on any route in the link.",
                Map.of(
                        "attempts",
                        attempts.stream()
                                .map(Attempt::json)
                                .toList(),
                        "inviteSpent",
                        spent));
    }

    static RpcException withSpent(RpcException e, boolean spent) {
        if (e.data() instanceof Map<?, ?> d) {
            @SuppressWarnings("unchecked")
            var data = new LinkedHashMap<String, Object>((Map<String, Object>) d);
            data.put("inviteSpent", spent);
            return new RpcException(e.code(), e.getMessage(), data);
        }
        return e;
    }

    static RpcException refused(String code, Object expiresAt, Object machineVersion) {
        return switch (code) {
            case "node-invite-invalid" -> coded(false, code, "The machine does not know this link (wrong or mistyped). On the machine, run `intentd pair --node` for a new one.",
                    Map.of());
            case "node-invite-expired" -> coded(false, code, "This link has expired. On the machine, run `intentd pair --node` for a new one.",
                    expiresAt instanceof String at ? Map.of("expiresAt", at) : Map.of());
            case "node-invite-used" -> coded(false, code, "This link was already used. On the machine, run `intentd pair --node` for a new one.",
                    Map.of());
            case "node-invite-revoked" -> coded(false, code, "The machine's owner revoked this link.", Map.of());
            case "node-invite-self" -> coded(false, code, "This link is for this backend itself; open it on another backend.",
                    Map.of());
            case "node-link-version" -> withSpent(updateRequired("the machine", machineVersion instanceof String v ? v : null, null), false);
            default -> claimUnreachable(List.of(new Attempt("claim", "node-link-protocol")), false);
        };
    }

    private Object claim(Params params) {
        var p = params.raw();
        if (!(p.get("uri") instanceof String uri)) {
            throw RpcException.invalidParams("uri is required");
        }
        var link = parseLink(uri);
        byte[] pin = link == null ? null : NodeSocket.parsePin(link.fingerprint());
        if (link == null || pin == null) {
            throw invalidLink();
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("inviteId", link.inviteId());
        frame.put("secret", link.secret());
        frame.put("backendId", store.daemonId());
        frame.put("backendName", backendName());
        try {
            frame.put("backendFingerprint", executor.routes().get("fingerprint"));
        } catch (RpcException e) {
            // No listener.
        }
        frame.put("protocol", Executor.ourRange());
        frame.put("type", "claim");
        var attempts = new ArrayList<Attempt>();
        Map<String, Object> reply = null;
        for (Object[] r : race(link.hosts(), link.port())) {
            String host = (String) r[0];
            String label = authority(host, link.port());
            if (!(Boolean) r[1]) {
                attempts.add(new Attempt(label, "node-link-unavailable"));
                continue;
            }
            NodeSocket socket;
            try {
                socket = NodeSocket.dial(
                        host.replace("[", "").replace("]", ""),
                        link.port(),
                        pin,
                        "/node/claim",
                        null,
                        Map.of(),
                        ATTEMPT_MS,
                        16 * 1024);
            } catch (DialException e) {
                if (e.status == 404) {
                    throw withSpent(updateRequired("the machine", null, null), false);
                }
                attempts.add(new Attempt(label,
                        e.code.equals("node-link-protocol") && e.status != 0
                                ? "node-link-protocol"
                                : e.code));
                continue;
            }
            try {
                socket.readTimeout(TOTAL_MS);
                socket.sendText(Json.write(frame));
            } catch (IOException e) {
                socket.close(1000, "");
                attempts.add(new Attempt(label, "node-link-unavailable"));
                continue;
            }
            try {
                Message m = socket.read();
                if (m == null || m.opcode() != NodeSocket.OP_TEXT || !(Json.parse(m.text()) instanceof Map<?, ?> rm)) {
                    throw new IOException("no reply");
                }
                @SuppressWarnings("unchecked")
                var rr = (Map<String, Object>) rm;
                reply = rr;
            } catch (IOException | RuntimeException e) {
                attempts.add(new Attempt(label, "node-link-unavailable"));
                throw claimUnreachable(attempts, true);
            } finally {
                socket.close(1000, "");
            }
            break;
        }
        if (reply == null) {
            if (attempts.isEmpty()) {
                attempts.add(new Attempt("none", "node-link-unavailable"));
            }
            throw claimUnreachable(attempts, false);
        }
        if ("claimRefused".equals(reply.get("type"))) {
            throw refused(String.valueOf(reply.get("code")), reply.get("expiresAt"), reply.get("machineVersion"));
        }
        if (!"claimed".equals(reply.get("type"))
                || !(reply.get("machine") instanceof Map<?, ?> machine)
                || !(reply.get("token") instanceof String token)
                || !(reply.get("credentialId") instanceof String credentialId)
                || !(machine.get("daemonId") instanceof String daemonId)
                || !(machine.get("name") instanceof String name)) {
            throw claimUnreachable(List.of(new Attempt("claim", "node-link-protocol")), true);
        }
        var hosts = new ArrayList<String>(link.hosts());
        if (hosts.isEmpty() && machine.get("hosts") instanceof List<?> mh) {
            for (Object h : mh) {
                hosts.add(String.valueOf(h));
            }
        }
        String tc = link.tc() != null
                ? link.tc()
                : machine.get("tcAddress") instanceof String s ? s : null;
        try {
            return addMachine(new AddParams(daemonId, name, hosts, link.port(), tc,
                    link.fingerprint(), credentialId, token));
        } catch (RpcException e) {
            throw withSpent(e, true);
        }
    }
}
