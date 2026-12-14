package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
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
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.NodeLedger;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.DialException;
import dev.intentapp.intentd.transport.NodeSocket.Message;
import dev.intentapp.intentd.transport.TailcatSupervisor;

/**
 * The backend side of daemon-to-daemon remote agents (nodes.md "Backend
 * methods: exposed machines", "Node invites and claim"): owner-only {@code
 * remoteMachines.backendInfo / list / add / claim / remove / refresh}.
 * {@code add} probes before it saves (route race over the direct hosts, the
 * certificate pin, the token, the bind and the welcome's capabilities); the
 * token goes to the secret store under {@code remoteMachines.<id>.token},
 * never the row. Changes are announced as {@code remoteMachine:changed}.
 *
 * <p>A machine's {@code tcAddress} is dialed after its direct hosts, through
 * a {@code tailcat <address> <port>} pipe client ({@link
 * NodeSocket#dialTailcat}). Port difference: the probe and refresh links
 * close when done instead of staying connected for 10 minutes.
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
    private volatile RemoteAgents remoteAgents;
    private volatile SavedHostsService savedHosts;

    public void useTransfer(RemoteAgents remoteAgents, SavedHostsService savedHosts) {
        this.remoteAgents = remoteAgents;
        this.savedHosts = savedHosts;
    }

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
        router.register("remoteMachines.models",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.models");
                    return models(p.raw());
                });
        router.register("remoteMachines.order",
                (p, c) -> {
                    requireOwnerOrMember(c, "remoteMachines.order");
                    synchronized (orderLock) {
                        return orderResult(currentOrder(), strategy());
                    }
                });
        router.register("remoteMachines.setOrder",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.setOrder");
                    return setOrder(p.raw());
                });
        router.register("remoteMachines.setRole",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.setRole");
                    return setRole(p.raw());
                });
        router.register("remoteMachines.setStrategy",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.setStrategy");
                    return setStrategy(p.raw());
                });
        router.register("remoteMachines.refresh",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.refresh");
                    return refresh(p.raw());
                });
        router.register("remoteMachines.transferExport",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.transferExport");
                    return transferExport(p.raw());
                });
        router.register("remoteMachines.transferImport",
                (p, c) -> {
                    Executor.requireOwner(c, "remoteMachines.transferImport");
                    return transferImport(p.raw());
                });
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> transferExport(Map<String, Object> params) {
        String targetId = params.get("targetBackendId") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        String targetName = params.get("targetBackendName") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        boolean includeInvites = !(params.get("includeInvites") instanceof Boolean b) || b;
        var info = (Map<String, Object>) backendInfo();
        String sourceId = String.valueOf(info.getOrDefault("backendId", ""));
        String sourceName = String.valueOf(info.getOrDefault("name", "Intent"));
        String inviteLabel = targetName != null ? "Transferred from " + sourceName + " to " + targetName : "Transferred from " + sourceName;
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " ORDER BY created_at ASC"));
        var runners = new ArrayList<Map<String, Object>>();
        var ra = remoteAgents;
        for (var row : rows) {
            if (row.get("cloud_json") != null) {
                continue;
            }
            String id = (String) row.get("id");
            String name = (String) row.get("name");
            String state = (String) row.get("state");
            var entry = new LinkedHashMap<String, Object>();
            entry.put("id", id);
            entry.put("name", name);
            entry.put("fingerprint", row.get("fingerprint"));
            Object hostsJson = row.get("hosts_json");
            entry.put("hosts",
                    hostsJson instanceof String hs ? Json.parse(hs) : List.of());
            entry.put("port", row.get("port"));
            if (row.get("tc_address") != null) {
                entry.put("tcAddress", row.get("tc_address"));
            }
            if (row.get("node_protocol") != null) {
                entry.put("nodeProtocol", row.get("node_protocol"));
            }
            if (targetId != null && targetId.equals(id)) {
                entry.put("status", "skipped-self");
                runners.add(entry);
                continue;
            }
            if (!includeInvites) {
                entry.put("status", "preview");
                runners.add(entry);
                continue;
            }
            if ("revoked".equals(state)) {
                entry.put("status", "revoked");
                entry.put("error", "This runner revoked access for the source host.");
                runners.add(entry);
                continue;
            }
            if (ra == null) {
                entry.put("status", "unreachable");
                entry.put("error", "Remote runner manager is not available.");
                runners.add(entry);
                continue;
            }
            try {
                var reply = ra.nodeInvite(id, inviteLabel, 15_000L);
                int proto = ra.negotiatedProtocol(id);
                if (proto > 0) {
                    entry.put("nodeProtocol", (long) proto);
                }
                if ("created".equals(reply.get("outcome")) && reply.get("uri") instanceof String uri && !uri.isBlank()) {
                    entry.put("status", "ready");
                    entry.put("inviteUri", uri);
                } else {
                    entry.put("status", "failed");
                    entry.put("error", reply.get("error") instanceof String e ? e : "Runner refused to create a transfer invite.");
                }
            } catch (RpcException e) {
                String code = e.data() instanceof Map<?, ?> dm && dm.get("code") instanceof String cs
                        ? cs
                        : null;
                entry.put("status",
                        "machine-update-required".equals(code)
                                ? "update-required"
                                : "machine-revoked".equals(code) ? "revoked" : "unreachable");
                entry.put("error", e.getMessage());
            } catch (Exception e) {
                entry.put("status", "unreachable");
                entry.put("error", e.getMessage());
            }
            runners.add(entry);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("sourceBackendId", sourceId);
        out.put("sourceBackendName", sourceName);
        out.put("runners", runners);
        out.put("cloudEntries", List.of());
        synchronized (orderLock) {
            out.put("order", currentOrder());
            out.put("strategy", strategy());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> transferImport(Map<String, Object> params) {
        var info = (Map<String, Object>) backendInfo();
        String ownId = String.valueOf(info.getOrDefault("backendId", ""));
        var existing = new LinkedHashMap<String, String>();
        for (var row : store.tx(db -> store.rows(db, "SELECT id, state, cloud_json FROM " + NodeLedger.MACHINES))) {
            if (row.get("cloud_json") == null && row.get("id") instanceof String id) {
                existing.put(id, String.valueOf(row.get("state")));
            }
        }
        var runnerResults = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        if (params.get("runners") instanceof List<?> rawRunners) {
            for (Object item : rawRunners) {
                if (!(item instanceof Map<?, ?> rm)) {
                    continue;
                }
                String id = rm.get("id") instanceof String s ? s.strip() : "";
                String name = rm.get("name") instanceof String s && !s.isBlank()
                        ? s.strip()
                        : "Runner";
                if (!id.isEmpty() && !seen.add(id)) {
                    continue;
                }
                if (!id.isEmpty() && id.equals(ownId)) {
                    runnerResults.add(Map.of("id", id, "name", name, "status", "skipped-self"));
                    continue;
                }
                if (existing.containsKey(id) && !"revoked".equals(existing.get(id))) {
                    runnerResults.add(Map.of("id", id, "name", name, "status", "already-present"));
                    continue;
                }
                if (!(rm.get("inviteUri") instanceof String uri) || uri.isBlank()) {
                    var failed = new LinkedHashMap<String, Object>();
                    failed.put("id", id);
                    failed.put("name", name);
                    failed.put("status", "failed");
                    failed.put("code", "missing-invite");
                    failed.put("error", "Missing node invite URI.");
                    runnerResults.add(failed);
                    continue;
                }
                try {
                    claim(new Params(Map.of("uri", uri)));
                    runnerResults.add(Map.of("id", id, "name", name, "status", "copied"));
                } catch (Exception e) {
                    var failed = new LinkedHashMap<String, Object>();
                    failed.put("id", id);
                    failed.put("name", name);
                    failed.put("status", "failed");
                    failed.put("error", e.getMessage());
                    runnerResults.add(failed);
                }
            }
        }
        if (params.get("order") instanceof List<?> ord && !ord.isEmpty()) {
            try {
                setOrder(Map.of("order", ord));
            } catch (Exception ignored) {
                // Best-effort order import.
            }
        }
        if (params.get("strategy") instanceof String strat && !strat.isBlank()) {
            try {
                setStrategy(Map.of("strategy", strat));
            } catch (Exception ignored) {
                // Best-effort strategy import.
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("runners", runnerResults);
        out.put("cloudEntries", List.of());
        out.put("savedHosts", List.of());
        return out;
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
        for (var row : store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE cloud_json IS NULL ORDER BY added_at, id"))) {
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
        if (row.get("cloud_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> cloud) {
            m.put("cloud", cloudWire(cloud));
        }
        return m;
    }

    /**
     * {@code CloudMachine::to_wire}: {@code runningSeconds} counted to now; no
     * {@code runningSince} / {@code pausedAt}.
     */
    static Map<String, Object> cloudWire(Map<?, ?> cloud) {
        var out = new LinkedHashMap<String, Object>();
        cloud.forEach((k, v) -> out.put(String.valueOf(k), v));
        long seconds = out.get("runningSeconds") instanceof Number n ? n.longValue() : 0;
        if (out.remove("runningSince") instanceof String since) {
            try {
                seconds += Math.max(0, Duration.between(Instant.parse(since), Instant.now())
                        .toSeconds());
            } catch (DateTimeParseException e) {
                // Unreadable: the stored seconds only.
            }
        }
        out.remove("pausedAt");
        out.put("runningSeconds", seconds);
        return out;
    }

    private void publish(Map<String, Object> data) {
        events.publish("remoteMachine:changed", "", data);
    }

    // ---- ordered list and strategy (nodes.md "Ordered machine list", "Machine strategy") ----------

    /** The settings-table key holding the saved order (a JSON array of keys). */
    static final String ORDER_KEY = "remoteMachines.order";

    static final String ROLES_KEY = "remoteMachines.roles";

    /**
     * The settings-table key holding the saved strategy ({@code order} or
     * {@code leastBusy}, bare).
     */
    static final String STRATEGY_KEY = "remoteMachines.strategy";

    /**
     * Every change of the list takes this lock, so the last announced list is
     * never an older one.
     */
    private final Object orderLock = new Object();

    private void requireOwnerOrMember(Connection c, String what) {
        if (c != null && c.principalId() != null) {
            String principal = c.principalId();
            boolean member = !store.tx(db -> store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", principal)).isEmpty();
            if (!member) {
                throw RpcException.forbidden(what + " requires the machine owner or a host member");
            }
        } else if (c == null) {
            throw RpcException.forbidden(what + " requires the machine owner or a host member");
        }
    }

    private String setting(String key) {
        var rows = store.tx(db -> store.rows(db, "SELECT value FROM settings WHERE key = ?", key));
        return rows.isEmpty() ? null : (String) rows.getFirst().get("value");
    }

    private void saveSetting(String key, String value) {
        store.tx(db -> store.exec(db, "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                key, value));
    }

    /**
     * One key of the list: {@code {kind:"local"}}, {@code {kind:"machine",
     * nodeId}} or {@code {kind:"cloud", cloudMachineId}}.
     */
    static Map<String, Object> orderKey(Object raw) {
        if (!(raw instanceof Map<?, ?> m) || !(m.get("kind") instanceof String kind)) {
            return null;
        }
        var key = new LinkedHashMap<String, Object>();
        key.put("kind", kind);
        switch (kind) {
            case "local" -> {
                if (m.size() != 1) {
                    return null;
                }
            }
            case "machine" -> {
                if (m.size() != 2 || !(m.get("nodeId") instanceof String id)) {
                    return null;
                }
                key.put("nodeId", id);
            }
            case "cloud" -> {
                if (m.size() != 2 || !(m.get("cloudMachineId") instanceof String id)) {
                    return null;
                }
                key.put("cloudMachineId", id);
            }
            default -> {
                return null;
            }
        }
        return key;
    }

    /**
     * The saved keys; an entry that does not parse is skipped on its own, an
     * unreadable value is none.
     */
    List<Map<String, Object>> savedOrder() {
        var out = new ArrayList<Map<String, Object>>();
        String raw = setting(ORDER_KEY);
        Object parsed;
        try {
            parsed = raw == null ? null : Json.parse(raw);
        } catch (RuntimeException e) {
            parsed = null;
        }
        if (parsed instanceof List<?> list) {
            for (Object entry : list) {
                var key = orderKey(entry);
                if (key != null) {
                    out.add(key);
                }
            }
        }
        return out;
    }

    private static Map<String, Object> keyOf(Map<String, Object> row) {
        var key = new LinkedHashMap<String, Object>(row);
        key.remove("name");
        key.remove("role");
        return key;
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> savedRoles() {
        var out = new LinkedHashMap<String, String>();
        String raw = setting(ROLES_KEY);
        try {
            if (raw != null && Json.parse(raw) instanceof Map<?, ?> m) {
                for (var e : m.entrySet()) {
                    if (e.getKey() instanceof String k && e.getValue() instanceof String v) {
                        out.put(k, v);
                    }
                }
            }
        } catch (RuntimeException ignored) {
            // Fall back to default roles.
        }
        return out;
    }

    private static String roleKeyId(Map<String, Object> key) {
        return Json.write(key);
    }

    /**
     * The ordered list: saved keys that still name a row, in saved order, then
     * the rest ("This computer", machines by {@code addedAt}). A missing
     * "This computer" goes first; cloud entries follow the machines.
     */
    List<Map<String, Object>> currentOrder() {
        var pending = new ArrayList<Map<String, Object>>();
        var local = new LinkedHashMap<String, Object>();
        local.put("kind", "local");
        local.put("name", backendName());
        // An orchestrator's list has no "This computer" row.
        boolean orchestrator = DaemonMode.orchestrator();
        if (!orchestrator) {
            pending.add(local);
        }
        for (var row : store.tx(db -> store.rows(db, "SELECT id, name FROM exposed_machine WHERE cloud_json IS NULL ORDER BY added_at, id"))) {
            var m = new LinkedHashMap<String, Object>();
            m.put("kind", "machine");
            m.put("nodeId", row.get("id"));
            m.put("name", row.get("name"));
            pending.add(m);
        }
        // The cloud entries, after the machines (a removed entry's retired key is none).
        for (var row : store.tx(db -> store.rows(db, "SELECT id, config_json AS json FROM cloud_machine_provider ORDER BY rowid"))) {
            if (Json.parse((String) row.get("json")) instanceof Map<?, ?> entry && !entry.containsKey("retiredFrom")) {
                var m = new LinkedHashMap<String, Object>();
                m.put("kind", "cloud");
                m.put("cloudMachineId", row.get("id"));
                m.put("name", entry.get("name"));
                pending.add(m);
            }
        }
        var saved = savedOrder();
        var out = new ArrayList<Map<String, Object>>();
        if (!orchestrator && saved.stream().noneMatch(k -> "local".equals(k.get("kind")))) {
            out.add(pending.removeFirst());
        }
        for (var key : saved) {
            for (int i = 0; i < pending.size(); i++) {
                if (keyOf(pending.get(i)).equals(key)) {
                    out.add(pending.remove(i));
                    break;
                }
            }
        }
        out.addAll(pending);
        var roles = savedRoles();
        for (var row : out) {
            String role = roles.getOrDefault(roleKeyId(keyOf(row)), "auto");
            row.put("role", role);
        }
        return out;
    }

    /** What the backend's links know about a machine now. */
    interface Live {
        /** Whether the machine's link is open. */
        boolean connected(String machineId);

        /** This backend's live agents on the machine. */
        int liveAgents(String machineId);

        /**
         * Final-stops every agent on the machine and waits for the acks; the
         * agents not confirmed.
         */
        default List<String> stopAgents(String machineId) {
            return List.of();
        }
    }

    /**
     * Set by the backend's remote agents; without it every machine is not
     * connected.
     */
    volatile Live live;

    private boolean connected(String id) {
        var l = live;
        return l != null && l.connected(id);
    }

    /**
     * {@code remoteMachines.models}: each exposed machine's state and, from its
     * last report, its providers and full model lists, in the ordered list's
     * order with its rank. Reads the saved rows only (no connect, no refresh);
     * {@code nodeId}, {@code provider} and {@code model} filter by exact match.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> models(Map<String, Object> p) {
        String nodeId = text(p, "nodeId", false);
        String provider = text(p, "provider", false);
        String model = text(p, "model", false);
        var all = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE cloud_json IS NULL ORDER BY added_at, id"));
        if (nodeId != null && all.stream().noneMatch(r -> nodeId.equals(r.get("id")))) {
            throw coded(false, "machine-unknown", "No exposed machine has id " + nodeId + ".", Map.of());
        }
        var machines = new ArrayList<Object>();
        int rank = 0;
        for (var listed : currentOrder()) {
            if (!"machine".equals(listed.get("kind"))) {
                continue;
            }
            var row = all.stream()
                         .filter(r -> r.get("id").equals(listed.get("nodeId")))
                         .findFirst()
                         .orElse(null);
            if (row == null || "revoked".equals(row.get("state"))) {
                continue;
            }
            rank++;
            if (nodeId != null && !nodeId.equals(row.get("id"))) {
                continue;
            }
            String id = (String) row.get("id");
            boolean connected = connected(id);
            Map<String, Object> caps = row.get("capabilities_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> cm
                    ? (Map<String, Object>) cm
                    : null;
            var providers = new ArrayList<Object>();
            if (caps != null && caps.get("providers") instanceof List<?> list) {
                for (Object o : list) {
                    if (!(o instanceof Map<?, ?> e)) {
                        continue;
                    }
                    if (provider != null && !provider.equals(e.get("id"))) {
                        continue;
                    }
                    List<?> models = e.get("models") instanceof List<?> ml ? ml : List.of();
                    if (model != null && !models.contains(model)) {
                        continue;
                    }
                    var entry = new LinkedHashMap<String, Object>();
                    entry.put("id", e.get("id"));
                    entry.put("status", e.get("status"));
                    entry.put("models", models);
                    entry.put("modelsStale", Boolean.TRUE.equals(e.get("modelsStale")));
                    if (e.get("modelLabels") instanceof Map<?, ?> labels && !labels.isEmpty()) {
                        entry.put("modelLabels", labels);
                    }
                    providers.add(entry);
                }
            }
            if (providers.isEmpty() && (provider != null || model != null)) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("nodeId", id);
            m.put("name", row.get("name"));
            if (row.get("platform_json") instanceof String pj) {
                m.put("platform", Json.parse(pj));
            }
            Object rawState = row.get("state");
            m.put("state",
                    connected ? "connected" : "disconnected".equals(rawState) ? "standby" : rawState);
            if (row.get("last_connected_at") != null) {
                m.put("lastConnectedAt", row.get("last_connected_at"));
            }
            if (row.get("observed_at") != null) {
                m.put("observedAt", row.get("observed_at"));
            }
            var l = live;
            long attached = l == null ? 0L : l.liveAgents(id);
            m.put("runningAgents", attached);
            if (connected && caps != null && caps.get("resources") instanceof Map<?, ?> resources) {
                m.put("load", load(caps, (Map<String, Object>) resources, attached));
            }
            m.put("providers", providers);
            if (caps != null && caps.get("disabledProviders") instanceof List<?> disabled && !disabled.isEmpty()) {
                m.put("disabledProviders", disabled);
            }
            m.put("kind", "machine");
            m.put("rank", (long) rank);
            machines.add(m);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("machines", machines);
        var local = localCapabilities();
        Map<String, Object> resources = local.get("resources") instanceof Map<?, ?> r ? (Map<String, Object>) r : null;
        out.put("local", load(local, resources, 0L));
        return out;
    }

    /**
     * {@code MachineLoad}: running agents against the cap, and the host's CPU
     * and memory when known.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> load(Map<String, Object> caps, Map<String, Object> resources, long attached) {
        var capacity = caps.get("capacity") instanceof Map<?, ?> c ? (Map<String, Object>) c : Map.<String, Object>of();
        var load = new LinkedHashMap<String, Object>();
        long reported = capacity.get("runningAgents") instanceof Number n ? n.longValue() : 0L;
        load.put("runningAgents", Math.max(reported, attached));
        load.put("agentCap", capacity.getOrDefault("agentCap", 0L));
        if (resources != null) {
            if (resources.get("cpuPercent") != null) {
                load.put("cpuPercent", resources.get("cpuPercent"));
            }
            load.put("memoryUsedBytes", resources.get("memoryUsedBytes"));
            load.put("memoryTotalBytes", resources.get("memoryTotalBytes"));
            if (resources.get("loadAveragePercent") != null) {
                load.put("loadAveragePercent", resources.get("loadAveragePercent"));
            }
        }
        return load;
    }

    /**
     * "This computer"'s capabilities report (capacity and host sample), for the
     * walk's load ranking.
     */
    Map<String, Object> localCapabilities() {
        return executor.capabilities();
    }

    /** The saved strategy; a missing or unknown value is {@code order}. */
    String strategy() {
        String raw = setting(STRATEGY_KEY);
        return raw != null && raw.strip().equals("leastBusy")
                ? "leastBusy"
                : "order";
    }

    private static Map<String, Object> orderResult(List<Map<String, Object>> order, String strategy) {
        var out = new LinkedHashMap<String, Object>();
        out.put("order", order);
        out.put("strategy", strategy);
        return out;
    }

    private Map<String, Object> setStrategy(Map<String, Object> p) {
        if (!(p.get("strategy") instanceof String chosen)) {
            throw RpcException.invalidParams("strategy is required and must be a string");
        }
        if (!chosen.equals("order") && !chosen.equals("leastBusy")) {
            throw RpcException.invalidParams("strategy must be \"order\" or \"leastBusy\"");
        }
        synchronized (orderLock) {
            saveSetting(STRATEGY_KEY, chosen);
            var out = orderResult(currentOrder(), chosen);
            publish(out);
            return out;
        }
    }

    private Map<String, Object> setOrder(Map<String, Object> p) {
        if (!(p.get("order") instanceof List<?> raw)) {
            throw RpcException.invalidParams("order is required and must be an array");
        }
        var order = new ArrayList<Map<String, Object>>();
        for (Object entry : raw) {
            var key = orderKey(entry);
            if (key == null) {
                throw RpcException.invalidParams("order: each entry must be {kind: \"local\"}, {kind: \"machine\", nodeId} or {kind: \"cloud\", cloudMachineId}");
            }
            order.add(key);
        }
        synchronized (orderLock) {
            var now = currentOrder();
            var keys = now.stream()
                          .map(RemoteMachines::keyOf)
                          .toList();
            if (order.size() != keys.size() || new HashSet<>(order).size() != order.size() || !keys.containsAll(order)) {
                throw coded(false, "order-stale", "The machine list changed; reload it and reorder again.",
                        Map.of("order", now));
            }
            saveSetting(ORDER_KEY, Json.write(order));
            var out = orderResult(currentOrder(), strategy());
            publish(out);
            return out;
        }
    }

    /**
     * #4432: {@code remoteMachines.setRole} saves auto, overflow, or onRequest
     * for one row.
     */
    private Map<String, Object> setRole(Map<String, Object> p) {
        if (!(p.get("row") instanceof Map<?, ?> rawRow)) {
            throw RpcException.invalidParams("row is required and must be an object");
        }
        var key = orderKey(rawRow);
        if (key == null) {
            throw RpcException.invalidParams("row: must be {kind: \"local\"}, {kind: \"machine\", nodeId} or {kind: \"cloud\", cloudMachineId}");
        }
        if (!(p.get("role") instanceof String role)
                || (!"auto".equals(role) && !"overflow".equals(role) && !"onRequest".equals(role))) {
            throw RpcException.invalidParams("role must be \"auto\", \"overflow\", or \"onRequest\"");
        }
        synchronized (orderLock) {
            var now = currentOrder();
            boolean present = now.stream().anyMatch(item -> keyOf(item).equals(key));
            if (!present) {
                throw coded(false, "order-stale", "The machine list changed; reload it and try again.",
                        Map.of("order", now));
            }
            var roles = savedRoles();
            if ("auto".equals(role)) {
                roles.remove(roleKeyId(key));
            } else {
                roles.put(roleKeyId(key), role);
            }
            saveSetting(ROLES_KEY, Json.write(roles));
            var out = orderResult(currentOrder(), strategy());
            publish(out);
            return out;
        }
    }

    /**
     * Announces the list after a machine was added; after a removal its key
     * leaves the saved order first.
     */
    /** {@code order::forget} of a removed cloud entry, then the list. */
    void forgetCloudEntry(String cloudMachineId) {
        synchronized (orderLock) {
            var saved = savedOrder();
            if (saved.removeIf(k -> "cloud".equals(k.get("kind")) && cloudMachineId.equals(k.get("cloudMachineId")))) {
                saveSetting(ORDER_KEY, Json.write(saved));
            }
            publish(orderResult(currentOrder(), strategy()));
        }
    }

    void announceOrder(String removedNodeId) {
        synchronized (orderLock) {
            if (removedNodeId != null) {
                var saved = savedOrder();
                if (saved.removeIf(k -> "machine".equals(k.get("kind")) && removedNodeId.equals(k.get("nodeId")))) {
                    saveSetting(ORDER_KEY, Json.write(saved));
                }
            }
            publish(orderResult(currentOrder(), strategy()));
        }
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
        return addMachine(p, null);
    }

    /**
     * {@code add_machine}; with {@code cloud} the row is a cloud machine's
     * hidden row (nodes.md "Cloud machines"): {@code cloudMachine:changed},
     * never {@code remoteMachine:changed}, and not in the order.
     */
    Map<String, Object> addMachine(AddParams p, Map<String, Object> cloud) {
        synchronized (lifecycle.computeIfAbsent(p.machineId(), k -> new Object())) {
            var prev = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?",
                    p.machineId()));
            var previous = prev.isEmpty() ? null : prev.getFirst();
            byte[] pin = NodeSocket.parsePin(p.fingerprint());
            if (pin == null) {
                throw coded(true, "machine-unreachable", "Could not reach " + p.name() + " on any of its routes.",
                        Map.of("attempts", List.of(new Attempt("none", "node-link-config").json())));
            }
            boolean keep = previous != null && previous.get("credential_id").equals(p.credentialId());
            // The kept lease is the machine's live node_lease (a machine whose lease ended takes a new one).
            String keptLease = keep ? (String) previous.get("lease_id") : null;
            String leaseId = keptLease != null ? keptLease : UUID.randomUUID().toString();
            long[] generation = {keptLease != null ? Long.parseLong((String) previous.get("generation")) : 0};
            Linked linked;
            try {
                linked = connect(
                        p.machineId(),
                        p.hosts(),
                        p.tcAddress(),
                        p.port(),
                        pin,
                        p.token(),
                        () -> {
                            generation[0]++;
                            if (keptLease != null) {
                                store.tx(db -> store.exec(db, NodeLedger.SET_GENERATION, Long.toString(generation[0]), p.machineId()));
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
                                    + "capabilities_json, observed_at, state, added_at, last_connected_at, node_protocol) "
                                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'disconnected', ?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, "
                                    + "hosts_json = excluded.hosts_json, port = excluded.port, tc_address = excluded.tc_address, fingerprint = excluded.fingerprint, "
                                    + "credential_id = excluded.credential_id, platform_json = excluded.platform_json, capabilities_json = excluded.capabilities_json, "
                                    + "observed_at = excluded.observed_at, state = excluded.state, last_connected_at = excluded.last_connected_at, "
                                    + "node_protocol = excluded.node_protocol",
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
                            welcome.get("protocol")));
            // intentd's node ledger for the same lease (record_new_lease), so remote_agent rows satisfy its keys.
            String headId = store.daemonId();
            store.tx(db -> {
                NodeLedger.recordLease(
                        db,
                        headId,
                        p.machineId(),
                        p.name(),
                        p.port(),
                        p.fingerprint(),
                        leaseId,
                        generation[0]);
                return null;
            });
            if (cloud != null) {
                store.tx(db -> store.exec(db, "UPDATE exposed_machine SET cloud_json = ? WHERE id = ?",
                        Json.write(cloud), p.machineId()));
            }
            var row = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?",
                    p.machineId()))
                           .getFirst();
            var machine = machineJson(row);
            if (cloud != null) {
                events.publish("cloudMachine:changed", cloud.get("workspaceId") instanceof String w ? w : "",
                        Map.of("machine", machine));
            } else {
                publish(Map.of("machine", machine));
                announceOrder(null);
            }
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
        return connect(machineId, hosts, null, port, pin, token,
                hello);
    }

    /** One way to open the link's socket. */
    interface Dialer {
        NodeSocket dial() throws DialException;
    }

    /**
     * {@code connect}: race the direct routes and bind on the first that
     * links, then try the tailcat route when the machine has a {@code tc…}
     * address.
     */
    Linked connect(
            String machineId,
            List<String> hosts,
            String tcAddress,
            int port,
            byte[] pin,
            String token,
            HelloSource hello)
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
            String bare = host.replace("[", "").replace("]", "");
            Object code = dialOnce(
                    () -> NodeSocket.dial(bare, port, pin, "/node/link", token,
                            Map.of(), ATTEMPT_MS, NodeLink.MAX_FRAME_BYTES),
                    machineId,
                    hello.next(),
                    attempts,
                    label);
            if (code instanceof Linked linked) {
                return linked;
            }
        }
        if (tcAddress != null && !tcAddress.isBlank()) {
            var bin = TailcatSupervisor.resolveBin();
            Object code = dialOnce(
                    () -> NodeSocket.dialTailcat(bin, tcAddress, port, pin, "/node/link", token,
                            Map.of(), TOTAL_MS, NodeLink.MAX_FRAME_BYTES),
                    machineId,
                    hello.next(),
                    attempts,
                    "tailcat:" + tcAddress);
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
    private Object dialOnce(Dialer dialer, String machineId, Map<String, Object> hello,
                            List<Attempt> attempts, String label)
            throws ConnectFailure {
        NodeSocket socket;
        try {
            socket = dialer.dial();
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
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId));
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
                        row.get("tc_address") instanceof String tc ? tc : null,
                        (int) (long) (Long) row.get("port"),
                        pin,
                        token,
                        () -> {
                            generation[0]++;
                            store.tx(db -> store.exec(db, NodeLedger.SET_GENERATION, Long.toString(generation[0]), machineId));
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
            var machine = machineJson(store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId))
                    .getFirst());
            publish(Map.of("machine", machine));
            return Map.of("machine", machine);
        }
    }

    private void setState(String machineId, String state) {
        store.tx(db -> store.exec(db, "UPDATE exposed_machine SET state = ? WHERE id = ?", state, machineId));
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId));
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
            var l = live;
            int running = l == null ? 0 : l.liveAgents(machineId);
            if (!Boolean.TRUE.equals(stop) && running > 0) {
                throw coded(false, "machine-in-use", "Agents are running on this machine; stop them or pass stopAgents: true.",
                        Map.of("runningAgents", (long) running));
            }
            if (Boolean.TRUE.equals(stop) && l != null) {
                var unconfirmed = l.stopAgents(machineId);
                if (!unconfirmed.isEmpty()) {
                    throw coded(true, "machine-unreachable", "The machine did not confirm that its agents stopped; nothing was removed.",
                            Map.of("unconfirmedStops", unconfirmed));
                }
            }
            try {
                secrets.delete(account(machineId));
            } catch (IOException | RuntimeException e) {
                // Best effort: the row goes either way.
            }
            store.tx(db -> {
                // remove_machine: its live leases end (end_machine_leases) and the row goes.
                NodeLedger.endLeases(db, machineId);
                return store.exec(db, "DELETE FROM exposed_machine WHERE id = ?", machineId);
            });
            var removed = new LinkedHashMap<String, Object>();
            removed.put("machineId", machineId);
            removed.put("removed", true);
            publish(removed);
            announceOrder(machineId);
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
