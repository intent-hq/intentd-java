package dev.intentapp.intentd.service;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.function.Supplier;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Desktop.Failure;
import dev.intentapp.intentd.store.Store;

/**
 * The daemon→client reverse channel and the hello'd-client registry ({@code
 * intent-transport} {@code reverse.rs} and {@code reverse/primary.rs}, REV-2).
 *
 * <p>A reverse request goes out on a connection with a {@code rev-<n>} id;
 * the client's reply (a frame with that id and no {@code method}) is routed
 * back by {@link Router#useReplies}. Each {@code client.hello} binds the
 * connection's logical identity ({@code clientId}, {@code name}, {@code
 * capabilities}, device triple); {@code client.list} groups the live hello'd
 * connections by {@code clientId}, and {@code client:connected} / {@code
 * client:disconnected} (stored) and {@code client:updated} (transient) follow
 * the authenticated-device roster of {@code devices.rs}, since every
 * connection of this daemon is bound to the primary principal.
 *
 * <p>Port differences: a connection joins the registry at its first hello,
 * not at accept, so un-hello'd connections are never listed (as in intentd)
 * and arrival order is the connection's accept time; review-monitor
 * attachments are not ported.
 */
public final class Clients {
    private static final Logger LOG = System.getLogger("intentd.clients");

    /** {@code DEFAULT_REVERSE_TIMEOUT}. */
    static final long DEFAULT_TIMEOUT_MS = 30_000;

    /** {@code SCREENSHOT_REVERSE_TIMEOUT}. */
    static final long SCREENSHOT_TIMEOUT_MS = 20_000;

    /**
     * A reverse request failed: the client's own error, a timeout or a closed
     * connection.
     */
    static final class ReverseError extends RuntimeException {
        final long code;
        final Object data;
        final boolean timedOut;

        ReverseError(long code, String message, Object data,
                     boolean timedOut) {
            super(message, null, false, false);
            this.code = code;
            this.data = data;
            this.timedOut = timedOut;
        }
    }

    /** Why a target did not resolve ({@code ReverseDispatchError}). */
    static final class DispatchError extends RuntimeException {
        /** {@code NoClient}, {@code ClientOffline} or {@code Transport}. */
        final String kind;

        final String clientId;
        final String name;
        final boolean pinned;
        final long code;

        DispatchError(String kind, String clientId, String name,
                      boolean pinned, long code, String message) {
            super(message, null, false, false);
            this.kind = kind;
            this.clientId = clientId;
            this.name = name;
            this.pinned = pinned;
            this.code = code;
        }

        static DispatchError noClient() {
            return new DispatchError("NoClient", null, null, false, 0, "no client connected");
        }

        static DispatchError offline(String clientId, String name, boolean pinned) {
            String kind = pinned ? "pinned browser client" : "browser client";
            String message = name != null ? kind + " \"" + name + "\" (" + clientId + ") is not connected" : kind + " " + clientId + " is not connected";
            return new DispatchError("ClientOffline", clientId, name, pinned, 0, message);
        }
    }

    /**
     * {@code ReverseTarget}: {@code Default}, {@code Client(id)} or {@code
     * Pinned(id)}.
     */
    record Target(String kind, String clientId, List<String> preferred) {
        static final Target DEFAULT = new Target("Default", null, null);

        static Target client(String id) {
            return new Target("Client", id, null);
        }

        static Target pinned(String id) {
            return new Target("Pinned", id, null);
        }

        /**
         * REV-2 rule 5: the clients that most recently focused the workspace,
         * best first.
         */
        static Target preferred(List<String> clients) {
            return new Target("Preferred", null, List.copyOf(clients));
        }
    }

    /** One connection's reverse-request channel ({@code ReverseChannel}). */
    static final class Channel {
        private final Connection connection;
        private final AtomicLong next = new AtomicLong();
        private final Map<String, CompletableFuture<Object>> pending = new ConcurrentHashMap<>();
        private boolean closed;

        Channel(Connection connection) {
            this.connection = connection;
        }

        /** Sends {@code method} to the client and waits for its reply. */
        Object request(String method, Map<String, Object> params, long timeoutMs) {
            String id = "rev-" + next.incrementAndGet();
            var reply = new CompletableFuture<Object>();
            synchronized (this) {
                if (closed) {
                    throw new ReverseError(0, "client connection closed", null, false);
                }
                pending.put(id, reply);
            }
            try {
                var frame = new LinkedHashMap<String, Object>();
                frame.put("jsonrpc", "2.0");
                frame.put("id", id);
                frame.put("method", method);
                frame.put("params", params);
                connection.sendUtf8(Json.writeUtf8(frame));
                return reply.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw new ReverseError(0, "reverse request timed out: " + method, null, true);
            } catch (ExecutionException e) {
                if (e.getCause() instanceof ReverseError r) {
                    throw r;
                }
                throw new ReverseError(0, "reverse response channel dropped", null, false);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ReverseError(0, "client connection closed", null, false);
            } finally {
                pending.remove(id);
            }
        }

        /**
         * {@code route_response}: whether {@code envelope} answered one of our
         * requests.
         */
        boolean route(Map<String, Object> envelope) {
            if (!(envelope.get("id") instanceof String id)) {
                return false;
            }
            CompletableFuture<Object> reply = pending.remove(id);
            if (reply == null) {
                return false;
            }
            if (envelope.get("error") instanceof Map<?, ?> err) {
                long code = err.get("code") instanceof Number n && !(n instanceof Double)
                        ? n.longValue()
                        : 0;
                String message = err.get("message") instanceof String s ? s : "";
                reply.completeExceptionally(new ReverseError(code, message, err.get("data"), false));
            } else if (envelope.containsKey("error")) {
                reply.completeExceptionally(new ReverseError(0, "", null, false));
            } else {
                reply.complete(envelope.get("result"));
            }
            return true;
        }

        /** Fails every waiting request; later requests fail at once. */
        void close() {
            synchronized (this) {
                closed = true;
            }
            for (var reply : pending.values()) {
                reply.completeExceptionally(new ReverseError(0, "client connection closed", null, false));
            }
            pending.clear();
        }
    }

    /** The logical identity a hello bound ({@code ReverseClientIdentity}). */
    record Identity(String clientId, String name, Object capabilities,
                    String hostname, String prettyHostname, String deviceKind) {
        boolean browserExec() {
            return capabilities instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("browserExec"));
        }

        boolean browserNavigation() {
            return capabilities instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("browserNavigation"));
        }

        /** {@code capabilities.backendRelay}: true, or a number of at least 1. */
        boolean backendRelay() {
            if (!(capabilities instanceof Map<?, ?> m)) {
                return false;
            }
            Object v = m.get("backendRelay");
            return Boolean.TRUE.equals(v) || v instanceof Long n && n >= 1;
        }

        /**
         * The machine name shown for this client: pretty hostname, hostname,
         * name, else the client id.
         */
        String deviceName() {
            for (String n : new String[] {prettyHostname, hostname, name}) {
                if (n != null && !n.isBlank()) {
                    return n;
                }
            }
            return clientId;
        }
    }

    private static final class Entry {
        final long id;
        final Connection connection;
        final Channel channel;
        final String transport;
        final String connectedAt;
        Identity identity;
        long helloSeq;
        String desktopEpoch = UUID.randomUUID().toString();

        Entry(long id, Connection connection, Channel channel,
              String connectedAt) {
            this.id = id;
            this.connection = connection;
            this.channel = channel;
            this.transport = connection.isLocal() ? "uds" : "wss";
            this.connectedAt = connectedAt;
        }

        boolean hasClient(String clientId) {
            return identity != null && identity.clientId().equals(clientId);
        }

        boolean eligible() {
            return identity != null && identity.browserExec();
        }

        boolean navigationEligible() {
            return identity != null && (identity.browserExec() || identity.browserNavigation());
        }
    }

    private final Store store;
    private final EventBus events;
    private final Map<Connection, Channel> channels = new ConcurrentHashMap<>();
    private final List<Entry> entries = new ArrayList<>();
    private final AtomicLong nextEntry = new AtomicLong();
    private final AtomicLong nextHello = new AtomicLong();
    private List<Map<String, Object>> devices = List.of();

    public Clients(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        current = this;
    }

    /** The daemon's registry, for the Assistant's backend relay. */
    static volatile Clients current;

    /**
     * This daemon's certificate fingerprint: the reported entry that is the
     * local backend.
     */
    static volatile Supplier<String> localFingerprint = () -> null;

    /** Startup wiring from {@code Main}. */
    public void useFingerprint(Supplier<String> fingerprint) {
        localFingerprint = fingerprint;
    }

    /**
     * {@code relay_channel}: the newest hello'd owner connection of {@code
     * clientId} that advertised {@code backendRelay}; null when none is online.
     */
    Channel relayChannel(String clientId) {
        synchronized (entries) {
            Entry best = null;
            for (Entry e : entries) {
                if (e.hasClient(clientId)
                        && e.connection.principalId() == null
                        && e.identity.backendRelay()
                        && (best == null || e.helloSeq > best.helloSeq)) {
                    best = e;
                }
            }
            return best == null ? null : best.channel;
        }
    }

    private Identity identityOf(Connection connection) {
        synchronized (entries) {
            for (Entry e : entries) {
                if (e.connection == connection && e.identity != null) {
                    return e.identity;
                }
            }
            return null;
        }
    }

    public void register(Router router) {
        router.useReplies((c, envelope) -> {
            Channel ch = channels.get(c);
            return ch != null && ch.route(envelope);
        });
        router.register("client.list",
                (p, c) ->
                        Map.of("clients", list(c == null ? null : c.principalId())));
        router.register("backends.report",
                (p, c) -> {
                    // Owner only; the report is keyed by the connection's hello identity.
                    if (c != null && c.principalId() != null) {
                        throw new RpcException(-32003, "Forbidden", null);
                    }
                    Identity identity = c == null ? null : identityOf(c);
                    if (identity == null) {
                        var data = new LinkedHashMap<String, Object>();
                        data.put("code", "hello-required");
                        throw new RpcException(RpcException.INVALID_PARAMS, "backends.report needs a prior client.hello", data);
                    }
                    return BackendReports.INSTANCE.report(identity.clientId(), identity.deviceName(), p.raw());
                });
        HostEditors.clients = this;
    }

    /** The connection's reverse channel, created on first use and closed with it. */
    Channel channel(Connection connection) {
        var fresh = new Channel[1];
        Channel ch = channels.computeIfAbsent(connection, c -> fresh[0] = new Channel(c));
        if (fresh[0] == ch) {
            connection.onClose(() -> {
                Channel gone = channels.remove(connection);
                if (gone != null) {
                    gone.close();
                }
                remove(connection);
            });
        }
        return ch;
    }

    /**
     * {@code PrimaryReverseGuard::bind}: attaches (or replaces) the
     * connection's identity after a successful hello and publishes the
     * roster transitions.
     */
    void bind(Connection connection, Identity identity) {
        if (connection == null) {
            return;
        }
        Channel ch = channel(connection);
        synchronized (entries) {
            if (channels.get(connection) != ch) {
                return;
            }
            Entry entry = null;
            for (Entry e : entries) {
                if (e.connection == connection) {
                    entry = e;
                }
            }
            if (entry == null) {
                String at = connection.connectedAt() != null ? connection.connectedAt() : Ids.now();
                entry = new Entry(nextEntry.incrementAndGet(), connection, ch, at);
                int pos = entries.size();
                while (pos > 0 && entries.get(pos - 1).connectedAt.compareTo(at) > 0) {
                    pos--;
                }
                entries.add(pos, entry);
            }
            entry.helloSeq = nextHello.incrementAndGet();
            entry.desktopEpoch = UUID.randomUUID().toString();
            entry.identity = identity;
            refreshDevices();
        }
        desktopChanged();
    }

    private void remove(Connection connection) {
        synchronized (entries) {
            if (entries.removeIf(e -> e.connection == connection)) {
                refreshDevices();
            }
        }
        desktopChanged();
    }

    /**
     * Whether {@code clientId} has a live hello'd connection ({@code
     * client_active}).
     */
    boolean active(String clientId) {
        synchronized (entries) {
            return entries.stream().anyMatch(e -> e.hasClient(clientId));
        }
    }

    /**
     * The {@code clientId} this connection bound through a hello, or null
     * ({@code bound_client_id}).
     */
    String boundClientId(Connection connection) {
        synchronized (entries) {
            for (Entry e : entries) {
                if (e.connection == connection && e.identity != null) {
                    return e.identity.clientId();
                }
            }
            return null;
        }
    }

    /**
     * {@code host_presence}: the newest hello's name of each live client
     * ({@code null} name kept).
     */
    Map<String, String> presence() {
        synchronized (entries) {
            var out = new HashMap<String, String>();
            var seq = new HashMap<String, Long>();
            for (Entry e : entries) {
                if (e.identity == null) {
                    continue;
                }
                String id = e.identity.clientId();
                if (!seq.containsKey(id) || e.helloSeq > seq.get(id)) {
                    seq.put(id, e.helloSeq);
                    out.put(id, e.identity.name());
                }
            }
            return out;
        }
    }

    /**
     * The current capabilities of a live client ({@code live_clients}
     * projection), or null.
     */
    Map<String, Object> liveCapabilities(String clientId) {
        synchronized (entries) {
            for (var row : devices) {
                if (clientId.equals(row.get("clientId"))) {
                    @SuppressWarnings("unchecked")
                    var caps = (Map<String, Object>) row.get("capabilities");
                    return caps;
                }
            }
            return null;
        }
    }

    /**
     * {@code refresh_devices}: rebuild the roster rows and queue {@code
     * client:disconnected} for vanished rows, then {@code client:connected}
     * for new rows and {@code client:updated} for changed ones. Called with
     * the registry lock held so events keep mutation order.
     */
    private void refreshDevices() {
        String principal = store.primaryPrincipalId();
        var rows = new ArrayList<Map<String, Object>>();
        var index = new HashMap<String, Integer>();
        var seqs = new ArrayList<Long>();
        for (Entry e : entries) {
            if (e.identity == null) {
                continue;
            }
            String id = e.identity.clientId();
            Integer at = index.get(id);
            if (at == null) {
                var row = new LinkedHashMap<String, Object>();
                row.put("clientId", id);
                // The admitted credential's principal (authenticatedDevices); the owner's connections carry none.
                String admitted = e.connection.principalId();
                row.put("principalId", admitted != null ? admitted : principal);
                row.put("login", null);
                row.put("displayName", null);
                row.put("avatarUrl", null);
                row.put("capabilities", new LinkedHashMap<String, Object>());
                row.put("connections", 0L);
                row.put("transports", new ArrayList<String>());
                row.put("connectedAt", e.connectedAt);
                rows.add(row);
                seqs.add(0L);
                at = rows.size() - 1;
                index.put(id, at);
            }
            var row = rows.get(at);
            @SuppressWarnings("unchecked")
            var caps0 = (Map<String, Object>) row.get("capabilities");
            boolean browserExec = e.identity.browserExec() || Boolean.TRUE.equals(caps0.get("browserExec"));
            boolean browserNavigation = e.identity.browserNavigation() || Boolean.TRUE.equals(caps0.get("browserNavigation"));
            row.put("connections", (Long) row.get("connections") + 1);
            @SuppressWarnings("unchecked")
            var transports = (List<String>) row.get("transports");
            transports.add(e.transport);
            if (e.helloSeq > seqs.get(at)) {
                seqs.set(at, e.helloSeq);
                putOrRemove(row, "name", e.identity.name());
                putOrRemove(row, "hostname", e.identity.hostname());
                putOrRemove(row, "prettyHostname", e.identity.prettyHostname());
                putOrRemove(row, "deviceKind", e.identity.deviceKind());
                var caps = new LinkedHashMap<String, Object>();
                if (e.identity.capabilities() instanceof Map<?, ?> m) {
                    m.forEach((k, v) -> caps.put((String) k, v));
                }
                row.put("capabilities", caps);
            }
            @SuppressWarnings("unchecked")
            var caps = (Map<String, Object>) row.get("capabilities");
            caps.put("browserExec", browserExec);
            if (browserNavigation || caps.containsKey("browserNavigation")) {
                caps.put("browserNavigation", browserNavigation);
            }
        }
        var old = new LinkedHashMap<String, Map<String, Object>>();
        for (var row : devices) {
            old.put((String) row.get("clientId"), row);
        }
        for (var row : devices) {
            if (!index.containsKey((String) row.get("clientId"))) {
                queue("client:disconnected", row);
            }
        }
        for (var row : rows) {
            var previous = old.get((String) row.get("clientId"));
            if (previous == null) {
                queue("client:connected", row);
            } else if (!Objects.equals(Json.write(previous), Json.write(row))) {
                queue("client:updated", row);
            }
        }
        devices = rows;
    }

    private static void putOrRemove(Map<String, Object> row, String key, Object value) {
        if (value == null) {
            row.remove(key);
        } else {
            row.put(key, value);
        }
    }

    /** {@code queue_device} + {@code project_device_event} + the publish. */
    private void queue(String type, Map<String, Object> row) {
        var data = new LinkedHashMap<String, Object>();
        if (type.equals("client:updated")) {
            data.putAll(copy(row));
        } else {
            for (String k : List.of("clientId", "principalId", "name", "capabilities")) {
                if (row.containsKey(k)) {
                    data.put(k, copy(row).get(k));
                }
            }
        }
        project(data);
        try {
            if (type.equals("client:updated")) {
                events.publishTransient(type, "", data);
            } else {
                events.publish(type, "", data);
            }
        } catch (RuntimeException e) {
            LOG.log(Level.WARNING, "failed to publish client event " + type, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> copy(Map<String, Object> row) {
        return (Map<String, Object>) Json.parse(Json.write(row));
    }

    /**
     * The principal projection of a roster row (authenticatedDevices): its
     * principal's host role ({@code owner}, {@code member} or {@code guest})
     * and profile, from the admitted credential, never from hello.
     */
    private void project(Map<String, Object> data) {
        Object pid = data.get("principalId");
        var rows = pid instanceof String id ? store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE id = ?", id)) : store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE is_primary = 1"));
        if (rows.isEmpty()) {
            return;
        }
        var r = rows.getFirst();
        data.put("hostRole", hostRole(r));
        data.put("login", r.get("login"));
        data.put("displayName", r.get("display_name"));
        data.put("avatarUrl", r.get("avatar_url"));
        var identity = Principals.identity(r);
        if (identity != null) {
            data.put("identity", identity);
        }
    }

    /**
     * owner (the primary principal or admin host member), member (a host
     * member) or guest.
     */
    private String hostRole(Map<String, Object> principalRow) {
        if (principalRow.get("is_primary") instanceof Long l && l == 1) {
            return "owner";
        }
        Object id = principalRow.get("id");
        var rows = store.tx(db -> store.rows(db, "SELECT role FROM host_member WHERE principal_id = ?", id));
        if (rows.isEmpty()) {
            return "guest";
        }
        return "admin".equals(rows.getFirst().get("role")) ? "owner" : "member";
    }

    /**
     * {@code client.list}: the roster rows with the principal projection. A
     * workspace guest ({@code caller} a guest principal) sees only its own
     * principal's devices; the owner and members see the host roster.
     */
    List<Map<String, Object>> list(String caller) {
        var all = list();
        if (caller == null) {
            return all;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM principal WHERE id = ?", caller));
        if (!rows.isEmpty() && !hostRole(rows.getFirst()).equals("guest")) {
            return all;
        }
        return all.stream()
                  .filter(r -> caller.equals(r.get("principalId")))
                  .toList();
    }

    /** {@code client.list}: the roster rows with the principal projection. */
    List<Map<String, Object>> list() {
        List<Map<String, Object>> rows;
        synchronized (entries) {
            rows = new ArrayList<>();
            for (var row : devices) {
                rows.add(copy(row));
            }
        }
        for (var row : rows) {
            var projected = new LinkedHashMap<String, Object>();
            projected.put("clientId", row.get("clientId"));
            projected.put("principalId", row.get("principalId"));
            project(projected);
            for (var e : row.entrySet()) {
                projected.putIfAbsent(e.getKey(), e.getValue());
            }
            row.clear();
            row.putAll(projected);
        }
        return rows;
    }

    /** Whether {@code clientId} currently has any non-UDS (remote) connection. */
    boolean isRemoteTransport(String clientId) {
        if (clientId == null) {
            return false;
        }
        synchronized (entries) {
            for (Entry e : entries) {
                if (e.identity != null && clientId.equals(e.identity.clientId()) && !"uds".equals(e.transport)) {
                    return true;
                }
            }
            return false;
        }
    }

    /** {@code ResolvedClient}: the client a target reaches now ({@code resolve}). */
    Map<String, Object> resolve(Target target) {
        synchronized (entries) {
            Entry e = resolveEntry(target, Entry::eligible);
            var out = new LinkedHashMap<String, Object>();
            out.put("clientId", e.identity.clientId());
            if (e.identity.name() != null) {
                out.put("name", e.identity.name());
            }
            if (e.identity.hostname() != null) {
                out.put("hostname", e.identity.hostname());
            }
            if (e.identity.prettyHostname() != null) {
                out.put("prettyHostname", e.identity.prettyHostname());
            }
            if (e.identity.deviceKind() != null) {
                out.put("deviceKind", e.identity.deviceKind());
            }
            return out;
        }
    }

    /**
     * {@code connection_snapshot}: every live hello'd client with its
     * connections, and where each target would be delivered now ({@code
     * ws.browser.clients()}). Routes are {@code {clientId, name?,
     * connectionId, error?}}.
     */
    Map<String, Object> snapshot(List<Target> targets) {
        synchronized (entries) {
            var clientsOut = new ArrayList<Map<String, Object>>();
            var names = new HashMap<String, String>();
            var groups = new LinkedHashMap<String, List<Entry>>();
            var newest = new HashMap<String, Entry>();
            for (Entry e : entries) {
                if (e.identity == null) {
                    continue;
                }
                String id = e.identity.clientId();
                groups.computeIfAbsent(id, k -> new ArrayList<>()).add(e);
                Entry n = newest.get(id);
                if (n == null || e.helloSeq > n.helloSeq) {
                    newest.put(id, e);
                }
            }
            for (var g : groups.entrySet()) {
                var conns = new ArrayList<Map<String, Object>>();
                boolean anyBrowser = false;
                boolean anyDesktop = false;
                for (Entry e : g.getValue()) {
                    var c = new LinkedHashMap<String, Object>();
                    boolean canHostBrowser = e.eligible();
                    boolean canHostDesktop = canHostBrowser && desktopCapable(e);
                    c.put("connectionId", e.id);
                    c.put("transport", e.transport);
                    c.put("connectedAt", e.connectedAt);
                    c.put("canHostBrowser", canHostBrowser);
                    c.put("canHostDesktop", canHostDesktop);
                    anyBrowser |= canHostBrowser;
                    anyDesktop |= canHostDesktop;
                    conns.add(c);
                }
                var row = new LinkedHashMap<String, Object>();
                row.put("clientId", g.getKey());
                Identity newestId = newest.get(g.getKey()).identity;
                String name = newestId.name();
                names.put(g.getKey(), name);
                if (name != null) {
                    row.put("name", name);
                }
                if (newestId.hostname() != null) {
                    row.put("hostname", newestId.hostname());
                }
                if (newestId.prettyHostname() != null) {
                    row.put("prettyHostname", newestId.prettyHostname());
                }
                if (newestId.deviceKind() != null) {
                    row.put("deviceKind", newestId.deviceKind());
                }
                row.put("canHostBrowser", anyBrowser);
                row.put("canHostDesktop", anyDesktop);
                row.put("connections", conns);
                clientsOut.add(row);
            }
            var routes = new ArrayList<Map<String, Object>>();
            for (Target t : targets) {
                var route = new LinkedHashMap<String, Object>();
                try {
                    Entry e = resolveEntry(t, Entry::eligible);
                    route.put("clientId", e.identity.clientId());
                    String name = names.get(e.identity.clientId());
                    if (name != null) {
                        route.put("name", name);
                    }
                    route.put("connectionId", e.id);
                } catch (DispatchError err) {
                    route.put("clientId", err.clientId);
                    if (err.name != null) {
                        route.put("name", err.name);
                    }
                    route.put("connectionId", null);
                    route.put("error", err.getMessage());
                }
                routes.add(route);
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("clients", clientsOut);
            out.put("routes", routes);
            return out;
        }
    }

    /**
     * Whether a navigation-only request for {@code target} has a live recipient
     * ({@code resolve_navigation}).
     */
    boolean navigationReachable(Target target) {
        synchronized (entries) {
            try {
                resolveNavigation(target);
                return true;
            } catch (DispatchError e) {
                return false;
            }
        }
    }

    private Entry resolveEntry(Target target, Predicate<Entry> allowed) {
        switch (target.kind()) {
            case "Preferred" -> {
                for (String client : target.preferred()) {
                    Entry hit = newest(client, allowed, null);
                    if (hit != null) {
                        return hit;
                    }
                }
                return resolveEntry(Target.DEFAULT, allowed);
            }
            case "Default" -> {
                Entry first = null;
                for (Entry e : entries) {
                    if (allowed.test(e)) {
                        first = e;
                        break;
                    }
                }
                if (first == null) {
                    throw DispatchError.noClient();
                }
                return newest(first.identity.clientId(), allowed, first);
            }
            default -> {
                Entry hit = newest(target.clientId(), allowed, null);
                if (hit != null) {
                    return hit;
                }
                String name = null;
                for (int i = entries.size() - 1; i >= 0; i--) {
                    Entry e = entries.get(i);
                    if (e.hasClient(target.clientId()) && e.identity.name() != null) {
                        name = e.identity.name();
                        break;
                    }
                }
                throw DispatchError.offline(target.clientId(), name,
                        target.kind().equals("Pinned"));
            }
        }
    }

    private Entry newest(String clientId, Predicate<Entry> allowed, Entry fallback) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            Entry e = entries.get(i);
            if (e.hasClient(clientId) && allowed.test(e)) {
                return e;
            }
        }
        return fallback;
    }

    /** {@code resolve_navigation_entry} without desktop and focus preferences. */
    private Entry resolveNavigation(Target target) {
        if (target.kind().equals("Preferred")) {
            for (String client : target.preferred()) {
                Entry hit = newest(client, Entry::navigationEligible, null);
                if (hit != null) {
                    return hit;
                }
            }
            return resolveNavigation(Target.DEFAULT);
        }
        if (target.kind().equals("Default")) {
            try {
                return resolveEntry(target, Entry::eligible);
            } catch (DispatchError ignored) {
                // Fall through to navigation-capable clients.
            }
        }
        return resolveEntry(target, Entry::navigationEligible);
    }

    // ---- desktop control (reverse/primary/desktop.rs) ----

    /**
     * {@code DesktopConnection}: the logical client, principal and connection
     * incarnation.
     */
    public record DesktopConn(String clientId, String principalId, String epoch) {
        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("clientId", clientId);
            m.put("principalId", principalId);
            m.put("connectionEpoch", epoch);
            return m;
        }
    }

    private final List<Runnable> desktopListeners = new CopyOnWriteArrayList<>();

    /** Called on every registry change ({@code desktop_changes}). */
    void onDesktopChange(Runnable listener) {
        desktopListeners.add(listener);
    }

    private void desktopChanged() {
        for (Runnable r : desktopListeners) {
            try {
                r.run();
            } catch (RuntimeException e) {
                LOG.log(Level.WARNING, "desktop change listener failed", e);
            }
        }
    }

    private static boolean desktopCapable(Entry e) {
        return e.identity != null
                && e.identity.capabilities() instanceof Map<?, ?> m
                && m.get("desktopControl") instanceof Long v
                && v == 1L;
    }

    /**
     * {@code current_connection}: the hello'd desktop binding of {@code
     * connection}, or null.
     */
    public DesktopConn desktopConnection(Connection connection) {
        synchronized (entries) {
            for (Entry e : entries) {
                if (e.connection == connection && e.identity != null) {
                    return new DesktopConn(e.identity.clientId(), store.primaryPrincipalId(), e.desktopEpoch);
                }
            }
            return null;
        }
    }

    /** {@code desktop::candidates}: newest first, one per logical client. */
    List<DesktopConn> desktopCandidates(String principal) {
        synchronized (entries) {
            var out = new ArrayList<DesktopConn>();
            var seen = new HashSet<String>();
            String primary = store.primaryPrincipalId();
            for (int i = entries.size() - 1; i >= 0; i--) {
                Entry e = entries.get(i);
                if (!e.eligible()
                        || !principal.equals(primary)
                        || !desktopCapable(e)
                        || !seen.add(e.identity.clientId())) {
                    continue;
                }
                out.add(new DesktopConn(e.identity.clientId(), principal, e.desktopEpoch));
            }
            return out;
        }
    }

    /** {@code desktop::resolve}: the target's connection, or a desktop error. */
    DesktopConn desktopResolve(Target target, String principal) {
        synchronized (entries) {
            Entry e;
            try {
                e = resolveEntry(target, Entry::eligible);
            } catch (DispatchError err) {
                boolean connected = !target.kind().equals("Default") && entries.stream().anyMatch(x -> x.hasClient(target.clientId()));
                throw connected ? new Failure("desktop-unsupported", "Workspace primary does not support desktop control") : new Failure("desktop-offline", "Workspace primary desktop is offline");
            }
            if (!desktopCapable(e)) {
                throw new Failure("desktop-unsupported", "Workspace primary does not support desktop control");
            }
            if (!principal.equals(store.primaryPrincipalId())) {
                throw new Failure("forbidden", "Primary desktop belongs to another principal");
            }
            return new DesktopConn(e.identity.clientId(), principal, e.desktopEpoch);
        }
    }

    /**
     * {@code desktop::dispatch}: one {@code desktop.control} reverse request on
     * the bound connection.
     */
    Object desktopDispatch(DesktopConn conn, Map<String, Object> params) {
        Channel channel = null;
        synchronized (entries) {
            for (Entry e : entries) {
                if (e.desktopEpoch.equals(conn.epoch())
                        && e.eligible()
                        && desktopCapable(e)
                        && conn.principalId().equals(store.primaryPrincipalId())
                        && e.identity.clientId().equals(conn.clientId())) {
                    channel = e.channel;
                    break;
                }
            }
        }
        if (channel == null) {
            throw new Failure("desktop-offline", "Bound desktop connection has ended");
        }
        if (!conn.epoch().equals(params.get("connectionEpoch")) || !conn.principalId().equals(params.get("principalId"))) {
            throw new Failure("forbidden", "Desktop dispatch binding mismatch");
        }
        Object op = params.get("operation");
        boolean executing = "execute".equals(op) || "executeCommand".equals(op);
        long timeoutMs = 10_000;
        if ("executeCommand".equals(op) && params.get("ttlMs") instanceof Number n) {
            timeoutMs = Math.max(1_000L, Math.min(30_000L, n.longValue()));
        }
        try {
            return channel.request("desktop.control", params, timeoutMs);
        } catch (ReverseError e) {
            Failure failure = Failure.fromData(e.data);
            if (failure == null) {
                failure = new Failure("desktop-outcome-unknown", e.getMessage());
            }
            if (failure.execution == null) {
                failure.execution = executing ? "unknown" : "not_started";
            }
            throw failure;
        }
    }

    /**
     * {@code browser_navigation_actions}: a non-empty batch of navigation
     * actions only.
     */
    static boolean navigationActions(Object actions) {
        if (!(actions instanceof List<?> list) || list.isEmpty()) {
            return false;
        }
        for (Object a : list) {
            if (!(a instanceof Map<?, ?> m) || !(m.get("action") instanceof String s) || !List.of("openTab", "showTab", "focusTab", "closeTab", "navigate").contains(s)) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code request_timeout}: the screenshot deadline when any action captures
     * an image.
     */
    static long timeout(String method, Map<String, Object> params) {
        if (method.equals("browser.exec") && params.get("actions") instanceof List<?> actions) {
            for (Object a : actions) {
                if (a instanceof Map<?, ?> m && "screenshot".equals(m.get("action"))) {
                    return SCREENSHOT_TIMEOUT_MS;
                }
            }
        }
        return DEFAULT_TIMEOUT_MS;
    }

    /**
     * {@code AgentReverseDispatch::dispatch}: resolve {@code target} and send
     * the request to that connection.
     */
    Object dispatch(String method, Map<String, Object> params, Target target) {
        Entry entry;
        synchronized (entries) {
            entry = method.equals("browser.exec") && navigationActions(params.get("actions"))
                    ? resolveNavigation(target)
                    : resolveEntry(target, Entry::eligible);
        }
        long timeout = timeout(method, params);
        try {
            return entry.channel.request(method, params, timeout);
        } catch (ReverseError e) {
            String message = e.getMessage();
            if (e.timedOut) {
                String who = entry.identity.name() != null ? "browser client "
                        + debugString(entry.identity.name())
                        + " ("
                        + entry.identity.clientId()
                        + ")"
                        : "browser client " + entry.identity.clientId();
                message = message
                          + ": "
                          + who
                          + " on connection "
                          + entry.id
                          + " over "
                          + entry.transport
                          + ", connected "
                          + entry.connectedAt
                          + " did not accept or answer the request within "
                          + timeout / 1000
                          + "s";
            }
            throw new DispatchError("Transport", null, null, false, e.code, message);
        }
    }

    /** Rust's {@code {:?}} of a string: quoted with escapes. */
    static String debugString(String s) {
        var b = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20 || c == 0x7f) {
                        b.append(String.format("\\u{%x}", (int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        return b.append('"').toString();
    }
}
