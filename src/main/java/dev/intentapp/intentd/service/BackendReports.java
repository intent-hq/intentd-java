package dev.intentapp.intentd.service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentRpc.RpcError;
import dev.intentapp.intentd.service.AgentRpc.RpcErrorException;
import dev.intentapp.intentd.service.Clients.ReverseError;

/**
 * Remote backends for the Assistant's {@code ws.rpc} (agents.md "Assistant
 * remote backends"; intentd {@code agent_rpc_backends.rs}): owner desktop
 * apps report the backends they hold credentials for ({@code
 * backends.report}), and the daemon relays calls to those backends through
 * an online reporter ({@code backends.relayCall}). In memory, keyed by the
 * reporter's {@code clientId}, with no expiry: a report survives its app
 * disconnecting and is replaced by that app's next one. The daemon never sees
 * a token.
 */
final class BackendReports {
    static final int MAX_REPORTED_BACKENDS = 200;
    static final int MAX_REPORTERS = 64;
    static final Duration REMOTE_CLASS_TIMEOUT = Duration.ofSeconds(5);
    static final String RELAY_METHOD = "backends.relayCall";

    /** One reported backend ({@code ReportedBackend}). */
    record Reported(String name, String host, int port,
                    String fingerprint, String tcAddress, String daemonVersion) {
        /**
         * The Keychain machine identity: {@code fp:}, else {@code addr:}, else
         * {@code tc:}.
         */
        String identity() {
            if (fingerprint != null && !fingerprint.strip().isEmpty()) {
                return "fp:" + fingerprint.strip().toUpperCase(Locale.ROOT);
            }
            String h = host.strip().toLowerCase(Locale.ROOT);
            if (!h.isEmpty()) {
                return "addr:" + h + ":" + port;
            }
            return "tc:" + (tcAddress == null ? "" : tcAddress.strip());
        }
    }

    private record Report(String device, List<Reported> entries, String reportedAt,
                          long seq) {}

    record Reporter(String clientId, String device, String reportedAt) {}

    /** One merged remote backend; reporters newest first. */
    record Known(String id, String name, String daemonVersion,
                 List<Reporter> reporters) {}

    static final BackendReports INSTANCE = new BackendReports();

    private long seq;
    private final Map<String, Report> reports = new HashMap<>();

    /**
     * {@code carries_credential}: any key with token, secret, password or
     * credential.
     */
    static boolean carriesCredential(Object value) {
        if (value instanceof Map<?, ?> m) {
            for (var e : m.entrySet()) {
                String k = String.valueOf(e.getKey()).toLowerCase(Locale.ROOT);
                if (k.contains("token")
                        || k.contains("secret")
                        || k.contains("password")
                        || k.contains("credential")
                        || carriesCredential(e.getValue())) {
                    return true;
                }
            }
        } else if (value instanceof List<?> l) {
            for (Object o : l) {
                if (carriesCredential(o)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Reported parse(int i, Object raw) {
        String at = "backends[" + i + "]: ";
        if (!(raw instanceof Map<?, ?> m)) {
            throw RpcException.invalidParams(at + "invalid type: expected struct ReportedBackend");
        }
        for (String req : List.of("name", "host", "port")) {
            if (!m.containsKey(req)) {
                throw RpcException.invalidParams(at + "missing field `" + req + "`");
            }
        }
        if (!(m.get("name") instanceof String name)) {
            throw RpcException.invalidParams(at + "invalid type: `name` must be a string");
        }
        if (!(m.get("host") instanceof String host)) {
            throw RpcException.invalidParams(at + "invalid type: `host` must be a string");
        }
        if (!(m.get("port") instanceof Long port) || port < 0 || port > 0xFFFFFFFFL) {
            throw RpcException.invalidParams(at + "invalid type: `port` must be an unsigned integer");
        }
        if (m.get("hosts") != null && !(m.get("hosts") instanceof List<?> hs && hs.stream().allMatch(String.class::isInstance))) {
            throw RpcException.invalidParams(at + "invalid type: `hosts` must be an array of strings");
        }
        for (String opt : List.of("fingerprint", "tcAddress", "daemonVersion")) {
            if (m.get(opt) != null && !(m.get(opt) instanceof String)) {
                throw RpcException.invalidParams(at + "invalid type: `" + opt + "` must be a string");
            }
        }
        if (m.get("connected") != null && !(m.get("connected") instanceof Boolean)) {
            throw RpcException.invalidParams(at + "invalid type: `connected` must be a boolean");
        }
        return new Reported(
                name,
                host,
                (int) (long) port,
                (String) m.get("fingerprint"),
                (String) m.get("tcAddress"),
                (String) m.get("daemonVersion"));
    }

    /** {@code backends_report_op}: the app's full list replaces its previous one. */
    Map<String, Object> report(String clientId, String device, Map<String, Object> params) {
        if (carriesCredential(params)) {
            throw RpcException.invalidParams("backends.report must not carry tokens or other credentials");
        }
        if (!(params.get("backends") instanceof List<?> raw)) {
            throw RpcException.invalidParams("backends must be an array");
        }
        if (raw.size() > MAX_REPORTED_BACKENDS) {
            throw RpcException.invalidParams("a report holds at most " + MAX_REPORTED_BACKENDS + " backends");
        }
        var entries = new ArrayList<Reported>();
        for (int i = 0; i < raw.size(); i++) {
            entries.add(parse(i, raw.get(i)));
        }
        synchronized (this) {
            seq++;
            reports.put(clientId, new Report(device, entries, Ids.now(), seq));
            while (reports.size() > MAX_REPORTERS) {
                String oldest = null;
                long min = Long.MAX_VALUE;
                for (var e : reports.entrySet()) {
                    if (e.getValue().seq() < min) {
                        min = e.getValue().seq();
                        oldest = e.getKey();
                    }
                }
                reports.remove(oldest);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("accepted", (long) entries.size());
        return out;
    }

    static String normalizedFingerprint(String fp) {
        return "fp:" + fp.strip().toUpperCase(Locale.ROOT);
    }

    /**
     * Remote backends merged by identity, sorted by name; the local one is left
     * out.
     */
    synchronized List<Known> merged(String localFingerprint) {
        String localId = localFingerprint == null || localFingerprint.isBlank()
                ? null
                : normalizedFingerprint(localFingerprint);
        var sorted = new ArrayList<>(reports.entrySet());
        sorted.sort(
                (a, b) -> Long.compare(b.getValue().seq(),
                        a.getValue().seq()));
        var merged = new ArrayList<Known>();
        for (var e : sorted) {
            var report = e.getValue();
            for (var entry : report.entries()) {
                String id = entry.identity();
                if (id.equals(localId)) {
                    continue;
                }
                var reporter = new Reporter(e.getKey(), report.device(), report.reportedAt());
                Known known = null;
                for (var k : merged) {
                    if (k.id().equals(id)) {
                        known = k;
                    }
                }
                if (known != null) {
                    if (known.reporters()
                             .stream()
                             .noneMatch(r -> r.clientId().equals(e.getKey()))) {
                        known.reporters().add(reporter);
                    }
                } else {
                    var reporters = new ArrayList<Reporter>();
                    reporters.add(reporter);
                    merged.add(
                            new Known(
                                    id,
                                    entry.name()
                                         .strip()
                                         .isEmpty()
                                            ? entry.host() : entry.name(),
                                    entry.daemonVersion(),
                                    reporters));
                }
            }
        }
        merged.sort(
                (a, b) -> a.name()
                           .toLowerCase(Locale.ROOT)
                           .compareTo(b.name().toLowerCase(Locale.ROOT)));
        return merged;
    }

    // ---- relay ---------------------------------------------------------------------------------------

    static RpcError relayFailure(String code, String message) {
        return RpcError.coded(AgentRpc.INTERNAL_CODE, code, message);
    }

    /** Whether a relayed call may have run without a reply. */
    static boolean outcomeUnknown(RpcError error) {
        String code = error.dataCode();
        return "relay-disconnected".equals(code) || "relay-timeout".equals(code) || "relay-outcome-unknown".equals(code);
    }

    /**
     * {@code ws.rpc.backends()}: the local backend, then every remote one with
     * its reporters.
     */
    Map<String, Object> view(Clients clients, String localFingerprint, String localName) {
        var rows = new ArrayList<Object>();
        var local = new LinkedHashMap<String, Object>();
        local.put("id", AgentRpc.LOCAL);
        local.put("name", localName);
        local.put("local", true);
        local.put("daemonVersion", Version.DAEMON);
        rows.add(local);
        for (var b : merged(localFingerprint)) {
            var reporters = new ArrayList<Object>();
            boolean reachable = false;
            for (var r : b.reporters()) {
                boolean online = clients != null && clients.relayChannel(r.clientId()) != null;
                reachable |= online;
                var row = new LinkedHashMap<String, Object>();
                row.put("clientId", r.clientId());
                row.put("device", r.device());
                row.put("online", online);
                row.put("lastSeenAt", r.reportedAt());
                reporters.add(row);
            }
            var row = new LinkedHashMap<String, Object>();
            row.put("id", b.id());
            row.put("name", b.name());
            row.put("local", false);
            row.put("reachable", reachable);
            row.put("reporters", reporters);
            if (b.daemonVersion() != null) {
                row.put("daemonVersion", b.daemonVersion());
            }
            rows.add(row);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("backends", rows);
        return out;
    }

    /**
     * The online reporter to relay through (newest report first), or the error
     * naming the machines to open.
     */
    static String pickRelay(Clients clients, Known backend) throws RpcErrorException {
        for (var r : backend.reporters()) {
            if (clients != null && clients.relayChannel(r.clientId()) != null) {
                return r.clientId();
            }
        }
        var devices = new ArrayList<String>();
        for (var r : backend.reporters()) {
            if (devices.isEmpty() || !devices.getLast().equals(r.device())) {
                devices.add(r.device());
            }
        }
        throw new RpcErrorException(relayFailure("no-relay-online", "Open Intent on "
                + String.join(" or ", devices)
                + " to reach '"
                + backend.name()
                + "'"));
    }

    /** Relays one call to a remote backend within {@code timeout}. */
    static Object relay(Clients clients, Known backend, String method,
                        Object params, Duration timeout)
            throws RpcErrorException {
        String clientId = pickRelay(clients, backend);
        var channel = clients.relayChannel(clientId);
        if (channel == null) {
            throw new RpcErrorException(relayFailure("no-relay-online", "the reporting app is not connected"));
        }
        var request = new LinkedHashMap<String, Object>();
        request.put("backendId", backend.id());
        request.put("method", method);
        request.put("params", params);
        request.put("timeoutMs", Math.max(0, timeout.toMillis()));
        Object reply;
        try {
            reply = channel.request(RELAY_METHOD, request, Math.max(1, timeout.toMillis()));
        } catch (ReverseError e) {
            if (e.timedOut) {
                throw new RpcErrorException(relayFailure("relay-timeout", "`" + method + "` relayed to backend `" + backend.id() + "` did not answer in time; it may still run"));
            }
            if (e.code != 0) {
                throw new RpcErrorException(new RpcError(e.code, e.getMessage(), e.data));
            }
            throw new RpcErrorException(relayFailure("relay-disconnected", "the app relaying `" + method + "` to backend `" + backend.id() + "` disconnected; the call may have run"));
        }
        if (reply instanceof Map<?, ?> m && m.get("error") instanceof Map<?, ?> err) {
            long code = err.get("code") instanceof Long c ? c : AgentRpc.INTERNAL_CODE;
            String message = err.get("message") instanceof String s ? s : "error";
            throw new RpcErrorException(new RpcError(code, message, err.get("data")));
        }
        return reply instanceof Map<?, ?> m ? m.get("result") : null;
    }

    /**
     * D6: the local class when this daemon knows {@code method}; otherwise the
     * remote daemon's {@code agent.rpcMethods} class (fetched once per request
     * into {@code cache}); otherwise mutating.
     */
    static String classFor(AgentRpc rpc, Clients clients, Known backend,
                           String method, long deadlineNanos, Map<String, Object> cache) {
        if (backend == null || rpc.summary(method) != null) {
            return rpc.classify(method);
        }
        if (!cache.containsKey(backend.id())) {
            long left = deadlineNanos - System.nanoTime();
            Duration wait = Duration.ofNanos(Math.max(0, Math.min(left, REMOTE_CLASS_TIMEOUT.toNanos())));
            Object reply = null;
            if (!wait.isZero()) {
                try {
                    reply = relay(clients, backend, "agent.rpcMethods", new LinkedHashMap<String, Object>(), wait);
                } catch (RpcErrorException e) {
                    reply = null;
                }
            }
            cache.put(backend.id(), reply);
        }
        if (cache.get(backend.id()) instanceof Map<?, ?> reply && reply.get("methods") instanceof List<?> rows) {
            for (Object o : rows) {
                if (o instanceof Map<?, ?> r && method.equals(r.get("method")) && r.get("class") instanceof String c) {
                    return switch (c) {
                        case "read", "forbidden-to-agent", "unsupported-on-agent-path" -> c;
                        default -> "mutating";
                    };
                }
            }
        }
        return "mutating";
    }
}
