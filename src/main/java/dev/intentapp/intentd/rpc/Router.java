package dev.intentapp.intentd.rpc;

import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.json.JsonWritable;

/**
 * Transport-agnostic JSON-RPC 2.0 dispatcher implementing the envelope rules of
 * protocol §3.
 */
public final class Router {
    public static final int MAX_MESSAGE_BYTES = 40 * 1024 * 1024;
    public static final int RESPONSE_TOO_LARGE = -32010;
    private static final Logger LOG = System.getLogger("intentd.rpc");
    private static final Logger PROFILE_LOG = System.getLogger("intentd.rpc_profile");
    private static final long DEFAULT_SLOW_MS = 250L;
    private static final long NETWORK_SLOW_MS = 2_000L;
    private static final int RESPONSE_SIZE_WARN_BYTES = 1024 * 1024;
    private static final AtomicLong NEXT_CONN_ID = new AtomicLong(1L);
    private static final ScopedValue<List<Runnable>> AFTER_REPLY = ScopedValue.newInstance();

    /**
     * Allocates a process-wide connection id for {@code rpc_profile} warnings
     * (#4638).
     */
    public static long nextConnectionId() {
        return NEXT_CONN_ID.getAndIncrement();
    }

    /**
     * A handler result that is sent as JSON {@code null} (a plain {@code null}
     * result is sent as {@code {}}).
     */
    public static final Object JSON_NULL = new Object();

    /**
     * A handler result that sends no reply: the handler queued its own
     * response (an {@code events.fence} reply rides the event lane).
     */
    public static final Object NO_REPLY = new Object();

    private static final ScopedValue<Object[]> REQUEST = ScopedValue.newInstance();

    /**
     * The current request's {@code id} member as {@code [present, id]}, or null
     * outside a handler.
     */
    public static Object[] requestId() {
        return REQUEST.isBound() ? REQUEST.get() : null;
    }

    @FunctionalInterface
    public interface Handler {
        /**
         * A JSON value: usually a {@code Map}; a {@code List} for bare-array
         * results; null means {@code {}}.
         */
        Object handle(Params params, Connection connection);
    }

    /** Per-connection state visible to handlers. */
    public interface Connection {
        boolean isLocal();

        String clientId();

        /**
         * Process-wide connection id (0 when unknown), for {@code rpc_profile}
         * warnings (#4638).
         */
        default long connectionId() {
            return 0L;
        }

        /**
         * Transport label ({@code uds}, {@code wss}, or {@code forwarded}) for
         * {@code rpc_profile} warnings (#4638).
         */
        default String transport() {
            return isLocal() ? "uds" : "wss";
        }

        /** When the connection was accepted (ISO-8601), or null when unknown. */
        default String connectedAt() {
            return null;
        }

        void setClientId(String clientId);

        /**
         * Writes one server-initiated frame, such as a notification.
         * Thread-safe and best effort.
         */
        void send(String message);

        /**
         * Writes one pre-encoded UTF-8 JSON frame without an intermediate
         * {@code String} pass. Thread-safe and best effort.
         */
        default void sendUtf8(byte[] utf8) {
            send(new String(utf8, StandardCharsets.UTF_8));
        }

        /**
         * Runs {@code action} once when the connection ends, or now if it has
         * already ended.
         */
        void onClose(Runnable action);

        /** Closes the connection (best effort); the default does nothing. */
        default void close() {}

        /**
         * The non-administrator principal a credential admitted this
         * connection as (multiplayer), or null for the owner's connections.
         */
        default String principalId() {
            return null;
        }

        /**
         * The bearer token that admitted this connection (null: none, or a
         * local transport).
         */
        default String bearerToken() {
            return null;
        }
    }

    /**
     * The access gate of credentialed (non-administrator) connections
     * (intentd's connection allowlist and the services' membership checks):
     * null admits the call, else the refusal to send.
     */
    public interface AccessGate {
        RpcException check(Connection connection, String method, Map<String, Object> params);
    }

    private volatile AccessGate accessGate;

    public void useAccessGate(AccessGate gate) {
        this.accessGate = gate;
    }

    /**
     * The Intent apps binding of a connection ({@code app_conn.rs}): {@code
     * app.session.attach} as the first request binds it to an app principal,
     * whose calls are limited to its level's allowlist.
     */
    public interface AppGate {
        Map<String, Object> attach(Map<String, Object> params, Connection connection);

        boolean isApp(Connection connection);

        boolean allows(Connection connection, String method);

        <T> T runAs(Connection connection, Supplier<T> body);

        Object principalMe(Connection connection);
    }

    /**
     * Routes a client's reply to a daemon-initiated reverse request ({@code
     * reverse.rs} {@code route_response}): a frame with a string id and no
     * {@code method}. Returns whether it was consumed.
     */
    @FunctionalInterface
    public interface Replies {
        boolean route(Connection connection, Map<String, Object> envelope);
    }

    private volatile Replies replies;

    public void useReplies(Replies replies) {
        this.replies = replies;
    }

    private volatile AppGate appGate;
    private final Map<Connection, Boolean> seen = new ConcurrentHashMap<>();

    public void useAppGate(AppGate gate) {
        this.appGate = gate;
    }

    private final Map<String, Handler> handlers = new HashMap<>();

    /** The principal every wire connection is bound to (the primary principal). */
    private volatile Supplier<String> principal = () -> null;

    /** Binds each request to {@code principal} ({@link Caller}). */
    public void bindCaller(Supplier<String> principal) {
        this.principal = principal;
    }

    /**
     * Calls a registered handler in-process (the workspace_api bindings reuse
     * the RPC operations); its {@link RpcException} propagates.
     */
    public Object call(String method, Map<String, Object> params, Connection connection) {
        Handler handler = handlers.get(method);
        if (handler == null) {
            throw new RpcException(RpcException.METHOD_NOT_FOUND, "Method not found: " + method, null);
        }
        var after = new ArrayList<Runnable>();
        Object result = ScopedValue.where(AFTER_REPLY, after).call(() -> Caller.with(principal.get(), () -> handler.handle(new Params(params), connection)));
        for (Runnable action : after) {
            try {
                action.run();
            } catch (RuntimeException e) {
                LOG.log(Level.ERROR, "after-reply action failed", e);
            }
        }
        return result == JSON_NULL ? null : result;
    }

    /** The registered handler of {@code method}, or null. */
    public Handler handler(String method) {
        return handlers.get(method);
    }

    /** Whether {@code method} has a registered handler. */
    public boolean has(String method) {
        return handlers.containsKey(method);
    }

    public Router register(String method, Handler handler) {
        handlers.put(method, handler);
        return this;
    }

    /**
     * Runs {@code action} after the current request's reply is written (or
     * after the handler returns, for a notification). Only callable from a
     * handler.
     */
    public static void afterReply(Runnable action) {
        AFTER_REPLY.get().add(action);
    }

    /**
     * Handles one message: passes the serialized response to {@code reply}
     * (nothing for a notification), then runs the actions handlers queued with
     * {@link #afterReply}.
     */
    public void handle(String message, Connection connection, Consumer<String> reply) {
        var after = new ArrayList<Runnable>();
        byte[] response = ScopedValue.where(AFTER_REPLY, after).call(() -> handleUtf8Bytes(message, connection));
        if (response != null) {
            reply.accept(new String(response, StandardCharsets.UTF_8));
        }
        runAfterReply(after);
    }

    /**
     * Handles one message and passes pre-encoded UTF-8 JSON bytes to {@code
     * reply}, avoiding intermediate {@code String} allocation and redundant
     * UTF-8 encoding.
     */
    public void handleUtf8(String message, Connection connection, Consumer<byte[]> reply) {
        var after = new ArrayList<Runnable>();
        byte[] response = ScopedValue.where(AFTER_REPLY, after).call(() -> handleUtf8Bytes(message, connection));
        if (response != null) {
            reply.accept(response);
        }
        runAfterReply(after);
    }

    private static void runAfterReply(List<Runnable> after) {
        for (Runnable action : after) {
            try {
                action.run();
            } catch (RuntimeException e) {
                LOG.log(Level.ERROR, "after-reply action failed", e);
            }
        }
    }

    /** Returns the serialized response, or {@code null} for a notification. */
    String handle(String message, Connection connection) {
        byte[] utf8 = handleUtf8Bytes(message, connection);
        return utf8 == null ? null : new String(utf8, StandardCharsets.UTF_8);
    }

    /** Returns the UTF-8 JSON response bytes, or {@code null} for a notification. */
    private byte[] handleUtf8Bytes(String message, Connection connection) {
        Object parsed;
        try {
            parsed = Json.parse(message);
        } catch (ParseException e) {
            return errorUtf8(null, new RpcException(-32700, "Parse error: " + e.getMessage(), null));
        }
        if (!(parsed instanceof Map<?, ?> rawEnvelope)) {
            return errorUtf8(null, new RpcException(RpcException.INVALID_REQUEST, "Invalid Request: expected an object", null));
        }
        @SuppressWarnings("unchecked")
        var envelope = (Map<String, Object>) rawEnvelope;
        boolean isNotification = !envelope.containsKey("id");
        Object id = envelope.get("id");
        Replies r = replies;
        if (r != null
                && connection != null
                && !envelope.containsKey("method")
                && id instanceof String
                && r.route(connection, envelope)) {
            return null;
        }
        if (id != null && !(id instanceof String) && !(id instanceof Number)) {
            return errorUtf8(null, new RpcException(RpcException.INVALID_REQUEST, "Invalid Request: id must be a string, number, or null", null));
        }
        if (!"2.0".equals(envelope.get("jsonrpc"))) {
            return isNotification ? null : errorUtf8(id, new RpcException(RpcException.INVALID_REQUEST, "Invalid Request: jsonrpc must be \"2.0\"", null));
        }
        if (!(envelope.get("method") instanceof String method) || method.isEmpty()) {
            return isNotification ? null : errorUtf8(id, new RpcException(RpcException.INVALID_REQUEST, "Invalid Request: method must be a non-empty string", null));
        }
        Map<String, Object> params;
        Object rawParams = envelope.get("params");
        if (rawParams == null || rawParams instanceof List<?>) {
            params = new LinkedHashMap<>();
        } else if (rawParams instanceof Map<?, ?> map) {
            @SuppressWarnings("unchecked")
            var named = (Map<String, Object>) map;
            params = named;
        } else {
            return isNotification ? null : errorUtf8(id, RpcException.invalidParams("Invalid params: expected an object"));
        }

        AppGate gate = appGate;
        boolean first = false;
        if (gate != null && connection != null) {
            first = seen.putIfAbsent(connection, Boolean.TRUE) == null;
            if (first) {
                connection.onClose(() -> seen.remove(connection));
            }
        }
        if (gate != null && method.equals("app.session.attach")) {
            if (!first) {
                afterReplyClose(connection);
                return isNotification ? null : errorUtf8(
                        id,
                        new RpcException(RpcException.INVALID_PARAMS, "app.session.attach must be the first request on the connection", Map.of("code", "attach-not-first")));
            }
            try {
                Map<String, Object> result = gate.attach(params, connection);
                if (isNotification) {
                    return null;
                }
                return resultUtf8(id, result);
            } catch (RpcException e) {
                afterReplyClose(connection);
                return isNotification ? null : errorUtf8(id, e);
            }
        }
        if (gate != null && gate.isApp(connection)) {
            if (!gate.allows(connection, method)) {
                return isNotification ? null : errorUtf8(id, new RpcException(-32003, "Forbidden", null));
            }
            if (method.equals("principal.me")) {
                return isNotification ? null : resultUtf8(id, gate.principalMe(connection));
            }
        }
        String guest = connection == null ? null : connection.principalId();
        AccessGate access = accessGate;
        if (guest != null && access != null) {
            RpcException refused = access.check(connection, method, params);
            if (refused != null) {
                return isNotification ? null : errorUtf8(id, refused);
            }
        }
        Handler handler = handlers.get(method);
        if (handler == null) {
            return isNotification ? null : errorUtf8(id, new RpcException(RpcException.METHOD_NOT_FOUND, "Method not found: " + method, null));
        }
        long startNanos = System.nanoTime();
        int responseBytes = 0;
        try {
            AppGate g = gate;
            Object[] request = {!isNotification, id};
            Object result = ScopedValue.where(REQUEST, request).call(() -> g != null && g.isApp(connection)
                    ? g.runAs(connection, () -> handler.handle(new Params(params), connection))
                    : Caller.with(guest != null ? guest : principal.get(),
                            () -> handler.handle(new Params(params), connection)));
            if (isNotification || result == NO_REPLY) {
                return null;
            }
            Object payload = result == JSON_NULL
                    ? null
                    : result == null ? Map.of() : result;
            byte[] utf8 = resultUtf8(id, payload);
            responseBytes = utf8.length;
            if (utf8.length > MAX_MESSAGE_BYTES) {
                return errorUtf8(id, new RpcException(RESPONSE_TOO_LARGE, "Response exceeds the 40 MiB message limit", null));
            }
            return utf8;
        } catch (RpcException e) {
            return isNotification ? null : errorUtf8(id, e);
        } catch (RuntimeException e) {
            LOG.log(Level.ERROR, "handler " + method + " failed", e);
            return isNotification ? null : errorUtf8(id, new RpcException(RpcException.INTERNAL, "Internal error: " + e.getMessage(), null));
        } finally {
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
            long thresholdMs = isNetworkTierMethod(method) ? NETWORK_SLOW_MS : DEFAULT_SLOW_MS;
            if (elapsedMs > thresholdMs) {
                PROFILE_LOG.log(Level.WARNING, formatSlowCall("slow rpc dispatch", method, connection, elapsedMs, thresholdMs, responseBytes));
            } else if (responseBytes > RESPONSE_SIZE_WARN_BYTES) {
                PROFILE_LOG.log(Level.WARNING, formatSlowCall("large rpc response", method, connection, elapsedMs, RESPONSE_SIZE_WARN_BYTES, responseBytes));
            }
        }
    }

    private static boolean isNetworkTierMethod(String method) {
        return method.startsWith("github.")
                || method.startsWith("linear.")
                || method.startsWith("sentry.")
                || method.equals("pr.refresh")
                || method.equals("pr.state")
                || method.equals("workspace.create");
    }

    private static String formatSlowCall(String label, String method, Connection connection,
            long elapsedMs, long threshold, int responseBytes) {
        var sb = new StringBuilder(label)
                .append(": method=")
                .append(method);
        if (connection != null) {
            String transport = connection.transport();
            if (transport != null && !transport.isEmpty()) {
                sb.append(" transport=").append(transport);
            }
            long connId = connection.connectionId();
            if (connId > 0) {
                sb.append(" conn_id=").append(connId);
            }
            String cid = connection.clientId();
            if (cid != null && !cid.isEmpty()) {
                sb.append(" client_id=").append(cid);
            }
        }
        sb.append(" elapsed_ms=").append(elapsedMs);
        sb.append(" threshold=").append(threshold);
        if (responseBytes > 0) {
            sb.append(" response_bytes=").append(responseBytes);
        }
        return sb.toString();
    }

    private static byte[] resultUtf8(Object id, Object result) {
        return Json.writeUtf8((JsonWritable) out -> out.raw("{\"jsonrpc\":\"2.0\",\"id\":")
                .value(id)
                .raw(",\"result\":")
                .value(result)
                .endObject());
    }

    private static byte[] errorUtf8(Object id, RpcException e) {
        Map<String, Object> err = e.toError();
        return Json.writeUtf8((JsonWritable) out -> out.raw("{\"jsonrpc\":\"2.0\",\"id\":")
                .value(id)
                .raw(",\"error\":")
                .value(err)
                .endObject());
    }

    private static void afterReplyClose(Connection connection) {
        if (connection != null) {
            AFTER_REPLY.get().add(connection::close);
        }
    }

    public static String error(Object id, RpcException e) {
        Map<String, Object> err = e.toError();
        return Json.write((JsonWritable) out -> out.raw("{\"jsonrpc\":\"2.0\",\"id\":")
                .value(id)
                .raw(",\"error\":")
                .value(err)
                .endObject());
    }
}
