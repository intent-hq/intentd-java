package dev.intentapp.intentd.transport;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

import dev.intentapp.intentd.config.TokenStore;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.TunnelConnection.Limits;

/**
 * The WSS listener (protocol §1.1, §2): one TLS listener per bind address on a
 * shared port, serving {@code GET /health} and the bearer-authenticated
 * JSON-RPC WebSocket at {@code /ws}, the loopback port-forwarding WebSocket
 * at {@code /tunnel} (same gate, binary frames; {@link TunnelConnection}),
 * the unauthenticated invitation redemption WebSocket at {@code /invite},
 * and the executor link at {@code /node/*}. Every other path is 404.
 */
public final class WsServer {
    public static final int FIRST_AUTO_PORT = 5181;
    private static final Logger LOG = System.getLogger("intentd.wss");
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final int MAX_HEAD_BYTES = 16 * 1024;
    private static final Duration HEAD_TIMEOUT = Duration.ofSeconds(10);

    public record Options(boolean insecure, Duration heartbeatInterval, Duration heartbeatTimeout) {}

    private final SelfSignedCert cert;
    private final TokenStore tokens;
    private final Router router;
    private final Options options;
    private final List<ServerSocket> listeners = new ArrayList<>();
    private final Set<WsConnection> connections = ConcurrentHashMap.newKeySet();
    private final Set<TunnelConnection> tunnels = ConcurrentHashMap.newKeySet();
    private final Limits tunnelLimits = Limits.fromEnv();
    private final String hostname = HostAddresses.hostname().toLowerCase(Locale.ROOT);
    private volatile int port = -1;
    private volatile List<String> binds = List.of();

    public WsServer(SelfSignedCert cert, TokenStore tokens, Router router,
                    Options options) {
        this.cert = cert;
        this.tokens = tokens;
        this.router = router;
        this.options = options;
        tokens.onRotate(this::closeRotatedOwners);
    }

    public boolean isInsecure() {
        return options.insecure();
    }

    /**
     * Native HTTP {@code Range} binary media endpoint ({@code /media/<ticket>},
     * protocol §1.5, §2.8, §5.9; intentd #4763).
     */
    public interface MediaEndpoint {
        void serveWss(
                Socket socket,
                InputStream in,
                OutputStream out,
                String method,
                String path,
                Map<String, String> headers,
                Predicate<String> originAllowed)
                throws IOException;

        void closeAll();

        void closeRotatedOwners();

        void closePrincipal(String principalId);
    }

    private volatile MediaEndpoint mediaEndpoint;

    public void useMediaEndpoint(MediaEndpoint endpoint) {
        this.mediaEndpoint = endpoint;
    }

    /**
     * intentd's {@code LegacyRotation}: after the owner token rotates, each
     * {@code /ws} and {@code /tunnel} connection the old owner token admitted
     * closes with 1008 "credential revoked". Guests (their own credential)
     * and connections without a bearer stay.
     */
    private void closeRotatedOwners() {
        for (var c : List.copyOf(connections)) {
            String t = c.bearerToken();
            if (c.principalId() == null && t != null && !tokens.matches(t)) {
                c.close(1008, "credential revoked");
            }
        }
        for (var t : List.copyOf(tunnels)) {
            String b = t.admittedToken;
            if (t.principalId() == null && b != null && !tokens.matches(b)) {
                t.close(1008, "credential revoked");
            }
        }
        var media = mediaEndpoint;
        if (media != null) {
            media.closeRotatedOwners();
        }
    }

    public synchronized boolean isRunning() {
        return !listeners.isEmpty();
    }

    public int port() {
        return port;
    }

    public List<String> binds() {
        return binds;
    }

    public int clientCount() {
        return connections.size() + tunnels.size();
    }

    /**
     * Binds every address in {@code bindSet}. With {@code fixedPort} it binds
     * exactly that port ({@code 0} = ephemeral). Without it, it tries 5181,
     * 5182, … advancing only on address-in-use. A partial bind is released
     * before the next candidate or failure.
     */
    public synchronized int start(List<String> bindSet, Integer fixedPort) throws IOException {
        if (isRunning()) {
            throw new IllegalStateException("WSS listener already running");
        }
        if (fixedPort != null) {
            bindAll(bindSet, fixedPort);
        } else {
            for (int candidate = FIRST_AUTO_PORT; ; candidate++) {
                if (candidate > 65535) {
                    throw new BindException("no free port in " + FIRST_AUTO_PORT + "-65535");
                }
                try {
                    bindAll(bindSet, candidate);
                    break;
                } catch (BindException e) {
                    // Address in use: try the next port.
                }
            }
        }
        binds = List.copyOf(bindSet);
        for (ServerSocket listener : listeners) {
            Thread.ofVirtual()
                    .name("wss-accept")
                    .start(() -> acceptLoop(listener));
        }
        LOG.log(Level.INFO, (options.insecure() ? "ws" : "wss")
                + " listening on "
                + bindSet
                + " port "
                + port);
        return port;
    }

    private void bindAll(List<String> bindSet, int requestedPort) throws IOException {
        int boundPort = requestedPort;
        try {
            for (String address : bindSet) {
                var inet = HostAddresses.parse(address);
                if (inet == null) {
                    throw new IOException("invalid bind address: " + address);
                }
                ServerSocket ss = newServerSocket();
                listeners.add(ss);
                ss.bind(new InetSocketAddress(inet, boundPort), 128);
                boundPort = ss.getLocalPort();
            }
            port = boundPort;
        } catch (IOException e) {
            closeListeners();
            throw e;
        }
    }

    private ServerSocket newServerSocket() throws IOException {
        if (options.insecure()) {
            return new ServerSocket();
        }
        return sslContext()
                .getServerSocketFactory()
                .createServerSocket();
    }

    private SSLContext sslContext() throws IOException {
        try {
            KeyStore ks = KeyStore.getInstance("PKCS12");
            ks.load(null, null);
            char[] pw = new char[0];
            ks.setKeyEntry("intentd", cert.privateKey(), pw,
                    new Certificate[] {cert.certificate()});
            var kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, pw);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(kmf.getKeyManagers(), null, null);
            return ctx;
        } catch (GeneralSecurityException e) {
            throw new IOException("cannot initialize TLS: " + e.getMessage(), e);
        }
    }

    /** Closes listeners, then every connection with {@code code}. */
    public synchronized void stop(int code, String reason) {
        closeListeners();
        for (WsConnection c : connections) {
            c.close(code, reason);
        }
        connections.clear();
        for (TunnelConnection t : tunnels) {
            t.close(code, reason);
        }
        tunnels.clear();
        var media = mediaEndpoint;
        if (media != null) {
            media.closeAll();
        }
        port = -1;
    }

    public void stop() {
        stop(WsConnection.GOING_AWAY, "Server shutting down");
    }

    private void closeListeners() {
        for (ServerSocket ss : listeners) {
            try {
                ss.close();
            } catch (IOException ignored) {
                // Closing anyway.
            }
        }
        listeners.clear();
    }

    private void acceptLoop(ServerSocket listener) {
        while (!listener.isClosed()) {
            try {
                Socket socket = listener.accept();
                Thread.ofVirtual()
                        .name("wss-conn")
                        .start(() -> serve(socket));
            } catch (IOException e) {
                if (!listener.isClosed()) {
                    LOG.log(Level.WARNING, "accept failed: " + e.getMessage());
                }
            }
        }
    }

    private record Request(String method, String path, Map<String, String> query,
                           Map<String, String> headers) {
        String header(String name) {
            return headers.get(name);
        }
    }

    private void serve(Socket socket) {
        try {
            socket.setSoTimeout((int) HEAD_TIMEOUT.toMillis());
            socket.setTcpNoDelay(true);
            if (socket instanceof SSLSocket ssl) {
                ssl.startHandshake();
            }
            InputStream in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
            OutputStream out = socket.getOutputStream();
            Request request = readHead(in);
            if (request == null) {
                respond(out, 400, "Bad Request", "text/plain", "bad request");
                socket.close();
                return;
            }
            switch (request.path()) {
                case "/health" -> {
                    String body = "{\"status\":\"ok\",\"clients\":"
                            + clientCount()
                            + ",\"guestConnections\":"
                            + guestConnections()
                            + "}";
                    respond(out, 200, "OK", "application/json", body);
                    socket.close();
                }
                case "/ws", "/tunnel" -> upgrade(socket, in, out, request);
                case "/invite" -> {
                    if (inviteEndpoint == null) {
                        respond(out, 404, "Not Found", "text/plain", "not found");
                        socket.close();
                    } else {
                        upgradeInvite(socket, in, out, request);
                    }
                }
                case "/node/link", "/node/claim", "/node/git" -> upgradeNode(socket, in, out, request);
                case "/node/media" -> serveNodeMedia(socket, in, out, request);
                default -> {
                    var media = mediaEndpoint;
                    if (media != null && request.path().startsWith("/media/")) {
                        try {
                            media.serveWss(socket, in, out, request.method(),
                                    request.path(), request.headers(), this::originAllowed);
                        } finally {
                            socket.close();
                        }
                    } else {
                        respond(out, 404, "Not Found", "text/plain", "not found");
                        socket.close();
                    }
                }
            }
        } catch (IOException e) {
            LOG.log(Level.DEBUG, "wss request failed: " + e.getMessage());
            try {
                socket.close();
            } catch (IOException ignored) {
                // Already closed.
            }
        }
    }

    private void upgrade(Socket socket, InputStream in, OutputStream out,
                         Request request)
            throws IOException {
        if (!originAllowed(request.header("origin"))) {
            respond(out, 403, "Forbidden", "text/plain", "origin not allowed");
            socket.close();
            return;
        }
        String guest = null;
        String admitted = null;
        if (!options.insecure()) {
            String token = bearer(request);
            admitted = token;
            if (!tokens.matches(token)) {
                var resolver = credentials;
                guest = resolver == null || token == null || token.isEmpty()
                        ? null
                        : resolver.apply(token);
                if (guest == null) {
                    respond(out, 401, "Unauthorized", "text/plain", "unauthorized");
                    socket.close();
                    return;
                }
            }
        }
        // Members have the owner's loopback preview reach; workspace guests are
        // refused.
        boolean tunnel = request.path().equals("/tunnel");
        if (tunnel && guest != null && !tunnelMember(guest)) {
            respond(out, 403, "Forbidden", "text/plain", "forbidden");
            socket.close();
            return;
        }
        // Guest connection caps (intentd GuestRegistry): a non-owner credential takes a
        // listener-wide seat (sharing.maxGuestConnections) and one of its own
        // (sharing.maxConnectionsPerGuest) before the 101; either spent is 503. The seats are
        // returned when the connection ends. The owner token is never counted.
        if (guest != null && !admitGuest(guest)) {
            out.write(("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\nRetry-After: " + GUEST_CAP_RETRY_AFTER_SECS + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            socket.close();
            return;
        }
        try {
            accepted(socket, in, out, request, guest, admitted,
                    tunnel);
        } finally {
            if (guest != null) {
                releaseGuest(guest);
            }
        }
    }

    private void accepted(
            Socket socket,
            InputStream in,
            OutputStream out,
            Request request,
            String guest,
            String admitted,
            boolean tunnel)
            throws IOException {
        String key = request.header("sec-websocket-key");
        boolean isUpgrade = "GET".equals(request.method())
                && "websocket".equalsIgnoreCase(request.header("upgrade"))
                && request.header("connection") != null
                && request.header("connection")
                          .toLowerCase(Locale.ROOT)
                          .contains("upgrade")
                && "13".equals(request.header("sec-websocket-version"))
                && key != null
                && !key.isBlank();
        if (!isUpgrade) {
            respond(out, 400, "Bad Request", "text/plain", "expected a WebSocket upgrade");
            socket.close();
            return;
        }
        String accept;
        try {
            accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                    .digest((key.strip() + WS_GUID).getBytes(StandardCharsets.US_ASCII)));
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
        out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        out.flush();
        socket.setSoTimeout(0);
        if (tunnel) {
            var t = new TunnelConnection(socket, new NodeSocket(socket, in, out, false, TunnelConnection.MAX_TUNNEL_MESSAGE_BYTES), tunnelLimits, guest,
                    this::tunnelMember, options.heartbeatInterval(), options.heartbeatTimeout());
            t.admittedToken = admitted;
            synchronized (this) {
                if (!isRunning()) {
                    t.close(WsConnection.GOING_AWAY, "Server shutting down");
                    return;
                }
                tunnels.add(t);
            }
            try {
                t.run();
            } finally {
                tunnels.remove(t);
            }
            return;
        }

        var connection = new WsConnection(socket, in, out, router, options.heartbeatInterval(),
                options.heartbeatTimeout());
        connection.bindPrincipal(guest);
        connection.bindToken(admitted);
        synchronized (this) {
            if (!isRunning()) {
                connection.close(WsConnection.GOING_AWAY, "Server shutting down");
                return;
            }
            connections.add(connection);
        }
        try {
            connection.run();
        } finally {
            connections.remove(connection);
        }
    }

    /** intentd's {@code GUEST_CAP_RETRY_AFTER_SECS}. */
    static final int GUEST_CAP_RETRY_AFTER_SECS = 30;

    private volatile Supplier<long[]> guestLimits = () -> new long[] {40, 4};
    private final Map<String, Integer> guestSeats = new HashMap<>();
    private int guestTotal;

    /**
     * The live {@code [sharing.maxGuestConnections,
     * sharing.maxConnectionsPerGuest]} (0 = unlimited), read at every
     * admission.
     */
    public void useGuestLimits(Supplier<long[]> limits) {
        this.guestLimits = limits;
    }

    private boolean admitGuest(String principalId) {
        long[] caps = guestLimits.get();
        synchronized (guestSeats) {
            int held = guestSeats.getOrDefault(principalId, 0);
            if ((caps[0] != 0 && guestTotal >= caps[0])
                    || (caps[1] != 0 && held >= caps[1])) {
                return false;
            }
            guestTotal++;
            guestSeats.put(principalId, held + 1);
            return true;
        }
    }

    private void releaseGuest(String principalId) {
        synchronized (guestSeats) {
            guestTotal = Math.max(0, guestTotal - 1);
            int held = guestSeats.getOrDefault(principalId, 0) - 1;
            if (held <= 0) {
                guestSeats.remove(principalId);
            } else {
                guestSeats.put(principalId, held);
            }
        }
    }

    /** Guest connections admitted now (the {@code /health} count). */
    public int guestConnections() {
        synchronized (guestSeats) {
            return guestTotal;
        }
    }

    private volatile Function<String, String> credentials;
    private volatile Predicate<String> hostMember;

    /**
     * Whether a non-owner principal is a host member ({@code /tunnel}
     * admission and every {@code OPEN}).
     */
    public void useHostMembership(Predicate<String> member) {
        this.hostMember = member;
    }

    private boolean tunnelMember(String principalId) {
        var m = hostMember;
        return m != null && m.test(principalId);
    }

    /**
     * Multiplayer credential admission: a bearer that is not the owner's
     * token resolves through {@code resolver} (token → the non-primary
     * principal of an active credential, or null).
     */
    public void useCredentials(Function<String, String> resolver) {
        this.credentials = resolver;
    }

    /** The principal an active guest credential {@code token} names, else null. */
    public String resolveCredential(String token) {
        var resolver = credentials;
        return resolver == null || token == null || token.isEmpty()
                ? null
                : resolver.apply(token);
    }

    /** Whether {@code token} is the owner's current token. */
    public boolean ownerToken(String token) {
        return tokens.matches(token);
    }

    /**
     * Closes {@code principalId}'s connections with 1008 "credential revoked"
     * (intentd's revocation broadcast).
     */
    public void closePrincipal(String principalId) {
        for (var c : List.copyOf(connections)) {
            if (principalId.equals(c.principalId())) {
                c.close(1008, "credential revoked");
            }
        }
        for (var t : List.copyOf(tunnels)) {
            if (principalId.equals(t.principalId())) {
                t.close(1008, "credential revoked");
            }
        }
        var media = mediaEndpoint;
        if (media != null) {
            media.closePrincipal(principalId);
        }
    }

    /** intentd's {@code MAX_INVITE_CONNECTIONS}. */
    static final int MAX_INVITE_CONNECTIONS = 32;

    /** intentd's {@code MAX_INFLIGHT_INVITE_REQUESTS}. */
    public static final int MAX_INFLIGHT_INVITE_REQUESTS = 4;

    private final Semaphore invitePermits = new Semaphore(MAX_INVITE_CONNECTIONS);
    private volatile BiFunction<String, Semaphore, String> inviteEndpoint;

    /**
     * Serves {@code /invite} (multiplayer): the one unauthenticated endpoint,
     * given each text frame and its connection's in-flight permits.
     */
    public void useInviteEndpoint(BiFunction<String, Semaphore, String> endpoint) {
        this.inviteEndpoint = endpoint;
    }

    /**
     * {@code /invite}: the origin gate, no bearer token, at most 32 open
     * connections (503 beyond), and a loop that serves only the invite
     * redemption methods.
     */
    private void upgradeInvite(Socket socket, InputStream in, OutputStream out,
            Request request)
            throws IOException {
        if (!originAllowed(request.header("origin"))) {
            respond(out, 403, "Forbidden", "text/plain", "origin not allowed");
            socket.close();
            return;
        }
        String key = request.header("sec-websocket-key");
        if (key == null || key.isBlank()) {
            respond(out, 400, "Bad Request", "text/plain", "bad request");
            socket.close();
            return;
        }
        if (!invitePermits.tryAcquire()) {
            respond(out, 503, "Service Unavailable", "text/plain", "service unavailable");
            socket.close();
            return;
        }
        try {
            String accept;
            try {
                accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key.strip() + WS_GUID).getBytes(StandardCharsets.US_ASCII)));
            } catch (GeneralSecurityException e) {
                throw new IOException(e);
            }
            out.write(("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            socket.setSoTimeout(0);
            var connection = new WsConnection(socket, in, out, router, options.heartbeatInterval(),
                    options.heartbeatTimeout());
            var inflight = new Semaphore(MAX_INFLIGHT_INVITE_REQUESTS);
            var endpoint = inviteEndpoint;
            connection.useTextHandler(text -> endpoint.apply(text, inflight));
            synchronized (this) {
                if (!isRunning()) {
                    connection.close(WsConnection.GOING_AWAY, "Server shutting down");
                    return;
                }
                connections.add(connection);
            }
            try {
                connection.run();
            } finally {
                connections.remove(connection);
            }
        } finally {
            invitePermits.release();
        }
    }

    /**
     * The executor link's machine side, served on {@code /node/link} and {@code
     * /node/claim}.
     */
    public interface NodeEndpoints {
        /** The credential id of an unrevoked executor token, or null. */
        String admit(String token);

        /** Serves a bound-to-be link of {@code credentialId}; returns when it ends. */
        void serveLink(String credentialId, NodeSocket socket);

        /**
         * Whether {@code headers} name the credential's current binding ({@code
         * /node/git}).
         */
        boolean gitBinding(String credentialId, Map<String, String> headers);

        /** Takes over a git connection of the credential's current binding. */
        void serveGit(String credentialId, NodeSocket socket);

        /** Serves one claim exchange; returns when it ends. */
        void serveClaim(NodeSocket socket);

        /**
         * Serves {@code GET}/{@code HEAD /node/media} for an authenticated
         * backend daemon streaming a file from a leased workspace home (#4763).
         */
        default void serveMedia(String credentialId, String method, Map<String, String> headers,
                                OutputStream out)
                throws IOException {
            out.write("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }
    }

    /** intentd's claim connection limit. */
    public static final int MAX_CLAIM_CONNECTIONS = 32;

    private final Semaphore claimPermits = new Semaphore(MAX_CLAIM_CONNECTIONS);
    private volatile NodeEndpoints nodeEndpoints;

    public void useNodeEndpoints(NodeEndpoints endpoints) {
        this.nodeEndpoints = endpoints;
    }

    /**
     * {@code /node/link} and {@code /node/claim}: 404 without an executor
     * service; any {@code Origin} is 403 (only daemons dial these paths); the
     * link admits only an executor token in the {@code Authorization} header
     * (401 otherwise, also in insecure mode); a claim takes no credential and
     * at most 32 run at once (503 beyond).
     */
    private void upgradeNode(Socket socket, InputStream in, OutputStream out,
            Request request)
            throws IOException {
        var endpoints = nodeEndpoints;
        if (endpoints == null) {
            respond(out, 404, "Not Found", "text/plain", "not found");
            socket.close();
            return;
        }
        if (request.header("origin") != null) {
            respond(out, 403, "Forbidden", "text/plain", "origin not allowed");
            socket.close();
            return;
        }
        boolean claim = request.path().equals("/node/claim");
        String credential = null;
        if (!claim) {
            String auth = request.header("authorization");
            String token = auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)
                    ? auth.substring(7).strip()
                    : null;
            credential = token == null || token.isEmpty()
                    ? null
                    : endpoints.admit(token);
            if (credential == null) {
                respond(out, 401, "Unauthorized", "text/plain", "unauthorized");
                socket.close();
                return;
            }
            if (request.path().equals("/node/git") && !endpoints.gitBinding(credential, request.headers())) {
                respond(out, 409, "Conflict", "text/plain", "binding is not current");
                socket.close();
                return;
            }
        }
        String key = request.header("sec-websocket-key");
        if (!"GET".equals(request.method())
                || key == null
                || key.isBlank()
                || !"websocket".equalsIgnoreCase(request.header("upgrade"))) {
            respond(out, 400, "Bad Request", "text/plain", "bad request");
            socket.close();
            return;
        }
        if (claim && !claimPermits.tryAcquire()) {
            respond(out, 503, "Service Unavailable", "text/plain", "service unavailable");
            socket.close();
            return;
        }
        try {
            String accept;
            try {
                accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                        .digest((key.strip() + WS_GUID).getBytes(StandardCharsets.US_ASCII)));
            } catch (GeneralSecurityException e) {
                throw new IOException(e);
            }
            out.write(("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            var node = new NodeSocket(socket, in, out, false,
                    claim ? 16 * 1024 : 8 * 1024 * 1024);
            if (claim) {
                socket.setSoTimeout(10_000);
                endpoints.serveClaim(node);
            } else if (request.path().equals("/node/git")) {
                socket.setSoTimeout(0);
                endpoints.serveGit(credential, node);
            } else {
                socket.setSoTimeout(0);
                endpoints.serveLink(credential, node);
            }
        } finally {
            if (claim) {
                claimPermits.release();
            }
        }
    }

    private void serveNodeMedia(Socket socket, InputStream in, OutputStream out,
            Request request)
            throws IOException {
        try {
            var endpoints = nodeEndpoints;
            if (endpoints == null) {
                respond(out, 404, "Not Found", "text/plain", "not found");
                return;
            }
            if (request.header("origin") != null) {
                respond(out, 403, "Forbidden", "text/plain", "origin not allowed");
                return;
            }
            String auth = request.header("authorization");
            String token = auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)
                    ? auth.substring(7).strip()
                    : null;
            String credential = token == null || token.isEmpty()
                    ? null
                    : endpoints.admit(token);
            if (credential == null) {
                respond(out, 401, "Unauthorized", "text/plain", "unauthorized");
                return;
            }
            socket.setSoTimeout(0);
            endpoints.serveMedia(credential, request.method(), request.headers(), out);
        } finally {
            socket.close();
        }
    }

    private String bearer(Request request) {
        String auth = request.header("authorization");
        if (auth != null && auth.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return auth.substring(7).strip();
        }
        return request.query().get("token");
    }

    /**
     * Protocol §2.2: native clients, file://, loopback, and this host's own
     * name pass.
     */
    boolean originAllowed(String origin) {
        if (origin == null || origin.isBlank()) {
            return true;
        }
        if (origin.equals("null")) {
            return false;
        }
        if (origin.strip().regionMatches(true, 0, "file://", 0, 7)) {
            return true;
        }
        URI uri;
        try {
            uri = URI.create(origin.strip());
        } catch (IllegalArgumentException e) {
            return false;
        }
        String host = uri.getHost();
        if (host == null) {
            return false;
        }
        host = host.toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        return host.equals("localhost")
                || host.equals("127.0.0.1")
                || host.equals("::1")
                || host.equals(hostname)
                || host.equals(hostname + ".local")
                || (hostname.endsWith(".local") && host.equals(hostname.substring(0, hostname.length() - 6)));
    }

    private static Request readHead(InputStream in) throws IOException {
        var buf = new ByteArrayOutputStream();
        int matched = 0;
        while (matched < 4) {
            int b = in.read();
            if (b < 0 || buf.size() >= MAX_HEAD_BYTES) {
                return null;
            }
            buf.write(b);
            matched = (b == (matched % 2 == 0 ? '\r' : '\n'))
                    ? matched + 1
                    : (b == '\r' ? 1 : 0);
        }
        String[] lines = buf.toString(StandardCharsets.ISO_8859_1).split("\r\n");
        String[] requestLine = lines[0].split(" ");
        if (requestLine.length != 3 || !requestLine[2].startsWith("HTTP/1.")) {
            return null;
        }
        var headers = new HashMap<String, String>();
        for (int i = 1; i < lines.length; i++) {
            int colon = lines[i].indexOf(':');
            if (colon > 0) {
                headers.put(
                        lines[i].substring(0, colon)
                                .strip()
                                .toLowerCase(Locale.ROOT),
                        lines[i].substring(colon + 1).strip());
            }
        }
        String target = requestLine[1];
        int q = target.indexOf('?');
        String path = q < 0 ? target : target.substring(0, q);
        var query = new HashMap<String, String>();
        if (q >= 0) {
            for (String pair : target.substring(q + 1).split("&")) {
                int eq = pair.indexOf('=');
                if (eq <= 0) {
                    continue;
                }
                try {
                    query.put(URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8), URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
                } catch (IllegalArgumentException ignored) {
                    // Malformed escape: ignore the pair.
                }
            }
        }
        return new Request(requestLine[0], path, query, headers);
    }

    private static void respond(OutputStream out, int status, String reason,
            String contentType, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        out.write(("HTTP/1.1 "
                + status
                + " "
                + reason
                + "\r\nContent-Type: "
                + contentType
                + "\r\nContent-Length: "
                + bytes.length
                + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
        out.write(bytes);
        out.flush();
    }
}
