package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.config.Config;
import dev.intentapp.intentd.config.TokenStore;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.tls.SelfSignedCert;
import dev.intentapp.intentd.transport.HostAddresses;
import dev.intentapp.intentd.transport.WssController;

/**
 * Pairing and listener administration: {@code pairing.getInfo}, {@code
 * server.pairingInfo}, {@code server.rotateToken} (local-only, §5), and the
 * listener side of {@code settings.update} ({@link #check}, {@link #apply}).
 */
public final class ServerService {
    private final Config config;
    private final TokenStore tokens;
    private final SelfSignedCert cert;
    private final WssController wss;

    public ServerService(Config config, TokenStore tokens, SelfSignedCert cert,
                         WssController wss) {
        this.config = config;
        this.tokens = tokens;
        this.cert = cert;
        this.wss = wss;
    }

    public void register(Router router) {
        router.register("pairing.getInfo",
                (p, c) -> {
                    requireLocal(c, "pairing.getInfo is local-only");
                    return pairingInfo();
                });
        router.register("pairing.getSelfInfo", (p, c) -> selfInfo(p, c));
        router.register("server.pairingInfo",
                (p, c) -> {
                    requireLocal(c, "server.* methods are local-only");
                    return rawPairingInfo();
                });
        router.register("server.rotateToken",
                (p, c) -> {
                    requireLocal(c, "server.* methods are local-only");
                    try {
                        tokens.rotate();
                    } catch (IllegalStateException e) {
                        throw RpcException.invalidParams(e.getMessage());
                    } catch (IOException e) {
                        throw RpcException.internal("cannot save token: " + e.getMessage());
                    }
                    return rawPairingInfo();
                });
    }

    private static void requireLocal(Connection c, String message) {
        if (!c.isLocal()) {
            throw new RpcException(RpcException.UNAUTHORIZED, message, null);
        }
    }

    private PrincipalService principals;

    public void usePrincipals(PrincipalService principals) {
        this.principals = principals;
    }

    private static RpcException denied() {
        return new RpcException(-32003, "forbidden: pairing access revoked", Map.of("code", "access-revoked"));
    }

    /**
     * {@code pairing.getSelfInfo}: the pairing payload carrying the caller's
     * own credential (the owner's token locally; a remote connection's
     * admitted token while it is still valid) and its {@code principal}.
     */
    private Map<String, Object> selfInfo(Params p, Connection c) {
        if (!p.raw().isEmpty()) {
            throw RpcException.invalidParams("invalid params: pairing.getSelfInfo takes no parameters");
        }
        String token;
        if (c == null || c.isLocal()) {
            token = tokens.token();
        } else {
            token = c.bearerToken();
            if (!valid(token, c)) {
                throw denied();
            }
        }
        var result = pairingInfo(token);
        @SuppressWarnings("unchecked")
        var me = (Map<String, Object>) principals.me();
        if (c != null && !c.isLocal() && !valid(token, c)) {
            throw denied();
        }
        result.put("principal", me);
        return result;
    }

    private boolean valid(String token, Connection c) {
        if (token == null) {
            return false;
        }
        String guest = c.principalId();
        return guest == null ? wss.server().ownerToken(token) : guest.equals(wss.server().resolveCredential(token));
    }

    private Map<String, Object> pairingInfo() {
        return pairingInfo(tokens.token());
    }

    private Map<String, Object> pairingInfo(String token) {
        if (!wss.isRunning()) {
            throw new RpcException(RpcException.INTERNAL, "WSS listener is not running", Map.of("code", "listener-down"));
        }
        List<String> hosts = HostAddresses.pairingHosts(wss.server().binds());
        if (hosts.isEmpty()) {
            boolean loopbackOnly = wss.server()
                    .binds()
                    .stream()
                    .map(HostAddresses::parse)
                    .allMatch(a -> a != null && a.isLoopbackAddress());
            throw new RpcException(RpcException.INTERNAL, "unsupported: " + (loopbackOnly ? "listener is bound to loopback only and no tunnel is active — set server.bindAddress to a LAN address or enable the tunnel (server.tunnel.enabled) before pairing" : "no non-loopback IPv4 address found — connect this machine to a network before pairing"),
                    null);
        }
        int port = wss.server().port();
        String fp = cert.fingerprint();
        String uri = "intent://pair?v=1&host="
                + enc(String.join(",", hosts))
                + "&port="
                + port
                + "&fp="
                + enc(fp)
                + "&token="
                + enc(token);
        var m = new LinkedHashMap<String, Object>();
        m.put("uri", uri);
        m.put("hosts", hosts);
        m.put("port", port);
        m.put("fingerprint", fp);
        m.put("token", token);
        m.put("version", 1);
        m.put("daemonMode", "regular");
        return m;
    }

    private Map<String, Object> rawPairingInfo() {
        boolean up = wss.isRunning();
        List<String> available = HostAddresses.availableIpv4()
                .stream()
                .map(InetAddress::getHostAddress)
                .toList();
        var m = new LinkedHashMap<String, Object>();
        m.put("token", tokens.token());
        m.put("certFingerprint", cert.fingerprint());
        m.put("port", up ? wss.server().port() : null);
        m.put("path", "/ws");
        m.put("localIps", up ? HostAddresses.pairingHosts(wss.server().binds()) : available);
        m.put("availableIps", available);
        m.put("hostname", HostAddresses.hostname());
        m.put("prettyHostname", HostAddresses.hostname());
        return m;
    }

    /**
     * Before a settings update is saved: the listener keys' extra checks (bind
     * addresses must be IPs; WSS cannot be disabled from a WSS connection).
     */
    public void check(List<Map<String, Object>> changes, Connection c) {
        for (var change : changes) {
            String path = (String) change.get("path");
            Object value = change.get("value");
            if (Config.BIND_ADDRESS.equals(path)) {
                List<?> list = value instanceof String s
                        ? List.of(s)
                        : value instanceof List<?> l ? l : List.of();
                if (list.isEmpty()) {
                    throw RpcException.invalidParams(path + " must be an IP or a non-empty IP array");
                }
                for (Object ip : list) {
                    if (!(ip instanceof String s) || HostAddresses.parse(s) == null) {
                        throw RpcException.invalidParams(path + " has an invalid IP: " + ip);
                    }
                }
            }
            if (Config.WS_ENABLED.equals(path)
                    && Boolean.FALSE.equals(value)
                    && !c.isLocal()
                    && wss.isRunning()) {
                throw RpcException.invalidParams("disabling server.wsApi.enabled from a WSS connection would drop this connection; use UDS");
            }
        }
    }

    /** After a settings change: start, stop or restart the WSS listener. */
    public void apply(List<Map<String, Object>> applied, Connection c) {
        boolean listener = false;
        boolean enabledChanged = false;
        for (var entry : applied) {
            String path = (String) entry.get("path");
            if (Config.WS_ENABLED.equals(path)) {
                enabledChanged = true;
            } else if (Config.WS_PORT.equals(path) || Config.BIND_ADDRESS.equals(path)) {
                listener = true;
            }
        }
        try {
            if (enabledChanged) {
                if (config.wsEnabled()) {
                    if (!wss.isRunning()) {
                        wss.start();
                    } else if (listener) {
                        wss.restartIfRunning();
                    }
                } else {
                    wss.stop();
                }
            } else if (listener) {
                wss.restartIfRunning();
            }
        } catch (IOException e) {
            throw RpcException.internal("cannot apply settings: " + e.getMessage());
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8)
                .replace("%2C", ",")
                .replace("%3A", ":");
    }
}
