package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
 * server.pairingInfo}, {@code server.rotateToken} (local-only, §5) and {@code
 * settings.list/get/update} for the listener keys (§5.12).
 */
public final class ServerService {
    private static final List<String> KEYS = List.of(Config.WS_ENABLED, Config.WS_PORT, Config.BIND_ADDRESS);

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
                        throw new RpcException(RpcException.INTERNAL, "cannot save token: " + e.getMessage(), null);
                    }
                    return rawPairingInfo();
                });
        router.register("settings.list",
                (p, c) -> {
                    var settings = new ArrayList<Object>();
                    for (String key : KEYS) {
                        settings.add(view(key));
                    }
                    return Map.of("settings", settings, "revision", config.revision());
                });
        router.register(
                "settings.get",
                (p, c) -> {
                    String path = p.requireString("path");
                    if (!KEYS.contains(path)) {
                        throw RpcException.invalidParams("Unknown setting: " + path);
                    }
                    var result = view(path);
                    result.put("revision", config.revision());
                    return result;
                });
        router.register("settings.update", this::update);
    }

    private static void requireLocal(Connection c, String message) {
        if (!c.isLocal()) {
            throw new RpcException(RpcException.UNAUTHORIZED, message, null);
        }
    }

    private Map<String, Object> pairingInfo() {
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
            throw new RpcException(RpcException.INTERNAL, loopbackOnly ? "listener is bound to loopback only and no tunnel is active — set server.bindAddress to a LAN address or enable the tunnel (server.tunnel.enabled) before pairing" : "no non-loopback IPv4 address found — connect this machine to a network before pairing",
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
                + enc(tokens.token());
        var m = new LinkedHashMap<String, Object>();
        m.put("uri", uri);
        m.put("hosts", hosts);
        m.put("port", port);
        m.put("fingerprint", fp);
        m.put("token", tokens.token());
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

    private Map<String, Object> update(Params p, Connection c) {
        if (!(p.raw().get("changes") instanceof List<?> changes)) {
            throw RpcException.invalidParams("Missing required parameter: changes");
        }
        var validated = new LinkedHashMap<String, Object>();
        for (Object change : changes) {
            if (!(change instanceof Map<?, ?> m) || !(m.get("path") instanceof String path)) {
                throw RpcException.invalidParams("each change needs a path");
            }
            validated.put(path, validate(path, m.get("value")));
        }
        Object enabled = validated.get(Config.WS_ENABLED);
        if (Boolean.FALSE.equals(enabled) && !c.isLocal() && wss.isRunning()) {
            throw RpcException.invalidParams("disabling server.wsApi.enabled from a WSS connection would drop this connection; use UDS");
        }

        var listenerKeys = new LinkedHashMap<String, Object>(validated);
        listenerKeys.remove(Config.WS_ENABLED);
        try {
            if (!listenerKeys.isEmpty()) {
                config.putAll(listenerKeys);
            }
            if (Boolean.TRUE.equals(enabled)) {
                if (!wss.isRunning()) {
                    wss.start();
                } else if (!listenerKeys.isEmpty()) {
                    wss.restartIfRunning();
                }
            } else if (Boolean.FALSE.equals(enabled)) {
                wss.stop();
            } else if (!listenerKeys.isEmpty()) {
                wss.restartIfRunning();
            }
            if (enabled != null) {
                config.putAll(Map.of(Config.WS_ENABLED, enabled));
            }
        } catch (IOException e) {
            throw new RpcException(RpcException.INTERNAL, "cannot apply settings: " + e.getMessage(), null);
        }

        var applied = new ArrayList<Object>();
        for (String path : validated.keySet()) {
            var v = view(path);
            v.remove("definition");
            applied.add(v);
        }
        return Map.of("applied", applied, "revision", config.revision());
    }

    private static Object validate(String path, Object value) {
        switch (path) {
            case Config.WS_ENABLED -> {
                if (value instanceof Boolean) {
                    return value;
                }
                throw RpcException.invalidParams(path + " must be a boolean");
            }
            case Config.WS_PORT -> {
                if (value instanceof Long l && l >= 1 && l <= 65535) {
                    return l;
                }
                throw RpcException.invalidParams(path + " must be an integer from 1 to 65535");
            }
            case Config.BIND_ADDRESS -> {
                List<?> list = value instanceof String s
                        ? List.of(s)
                        : value instanceof List<?> l ? l : null;
                if (list == null || list.isEmpty()) {
                    throw RpcException.invalidParams(path + " must be an IP or a non-empty IP array");
                }
                for (Object ip : list) {
                    if (!(ip instanceof String s) || HostAddresses.parse(s) == null) {
                        throw RpcException.invalidParams(path + " has an invalid IP: " + ip);
                    }
                }
                return value;
            }
            default -> throw RpcException.invalidParams("Unknown setting: " + path);
        }
    }

    private LinkedHashMap<String, Object> view(String path) {
        var m = new LinkedHashMap<String, Object>();
        m.put("path", path);
        Object value;
        String origin;
        if (path.equals(Config.WS_PORT) && wss.portOverride() != null && wss.portOverride() != 0) {
            value = (long) wss.portOverride();
            origin = "flag";
        } else if (config.has(path)) {
            value = config.get(path);
            origin = "file";
        } else {
            value = switch (path) {
                        case Config.WS_ENABLED -> false;
                        case Config.WS_PORT -> (long) Config.DEFAULT_PORT;
                        default -> "127.0.0.1";
                    };
            origin = "default";
        }
        m.put("value", value);
        m.put("origin", origin);
        m.put("definition", Map.of("path", path));
        return m;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8)
                .replace("%2C", ",")
                .replace("%3A", ":");
    }
}
