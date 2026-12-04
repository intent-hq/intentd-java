package dev.intentapp.intentd.transport;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.config.Config;

/**
 * Starts, stops and restarts the WSS listener from config (protocol §1.1 port
 * rules). The first start without a saved port or override selects one and
 * persists it before reporting success.
 */
public final class WssController {
    private static final Logger LOG = System.getLogger("intentd.wss");

    private final WsServer server;
    private final Config config;
    private final Integer portOverride;
    private volatile TailcatSupervisor tunnel;

    /**
     * {@code portOverride} is {@code INTENTD_TCP_PORT}: nonzero binds exactly,
     * {@code 0} is ephemeral.
     */
    public WssController(WsServer server, Config config, Integer portOverride) {
        this.server = server;
        this.config = config;
        this.portOverride = portOverride;
    }

    /**
     * Wires the Tailcat sidecar supervisor ({@code server.tunnel.*}); without
     * it the tunnel cannot start.
     */
    public void useTunnel(TailcatSupervisor supervisor) {
        this.tunnel = supervisor;
    }

    /** The live {@code tc…} address, or null when the tunnel is off or down. */
    public String tcAddress() {
        var t = tunnel;
        return t == null ? null : t.address();
    }

    public boolean tunnelRunning() {
        var t = tunnel;
        return t != null && t.isRunning();
    }

    /**
     * {@code start_tunnel}: forwards to the WSS port, so the listener must be
     * up; {@code server.tunnel.derpUrl} names an optional self-hosted relay.
     */
    public String startTunnel() throws IOException {
        if (System.getenv("INTENTD_PRIVATE_TEST_PROFILE") != null && !System.getenv("INTENTD_PRIVATE_TEST_PROFILE").isEmpty()) {
            throw new IllegalArgumentException("INTENTD_PRIVATE_TEST_PROFILE forbids tunnels");
        }
        int port;
        synchronized (this) {
            if (!server.isRunning()) {
                throw new IllegalArgumentException("tunnel requires the WSS listener: enable server.wsApi.enabled first");
            }
            port = server.port();
        }
        var t = tunnel;
        if (t == null) {
            throw new IOException("the tunnel is not available in this daemon");
        }
        String derp = config.get("server.tunnel.derpUrl") instanceof String d && !d.isEmpty()
                ? d
                : null;
        return t.start(port, derp);
    }

    /** {@code recycle}: a host resume restarts the running sidecar at once. */
    public void recycleTunnel() {
        var t = tunnel;
        if (t != null) {
            t.recycle();
        }
    }

    public void stopTunnel() {
        var t = tunnel;
        if (t != null) {
            t.stop();
        }
    }

    public WsServer server() {
        return server;
    }

    public Integer portOverride() {
        return portOverride;
    }

    public synchronized boolean isRunning() {
        return server.isRunning();
    }

    public synchronized void start() throws IOException {
        if (server.isRunning()) {
            return;
        }
        // Tunnel-only mode: accept tunnel-forwarded traffic only, so bind
        // loopback whatever server.bindAddress says.
        List<String> binds = HostAddresses.effectiveBinds(Boolean.TRUE.equals(config.get("server.tunnel.only")) ? List.of("127.0.0.1") : config.bindAddresses());
        Integer fixed = portOverride != null ? portOverride : config.wsPort();
        int bound = server.start(binds, fixed);
        if (fixed == null) {
            try {
                config.putAll(Map.of(Config.WS_PORT, (long) bound));
            } catch (IOException e) {
                server.stop();
                throw new IOException("cannot persist the selected WSS port " + bound + ": " + e.getMessage(), e);
            }
            LOG.log(Level.INFO, "assigned WSS port " + bound);
        }
    }

    /** Stops the listener and the tunnel that forwards to it. */
    public synchronized void stop() {
        stopTunnel();
        if (server.isRunning()) {
            server.stop();
        }
    }

    /**
     * Rebinds a running listener with the current config; a stopped listener
     * stays stopped.
     */
    public synchronized void restartIfRunning() throws IOException {
        if (!server.isRunning()) {
            return;
        }
        int before = server.port();
        server.stop();
        start();
        // The tunnel forwards to the WSS port: a running sidecar restarts on a
        // new one.
        if (server.port() != before && tunnelRunning()) {
            LOG.log(Level.INFO, "server.wsApi.port changed: restarting tailcat tunnel on the new port");
            stopTunnel();
            try {
                startTunnel();
            } catch (IllegalArgumentException e) {
                throw new IOException(e.getMessage(), e);
            }
        }
    }
}
