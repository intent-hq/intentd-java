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

    /**
     * {@code portOverride} is {@code INTENTD_TCP_PORT}: nonzero binds exactly,
     * {@code 0} is ephemeral.
     */
    public WssController(WsServer server, Config config, Integer portOverride) {
        this.server = server;
        this.config = config;
        this.portOverride = portOverride;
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
        List<String> binds = HostAddresses.effectiveBinds(config.bindAddresses());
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

    public synchronized void stop() {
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
        server.stop();
        start();
    }
}
