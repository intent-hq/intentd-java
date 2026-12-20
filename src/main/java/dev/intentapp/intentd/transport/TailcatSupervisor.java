package dev.intentapp.intentd.transport;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

import dev.intentapp.intentd.json.Json;

/**
 * The Tailcat tunnel sidecar (intentd tunnel.rs, {@code server.tunnel.*}):
 * while the tunnel is on and the WSS listener is up, a {@code tailcat serve
 * --json --key=<key> <wss-port>} child forwards tunnel traffic to the local
 * WSS port. The key lives under {@code <data-dir>/tunnel}
 * ({@code tailcat.private.json}, or one per self-hosted relay named after a
 * hash of its URL), so the {@code tc…} address it derives is stable across
 * restarts. A start with a relay first checks that its DERP map loads and
 * one of its relays answers {@code /derp/probe}. The child is restarted with
 * capped exponential backoff (0.5 s to 30 s, reset after a stable run) when
 * it exits unexpectedly; the address is not advertised while it is down.
 */
public final class TailcatSupervisor {
    private static final Logger LOG = System.getLogger("intentd.tunnel");
    static final Duration ADDRESS_TIMEOUT = Duration.ofSeconds(60);
    static final Duration BACKOFF_INITIAL = Duration.ofMillis(500);
    static final Duration BACKOFF_MAX = Duration.ofSeconds(30);
    static final Duration RELAY_MAP_TIMEOUT = Duration.ofSeconds(10);
    static final Duration RELAY_NODE_TIMEOUT = Duration.ofSeconds(5);

    /**
     * What every failed relay check says first (the cloud bootstrap looks for
     * it).
     */
    public static final String RELAY_UNREACHABLE = "the self-hosted relay is unreachable";

    private final Path bin;
    private final Path stateDir;
    private final Duration addressTimeout;
    private Running running;

    /** Live sidecar state; {@code up} is false while the child is down. */
    private static final class Running {
        final String address;
        volatile boolean up = true;
        volatile boolean stop;
        volatile boolean recycle;
        volatile Process child;
        Thread task;

        Running(String address, Process child) {
            this.address = address;
            this.child = child;
        }
    }

    public TailcatSupervisor(Path bin, Path stateDir) {
        this(bin, stateDir, envAddressTimeout());
    }

    TailcatSupervisor(Path bin, Path stateDir, Duration addressTimeout) {
        this.bin = bin;
        this.stateDir = stateDir;
        this.addressTimeout = addressTimeout;
    }

    /**
     * {@code INTENTD_TAILCAT_ADDRESS_TIMEOUT_MS}: a test seam for the address
     * wait.
     */
    private static Duration envAddressTimeout() {
        String v = System.getenv("INTENTD_TAILCAT_ADDRESS_TIMEOUT_MS");
        if (v != null) {
            try {
                long ms = Long.parseLong(v.strip());
                if (ms > 0) {
                    return Duration.ofMillis(ms);
                }
            } catch (NumberFormatException ignored) {
                // The default.
            }
        }
        return ADDRESS_TIMEOUT;
    }

    /**
     * {@code resolve_tailcat_bin}: {@code INTENTD_TAILCAT_BIN}, then {@code
     * libexec/tailcat} and {@code tailcat} next to the daemon binary, then
     * {@code tailcat} on PATH.
     */
    public static Path resolveBin() {
        String override = System.getenv("INTENTD_TAILCAT_BIN");
        if (override != null && !override.isEmpty()) {
            return Path.of(override);
        }
        String prop = System.getProperty("intentd.executable");
        var exe = prop != null && !prop.isEmpty()
                ? Optional.of(prop)
                : ProcessHandle.current()
                        .info()
                        .command();
        if (exe.isPresent()) {
            Path dir = Path.of(exe.get()).getParent();
            if (dir != null) {
                for (Path p : List.of(dir.resolve("libexec").resolve("tailcat"),
                        dir.resolve("tailcat"))) {
                    if (Files.exists(p)) {
                        return p;
                    }
                }
            }
        }
        return Path.of("tailcat");
    }

    /** {@code key_path}. */
    Path keyPath(String derpUrl) {
        if (derpUrl == null || derpUrl.isEmpty()) {
            return stateDir.resolve("tailcat.private.json");
        }
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(derpUrl.getBytes(StandardCharsets.UTF_8));
            long name = 0;
            for (int i = 0; i < 8; i++) {
                name = (name << 8) | (d[i] & 0xFF);
            }
            return stateDir.resolve(String.format("tailcat-relay-%016x.private.json", name));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Starts the sidecar forwarding to {@code 127.0.0.1:<wsPort>} and returns
     * the {@code tc…} address; idempotent.
     */
    public synchronized String start(int wsPort, String derpUrl) throws IOException {
        if (running != null) {
            return running.address;
        }
        String relay = derpUrl == null || derpUrl.isEmpty()
                ? null
                : derpUrl;
        if (relay != null) {
            checkRelay(relay);
        }
        Path key = keyPath(relay);
        ensureKey(key, relay);
        stopLeftoversIn(stateDir);
        var spawned = spawnAndReadAddress(key, wsPort, relay);
        var r = new Running(spawned.address(), spawned.child());
        r.task = Thread.ofVirtual()
                .name("tailcat-supervisor")
                .start(() -> supervise(r, key, wsPort, relay));
        running = r;
        return r.address;
    }

    /** Stops the sidecar (kills the child); a no-op when stopped. */
    public void stop() {
        Running r;
        synchronized (this) {
            r = running;
            running = null;
        }
        if (r == null) {
            return;
        }
        r.stop = true;
        r.task.interrupt();
        Process c = r.child;
        if (c != null) {
            kill(c);
        }
        try {
            r.task.join(Duration.ofSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stop tailcat processes an earlier daemon left running with a key in this
     * daemon's tunnel folder (intent-hq/intent#11804). Run once at daemon
     * startup, so a leftover is stopped even when the tunnel stays off. No-op
     * once the tunnel runs: its start already swept.
     */
    public synchronized void stopLeftovers() {
        if (running == null) {
            stopLeftoversIn(stateDir);
        }
    }

    /** Replaces the running child at once (a host resume); a no-op when stopped. */
    public synchronized void recycle() {
        if (running != null) {
            running.recycle = true;
            running.task.interrupt();
        }
    }

    /** The {@code tc…} address, or null when stopped or while the child is down. */
    public synchronized String address() {
        return running != null && running.up ? running.address : null;
    }

    public synchronized boolean isRunning() {
        return running != null;
    }

    private void ensureKey(Path key, String relay) throws IOException {
        if (Files.exists(key)) {
            return;
        }
        try {
            Files.createDirectories(key.getParent());
        } catch (IOException e) {
            throw new IOException("cannot create tunnel state dir " + key.getParent() + ": " + e.getMessage(), e);
        }
        var cmd = new ArrayList<String>(List.of(bin.toString(), "genkey", "--key=" + key));
        if (relay != null) {
            cmd.add("--derpmap-url=" + relay);
            cmd.add("--embed-derp-map");
        }
        cmd.add("--fixed-region");
        Process p;
        try {
            p = new ProcessBuilder(cmd)
                    .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start();
        } catch (IOException e) {
            throw spawnError("genkey", e);
        }
        String stderr;
        try {
            stderr = new String(p.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            int code = p.waitFor();
            if (code != 0) {
                throw new IOException("tailcat genkey failed (exit status: " + code + "): " + stderr.strip());
            }
        } catch (InterruptedException e) {
            p.destroyForcibly();
            Thread.currentThread().interrupt();
            throw new IOException("tailcat genkey interrupted");
        }
    }

    /** {@code tailcat_spawn_error}. */
    private IOException spawnError(String action, IOException e) {
        String m = String.valueOf(e.getMessage());
        boolean notFound = m.contains("error=2,");
        String override = System.getenv("INTENTD_TAILCAT_BIN");
        if (notFound && override != null && !override.isEmpty()) {
            return new IOException("cannot run tailcat " + action + ": the INTENTD_TAILCAT_BIN override points at a missing binary (" + bin + "); fix or unset INTENTD_TAILCAT_BIN (when it is set, no other location is probed)");
        }
        if (notFound) {
            return new IOException("cannot run tailcat " + action + ": the tailcat sidecar binary was not found (" + bin + "; checked libexec/ and the directory next to the intentd binary, then PATH). The installation may be incomplete. Run `intentd update` to update or repair it. If it still reports already up to date, reinstall intentd to refresh the updater. Releases before v0.9.10 did not bundle the tailcat sidecar (https://github.com/tailscale/tailcat)");
        }
        return new IOException("cannot run tailcat " + action + " (" + bin + "): " + m);
    }

    private record Spawned(Process child, String address) {}

    /**
     * Spawns {@code tailcat serve} and waits (bounded) for its {@code
     * listenAddr} line; stdout and stderr keep draining afterwards.
     */
    private Spawned spawnAndReadAddress(Path key, int wsPort, String relay) throws IOException {
        var cmd = new ArrayList<String>(List.of(bin.toString(), "serve", "--json", "--key=" + key));
        if (relay != null) {
            cmd.add("--derpmap-url=" + relay);
        }
        cmd.add(Integer.toString(wsPort));
        Process child;
        try {
            child = new ProcessBuilder(cmd)
                    .redirectInput(ProcessBuilder.Redirect.from(new File("/dev/null")))
                    .start();
        } catch (IOException e) {
            throw spawnError("serve", e);
        }
        Thread.ofVirtual()
                .name("tailcat-stderr")
                .start(() -> {
                    try (var err = new BufferedReader(new InputStreamReader(child.getErrorStream(), StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = err.readLine()) != null) {
                            if (!line.isBlank()) {
                                LOG.log(Level.DEBUG, "tailcat: " + line.strip());
                            }
                        }
                    } catch (IOException ignored) {
                        // The child is gone.
                    }
                });
        var out = new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8));
        var found = new CompletableFuture<String>();
        Thread.ofVirtual()
                .name("tailcat-stdout")
                .start(() -> {
                    try {
                        String line;
                        while ((line = out.readLine()) != null) {
                            if (!found.isDone()) {
                                String addr = parseListenAddr(line);
                                if (addr != null) {
                                    found.complete(addr);
                                }
                            }
                        }
                    } catch (IOException ignored) {
                        // The child is gone.
                    }
                    found.complete(null);
                });
        String address;
        try {
            address = found.get(addressTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            kill(child);
            throw new IOException("tailcat did not report its address within " + addressTimeout.toSeconds() + "s");
        } catch (ExecutionException e) {
            address = null;
        } catch (InterruptedException e) {
            kill(child);
            Thread.currentThread().interrupt();
            throw new IOException("tailcat start interrupted");
        }
        if (address == null) {
            kill(child);
            throw new IOException("tailcat exited before reporting its address");
        }
        return new Spawned(child, address);
    }

    /** {@code parse_listen_addr}. */
    static String parseListenAddr(String line) {
        try {
            return Json.parse(line.strip()) instanceof Map<?, ?> m && m.get("listenAddr") instanceof String s
                    ? s
                    : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static void kill(Process p) {
        p.destroyForcibly();
        try {
            p.waitFor(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final Duration LEFTOVER_GRACE = Duration.ofSeconds(3);

    private record Leftover(ProcessHandle handle, Optional<Instant> started) {}

    private static boolean namesKeyIn(String arg, Path dir) {
        if (!arg.startsWith("--key=")) {
            return false;
        }
        try {
            Path parent = Path.of(arg.substring("--key=".length())).getParent();
            return dir.equals(parent);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean isLeftover(ProcessHandle p, long ownPid, Path dir) {
        if (p.pid() == ownPid || !p.isAlive()) {
            return false;
        }
        var info = p.info();
        List<String> args = info.arguments()
                                .map(Arrays::asList)
                                .orElseGet(() -> info.commandLine()
                                                     .map(line -> Arrays.asList(line.split("\\s+")))
                                                     .orElse(List.of()));
        boolean hasServe = false;
        boolean hasKey = false;
        for (String arg : args) {
            if ("serve".equals(arg)) {
                hasServe = true;
            } else if (namesKeyIn(arg, dir)) {
                hasKey = true;
            }
        }
        return hasServe && hasKey;
    }

    static void stopLeftoversIn(Path dir) {
        if (!Files.isDirectory(dir)) {
            return;
        }
        long ownPid = ProcessHandle.current().pid();
        var found = new ArrayList<Leftover>();
        try (var stream = ProcessHandle.allProcesses()) {
            stream.filter(p -> isLeftover(p, ownPid, dir)).forEach(p -> found.add(new Leftover(p, p.info().startInstant())));
        } catch (RuntimeException e) {
            return;
        }
        if (found.isEmpty()) {
            return;
        }
        var pids = found.stream()
                        .map(f -> f.handle().pid())
                        .toList();
        LOG.log(Level.WARNING, "stopping tailcat tunnel sidecars an earlier daemon left running: pids=" + pids + " dir=" + dir);
        for (var f : found) {
            f.handle().destroy();
        }
        long deadline = System.nanoTime() + LEFTOVER_GRACE.toNanos();
        var still = new ArrayList<>(found);
        while (!still.isEmpty() && System.nanoTime() < deadline) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            still.removeIf(f -> !f.handle().isAlive() || !f.handle()
                    .info()
                    .startInstant()
                    .equals(f.started()));
        }
        for (var f : still) {
            if (f.handle().isAlive() && f.handle()
                    .info()
                    .startInstant()
                    .equals(f.started())) {
                f.handle().destroyForcibly();
            }
        }
    }

    /**
     * Owns the child until stopped: an unexpected exit restarts it with capped
     * exponential backoff; a recycle replaces it at once.
     */
    private void supervise(Running r, Path key, int wsPort,
                           String relay) {
        Duration backoff = BACKOFF_INITIAL;
        while (!r.stop) {
            Duration delay = backoff;
            long started = System.nanoTime();
            Process child = r.child;
            try {
                child.waitFor();
                if (r.stop) {
                    return;
                }
                r.up = false;
                LOG.log(Level.WARNING, "tailcat tunnel sidecar exited unexpectedly (exit status: " + child.exitValue() + "); restarting");
                if (System.nanoTime() - started > BACKOFF_MAX.multipliedBy(2).toNanos()) {
                    backoff = BACKOFF_INITIAL;
                }
            } catch (InterruptedException e) {
                if (r.stop) {
                    kill(child);
                    return;
                }
                if (r.recycle) {
                    r.recycle = false;
                    r.up = false;
                    kill(child);
                    LOG.log(Level.INFO, "tailcat tunnel sidecar restarting after a host resume");
                    backoff = BACKOFF_INITIAL;
                    delay = Duration.ZERO;
                }
            }
            while (true) {
                try {
                    if (!delay.isZero()) {
                        Thread.sleep(delay);
                    }
                } catch (InterruptedException e) {
                    if (r.stop) {
                        return;
                    }
                    if (r.recycle) {
                        r.recycle = false;
                        backoff = BACKOFF_INITIAL;
                        delay = Duration.ZERO;
                    }
                }
                if (r.stop) {
                    return;
                }
                if (!delay.isZero()) {
                    backoff = backoff.multipliedBy(2).compareTo(BACKOFF_MAX) > 0 ? BACKOFF_MAX : backoff.multipliedBy(2);
                }
                try {
                    var spawned = spawnAndReadAddress(key, wsPort, relay);
                    if (r.stop) {
                        kill(spawned.child());
                        return;
                    }
                    if (spawned.address().equals(r.address)) {
                        LOG.log(Level.INFO, "tailcat tunnel sidecar restarted: " + spawned.address());
                    } else {
                        LOG.log(Level.ERROR, "tailcat tunnel address changed across restart (key file replaced?); clients hold a stale address: expected " + r.address + ", actual " + spawned.address());
                    }
                    r.child = spawned.child();
                    r.up = true;
                    break;
                } catch (IOException e) {
                    if (r.stop) {
                        return;
                    }
                    LOG.log(Level.WARNING, "tailcat tunnel restart failed; will retry: " + e.getMessage());
                    delay = backoff;
                }
            }
        }
    }

    /** One DERP relay to probe. */
    record RelayTarget(String host, int port, boolean insecure) {
        String probeUrl() {
            String h = host.contains(":") ? "[" + host + "]" : host;
            return (insecure ? "http" : "https")
                    + "://"
                    + h
                    + ":"
                    + port
                    + "/derp/probe";
        }
    }

    /**
     * {@code relay_targets}: each non-STUN-only node's {@code IPv4} (unless
     * empty or "none") or {@code HostName}, at {@code DERPPort} (443 by
     * default).
     */
    static List<RelayTarget> relayTargets(Object map) {
        var out = new ArrayList<RelayTarget>();
        if (!(map instanceof Map<?, ?> m) || !(m.get("Regions") instanceof Map<?, ?> regions)) {
            return out;
        }
        for (Object region : regions.values()) {
            if (!(region instanceof Map<?, ?> rm) || !(rm.get("Nodes") instanceof List<?> nodes)) {
                continue;
            }
            for (Object n : nodes) {
                if (!(n instanceof Map<?, ?> node) || Boolean.TRUE.equals(node.get("STUNOnly"))) {
                    continue;
                }
                String host = null;
                for (String k : List.of("IPv4", "HostName")) {
                    if (node.get(k) instanceof String s && !s.isEmpty() && !s.equals("none")) {
                        host = s;
                        break;
                    }
                }
                int port = node.get("DERPPort") instanceof Number p && p.longValue() > 0 && p.longValue() <= 65535
                        ? p.intValue()
                        : 443;
                if (host != null) {
                    out.add(new RelayTarget(host, port, Boolean.TRUE.equals(node.get("InsecureForTests"))));
                }
            }
        }
        return out;
    }

    /**
     * {@code check_relay}: the DERP map at {@code url} loads and a relay of it
     * answers within 5 s (any HTTP answer counts).
     */
    static void checkRelay(String url) throws IOException {
        String prefix = RELAY_UNREACHABLE + " (" + url + "): ";
        Object map;
        try (var client = HttpClient.newBuilder()
                .connectTimeout(RELAY_MAP_TIMEOUT)
                .build()) {
            var resp = client.send(HttpRequest.newBuilder(URI.create(url))
                    .timeout(RELAY_MAP_TIMEOUT)
                    .GET()
                    .build(),
                    BodyHandlers.ofString());
            if (resp.statusCode() >= 400) {
                throw new IOException(prefix
                        + "its map did not load: HTTP status "
                        + resp.statusCode()
                        + " for url ("
                        + url
                        + ")");
            }
            try {
                map = Json.parse(resp.body());
            } catch (RuntimeException e) {
                throw new IOException(prefix + "its map is not a DERP map: " + e.getMessage());
            }
        } catch (IllegalArgumentException e) {
            throw new IOException(prefix + "its map did not load: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(prefix + "its map did not load: interrupted");
        } catch (IOException e) {
            if (e.getMessage() != null && e.getMessage().startsWith(RELAY_UNREACHABLE)) {
                throw e;
            }
            throw new IOException(prefix + "its map did not load: " + e);
        }
        var targets = relayTargets(map);
        if (targets.isEmpty()) {
            throw new IOException(prefix + "its map lists no relay");
        }
        SSLContext trustAll;
        try {
            trustAll = SSLContext.getInstance("TLS");
            trustAll.init(null,
                    new TrustManager[] {new X509TrustManager() {
                        @Override
                        public void checkClientTrusted(X509Certificate[] c, String a) {}

                        @Override
                        public void checkServerTrusted(X509Certificate[] c, String a) {}

                        @Override
                        public X509Certificate[] getAcceptedIssuers() {
                            return new X509Certificate[0];
                        }
                    }
                    },
                    new SecureRandom());
        } catch (Exception e) {
            throw new IOException(prefix + e.getMessage());
        }
        try (var probe = HttpClient.newBuilder()
                .connectTimeout(RELAY_NODE_TIMEOUT)
                .sslContext(trustAll)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build()) {
            var futures = new ArrayList<CompletableFuture<String>>();
            for (var t : targets) {
                futures.add(probe.sendAsync(HttpRequest.newBuilder(URI.create(t.probeUrl()))
                                         .timeout(RELAY_NODE_TIMEOUT)
                                         .GET()
                                         .build(),
                                         BodyHandlers.discarding())
                                 .handle((resp, err) ->
                                         err == null ? null : t.host()
                                                 + ":"
                                                 + t.port()
                                                 + ": "
                                                 + (err.getCause() != null ? err.getCause() : err)));
            }
            long deadline = System.nanoTime() + RELAY_NODE_TIMEOUT.toNanos();
            String last = "";
            var pending = new ArrayList<>(futures);
            while (!pending.isEmpty()) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    throw new IOException(prefix + "no relay in its map answered within " + RELAY_NODE_TIMEOUT.toSeconds() + "s");
                }
                try {
                    CompletableFuture.anyOf(pending.toArray(CompletableFuture[]::new)).get(left, TimeUnit.NANOSECONDS);
                } catch (TimeoutException e) {
                    throw new IOException(prefix + "no relay in its map answered within " + RELAY_NODE_TIMEOUT.toSeconds() + "s");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(prefix + "interrupted");
                } catch (ExecutionException e) {
                    // handle() never fails.
                }
                for (var it = pending.iterator(); it.hasNext(); ) {
                    var f = it.next();
                    if (f.isDone()) {
                        it.remove();
                        String why = f.join();
                        if (why == null) {
                            return;
                        }
                        last = why;
                    }
                }
            }
            throw new IOException(prefix + "no relay in its map answered (" + last + ")");
        }
    }
}
