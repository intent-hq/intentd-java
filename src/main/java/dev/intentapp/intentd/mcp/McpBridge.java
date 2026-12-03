package dev.intentapp.intentd.mcp;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;

/**
 * intent-acp's {@code mcp_bridge}: a per-agent loopback TCP listener serving
 * newline-delimited JSON-RPC (each request dispatched concurrently, up to 16
 * in flight, under a watchdog), guarded by a 256-bit token the client sends
 * first; and the {@code mcp-bridge} subcommand, a stdio ↔ TCP proxy that
 * buffers the first lines while connecting, reconnects for 30 s, and answers
 * requests lost to a disconnect.
 */
public final class McpBridge implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(McpBridge.class.getName());

    public static final String BRIDGE_TOKEN_ENV = "INTENTD_MCP_BRIDGE_TOKEN";
    static final String BRIDGE_AUTH_PREFIX = "intentd-mcp-bridge-auth ";
    static final Duration BRIDGE_AUTH_TIMEOUT = Duration.ofSeconds(10);
    static final int MAX_IN_FLIGHT_REQUESTS = 16;
    static final Duration DISPATCH_WATCHDOG_TIMEOUT = Duration.ofSeconds(120);

    static final long BRIDGE_DISCONNECTED_CODE = -32001;
    static final String BRIDGE_DISCONNECTED_MESSAGE = "workspace-mcp bridge temporarily disconnected; retry";
    static final long BRIDGE_OUTCOME_UNKNOWN_CODE = -32002;
    static final String BRIDGE_OUTCOME_UNKNOWN_MESSAGE = "workspace-mcp call was delivered but its outcome is unknown after a disconnect; do not blindly retry";
    static final long BRIDGE_DISPATCH_TIMEOUT_CODE = -32003;
    static final String BRIDGE_DISPATCH_TIMEOUT_MESSAGE = "workspace-mcp dispatch timed out daemon-side; the call may have partially executed — do not blindly retry";
    static final int INITIAL_BUFFER_MAX_LINES = 1024;
    static final int INITIAL_BUFFER_MAX_BYTES = 1024 * 1024;

    private final ServerSocket server;
    private final String token;
    private volatile boolean closed;

    /** {@code effective_dispatch_timeout}. */
    public static Duration effectiveDispatchTimeout(Duration evalBudget) {
        Duration twice = evalBudget.multipliedBy(2);
        return twice.compareTo(DISPATCH_WATCHDOG_TIMEOUT) > 0 ? twice : DISPATCH_WATCHDOG_TIMEOUT;
    }

    private McpBridge(ServerSocket server, String token) {
        this.server = server;
        this.token = token;
    }

    /**
     * {@code serve_mcp_tcp_with_timeout}: start the listener; each message goes
     * to {@code handler}.
     */
    public static McpBridge serve(Function<Object, Object> handler, Duration dispatchTimeout) throws IOException {
        var ss = new ServerSocket();
        ss.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        byte[] t = new byte[32];
        new SecureRandom().nextBytes(t);
        var bridge = new McpBridge(ss, HexFormat.of().formatHex(t));
        Thread.ofVirtual()
                .name("mcp-bridge-accept")
                .start(() -> bridge.acceptLoop(handler, dispatchTimeout));
        return bridge;
    }

    public String connectAddr() {
        return "127.0.0.1:" + server.getLocalPort();
    }

    public String authToken() {
        return token;
    }

    public static String authLine(String token) {
        return BRIDGE_AUTH_PREFIX + token + "\n";
    }

    @Override
    public void close() {
        closed = true;
        try {
            server.close();
        } catch (IOException ignored) {
            // closed
        }
    }

    private void acceptLoop(Function<Object, Object> handler, Duration dispatchTimeout) {
        while (!closed) {
            Socket s;
            try {
                s = server.accept();
            } catch (IOException e) {
                if (!closed) {
                    LOG.warning("mcp bridge accept failed: " + e.getMessage());
                }
                return;
            }
            Thread.ofVirtual().start(() -> {
                try (s) {
                    serveConnection(handler, s, dispatchTimeout);
                } catch (IOException e) {
                    // connection ended
                }
            });
        }
    }

    /**
     * Read the auth line a byte at a time (never past it), at most {@code max}
     * bytes.
     */
    private static String readAuthLine(InputStream in, int max) throws IOException {
        var buf = new ByteArrayOutputStream();
        while (buf.size() <= max) {
            int b = in.read();
            if (b < 0) {
                return null;
            }
            if (b == '\n') {
                return buf.toString(StandardCharsets.UTF_8);
            }
            buf.write(b);
        }
        return null;
    }

    static boolean authMatches(String line, String token) {
        String l = line.endsWith("\r") ? line.substring(0, line.length() - 1) : line;
        if (!l.startsWith(BRIDGE_AUTH_PREFIX)) {
            return false;
        }
        byte[] a = l.substring(BRIDGE_AUTH_PREFIX.length()).getBytes(StandardCharsets.UTF_8);
        byte[] b = token.getBytes(StandardCharsets.UTF_8);
        if (b.length == 0 || a.length != b.length) {
            return false;
        }
        int acc = 0;
        for (int i = 0; i < a.length; i++) {
            acc |= a[i] ^ b[i];
        }
        return acc == 0;
    }

    private void serveConnection(Function<Object, Object> handler, Socket s, Duration dispatchTimeout) throws IOException {
        s.setSoTimeout((int) BRIDGE_AUTH_TIMEOUT.toMillis());
        InputStream in = s.getInputStream();
        String auth;
        try {
            auth = readAuthLine(in, BRIDGE_AUTH_PREFIX.length() + token.length() + 1);
        } catch (SocketTimeoutException e) {
            auth = null;
        }
        if (auth == null || !authMatches(auth, token)) {
            LOG.warning("mcp bridge refused an unauthenticated connection");
            return;
        }
        s.setSoTimeout(0);
        OutputStream out = s.getOutputStream();
        var writes = new LinkedBlockingQueue<String>();
        var writer = Thread.ofVirtual().start(() -> {
            try {
                while (true) {
                    String line = writes.take();
                    if (line.isEmpty()) {
                        return;
                    }
                    out.write(line.getBytes(StandardCharsets.UTF_8));
                    out.flush();
                }
            } catch (InterruptedException | IOException e) {
                // connection gone
            }
        });
        var limiter = new Semaphore(MAX_IN_FLIGHT_REQUESTS);
        var tasks = new ArrayList<Thread>();
        var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        try {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                Object message;
                try {
                    message = Json.parse(line);
                } catch (RuntimeException e) {
                    continue;
                }
                Object id = message instanceof Map<?, ?> m && m.containsKey("method")
                        ? m.get("id")
                        : null;
                try {
                    limiter.acquire();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                Object msg = message;
                tasks.removeIf(t -> !t.isAlive());
                tasks.add(Thread.ofVirtual().start(() -> {
                    try {
                        var call = CompletableFuture.supplyAsync(() -> handler.apply(msg), Thread::startVirtualThread);
                        Object response;
                        try {
                            response = call.get(dispatchTimeout.toMillis(), TimeUnit.MILLISECONDS);
                        } catch (TimeoutException e) {
                            call.cancel(true);
                            LOG.warning("mcp bridge dispatch exceeded watchdog deadline; aborted and synthesized timeout error");
                            if (id != null) {
                                writes.add(Json.write(error(id, BRIDGE_DISPATCH_TIMEOUT_CODE, BRIDGE_DISPATCH_TIMEOUT_MESSAGE, false)) + "\n");
                            }
                            return;
                        } catch (Exception e) {
                            LOG.warning("mcp bridge dispatch task failed: " + e.getMessage());
                            return;
                        }
                        if (response != null) {
                            writes.add(Json.write(response) + "\n");
                        }
                    } finally {
                        limiter.release();
                    }
                }));
            }
        } finally {
            for (Thread t : tasks) {
                t.interrupt();
            }
            writes.add("");
            try {
                writer.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static Map<String, Object> error(Object id, long code, String message,
            boolean retryable) {
        var data = new LinkedHashMap<String, Object>();
        data.put("retryable", retryable);
        var err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("message", message);
        err.put("data", data);
        var out = new LinkedHashMap<String, Object>();
        out.put("jsonrpc", "2.0");
        out.put("id", id);
        out.put("error", err);
        return out;
    }

    // ---- the stdio bridge (intentd mcp-bridge <addr>) ------------------------------------------

    static final int INITIAL_ATTEMPTS = 10;
    static final Duration RECONNECT_WINDOW = Duration.ofSeconds(30);
    static final Duration BACKOFF_START = Duration.ofMillis(50);
    static final Duration BACKOFF_CAP = Duration.ofSeconds(1);
    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(1);

    private static Object requestId(String line) {
        try {
            return Json.parse(line) instanceof Map<?, ?> m && m.containsKey("method")
                    ? m.get("id")
                    : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static Object responseId(String line) {
        try {
            return Json.parse(line) instanceof Map<?, ?> m && !m.containsKey("method")
                    ? m.get("id")
                    : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static final Object EOF = new Object();

    /** {@code run_stdio_bridge}. */
    public static void runStdioBridge(String addr) throws IOException {
        String token = System.getenv(BRIDGE_TOKEN_ENV);
        if (token == null || token.isEmpty()) {
            LOG.warning(BRIDGE_TOKEN_ENV + " is not set; the bridge listener will refuse this client");
            token = null;
        }
        // stdin lines feed a queue so connect attempts and pumping can wait on both.
        var stdin = new LinkedBlockingQueue<Object>();
        Thread.ofVirtual().start(() -> {
            try (var r = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    stdin.add(line);
                }
            } catch (IOException e) {
                // stdin closed
            }
            stdin.add(EOF);
        });
        var stdout = System.out;
        Object outLock = new Object();
        Consumer<String> emit = line -> {
            synchronized (outLock) {
                stdout.print(line + "\n");
                stdout.flush();
            }
        };
        String[] hp = addr.split(":", 2);
        String host = hp[0];
        int port = Integer.parseInt(hp[1]);
        boolean initial = true;
        var buffered = new ArrayList<String>();
        while (true) {
            Socket sock = connectWithRetry(host, port, token, initial, buffered, stdin,
                    emit);
            if (sock == null) {
                return;
            }
            initial = false;
            boolean eof = pump(sock, buffered, stdin, emit);
            buffered.clear();
            if (eof) {
                return;
            }
            LOG.warning("mcp bridge connection dropped; reconnecting");
        }
    }

    private static void rejectIfRequest(String line, Consumer<String> emit) {
        Object id = requestId(line);
        if (id != null) {
            emit.accept(Json.write(error(id, BRIDGE_DISCONNECTED_CODE, BRIDGE_DISCONNECTED_MESSAGE, true)));
        }
    }

    private static Socket connectWithRetry(
            String host,
            int port,
            String token,
            boolean initial,
            List<String> buffer,
            LinkedBlockingQueue<Object> stdin,
            Consumer<String> emit)
            throws IOException {
        long deadline = System.nanoTime() + RECONNECT_WINDOW.toNanos();
        long delay = BACKOFF_START.toMillis();
        int attempts = 0;
        int bufferedBytes = buffer.stream()
                .mapToInt(String::length)
                .sum();
        boolean overflowed = false;
        while (true) {
            attempts++;
            var held = new ArrayList<String>();
            int heldBytes = 0;
            var attempt = CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            var s = new Socket();
                            s.connect(new InetSocketAddress(host, port), (int) CONNECT_TIMEOUT.toMillis());
                            if (token != null) {
                                s.getOutputStream().write(authLine(token).getBytes(StandardCharsets.UTF_8));
                            }
                            return s;
                        } catch (IOException e) {
                            throw new CompletionException(e);
                        }
                    },
                    Thread::startVirtualThread);
            Socket connected = null;
            IOException failure = null;
            while (true) {
                if (attempt.isDone()) {
                    try {
                        connected = attempt.join();
                    } catch (CompletionException e) {
                        failure = e.getCause() instanceof IOException io ? io : new IOException(e.getCause());
                    }
                    break;
                }
                Object item;
                try {
                    item = stdin.poll(5, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
                if (item == null) {
                    continue;
                }
                if (item == EOF) {
                    return null;
                }
                String line = (String) item;
                if (initial) {
                    if (!overflowed && buffer.size() < INITIAL_BUFFER_MAX_LINES && bufferedBytes + line.length() <= INITIAL_BUFFER_MAX_BYTES) {
                        bufferedBytes += line.length();
                        buffer.add(line);
                    } else {
                        overflowed = true;
                        rejectIfRequest(line, emit);
                    }
                } else if (!overflowed && held.size() < INITIAL_BUFFER_MAX_LINES && heldBytes + line.length() <= INITIAL_BUFFER_MAX_BYTES) {
                    heldBytes += line.length();
                    held.add(line);
                } else {
                    overflowed = true;
                    rejectIfRequest(line, emit);
                }
            }
            if (connected != null) {
                buffer.addAll(held);
                return connected;
            }
            for (String line : held) {
                rejectIfRequest(line, emit);
            }
            if (initial) {
                if (attempts >= INITIAL_ATTEMPTS) {
                    LOG.warning("mcp bridge initial connect failed; giving up");
                    throw failure;
                }
            } else if (System.nanoTime() >= deadline) {
                LOG.warning("mcp bridge reconnect window exhausted; exiting");
                return null;
            }
            long sleepUntil = System.nanoTime() + delay * 1_000_000L;
            while (System.nanoTime() < sleepUntil) {
                Object item;
                try {
                    item = stdin.poll(Math.max(1, (sleepUntil - System.nanoTime()) / 1_000_000L), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
                if (item == null) {
                    continue;
                }
                if (item == EOF) {
                    return null;
                }
                String line = (String) item;
                if (initial
                        && !overflowed
                        && buffer.size() < INITIAL_BUFFER_MAX_LINES
                        && bufferedBytes + line.length() <= INITIAL_BUFFER_MAX_BYTES) {
                    bufferedBytes += line.length();
                    buffer.add(line);
                } else {
                    if (initial) {
                        overflowed = true;
                    }
                    rejectIfRequest(line, emit);
                }
            }
            delay = Math.min(delay * 2, BACKOFF_CAP.toMillis());
        }
    }

    /** {@code pump_session}: true on stdin EOF, false when the TCP side dropped. */
    private static boolean pump(Socket sock, List<String> buffered, LinkedBlockingQueue<Object> stdin,
            Consumer<String> emit)
            throws IOException {
        var pending = new LinkedHashMap<String, Object[]>();
        OutputStream out = sock.getOutputStream();
        var dropped = new AtomicBoolean();
        var tcpDone = new CompletableFuture<Void>();
        Thread.ofVirtual().start(() -> {
            try (var r = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    Object id = responseId(line);
                    if (id != null) {
                        synchronized (pending) {
                            pending.remove(Json.write(id));
                        }
                    }
                    emit.accept(line);
                }
            } catch (IOException e) {
                // dropped
            }
            dropped.set(true);
            tcpDone.complete(null);
            stdin.add(new Object[] {"tcp-dropped"});
        });
        boolean eof = false;
        try {
            for (String line : buffered) {
                Object id = requestId(line);
                if (id != null) {
                    synchronized (pending) {
                        pending.put(Json.write(id), new Object[] {id, false});
                    }
                }
            }
            for (String line : buffered) {
                if (line.isBlank()) {
                    continue;
                }
                try {
                    out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                } catch (IOException e) {
                    dropped.set(true);
                    break;
                }
                Object id = requestId(line);
                if (id != null) {
                    synchronized (pending) {
                        var e = pending.get(Json.write(id));
                        if (e != null) {
                            e[1] = true;
                        }
                    }
                }
            }
            while (!dropped.get()) {
                Object item;
                try {
                    item = stdin.take();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (item == EOF) {
                    eof = true;
                    break;
                }
                if (!(item instanceof String line)) {
                    break;
                }
                if (line.isBlank()) {
                    continue;
                }
                Object id = requestId(line);
                String key = id == null ? null : Json.write(id);
                if (key != null) {
                    synchronized (pending) {
                        pending.put(key, new Object[] {id, false});
                    }
                }
                try {
                    out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                } catch (IOException e) {
                    dropped.set(true);
                    break;
                }
                if (key != null) {
                    synchronized (pending) {
                        var e = pending.get(key);
                        if (e != null) {
                            e[1] = true;
                        }
                    }
                }
            }
        } finally {
            if (eof) {
                try {
                    sock.shutdownOutput();
                    tcpDone.get(2, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // done
                }
            }
            sock.close();
        }
        if (!eof) {
            synchronized (pending) {
                for (Object[] e : pending.values()) {
                    if ((Boolean) e[1]) {
                        emit.accept(Json.write(error(e[0], BRIDGE_OUTCOME_UNKNOWN_CODE, BRIDGE_OUTCOME_UNKNOWN_MESSAGE, false)));
                    } else {
                        emit.accept(Json.write(error(e[0], BRIDGE_DISCONNECTED_CODE, BRIDGE_DISCONNECTED_MESSAGE, true)));
                    }
                }
            }
        }
        return eof;
    }
}
