package dev.intentapp.intentd.transport;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

import dev.intentapp.intentd.transport.NodeSocket.Message;

/**
 * {@code /tunnel}: the authenticated WebSocket loopback port-forwarding
 * endpoint (intentd intent-transport tunnel.rs). One binary WebSocket
 * multiplexes TCP streams to {@code 127.0.0.1:<port>} on the daemon host.
 * Each message is {@code [opcode u8][streamId u32 BE][payload]}: {@code OPEN}
 * (port u16), {@code OPEN_OK}, {@code OPEN_ERR} (UTF-8 message), {@code DATA},
 * {@code EOF} (half-close), {@code CLOSE} and {@code CREDIT} (u32, non-zero).
 *
 * <p>Daemon→client {@code DATA} is flow-controlled per stream: each stream
 * starts with 1 MiB of credit and a loopback read never takes more than the
 * window; a window starved while loopback payload waits closes the stream
 * after the idle timeout. Client→daemon admission never blocks the reader: a
 * full per-stream queue (32 messages) or a spent shared 64 MiB inbound budget
 * closes only that stream. Client {@code CLOSE} is handled out of band. At
 * most 256 streams per connection and 32 per port; further {@code OPEN}s get
 * {@code OPEN_ERR}. An established stream always ends with a final {@code
 * CLOSE}; {@code OPEN_ERR} is terminal for one that never opened. Frames for
 * unknown stream ids are ignored. A non-owner principal must still be a host
 * member at every {@code OPEN} (1008 "host membership required").
 */
final class TunnelConnection {
    private static final Logger LOG = System.getLogger("intentd.tunnel");

    static final int OP_OPEN = 0x01;
    static final int OP_OPEN_OK = 0x02;
    static final int OP_OPEN_ERR = 0x03;
    static final int OP_DATA = 0x04;
    static final int OP_EOF = 0x05;
    static final int OP_CLOSE = 0x06;
    static final int OP_CREDIT = 0x07;
    static final int HEADER_LEN = 5;
    static final long INITIAL_CREDIT_BYTES = 1024 * 1024;
    static final int MAX_STREAMS_PER_CONNECTION = 256;
    static final int MAX_STREAMS_PER_PORT = 32;
    static final int INBOUND_BYTES_PER_CONNECTION = 64 * 1024 * 1024;
    static final int MAX_DATA_PAYLOAD_BYTES = 1024 * 1024;
    static final int MAX_TUNNEL_MESSAGE_BYTES = HEADER_LEN + MAX_DATA_PAYLOAD_BYTES;
    static final int OUTBOUND_QUEUE_FRAMES = 64;
    static final int STREAM_QUEUE_FRAMES = 32;
    static final int READ_CHUNK_BYTES = 16 * 1024;

    /** Caps and timeouts of one connection. */
    record Limits(int maxStreams, int maxStreamsPerPort, Duration connectTimeout,
                  Duration idleTimeout) {
        static Limits defaults() {
            return new Limits(MAX_STREAMS_PER_CONNECTION, MAX_STREAMS_PER_PORT,
                    Duration.ofSeconds(10), Duration.ofSeconds(300));
        }

        /**
         * The defaults, with {@code INTENTD_TUNNEL_IDLE_TIMEOUT_MS} (a test seam;
         * intentd sets it through {@code WsOptions::tunnel_limits}).
         */
        static Limits fromEnv() {
            Limits d = defaults();
            String idle = System.getenv("INTENTD_TUNNEL_IDLE_TIMEOUT_MS");
            if (idle != null) {
                try {
                    long ms = Long.parseLong(idle.strip());
                    if (ms > 0) {
                        return new Limits(d.maxStreams(), d.maxStreamsPerPort(), d.connectTimeout(),
                                Duration.ofMillis(ms));
                    }
                } catch (NumberFormatException ignored) {
                    // Keep the default.
                }
            }
            return d;
        }
    }

    /** One decoded frame. */
    record Frame(int opcode, int streamId, int port,
                 byte[] payload, String message, long credit) {
        static Frame of(int opcode, int streamId) {
            return new Frame(opcode, streamId, 0, null, null, 0);
        }

        static Frame data(int streamId, byte[] payload) {
            return new Frame(OP_DATA, streamId, 0, payload, null, 0);
        }

        static Frame openErr(int streamId, String message) {
            return new Frame(OP_OPEN_ERR, streamId, 0, null, message, 0);
        }

        boolean terminal() {
            return opcode == OP_OPEN_ERR || opcode == OP_CLOSE;
        }

        byte[] encode() {
            byte[] body = switch (opcode) {
                case OP_OPEN -> new byte[] {(byte) (port >>> 8), (byte) port};
                case OP_OPEN_ERR -> message.getBytes(StandardCharsets.UTF_8);
                case OP_DATA -> payload;
                case OP_CREDIT ->
                        ByteBuffer.allocate(4)
                                .putInt((int) credit)
                                .array();
                default -> new byte[0];
            };
            var b = ByteBuffer.allocate(HEADER_LEN + body.length);
            b.put((byte) opcode)
             .putInt(streamId)
             .put(body);
            return b.array();
        }

        /** {@code Frame::decode}; the error text is intentd's {@code FrameError}. */
        static Frame decode(byte[] bytes) throws FrameException {
            if (bytes.length < HEADER_LEN) {
                throw new FrameException("frame shorter than the 5-byte header");
            }
            int opcode = bytes[0] & 0xFF;
            int id = ByteBuffer.wrap(bytes, 1, 4).getInt();
            int n = bytes.length - HEADER_LEN;
            switch (opcode) {
                case OP_OPEN -> {
                    if (n != 2) {
                        throw new FrameException("OPEN payload must be exactly 2 bytes (port)");
                    }
                    return new Frame(OP_OPEN, id, ((bytes[5] & 0xFF) << 8) | (bytes[6] & 0xFF), null, null,
                            0);
                }
                case OP_OPEN_OK, OP_EOF, OP_CLOSE -> {
                    if (n != 0) {
                        throw new FrameException(String.format("opcode 0x%02x must not carry a payload", opcode));
                    }
                    return of(opcode, id);
                }
                case OP_OPEN_ERR -> {
                    try {
                        String m = StandardCharsets.UTF_8
                                .newDecoder()
                                .onMalformedInput(CodingErrorAction.REPORT)
                                .onUnmappableCharacter(CodingErrorAction.REPORT)
                                .decode(ByteBuffer.wrap(bytes, HEADER_LEN, n))
                                .toString();
                        return openErr(id, m);
                    } catch (CharacterCodingException e) {
                        throw new FrameException("OPEN_ERR message is not valid UTF-8");
                    }
                }
                case OP_DATA -> {
                    return data(id, Arrays.copyOfRange(bytes, HEADER_LEN, bytes.length));
                }
                case OP_CREDIT -> {
                    if (n != 4) {
                        throw new FrameException("CREDIT payload must be exactly 4 bytes (credit)");
                    }
                    long credit = ByteBuffer.wrap(bytes, HEADER_LEN, 4).getInt() & 0xFFFFFFFFL;
                    if (credit == 0) {
                        throw new FrameException("CREDIT must grant at least one byte");
                    }
                    return new Frame(OP_CREDIT, id, 0, null, null, credit);
                }
                default -> throw new FrameException(String.format("unknown opcode 0x%02x", opcode));
            }
        }
    }

    static final class FrameException extends Exception {
        FrameException(String message) {
            super(message);
        }
    }

    private record Out(Object generation, Frame frame) {}

    /** A client→daemon message for one stream's loopback writer. */
    private record Msg(byte[] data, boolean eof) {}

    private final Socket socket;
    private final NodeSocket ws;
    private final Limits limits;
    private final String principalId;
    private final Predicate<String> member;
    private final Duration heartbeatInterval;
    private final Duration heartbeatTimeout;
    private final Object lock = new Object();
    private final Map<Integer, Stream> streams = new HashMap<>();
    private final BlockingQueue<Out> outbound = new ArrayBlockingQueue<>(OUTBOUND_QUEUE_FRAMES);
    private final Semaphore inboundBudget = new Semaphore(INBOUND_BYTES_PER_CONNECTION);
    private volatile boolean ended;

    TunnelConnection(
            Socket socket,
            NodeSocket ws,
            Limits limits,
            String principalId,
            Predicate<String> member,
            Duration heartbeatInterval,
            Duration heartbeatTimeout) {
        this.socket = socket;
        this.ws = ws;
        this.limits = limits;
        this.principalId = principalId;
        this.member = member;
        this.heartbeatInterval = heartbeatInterval;
        this.heartbeatTimeout = heartbeatTimeout;
    }

    String principalId() {
        return principalId;
    }

    /** The bearer that admitted it (null without one). */
    volatile String admittedToken;

    /** Sends a close frame and ends the connection. */
    void close(int code, String reason) {
        ws.close(code, reason);
    }

    /** Serves the connection until it ends; every stream is aborted then. */
    void run() {
        Thread writer = Thread.ofVirtual()
                .name("tunnel-writer")
                .start(this::writeLoop);
        Thread watchdog = Thread.ofVirtual()
                .name("tunnel-watchdog")
                .start(this::watchdog);
        try {
            readLoop();
        } finally {
            ended = true;
            List<Stream> all;
            synchronized (lock) {
                all = List.copyOf(streams.values());
                streams.clear();
            }
            all.forEach(Stream::abort);
            writer.interrupt();
            watchdog.interrupt();
            ws.close(1000, "");
        }
    }

    private void readLoop() {
        while (true) {
            Message message;
            try {
                message = ws.read();
            } catch (IOException e) {
                return;
            }
            if (message == null) {
                return;
            }
            if (message.opcode() == NodeSocket.OP_TEXT) {
                ws.close(1002, "text frames not allowed on /tunnel");
                return;
            }
            Frame frame;
            try {
                frame = Frame.decode(message.data());
            } catch (FrameException e) {
                ws.close(1002, "malformed tunnel frame: " + e.getMessage());
                return;
            }
            if (frame.opcode() == OP_OPEN && principalId != null && !member.test(principalId)) {
                ws.close(1008, "host membership required");
                return;
            }
            if (!handle(frame)) {
                return;
            }
        }
    }

    private boolean send(Frame frame) {
        try {
            ws.sendBinary(frame.encode());
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private boolean handle(Frame frame) {
        int id = frame.streamId();
        switch (frame.opcode()) {
            case OP_OPEN -> {
                synchronized (lock) {
                    int port = frame.port();
                    String reject = null;
                    if (streams.containsKey(id)) {
                        reject = "duplicate stream id";
                    } else if (streams.size() >= limits.maxStreams()) {
                        reject = "too many concurrent streams (max " + limits.maxStreams() + ")";
                    } else if (streams.values()
                                      .stream()
                                      .filter(s -> s.port == port)
                                      .count()
                            >= limits.maxStreamsPerPort()) {
                        reject = "too many concurrent streams for port " + port + " (max " + limits.maxStreamsPerPort() + ")";
                    }
                    if (reject != null) {
                        LOG.log(Level.INFO, "tunnel OPEN rejected: stream "
                                + Integer.toUnsignedString(id)
                                + " port "
                                + port
                                + ": "
                                + reject);
                        return send(Frame.openErr(id, reject));
                    }
                    var stream = new Stream(id, port);
                    streams.put(id, stream);
                    stream.start();
                    return true;
                }
            }
            case OP_CREDIT -> {
                Stream s;
                synchronized (lock) {
                    s = streams.get(id);
                }
                if (s != null) {
                    s.grant(frame.credit());
                }
                return true;
            }
            case OP_DATA -> {
                byte[] payload = frame.payload();
                if (payload.length > MAX_DATA_PAYLOAD_BYTES) {
                    ws.close(1002, "DATA payload exceeds " + MAX_DATA_PAYLOAD_BYTES + " bytes");
                    return false;
                }
                synchronized (lock) {
                    if (!streams.containsKey(id)) {
                        return true;
                    }
                }
                if (!inboundBudget.tryAcquire(payload.length)) {
                    LOG.log(Level.WARNING, "closing tunnel stream " + Integer.toUnsignedString(id) + ": shared inbound byte budget exhausted");
                    return teardown(id);
                }
                return forward(id, new Msg(payload, false));
            }
            case OP_EOF -> {
                return forward(id, new Msg(null, true));
            }
            case OP_CLOSE -> {
                synchronized (lock) {
                    if (streams.containsKey(id)) {
                        return teardown(id);
                    }
                }
                return true;
            }
            default -> {
                ws.close(1002, "unexpected daemon-only opcode from client");
                return false;
            }
        }
    }

    /** Removes and aborts the stream, then confirms with the final CLOSE. */
    private boolean teardown(int id) {
        synchronized (lock) {
            Stream s = streams.remove(id);
            if (s == null) {
                return true;
            }
            s.abort();
            return send(Frame.of(OP_CLOSE, id));
        }
    }

    private boolean forward(int id, Msg msg) {
        Stream s;
        synchronized (lock) {
            s = streams.get(id);
        }
        int bytes = msg.data() == null ? 0 : msg.data().length;
        if (s == null || s.finished) {
            inboundBudget.release(bytes);
            return true;
        }
        if (s.queue.offer(msg)) {
            return true;
        }
        inboundBudget.release(bytes);
        LOG.log(Level.WARNING, "closing tunnel stream "
                + Integer.toUnsignedString(id)
                + " with a full inbound queue ("
                + s.queue.size()
                + " frames)");
        return teardown(id);
    }

    /**
     * Sends daemon→client frames of the current incarnation of each stream id
     * only; a terminal frame releases the id.
     */
    private void writeLoop() {
        try {
            while (!ended) {
                Out out = outbound.take();
                int id = out.frame().streamId();
                synchronized (lock) {
                    Stream s = streams.get(id);
                    if (s == null || s.generation != out.generation()) {
                        continue;
                    }
                    if (!send(out.frame())) {
                        closeSocket();
                        return;
                    }
                    if (out.frame().terminal() && streams.get(id) == s) {
                        streams.remove(id);
                    }
                }
            }
        } catch (InterruptedException e) {
            // Connection ended.
        }
    }

    /**
     * Pings on the heartbeat interval and reaps a silent peer; closes idle and
     * credit-starved streams.
     */
    private void watchdog() {
        long tick = Math.max(50,
                Math.min(Math.min(1000, limits.idleTimeout().toMillis() / 4), heartbeatInterval.toMillis()));
        long nextPing = System.nanoTime() + heartbeatInterval.toNanos();
        try {
            while (!ended) {
                Thread.sleep(tick);
                long now = System.nanoTime();
                if (now - nextPing >= 0) {
                    nextPing = now + heartbeatInterval.toNanos();
                    if (now - ws.lastPongNanos() > heartbeatTimeout.toNanos()) {
                        LOG.log(Level.INFO, "tunnel heartbeat timeout; terminating connection");
                        closeSocket();
                        return;
                    }
                    try {
                        ws.ping();
                    } catch (IOException e) {
                        closeSocket();
                        return;
                    }
                }
                List<Stream> all;
                synchronized (lock) {
                    all = List.copyOf(streams.values());
                }
                long idle = limits.idleTimeout().toNanos();
                for (Stream s : all) {
                    if (!s.opened || s.finished) {
                        continue;
                    }
                    long starved = s.starvedSince;
                    if (starved != 0 && s.credit.get() == 0 && now - starved >= idle) {
                        LOG.log(Level.WARNING, "closing tunnel stream " + Integer.toUnsignedString(s.id) + ": daemon→client credit window exhausted for the idle timeout without a client CREDIT");
                        s.finish();
                    } else if (now - s.lastActivity >= idle) {
                        s.finish();
                    }
                }
            }
        } catch (InterruptedException e) {
            // Connection ended.
        }
    }

    private void closeSocket() {
        try {
            socket.close();
        } catch (IOException ignored) {
            // Already closed.
        }
    }

    /** One relayed stream: a loopback reader and a loopback writer thread. */
    private final class Stream {
        final int id;
        final int port;
        final Object generation = new Object();
        final BlockingQueue<Msg> queue = new ArrayBlockingQueue<>(STREAM_QUEUE_FRAMES);
        final AtomicLong credit = new AtomicLong(INITIAL_CREDIT_BYTES);
        final Object creditLock = new Object();
        volatile Socket tcp;
        volatile boolean opened;
        volatile boolean aborted;
        volatile boolean finished;
        volatile boolean writeDone;
        volatile long lastActivity = System.nanoTime();
        volatile long starvedSince;
        Thread reader;
        Thread writer;

        Stream(int id, int port) {
            this.id = id;
            this.port = port;
        }

        void start() {
            reader = Thread.ofVirtual()
                    .name("tunnel-stream")
                    .start(this::run);
        }

        void touch() {
            lastActivity = System.nanoTime();
        }

        void grant(long amount) {
            credit.updateAndGet(c -> Math.min(0xFFFFFFFFL, c + amount));
            synchronized (creditLock) {
                creditLock.notifyAll();
            }
        }

        /** Client CLOSE, overload, or connection end: no frame is emitted. */
        void abort() {
            aborted = true;
            finished = true;
            closeTcp();
            if (reader != null) {
                reader.interrupt();
            }
            Thread w = writer;
            if (w != null) {
                w.interrupt();
            }
            drain();
        }

        /**
         * Ends an opened stream (idle, starvation, a write error): the reader
         * emits the final CLOSE.
         */
        void finish() {
            finished = true;
            closeTcp();
            synchronized (creditLock) {
                creditLock.notifyAll();
            }
            synchronized (this) {
                notifyAll();
            }
            Thread w = writer;
            if (w != null) {
                w.interrupt();
            }
        }

        private void drain() {
            Msg m;
            while ((m = queue.poll()) != null) {
                if (m.data() != null) {
                    inboundBudget.release(m.data().length);
                }
            }
        }

        private void closeTcp() {
            Socket t = tcp;
            if (t != null) {
                try {
                    t.close();
                } catch (IOException ignored) {
                    // Already closed.
                }
            }
        }

        private boolean emit(Frame frame) {
            try {
                outbound.put(new Out(generation, frame));
                return true;
            } catch (InterruptedException e) {
                return false;
            }
        }

        private void run() {
            Socket s = new Socket();
            tcp = s;
            try {
                s.connect(new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), port),
                        (int) limits.connectTimeout().toMillis());
            } catch (SocketTimeoutException e) {
                closeTcp();
                if (!aborted) {
                    emit(Frame.openErr(id, "connect 127.0.0.1:" + port + ": timed out after " + limits.connectTimeout().toSeconds() + "s"));
                }
                return;
            } catch (IOException e) {
                closeTcp();
                if (!aborted) {
                    emit(Frame.openErr(id, "connect 127.0.0.1:" + port + ": " + ioMessage(e)));
                }
                return;
            }
            if (aborted) {
                closeTcp();
                return;
            }
            try {
                s.setTcpNoDelay(true);
            } catch (IOException ignored) {
                // Best effort.
            }
            if (!emit(Frame.of(OP_OPEN_OK, id))) {
                closeTcp();
                return;
            }
            opened = true;
            touch();
            writer = Thread.ofVirtual()
                    .name("tunnel-stream-write")
                    .start(this::writeLoop);
            try {
                readLoop(s);
                synchronized (this) {
                    while (!writeDone && !finished && !aborted) {
                        wait();
                    }
                }
            } catch (InterruptedException e) {
                // Aborted.
            } finally {
                closeTcp();
                Thread w = writer;
                if (w != null) {
                    w.interrupt();
                }
            }
            if (!aborted) {
                emit(Frame.of(OP_CLOSE, id));
            }
        }

        /**
         * Credit-gated loopback reads; a read error surfaces as EOF toward the
         * client.
         */
        private void readLoop(Socket s) throws InterruptedException {
            InputStream in;
            try {
                in = s.getInputStream();
            } catch (IOException e) {
                return;
            }
            byte[] buf = new byte[READ_CHUNK_BYTES];
            while (!finished) {
                long c = credit.get();
                if (c == 0) {
                    synchronized (creditLock) {
                        while (credit.get() == 0 && !finished) {
                            if (starvedSince == 0) {
                                try {
                                    if (in.available() > 0) {
                                        starvedSince = System.nanoTime();
                                    }
                                } catch (IOException ignored) {
                                    // A dead socket fails the next read.
                                }
                            }
                            creditLock.wait(250);
                        }
                    }
                    starvedSince = 0;
                    continue;
                }
                int n;
                try {
                    n = in.read(buf, 0, (int) Math.min(READ_CHUNK_BYTES, c));
                } catch (IOException e) {
                    n = -1;
                }
                if (finished) {
                    return;
                }
                if (n < 0) {
                    emit(Frame.of(OP_EOF, id));
                    return;
                }
                touch();
                credit.addAndGet(-n);
                if (!emit(Frame.data(id, Arrays.copyOf(buf, n)))) {
                    throw new InterruptedException();
                }
            }
        }

        /**
         * Writes client DATA to the loopback; client EOF shuts the write side
         * down. Data after EOF is dropped.
         */
        private void writeLoop() {
            OutputStream out;
            try {
                out = tcp.getOutputStream();
            } catch (IOException e) {
                finish();
                return;
            }
            try {
                while (!finished) {
                    Msg m = queue.take();
                    if (m.eof()) {
                        writeDone = true;
                        try {
                            tcp.shutdownOutput();
                        } catch (IOException ignored) {
                            // Already closed.
                        }
                        synchronized (this) {
                            notifyAll();
                        }
                        continue;
                    }
                    try {
                        if (writeDone || m.data().length == 0) {
                            continue;
                        }
                        touch();
                        out.write(m.data());
                        out.flush();
                        touch();
                    } catch (IOException e) {
                        finish();
                        return;
                    } finally {
                        inboundBudget.release(m.data().length);
                    }
                }
            } catch (InterruptedException e) {
                // Finished or aborted.
            } finally {
                drain();
            }
        }
    }

    /** Rust's io::Error display for the common connect failure. */
    static String ioMessage(IOException e) {
        String m = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
        if (e instanceof ConnectException && m.startsWith("Connection refused")) {
            return "Connection refused (os error 111)";
        }
        return m;
    }
}
