package dev.intentapp.intentd.transport;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.service.Ids;

/**
 * One RFC 6455 server connection carrying JSON-RPC text messages (protocol §1,
 * §4). Enforces the 40 MiB message cap with close 1009, answers pings, and
 * reaps the peer when no pong arrives within the heartbeat timeout.
 */
final class WsConnection implements Connection {
    static final int NORMAL = 1000;
    static final int GOING_AWAY = 1001;
    static final int PROTOCOL_ERROR = 1002;
    static final int UNSUPPORTED_DATA = 1003;
    static final int INVALID_PAYLOAD = 1007;
    static final int MESSAGE_TOO_BIG = 1009;

    private static final Logger LOG = System.getLogger("intentd.ws");
    private static final int OP_CONTINUATION = 0x0;
    private static final int OP_TEXT = 0x1;
    private static final int OP_BINARY = 0x2;
    private static final int OP_CLOSE = 0x8;
    private static final int OP_PING = 0x9;
    private static final int OP_PONG = 0xA;

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private final Router router;
    private final Duration heartbeatInterval;
    private final Duration heartbeatTimeout;
    private final Object writeLock = new Object();
    private volatile long lastPongNanos = System.nanoTime();
    private volatile boolean closed;
    private volatile String clientId;
    private volatile String principalId;

    @Override
    public String principalId() {
        return principalId;
    }

    void bindPrincipal(String principalId) {
        this.principalId = principalId;
    }

    private volatile String bearerToken;

    @Override
    public String bearerToken() {
        return bearerToken;
    }

    void bindToken(String token) {
        this.bearerToken = token;
    }

    private final long connId = Router.nextConnectionId();
    private final String connectedAt = Ids.now();

    @Override
    public long connectionId() {
        return connId;
    }

    @Override
    public String transport() {
        return "wss";
    }

    @Override
    public String connectedAt() {
        return connectedAt;
    }

    /**
     * {@code /invite}: text frames go here instead of the router (null reply:
     * none).
     */
    private volatile Function<String, String> textHandler;

    void useTextHandler(Function<String, String> handler) {
        this.textHandler = handler;
    }

    private final List<Runnable> closeActions = new ArrayList<>();
    private boolean ended;

    WsConnection(Socket socket, InputStream in, OutputStream out,
                 Router router, Duration heartbeatInterval, Duration heartbeatTimeout) {
        this.socket = socket;
        this.in = in;
        this.out = out;
        this.router = router;
        this.heartbeatInterval = heartbeatInterval;
        this.heartbeatTimeout = heartbeatTimeout;
    }

    @Override
    public boolean isLocal() {
        return false;
    }

    @Override
    public String clientId() {
        return clientId;
    }

    @Override
    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    @Override
    public void send(String message) {
        sendText(message);
    }

    @Override
    public void sendUtf8(byte[] utf8) {
        sendFrame(OP_TEXT, utf8);
    }

    @Override
    public void onClose(Runnable action) {
        synchronized (closeActions) {
            if (!ended) {
                closeActions.add(action);
                return;
            }
        }
        action.run();
    }

    /** Runs the read loop until the connection ends. */
    void run() {
        Thread heartbeat = Thread.ofVirtual()
                .name("ws-heartbeat")
                .start(this::heartbeat);
        try {
            readLoop();
        } catch (EOFException e) {
            // Peer went away.
        } catch (IOException e) {
            if (!closed) {
                LOG.log(Level.DEBUG, "ws connection ended: " + e.getMessage());
            }
        } finally {
            heartbeat.interrupt();
            terminate();
        }
    }

    private void readLoop() throws IOException {
        var message = new ByteArrayOutputStream();
        boolean inMessage = false;
        while (!closed) {
            int b0 = readByte();
            int b1 = readByte();
            boolean fin = (b0 & 0x80) != 0;
            int opcode = b0 & 0x0F;
            if ((b0 & 0x70) != 0) {
                close(PROTOCOL_ERROR, "reserved bits set");
                return;
            }
            if ((b1 & 0x80) == 0) {
                close(PROTOCOL_ERROR, "client frames must be masked");
                return;
            }
            long length = b1 & 0x7F;
            if (length == 126) {
                length = (readByte() << 8) | readByte();
            } else if (length == 127) {
                length = 0;
                for (int i = 0; i < 8; i++) {
                    length = (length << 8) | readByte();
                }
                if (length < 0) {
                    close(PROTOCOL_ERROR, "invalid frame length");
                    return;
                }
            }
            boolean control = opcode >= 0x8;
            if (control && (!fin || length > 125)) {
                close(PROTOCOL_ERROR, "invalid control frame");
                return;
            }
            if (!control && message.size() + length > Router.MAX_MESSAGE_BYTES) {
                close(MESSAGE_TOO_BIG, "Message too big");
                return;
            }
            byte[] mask = in.readNBytes(4);
            if (mask.length < 4) {
                throw new EOFException();
            }
            byte[] payload = in.readNBytes((int) length);
            if (payload.length < length) {
                throw new EOFException();
            }
            for (int i = 0; i < payload.length; i++) {
                payload[i] ^= mask[i & 3];
            }

            switch (opcode) {
                case OP_TEXT, OP_CONTINUATION -> {
                    if ((opcode == OP_TEXT) == inMessage) {
                        close(PROTOCOL_ERROR, inMessage ? "expected continuation frame" : "unexpected continuation frame");
                        return;
                    }
                    inMessage = true;
                    message.write(payload);
                    if (fin) {
                        byte[] bytes = message.toByteArray();
                        message.reset();
                        inMessage = false;
                        String text;
                        try {
                            text = StandardCharsets.UTF_8
                                    .newDecoder()
                                    .onMalformedInput(CodingErrorAction.REPORT)
                                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                                    .decode(ByteBuffer.wrap(bytes))
                                    .toString();
                        } catch (CharacterCodingException e) {
                            close(INVALID_PAYLOAD, "invalid UTF-8");
                            return;
                        }
                        var handler = textHandler;
                        if (handler != null) {
                            Thread.ofVirtual().start(() -> {
                                String reply = handler.apply(text);
                                if (reply != null) {
                                    sendText(reply);
                                }
                            });
                        } else {
                            Thread.ofVirtual().start(() -> router.handleUtf8(text, this, this::sendUtf8));
                        }
                    }
                }
                case OP_BINARY -> {
                    close(UNSUPPORTED_DATA, "binary messages are not supported on /ws");
                    return;
                }
                case OP_CLOSE -> {
                    int code = payload.length >= 2 ? ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF) : NORMAL;
                    close(code, "");
                    return;
                }
                case OP_PING -> sendFrame(OP_PONG, payload);
                case OP_PONG -> lastPongNanos = System.nanoTime();
                default -> {
                    close(PROTOCOL_ERROR, "unknown opcode");
                    return;
                }
            }
        }
    }

    private int readByte() throws IOException {
        int b = in.read();
        if (b < 0) {
            throw new EOFException();
        }
        return b;
    }

    private void heartbeat() {
        try {
            while (!closed) {
                Thread.sleep(heartbeatInterval);
                if (closed) {
                    return;
                }
                if (System.nanoTime() - lastPongNanos > heartbeatTimeout.toNanos()) {
                    LOG.log(Level.INFO, "ws heartbeat timeout; terminating connection");
                    terminate();
                    return;
                }
                sendFrame(OP_PING, new byte[0]);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    void sendText(String text) {
        sendFrame(OP_TEXT, text.getBytes(StandardCharsets.UTF_8));
    }

    /** Sends a close frame (best effort) and ends the connection. */
    @Override
    public void close() {
        close(1000, "app session ended");
    }

    void close(int code, String reason) {
        if (closed) {
            return;
        }
        byte[] r = reason.getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[2 + Math.min(r.length, 123)];
        payload[0] = (byte) (code >> 8);
        payload[1] = (byte) code;
        System.arraycopy(r, 0, payload, 2, payload.length - 2);
        sendFrame(OP_CLOSE, payload);
        terminate();
    }

    private void terminate() {
        closed = true;
        try {
            socket.close();
        } catch (IOException ignored) {
            // Already closed.
        }
        List<Runnable> actions;
        synchronized (closeActions) {
            if (ended) {
                return;
            }
            ended = true;
            actions = List.copyOf(closeActions);
            closeActions.clear();
        }
        actions.forEach(Runnable::run);
    }

    private void sendFrame(int opcode, byte[] payload) {
        var header = new ByteArrayOutputStream(10);
        header.write(0x80 | opcode);
        int len = payload.length;
        if (len < 126) {
            header.write(len);
        } else if (len <= 0xFFFF) {
            header.write(126);
            header.write(len >>> 8);
            header.write(len);
        } else {
            header.write(127);
            for (int i = 7; i >= 0; i--) {
                header.write((int) ((long) len >>> (8 * i)));
            }
        }
        synchronized (writeLock) {
            if (socket.isClosed()) {
                return;
            }
            try {
                out.write(header.toByteArray());
                out.write(payload);
                out.flush();
            } catch (IOException e) {
                LOG.log(Level.DEBUG, "ws write failed: " + e.getMessage());
                terminate();
            }
        }
    }
}
