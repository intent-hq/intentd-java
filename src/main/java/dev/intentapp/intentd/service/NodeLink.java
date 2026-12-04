package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.LinkTraffic.Peer;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.Message;

/**
 * A bound executor link ({@code intent-node-link} {@code NodeLink}): JSON
 * frames as binary messages of at most 8 MiB, a heartbeat every 15 s, and a
 * link silent for 45 s is dead. Heartbeats are answered here; every other
 * frame goes to the handler on the reader thread.
 */
final class NodeLink {
    static final int MAX_FRAME_BYTES = 8 * 1024 * 1024;
    static final long HEARTBEAT_MS = Long.getLong("intentd.nodeLink.heartbeatMs", 15_000);
    static final long DEAD_AFTER_MS = Long.getLong("intentd.nodeLink.deadAfterMs", 45_000);

    private final NodeSocket socket;
    final int protocol;
    private volatile Consumer<Map<String, Object>> handler = f -> {};
    private volatile Runnable onClose = () -> {};
    private volatile boolean closed;
    private volatile LinkTraffic traffic;
    private volatile Peer peer;

    NodeLink(NodeSocket socket, int protocol) {
        this.socket = socket;
        this.protocol = protocol;
    }

    /**
     * Records this link's frames, against {@code peer}, while the owner's
     * capture is on.
     */
    void tap(LinkTraffic traffic, Peer peer) {
        this.peer = peer;
        this.traffic = traffic;
    }

    void onFrame(Consumer<Map<String, Object>> handler) {
        this.handler = handler;
    }

    void onClose(Runnable action) {
        this.onClose = action;
    }

    boolean isClosed() {
        return closed;
    }

    /** Starts the reader and the heartbeat. */
    void start() {
        Thread.ofVirtual()
                .name("node-link-read")
                .start(this::readLoop);
        Thread.ofVirtual()
                .name("node-link-heartbeat")
                .start(() -> {
                    long nonce = 0;
                    while (!closed) {
                        try {
                            Thread.sleep(HEARTBEAT_MS);
                        } catch (InterruptedException e) {
                            return;
                        }
                        var frame = new LinkedHashMap<String, Object>();
                        frame.put("type", "heartbeat");
                        frame.put("nonce", ++nonce);
                        if (!send(frame)) {
                            return;
                        }
                    }
                });
    }

    private void readLoop() {
        socket.readTimeout((int) DEAD_AFTER_MS);
        try {
            while (true) {
                Message m;
                try {
                    m = socket.read();
                } catch (SocketTimeoutException e) {
                    close(1001, "node-link-unavailable");
                    return;
                }
                if (m == null) {
                    return;
                }
                Map<String, Object> frame = decode(m.data());
                if (m.opcode() != NodeSocket.OP_BINARY || frame == null) {
                    close(1008, "node-link-protocol");
                    return;
                }
                var t = traffic;
                if (t != null) {
                    t.observe(peer, "in", frame, m.data().length);
                }
                Object type = frame.get("type");
                if ("heartbeat".equals(type)) {
                    var reply = new LinkedHashMap<String, Object>();
                    reply.put("type", "heartbeatReply");
                    reply.put("nonce", frame.get("nonce"));
                    send(reply);
                } else if (!"heartbeatReply".equals(type)) {
                    try {
                        handler.accept(frame);
                    } catch (RuntimeException e) {
                        close(1008, "node-link-protocol");
                        return;
                    }
                }
            }
        } catch (IOException e) {
            // Dropped.
        } finally {
            closed = true;
            socket.close(1001, "");
            onClose.run();
        }
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> decode(byte[] bytes) {
        if (bytes.length > MAX_FRAME_BYTES) {
            return null;
        }
        try {
            return Json.parse(new String(bytes, StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("type") instanceof String
                    ? (Map<String, Object>) m
                    : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    static byte[] encode(Map<String, Object> frame) {
        return Json.write(frame).getBytes(StandardCharsets.UTF_8);
    }

    /** Sends a frame; false once the link is closed. */
    boolean send(Map<String, Object> frame) {
        if (closed) {
            return false;
        }
        byte[] bytes = encode(frame);
        if (bytes.length > MAX_FRAME_BYTES) {
            return false;
        }
        try {
            socket.sendBinary(bytes);
            var t = traffic;
            if (t != null) {
                t.observe(peer, "out", frame, bytes.length);
            }
            return true;
        } catch (IOException e) {
            close(1001, "");
            return false;
        }
    }

    void close(int code, String reason) {
        closed = true;
        socket.close(code, reason);
    }
}
