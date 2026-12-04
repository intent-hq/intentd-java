package dev.intentapp.intentd.transport;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ProcessBuilder.Redirect;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

/**
 * One WebSocket of the daemon-to-daemon executor link ({@code /node/link},
 * {@code /node/claim}): binary or text messages up to a size limit, either
 * role. The backend side dials with a pinned certificate
 * ({@link #dial}): the server certificate's SHA-256 must equal the stored
 * fingerprint and be within its validity, and no CA or host name is
 * checked; the pin is checked before any HTTP byte (and so the token) is
 * written.
 */
public final class NodeSocket implements AutoCloseable {
    public static final int OP_TEXT = 0x1;
    public static final int OP_BINARY = 0x2;
    private static final int OP_CLOSE = 0x8;
    private static final int OP_PING = 0x9;
    private static final int OP_PONG = 0xA;
    private static final String GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    /** A received data message. */
    public record Message(int opcode, byte[] data) {
        public String text() {
            return new String(data, StandardCharsets.UTF_8);
        }
    }

    /** A dial failure: an executor link code, or the upgrade's HTTP status. */
    public static final class DialException extends IOException {
        public final String code;
        public final int status;

        DialException(String code, int status, String message) {
            super(message);
            this.code = code;
            this.status = status;
        }
    }

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private final boolean client;
    private final int maxMessage;
    private final SecureRandom random = new SecureRandom();
    private volatile boolean closed;
    private volatile int closeCode = -1;
    private volatile String closeReason = "";
    private volatile long lastPongNanos = System.nanoTime();

    public NodeSocket(Socket socket, InputStream in, OutputStream out,
                      boolean client, int maxMessage) {
        this.socket = socket;
        this.in = in;
        this.out = out;
        this.client = client;
        this.maxMessage = maxMessage;
    }

    public int closeCode() {
        return closeCode;
    }

    public String closeReason() {
        return closeReason;
    }

    /** {@link System#nanoTime()} of the last pong (or of creation). */
    public long lastPongNanos() {
        return lastPongNanos;
    }

    public boolean isClosed() {
        return closed;
    }

    /** Sets the read timeout (0: none). */
    public void readTimeout(int millis) {
        try {
            socket.setSoTimeout(millis);
        } catch (IOException ignored) {
            // A closed socket fails the next read.
        }
    }

    /**
     * The next data message, or null once the peer closed (see {@link
     * #closeCode()}). Pings are answered here.
     */
    public Message read() throws IOException {
        ByteArrayOutputStream message = null;
        int messageOp = 0;
        while (true) {
            int b0 = in.read();
            if (b0 < 0) {
                closed = true;
                return null;
            }
            int b1 = readByte();
            boolean fin = (b0 & 0x80) != 0;
            int opcode = b0 & 0x0F;
            boolean masked = (b1 & 0x80) != 0;
            long len = b1 & 0x7F;
            if (len == 126) {
                len = (readByte() << 8) | readByte();
            } else if (len == 127) {
                len = 0;
                for (int i = 0; i < 8; i++) {
                    len = (len << 8) | readByte();
                }
            }
            if (len > maxMessage || len < 0) {
                close(1009, "frame too large");
                throw new IOException("node-link-frame-too-large");
            }
            byte[] mask = masked ? in.readNBytes(4) : null;
            byte[] payload = in.readNBytes((int) len);
            if (payload.length != len) {
                throw new EOFException();
            }
            if (mask != null) {
                for (int i = 0; i < payload.length; i++) {
                    payload[i] ^= mask[i & 3];
                }
            }
            switch (opcode) {
                case OP_PING -> send(OP_PONG, payload);
                case OP_PONG -> lastPongNanos = System.nanoTime();
                case OP_CLOSE -> {
                    closeCode = payload.length >= 2 ? ((payload[0] & 0xFF) << 8) | (payload[1] & 0xFF) : 1005;
                    closeReason = payload.length > 2 ? new String(payload, 2, payload.length - 2, StandardCharsets.UTF_8) : "";
                    if (!closed) {
                        try {
                            send(OP_CLOSE,
                                    payload.length >= 2 ? Arrays.copyOf(payload, 2) : new byte[0]);
                        } catch (IOException ignored) {
                            // The peer may be gone.
                        }
                    }
                    closed = true;
                    socket.close();
                    return null;
                }
                case OP_TEXT, OP_BINARY, 0 -> {
                    if (opcode != 0) {
                        message = new ByteArrayOutputStream();
                        messageOp = opcode;
                    }
                    if (message == null) {
                        throw new IOException("node-link-protocol");
                    }
                    if (message.size() + payload.length > maxMessage) {
                        close(1009, "message too large");
                        throw new IOException("node-link-frame-too-large");
                    }
                    message.write(payload);
                    if (fin) {
                        return new Message(messageOp, message.toByteArray());
                    }
                }
                default -> {
                    close(1002, "unknown opcode");
                    throw new IOException("node-link-protocol");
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

    public void sendBinary(byte[] data) throws IOException {
        send(OP_BINARY, data);
    }

    public void sendText(String text) throws IOException {
        send(OP_TEXT, text.getBytes(StandardCharsets.UTF_8));
    }

    public void ping() throws IOException {
        send(OP_PING, new byte[0]);
    }

    private synchronized void send(int opcode, byte[] payload) throws IOException {
        if (closed && opcode != OP_CLOSE) {
            throw new IOException("node-link-closed");
        }
        var header = new ByteArrayOutputStream(14);
        header.write(0x80 | opcode);
        int maskBit = client ? 0x80 : 0;
        if (payload.length < 126) {
            header.write(maskBit | payload.length);
        } else if (payload.length < 65536) {
            header.write(maskBit | 126);
            header.write(payload.length >>> 8);
            header.write(payload.length & 0xFF);
        } else {
            header.write(maskBit | 127);
            long len = payload.length;
            for (int i = 7; i >= 0; i--) {
                header.write((int) (len >>> (8 * i)) & 0xFF);
            }
        }
        byte[] body = payload;
        if (client) {
            byte[] mask = new byte[4];
            random.nextBytes(mask);
            header.write(mask);
            body = payload.clone();
            for (int i = 0; i < body.length; i++) {
                body[i] ^= mask[i & 3];
            }
        }
        out.write(header.toByteArray());
        out.write(body);
        out.flush();
    }

    /**
     * Sends a close frame with {@code code} and {@code reason}, then closes the
     * socket.
     */
    public void close(int code, String reason) {
        if (closed) {
            return;
        }
        byte[] r = reason.getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[2 + Math.min(r.length, 123)];
        payload[0] = (byte) (code >>> 8);
        payload[1] = (byte) code;
        System.arraycopy(r, 0, payload, 2, payload.length - 2);
        try {
            send(OP_CLOSE, payload);
        } catch (IOException ignored) {
            // Best effort.
        }
        closed = true;
        try {
            socket.close();
        } catch (IOException ignored) {
            // Already closed.
        }
    }

    @Override
    public void close() {
        close(1000, "");
    }

    // ---- dialing --------------------------------------------------------------------------------

    /**
     * The certificate pin: 32 bytes from hex with optional colons, or null when
     * malformed.
     */
    public static byte[] parsePin(String text) {
        if (text == null) {
            return null;
        }
        String hex = text.replace(":", "");
        if (hex.length() != 64) {
            return null;
        }
        try {
            return HexFormat.of().parseHex(hex);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * Dials {@code wss://host:port<path>} with the pinned certificate and the
     * WebSocket upgrade. {@code bearer} (when not null) goes in the
     * {@code Authorization} header. Failures: {@code node-link-unavailable},
     * {@code node-link-certificate-mismatch}, and the upgrade status ({@code
     * status}: 401, 404, 409, ...).
     */
    public static NodeSocket dial(
            String host,
            int port,
            byte[] pin,
            String path,
            String bearer,
            Map<String, String> headers,
            int timeoutMs,
            int maxMessage)
            throws DialException {
        Socket raw = new Socket();
        try {
            raw.connect(new InetSocketAddress(host, port), timeoutMs);
        } catch (IOException | RuntimeException e) {
            close(raw);
            throw new DialException("node-link-unavailable", 0, "unreachable");
        }
        return over(raw, host, port, pin, path, bearer,
                headers, timeoutMs, maxMessage);
    }

    /**
     * The tailcat route ({@code DialStream::tailcat}): the TCP hop is replaced
     * by a tailcat pipe client ({@code tailcat <address> <port>}); the pin and
     * the upgrade are unchanged. The pipe is bridged to a loopback socket so
     * TLS runs over it; the child dies with the link.
     */
    public static NodeSocket dialTailcat(
            Path bin,
            String address,
            int port,
            byte[] pin,
            String path,
            String bearer,
            Map<String, String> headers,
            int timeoutMs,
            int maxMessage)
            throws DialException {
        if (address == null || address.isEmpty() || address.startsWith("-")) {
            throw new DialException("node-link-config", 0, "tailcat address is invalid");
        }
        Process child;
        try {
            child = new ProcessBuilder(bin.toString(), address, Integer.toString(port))
                    .redirectError(Redirect.DISCARD)
                    .start();
        } catch (IOException e) {
            throw new DialException("node-link-unavailable", 0, "tailcat could not start");
        }
        Socket client = new Socket();
        try (var bridge = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            client.connect(bridge.getLocalSocketAddress(), timeoutMs);
            bridge.setSoTimeout(timeoutMs);
            Socket inner = bridge.accept();
            Runnable end = () -> {
                child.destroyForcibly();
                close(inner);
            };
            Thread.ofVirtual()
                    .name("tailcat-up")
                    .start(() -> {
                        pump(inner, child.getOutputStream(), end);
                    });
            Thread.ofVirtual()
                    .name("tailcat-down")
                    .start(() -> {
                        try {
                            pumpFlushing(child.getInputStream(), inner.getOutputStream());
                        } catch (IOException ignored) {
                            // The link or the child ended.
                        }
                        end.run();
                    });
        } catch (IOException e) {
            child.destroyForcibly();
            close(client);
            throw new DialException("node-link-unavailable", 0, "tailcat bridge failed");
        }
        return over(client, "127.0.0.1", port, pin, path, bearer,
                headers, timeoutMs, maxMessage);
    }

    private static void pump(Socket from, OutputStream to, Runnable end) {
        try {
            pumpFlushing(from.getInputStream(), to);
        } catch (IOException ignored) {
            // The link or the child ended.
        }
        end.run();
    }

    /**
     * Copies until end of stream, flushing after every read (the child's stdin
     * is buffered).
     */
    private static void pumpFlushing(InputStream in, OutputStream out) throws IOException {
        byte[] buf = new byte[16 * 1024];
        int n;
        while ((n = in.read(buf)) >= 0) {
            out.write(buf, 0, n);
            out.flush();
        }
    }

    /** TLS with the pin, then the WebSocket upgrade, over a connected socket. */
    private static NodeSocket over(
            Socket raw,
            String host,
            int port,
            byte[] pin,
            String path,
            String bearer,
            Map<String, String> headers,
            int timeoutMs,
            int maxMessage)
            throws DialException {
        boolean[] mismatch = new boolean[1];
        try {
            raw.setSoTimeout(timeoutMs);
            raw.setTcpNoDelay(true);
            var ctx = SSLContext.getInstance("TLS");
            ctx.init(null, new TrustManager[] {new PinTrust(pin, mismatch)}, new SecureRandom());
            var ssl = (SSLSocket) ctx.getSocketFactory().createSocket(raw, host, port, true);
            ssl.startHandshake();
            InputStream in = new BufferedInputStream(ssl.getInputStream(), 64 * 1024);
            OutputStream out = ssl.getOutputStream();
            byte[] keyBytes = new byte[16];
            new SecureRandom().nextBytes(keyBytes);
            String key = Base64.getEncoder().encodeToString(keyBytes);
            String authority = host.contains(":") ? "[" + host + "]:" + port : host + ":" + port;
            var req = new StringBuilder("GET ")
                    .append(path)
                    .append(" HTTP/1.1\r\nHost: ")
                    .append(authority)
                    .append("\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: ")
                    .append(key)
                    .append("\r\n");
            if (bearer != null) {
                req.append("Authorization: Bearer ")
                   .append(bearer)
                   .append("\r\n");
            }
            for (var h : headers.entrySet()) {
                req.append(h.getKey())
                   .append(": ")
                   .append(h.getValue())
                   .append("\r\n");
            }
            req.append("\r\n");
            out.write(req.toString().getBytes(StandardCharsets.US_ASCII));
            out.flush();
            String status = line(in);
            var resp = new LinkedHashMap<String, String>();
            for (String l = line(in);
                 !l.isEmpty();
                 l = line(in)) {
                int colon = l.indexOf(':');
                if (colon > 0) {
                    resp.put(
                            l.substring(0, colon)
                             .strip()
                             .toLowerCase(Locale.ROOT),
                            l.substring(colon + 1).strip());
                }
            }
            String[] parts = status.split(" ");
            int code = parts.length > 1 ? Integer.parseInt(parts[1]) : 0;
            if (code != 101) {
                ssl.close();
                throw new DialException(code == 401
                        ? "node-link-unauthorized"
                        : code == 409 ? "node-link-stale" : "node-link-protocol",
                        code, "upgrade answered " + code);
            }
            String expect = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                    .digest((key + GUID).getBytes(StandardCharsets.US_ASCII)));
            if (!expect.equals(resp.get("sec-websocket-accept"))) {
                ssl.close();
                throw new DialException("node-link-protocol", 101, "bad accept");
            }
            ssl.setSoTimeout(0);
            return new NodeSocket(ssl, in, out, true, maxMessage);
        } catch (DialException e) {
            throw e;
        } catch (SSLHandshakeException e) {
            close(raw);
            if (mismatch[0]) {
                throw new DialException("node-link-certificate-mismatch", 0, "the node's certificate does not match the configured pin");
            }
            throw new DialException("node-link-unavailable", 0, "tls failed");
        } catch (IOException | GeneralSecurityException | NumberFormatException e) {
            close(raw);
            if (mismatch[0]) {
                throw new DialException("node-link-certificate-mismatch", 0, "the node's certificate does not match the configured pin");
            }
            throw new DialException("node-link-unavailable", 0, "unreachable");
        }
    }

    private static void close(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // Already closed.
        }
    }

    private static String line(InputStream in) throws IOException {
        var b = new ByteArrayOutputStream();
        int c;
        while ((c = in.read()) >= 0 && c != '\n') {
            if (b.size() > 8192) {
                throw new IOException("header too long");
            }
            if (c != '\r') {
                b.write(c);
            }
        }
        if (c < 0 && b.size() == 0) {
            throw new EOFException();
        }
        return b.toString(StandardCharsets.ISO_8859_1);
    }

    /**
     * Trusts exactly the certificate whose SHA-256 is the pin, within its
     * validity.
     */
    private record PinTrust(byte[] pin, boolean[] mismatch) implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            throw new CertificateException("no client certificates");
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) throws CertificateException {
            try {
                byte[] digest = MessageDigest.getInstance("SHA-256").digest(chain[0].getEncoded());
                if (!MessageDigest.isEqual(digest, pin)) {
                    mismatch[0] = true;
                    throw new CertificateException("node-link-certificate-mismatch");
                }
                chain[0].checkValidity();
            } catch (GeneralSecurityException e) {
                mismatch[0] = true;
                throw new CertificateException("node-link-certificate-mismatch");
            }
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
