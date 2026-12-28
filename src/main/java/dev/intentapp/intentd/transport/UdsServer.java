package dev.intentapp.intentd.transport;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Ids;

/**
 * Unix-domain socket transport with newline-delimited JSON-RPC framing
 * (protocol §1.1). Each connection gets a virtual thread; requests on one
 * connection are pipelined on further virtual threads and responses are written
 * whole under a per-connection lock.
 */
public final class UdsServer implements AutoCloseable {
    private static final Logger LOG = System.getLogger("intentd.uds");

    private final Path socketPath;
    private final Router router;
    private final Set<SocketChannel> clients = ConcurrentHashMap.newKeySet();
    private ServerSocketChannel server;
    private volatile boolean closed;
    private volatile MediaEndpoint mediaEndpoint;

    /**
     * Native HTTP {@code Range} binary media endpoint over UDS (first-byte
     * {@code GET}/{@code HEAD} dispatch; protocol §1.1, §1.5; intentd #4763).
     */
    public interface MediaEndpoint {
        void serveUds(InputStream in, OutputStream out, Runnable closer) throws IOException;
    }

    public void useMediaEndpoint(MediaEndpoint endpoint) {
        this.mediaEndpoint = endpoint;
    }

    public UdsServer(Path socketPath, Router router) {
        this.socketPath = socketPath;
        this.router = router;
    }

    public int clientCount() {
        return clients.size();
    }

    public void start() throws IOException {
        Files.createDirectories(socketPath.toAbsolutePath()
                .getParent());
        if (Files.exists(socketPath)) {
            if (isLive(socketPath)) {
                throw new IOException("another daemon is listening on " + socketPath);
            }
            Files.delete(socketPath);
        }
        server = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
        server.bind(UnixDomainSocketAddress.of(socketPath));
        try {
            Files.setPosixFilePermissions(socketPath, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem: rely on the data directory's permissions.
        }
        Thread.ofVirtual()
                .name("uds-accept")
                .start(this::acceptLoop);
    }

    private static boolean isLive(Path path) {
        try (var probe = SocketChannel.open(UnixDomainSocketAddress.of(path))) {
            return probe.isConnected();
        } catch (IOException e) {
            return false;
        }
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                SocketChannel channel = server.accept();
                clients.add(channel);
                Thread.ofVirtual()
                        .name("uds-conn")
                        .start(() -> serve(channel));
            } catch (IOException e) {
                if (!closed) {
                    LOG.log(Level.WARNING, "accept failed: " + e.getMessage());
                }
            }
        }
    }

    private void serve(SocketChannel channel) {
        LocalConnection connection = null;
        try (channel;
             InputStream in = new BufferedInputStream(Channels.newInputStream(channel), 64 * 1024);
             OutputStream out = Channels.newOutputStream(channel)) {
            var media = mediaEndpoint;
            if (media != null) {
                in.mark(1);
                int first = in.read();
                if (first < 0) {
                    return;
                }
                in.reset();
                if (first == 'G' || first == 'H') {
                    media.serveUds(in, out, () -> {
                        try {
                            channel.close();
                        } catch (IOException ignored) {
                            // Already closed.
                        }
                    });
                    return;
                }
            }
            Object writeLock = new Object();
            connection = new LocalConnection(out, writeLock);
            var conn = connection;
            while (true) {
                String line;
                try {
                    line = readLine(in);
                } catch (MessageTooLargeException e) {
                    String error = Router.error(null, new RpcException(RpcException.INVALID_REQUEST, "Invalid Request: message exceeds " + Router.MAX_MESSAGE_BYTES + " bytes", null));
                    write(out, writeLock, error);
                    return;
                }
                if (line == null) {
                    return;
                }
                if (line.isBlank()) {
                    continue;
                }
                Thread.ofVirtual().start(() -> router.handleUtf8(line, conn, response -> writeUtf8(out, writeLock, response)));
            }
        } catch (IOException e) {
            if (!closed) {
                LOG.log(Level.DEBUG, "connection ended: " + e.getMessage());
            }
        } finally {
            clients.remove(channel);
            if (connection != null) {
                connection.closed();
            }
        }
    }

    private static void write(OutputStream out, Object lock, String message) {
        writeUtf8(out, lock, message.getBytes(StandardCharsets.UTF_8));
    }

    private static void writeUtf8(OutputStream out, Object lock, byte[] utf8) {
        synchronized (lock) {
            try {
                out.write(utf8);
                out.write('\n');
                out.flush();
            } catch (IOException e) {
                LOG.log(Level.DEBUG, "write failed: " + e.getMessage());
            }
        }
    }

    private static final class MessageTooLargeException extends IOException {}

    /** Reads one {@code \n}-terminated UTF-8 line, or {@code null} at a clean EOF. */
    private static String readLine(InputStream in) throws IOException {
        var buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                return buf.toString(StandardCharsets.UTF_8);
            }
            if (buf.size() >= Router.MAX_MESSAGE_BYTES) {
                throw new MessageTooLargeException();
            }
            buf.write(b);
        }
        return buf.size() == 0 ? null : buf.toString(StandardCharsets.UTF_8);
    }

    private static final class LocalConnection implements Connection {
        private final OutputStream out;
        private final Object writeLock;
        private final List<Runnable> closeActions = new ArrayList<>();
        private boolean ended;
        private volatile String clientId;
        private final long connId = Router.nextConnectionId();
        private final String connectedAt = Ids.now();

        @Override
        public long connectionId() {
            return connId;
        }

        @Override
        public String transport() {
            return "uds";
        }

        @Override
        public String connectedAt() {
            return connectedAt;
        }

        LocalConnection(OutputStream out, Object writeLock) {
            this.out = out;
            this.writeLock = writeLock;
        }

        @Override
        public boolean isLocal() {
            return true;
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
            write(out, writeLock, message);
        }

        @Override
        public void sendUtf8(byte[] utf8) {
            writeUtf8(out, writeLock, utf8);
        }

        @Override
        public void close() {
            try {
                out.close();
            } catch (IOException e) {
                // already closed
            }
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

        void closed() {
            List<Runnable> actions;
            synchronized (closeActions) {
                ended = true;
                actions = List.copyOf(closeActions);
                closeActions.clear();
            }
            actions.forEach(Runnable::run);
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        if (server != null) {
            server.close();
        }
        for (SocketChannel c : clients) {
            try {
                c.close();
            } catch (IOException ignored) {
                // Already closing.
            }
        }
        Files.deleteIfExists(socketPath);
    }
}
