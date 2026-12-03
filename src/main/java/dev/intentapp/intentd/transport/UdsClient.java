package dev.intentapp.intentd.transport;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * One-shot JSON-RPC client over the daemon socket, used by {@code intentd-java
 * call}.
 */
public final class UdsClient {
    private UdsClient() {}

    @SuppressWarnings("unchecked")
    public static Map<String, Object> call(Path socket, String method, Map<String, Object> params) throws IOException {
        try (SocketChannel channel = SocketChannel.open(StandardProtocolFamily.UNIX)) {
            channel.connect(UnixDomainSocketAddress.of(socket));
            OutputStream out = Channels.newOutputStream(channel);
            var reader = new BufferedReader(new InputStreamReader(Channels.newInputStream(channel), StandardCharsets.UTF_8));
            var request = new LinkedHashMap<String, Object>();
            request.put("jsonrpc", "2.0");
            request.put("id", 1L);
            request.put("method", method);
            request.put("params", params);
            out.write((Json.write(request) + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            String line = reader.readLine();
            if (line == null) {
                throw new IOException("daemon closed the connection without a response");
            }
            return (Map<String, Object>) Json.parse(line);
        }
    }
}
