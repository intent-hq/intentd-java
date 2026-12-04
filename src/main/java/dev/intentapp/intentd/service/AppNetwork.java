package dev.intentapp.intentd.service;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.IDN;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;
import java.util.zip.ZipException;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppScopes.Network;
import dev.intentapp.intentd.service.AppScopes.Scopes;

/**
 * {@code app.network.fetch} ({@code app_ops/network.rs}): the request checks,
 * the origin / method scope, secret header templates bound by origin, the
 * private-network block (every resolved address checked, then the
 * connection pinned to a checked one), manual redirects (at most 5, the
 * method and body rules, credentials dropped across origins) and a capped,
 * decoded body. The HTTP/1.1 client is this port's own (one connection per
 * request, {@code Connection: close}); reqwest's error texts and URL
 * normalization are approximated.
 */
final class AppNetwork {
    static final int MAX_BODY_BYTES = 16 * 1024 * 1024;
    static final int MAX_URL_CHARS = 8192;
    static final int MAX_HEADERS = 64;
    static final int MAX_HEADER_BYTES = 32 * 1024;
    static final int MAX_SECRET_HEADERS = 16;
    static final int MAX_REDIRECTS = 5;
    static final long DEFAULT_TIMEOUT_MS = 30_000;
    static final List<String> FORBIDDEN_HEADERS = List.of("host", "content-length", "connection", "keep-alive", "transfer-encoding", "te",
            "upgrade", "trailer");

    private AppNetwork() {}

    // ---- errors ----------------------------------------------------------------------------

    static RpcException networkError(String detail) {
        return AppLibrary.serviceError("network-error", "network error: " + detail, Map.of("detail", detail));
    }

    static RpcException privateBlocked(InetAddress addr) {
        String a = showAddr(addr);
        return AppBundle.appError("private-network-blocked", "the address " + a + " is on a blocked network",
                Map.of("address", a));
    }

    static String showAddr(InetAddress a) {
        if (a instanceof Inet6Address v6) {
            byte[] b = v6.getAddress();
            int[] pieces = new int[8];
            for (int i = 0; i < 8; i++) {
                pieces[i] = ((b[2 * i] & 0xff) << 8) | (b[2 * i + 1] & 0xff);
            }
            return rustIpv6(pieces);
        }
        return a.getHostAddress();
    }

    /** Rust's {@code Ipv6Addr} display (an IPv4-mapped address in dotted form). */
    static String rustIpv6(int[] p) {
        boolean zero5 = p[0] == 0
                && p[1] == 0
                && p[2] == 0
                && p[3] == 0
                && p[4] == 0;
        if (zero5 && p[5] == 0xffff) {
            return "::ffff:"
                    + (p[6] >> 8)
                    + "."
                    + (p[6] & 0xff)
                    + "."
                    + (p[7] >> 8)
                    + "."
                    + (p[7] & 0xff);
        }
        return AppScopes.serializeIpv6(p);
    }

    // ---- addresses -------------------------------------------------------------------------

    static boolean isBlockedV4(byte[] o) {
        int a = o[0] & 0xff;
        int b = o[1] & 0xff;
        boolean multicast = a >= 224 && a <= 239;
        boolean broadcast = a == 255
                && b == 255
                && (o[2] & 0xff) == 255
                && (o[3] & 0xff) == 255;
        return a == 0
                || a == 10
                || a == 127
                || (a == 100 && (b & 0xc0) == 64)
                || (a == 169 && b == 254)
                || (a == 172 && (b & 0xf0) == 16)
                || (a == 192 && b == 168)
                || multicast
                || broadcast;
    }

    /** {@code is_blocked_ip}. */
    static boolean isBlockedIp(InetAddress ip) {
        if (ip instanceof Inet4Address) {
            return isBlockedV4(ip.getAddress());
        }
        byte[] o = ip.getAddress();
        int[] seg = new int[8];
        for (int i = 0; i < 8; i++) {
            seg[i] = ((o[2 * i] & 0xff) << 8) | (o[2 * i + 1] & 0xff);
        }
        byte[] v4 = {o[12], o[13], o[14], o[15]};
        boolean zero5 = seg[0] == 0
                && seg[1] == 0
                && seg[2] == 0
                && seg[3] == 0
                && seg[4] == 0;
        boolean unspecified = zero5
                && seg[5] == 0
                && seg[6] == 0
                && seg[7] == 0;
        boolean loopback = zero5
                && seg[5] == 0
                && seg[6] == 0
                && seg[7] == 1;
        if (zero5 && seg[5] == 0xffff) {
            return isBlockedV4(v4);
        }
        if (zero5
                && seg[5] == 0
                && !unspecified
                && !loopback) {
            return isBlockedV4(v4);
        }
        if (seg[0] == 0x64
                && seg[1] == 0xff9b
                && seg[2] == 0
                && seg[3] == 0
                && seg[4] == 0
                && seg[5] == 0) {
            return isBlockedV4(v4);
        }
        if (seg[0] == 0x64 && seg[1] == 0xff9b && seg[2] == 1) {
            return true;
        }
        if (seg[0] == 0x2002) {
            return isBlockedV4(new byte[] {o[2], o[3], o[4], o[5]});
        }
        return loopback
                || unspecified
                || (seg[0] & 0xfe00) == 0xfc00
                || (seg[0] & 0xffc0) == 0xfe80
                || (seg[0] & 0xffc0) == 0xfec0
                || (seg[0] & 0xff00) == 0xff00;
    }

    // ---- syntax ----------------------------------------------------------------------------

    static boolean isToken(String name) {
        return !name.isEmpty() && name.chars().allMatch(b -> b < 0x80 && (Character.isLetterOrDigit(b) || "!#$%&'*+-.^_`|~".indexOf(b) >= 0));
    }

    static boolean forbiddenHeader(String lower) {
        return FORBIDDEN_HEADERS.contains(lower) || lower.startsWith("proxy-");
    }

    static boolean cleanValue(String v) {
        return v.indexOf('\r') < 0 && v.indexOf('\n') < 0 && v.indexOf('\0') < 0;
    }

    /**
     * A parsed absolute http(s) URL, normalized like the WHATWG parser for
     * common inputs.
     */
    record Url(
            String scheme,
            String host,
            int port,
            String path,
            String query,
            String fragment,
            boolean ipLiteral) {
        int effectivePort() {
            return port >= 0
                    ? port
                    : scheme.equals("https") ? 443 : 80;
        }

        String hostForUri() {
            return host;
        }

        String origin() {
            return scheme
                    + "://"
                    + host
                    + (port >= 0 ? ":" + port : "");
        }

        String target() {
            return path + (query == null ? "" : "?" + query);
        }

        String asString() {
            return origin()
                    + path
                    + (query == null ? "" : "?" + query)
                    + (fragment == null ? "" : "#" + fragment);
        }

        URI uri() {
            return URI.create(asString());
        }
    }

    private static final String PATH_ENCODE = " \"<>`{}|^\\";

    /**
     * Percent-encode what the WHATWG parser would encode before java.net.URI
     * sees it.
     */
    private static String preEncode(String raw) {
        var sb = new StringBuilder();
        for (byte b : raw.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if (c >= 0x80 || c < 0x20 || PATH_ENCODE.indexOf(c) >= 0) {
                sb.append('%').append(String.format("%02X", c));
            } else {
                sb.append((char) c);
            }
        }
        return sb.toString();
    }

    static Url parseUrlLoose(String raw) {
        String t = raw.strip()
                      .replace("\t", "")
                      .replace("\n", "")
                      .replace("\r", "");
        int sep = t.indexOf("://");
        if (sep <= 0) {
            return null;
        }
        String scheme = t.substring(0, sep).toLowerCase(Locale.ROOT);
        String rest = t.substring(sep + 3);
        int end = rest.length();
        for (char c : new char[] {'/', '?', '#'}) {
            int i = rest.indexOf(c);
            if (i >= 0 && i < end) {
                end = i;
            }
        }
        String authority = rest.substring(0, end);
        String tail = rest.substring(end);
        URI u;
        try {
            u = new URI(scheme + "://" + authority + preEncode(tail));
        } catch (URISyntaxException e) {
            return null;
        }
        if (u.getRawUserInfo() != null) {
            return new Url(scheme, "@", -1, "/", null, null,
                    false);
        }
        String host = u.getHost();
        if (host == null || host.isEmpty()) {
            return null;
        }
        boolean ip = host.startsWith("[") || AppScopes.parseIpv4(host) != null;
        if (host.startsWith("[")) {
            int[] pieces = AppScopes.parseIpv6(host.substring(1, host.length() - 1));
            if (pieces == null) {
                return null;
            }
            host = "[" + AppScopes.serializeIpv6(pieces) + "]";
        } else {
            try {
                host = IDN.toASCII(host, IDN.ALLOW_UNASSIGNED).toLowerCase(Locale.ROOT);
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        int port = u.getPort();
        if ((scheme.equals("https") && port == 443)
                || (scheme.equals("http") && port == 80)) {
            port = -1;
        }
        String path = u.getRawPath() == null || u.getRawPath().isEmpty()
                ? "/"
                : u.getRawPath();
        return new Url(scheme, host, port, path, u.getRawQuery(),
                u.getRawFragment(), ip);
    }

    /** {@code parse_url}. */
    static Url parseUrl(String raw) {
        if (raw.codePointCount(0, raw.length()) > MAX_URL_CHARS) {
            throw AppLibrary.invalidParams("url must be at most 8192 chars");
        }
        Url url = parseUrlLoose(raw);
        if (url == null) {
            throw AppLibrary.invalidParams("url must be an absolute URL");
        }
        if (!url.scheme().equals("http") && !url.scheme().equals("https")) {
            throw AppLibrary.invalidParams("url must be an absolute http or https URL");
        }
        if (url.host().equals("@")) {
            throw AppLibrary.invalidParams("url must not have userinfo");
        }
        return url;
    }

    record Request(
            Url url,
            String method,
            List<String[]> headers,
            List<String[]> secretHeaders,
            byte[] body,
            long timeoutMs,
            int maxResponseBytes) {}

    /** {@code parse_request}. */
    static Request parse(Params p) {
        Object rawUrl = p.raw().get("url");
        if (rawUrl == null) {
            throw AppLibrary.invalidParams("url is required");
        }
        if (!(rawUrl instanceof String raw)) {
            throw AppLibrary.invalidParams("url must be a string");
        }
        Url url = parseUrl(raw);
        Object rm = p.raw().get("method");
        String method;
        if (rm == null) {
            method = "GET";
        } else if (rm instanceof String m && isToken(m)) {
            method = m;
        } else {
            throw AppLibrary.invalidParams("method must be an HTTP method");
        }
        var headers = new ArrayList<String[]>();
        Object rh = p.raw().get("headers");
        if (rh != null) {
            if (!(rh instanceof Map<?, ?> h)) {
                throw AppLibrary.invalidParams("headers must be an object");
            }
            if (h.size() > MAX_HEADERS) {
                throw AppLibrary.invalidParams("headers has more than 64 entries");
            }
            int total = 0;
            for (var e : h.entrySet()) {
                String k = (String) e.getKey();
                if (!(e.getValue() instanceof String v)) {
                    throw AppLibrary.invalidParams("header values must be strings");
                }
                String lower = k.toLowerCase(Locale.ROOT);
                if (!isToken(k) || !cleanValue(v)) {
                    throw AppLibrary.invalidParams("header " + Toml.rustDebug(k) + " is malformed");
                }
                if (forbiddenHeader(lower)) {
                    throw AppLibrary.invalidParams("header " + Toml.rustDebug(k) + " is not allowed");
                }
                total += k.getBytes(StandardCharsets.UTF_8).length + v.getBytes(StandardCharsets.UTF_8).length;
                headers.add(new String[] {lower, v});
            }
            if (total > MAX_HEADER_BYTES) {
                throw AppLibrary.invalidParams("headers are larger than 32 KiB");
            }
        }
        var secretHeaders = new ArrayList<String[]>();
        Object rs = p.raw().get("secretHeaders");
        if (rs != null) {
            if (!(rs instanceof Map<?, ?> h)) {
                throw AppLibrary.invalidParams("secretHeaders must be an object");
            }
            if (h.size() > MAX_SECRET_HEADERS) {
                throw AppLibrary.invalidParams("secretHeaders has more than 16 entries");
            }
            for (var e : h.entrySet()) {
                String k = (String) e.getKey();
                if (!(e.getValue() instanceof String v)) {
                    throw AppLibrary.invalidParams("secretHeaders values must be strings");
                }
                String lower = k.toLowerCase(Locale.ROOT);
                if (!isToken(k) || !cleanValue(v) || forbiddenHeader(lower)) {
                    throw AppLibrary.invalidParams("secret header " + Toml.rustDebug(k) + " is not allowed");
                }
                if (headers.stream().anyMatch(x -> x[0].equals(lower))) {
                    throw AppLibrary.invalidParams("header " + Toml.rustDebug(k) + " is in both headers and secretHeaders");
                }
                secretHeaders.add(new String[] {lower, v});
            }
        }
        Object bt = p.raw().get("bodyText");
        Object bb = p.raw().get("bodyBase64");
        byte[] body;
        if (bt != null && bb != null) {
            throw AppLibrary.invalidParams("give bodyText or bodyBase64, not both");
        } else if (bt instanceof String t) {
            body = t.getBytes(StandardCharsets.UTF_8);
        } else if (bb instanceof String b) {
            try {
                body = AssetService.decodeStandard(b);
            } catch (IllegalArgumentException e) {
                throw AppLibrary.invalidParams("bodyBase64 is not base64");
            }
        } else if (bt == null && bb == null) {
            body = null;
        } else {
            throw AppLibrary.invalidParams("bodyText / bodyBase64 must be strings");
        }
        if (body != null && body.length > MAX_BODY_BYTES) {
            throw AppLibrary.invalidParams("the body is larger than 16 MiB");
        }
        if (body != null && (method.equals("GET") || method.equals("HEAD"))) {
            throw AppLibrary.invalidParams("a GET or HEAD request has no body");
        }
        Long rt = AppLibrary.optU64(p, "timeoutMs");
        long timeoutMs = rt == null ? DEFAULT_TIMEOUT_MS : rt;
        if (timeoutMs < 1000 || timeoutMs > 60_000) {
            throw AppLibrary.invalidParams("timeoutMs must be 1000–60000");
        }
        Long rmax = AppLibrary.optU64(p, "maxResponseBytes");
        long max = rmax == null ? MAX_BODY_BYTES : rmax;
        if (max < 1 || max > MAX_BODY_BYTES) {
            throw AppLibrary.invalidParams("maxResponseBytes must be 1–16777216");
        }
        return new Request(url, method, headers, secretHeaders, body, timeoutMs,
                (int) max);
    }

    static List<String> templateNames(String template) {
        var out = new ArrayList<String>();
        String rest = template;
        int start;
        while ((start = rest.indexOf("{{")) >= 0) {
            String after = rest.substring(start + 2);
            int end = after.indexOf("}}");
            if (end < 0) {
                break;
            }
            out.add(after.substring(0, end));
            rest = after.substring(end + 2);
        }
        return out;
    }

    /** {@code secret_header_values}. */
    static List<String[]> secretHeaderValues(List<String[]> templates, Scopes grant, Url url,
            Map<String, String> secrets, boolean strict) {
        List<String> granted = grant.secrets() == null ? List.of() : grant.secrets().names();
        var out = new ArrayList<String[]>();
        outer:
        for (String[] t : templates) {
            String value = t[1];
            for (String secret : templateNames(t[1])) {
                boolean bound = granted.contains(secret) && AppScopes.effectiveBinding(grant, secret)
                        .origins()
                        .stream()
                        .anyMatch(o -> AppScopes.originMatches(o, url.uri()));
                if (!bound) {
                    if (strict) {
                        throw AppExec.secretNotBound(secret);
                    }
                    continue outer;
                }
                String v = secrets.get(secret);
                if (v == null) {
                    if (strict) {
                        throw AppExec.secretMissing(secret);
                    }
                    continue outer;
                }
                value = value.replace("{{" + secret + "}}", v);
            }
            if (!cleanValue(value)) {
                throw AppLibrary.invalidParams("secret header " + Toml.rustDebug(t[0]) + " has a CR, LF or NUL");
            }
            out.add(new String[] {t[0], value});
        }
        return out;
    }

    static void checkScope(Scopes grant, Url url, String method) {
        Network net = grant.network();
        if (net == null) {
            throw AppPrivileged.scopeDenied("no network scope is granted");
        }
        if (net.origins()
               .stream()
               .noneMatch(o -> AppScopes.originMatches(o, url.uri()))) {
            throw AppPrivileged.scopeDenied("origin " + url.origin() + " is not granted");
        }
        if (!net.methods().contains(method)) {
            throw AppPrivileged.scopeDenied("method " + method + " is not granted");
        }
    }

    /** {@code checked_addrs}: the addresses to connect to, every one checked. */
    static List<InetAddress> checkedAddrs(Url url, boolean allowPrivate) {
        String host = url.host();
        if (url.ipLiteral()) {
            InetAddress a;
            try {
                a = InetAddress.getByName(host.startsWith("[") ? host.substring(1, host.length() - 1) : host);
            } catch (UnknownHostException e) {
                throw AppLibrary.invalidParams("url has no host");
            }
            if (!allowPrivate && isBlockedIp(a)) {
                throw privateBlocked(a);
            }
            return List.of(a);
        }
        InetAddress[] addrs;
        try {
            addrs = InetAddress.getAllByName(host);
        } catch (UnknownHostException e) {
            throw networkError("DNS lookup failed: failed to lookup address information: Name or service not known");
        }
        if (addrs.length == 0) {
            throw networkError("DNS lookup returned no address");
        }
        if (!allowPrivate) {
            for (InetAddress a : addrs) {
                if (isBlockedIp(a)) {
                    throw privateBlocked(a);
                }
            }
        }
        return List.of(addrs);
    }

    // ---- HTTP/1.1 --------------------------------------------------------------------------

    record Response(int status, List<String[]> headers, InputStream body,
                    Socket socket) {}

    private static Socket connect(Url url, List<InetAddress> addrs, long timeoutMs) throws IOException {
        IOException last = null;
        for (InetAddress a : addrs) {
            Socket s = new Socket();
            try {
                s.connect(new InetSocketAddress(a, url.effectivePort()), (int) Math.min(Integer.MAX_VALUE, timeoutMs));
                s.setSoTimeout((int) Math.min(Integer.MAX_VALUE, timeoutMs));
                if (url.scheme().equals("https")) {
                    SSLContext ctx = SSLContext.getDefault();
                    String host = url.host().startsWith("[") ? url.host().substring(1, url.host().length() - 1) : url.host();
                    SSLSocket ssl = (SSLSocket) ctx.getSocketFactory().createSocket(s, host, url.effectivePort(), true);
                    SSLParameters params = ssl.getSSLParameters();
                    params.setEndpointIdentificationAlgorithm("HTTPS");
                    if (!url.ipLiteral()) {
                        params.setServerNames(List.of(new SNIHostName(host)));
                    }
                    params.setApplicationProtocols(new String[] {"http/1.1"});
                    ssl.setSSLParameters(params);
                    ssl.startHandshake();
                    return ssl;
                }
                return s;
            } catch (IOException e) {
                last = e;
                s.close();
            } catch (NoSuchAlgorithmException e) {
                s.close();
                throw new IOException(e);
            }
        }
        throw last == null ? new IOException("no address") : last;
    }

    private static String readLine(InputStream in) throws IOException {
        var b = new ByteArrayOutputStream();
        int c;
        while ((c = in.read()) >= 0) {
            if (c == '\n') {
                break;
            }
            b.write(c);
            if (b.size() > 64 * 1024) {
                throw new IOException("a response header line is too long");
            }
        }
        if (c < 0 && b.size() == 0) {
            return null;
        }
        byte[] bytes = b.toByteArray();
        int n = bytes.length;
        if (n > 0 && bytes[n - 1] == '\r') {
            n--;
        }
        return new String(bytes, 0, n, StandardCharsets.ISO_8859_1);
    }

    static Response send(Url url, List<InetAddress> addrs, String method,
                         List<String[]> headers, byte[] body, long timeoutMs)
            throws IOException {
        Socket s = connect(url, addrs, timeoutMs);
        try {
            OutputStream out = s.getOutputStream();
            var sb = new StringBuilder();
            sb.append(method)
              .append(' ')
              .append(url.target())
              .append(" HTTP/1.1\r\n");
            sb.append("host: ")
              .append(url.host())
              .append(url.port() >= 0 ? ":" + url.port() : "")
              .append("\r\n");
            for (String[] h : headers) {
                sb.append(h[0])
                  .append(": ")
                  .append(h[1])
                  .append("\r\n");
            }
            if (body != null) {
                sb.append("content-length: ")
                  .append(body.length)
                  .append("\r\n");
            }
            sb.append("connection: close\r\n\r\n");
            out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            if (body != null) {
                out.write(body);
            }
            out.flush();
            InputStream in = new BufferedInputStream(s.getInputStream());
            while (true) {
                String statusLine = readLine(in);
                if (statusLine == null) {
                    throw new IOException("connection closed before message completed");
                }
                String[] parts = statusLine.split(" ", 3);
                if (parts.length < 2 || !parts[0].startsWith("HTTP/")) {
                    throw new IOException("invalid HTTP status line");
                }
                int status;
                try {
                    status = Integer.parseInt(parts[1]);
                } catch (NumberFormatException e) {
                    throw new IOException("invalid HTTP status code");
                }
                var hs = new ArrayList<String[]>();
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    int colon = line.indexOf(':');
                    if (colon <= 0) {
                        throw new IOException("invalid HTTP header");
                    }
                    hs.add(new String[] {line.substring(0, colon)
                            .trim()
                            .toLowerCase(Locale.ROOT),
                            line.substring(colon + 1).strip()
                        });
                }
                if (status >= 100 && status < 200 && status != 101) {
                    continue;
                }
                InputStream bodyIn;
                String te = header(hs, "transfer-encoding");
                String cl = header(hs, "content-length");
                if (method.equals("HEAD")
                        || status == 204
                        || status == 304
                        || (status >= 100 && status < 200)) {
                    bodyIn = InputStream.nullInputStream();
                } else if (te != null && te.toLowerCase(Locale.ROOT).contains("chunked")) {
                    bodyIn = new Chunked(in);
                } else if (cl != null) {
                    long len;
                    try {
                        len = Long.parseLong(cl.trim());
                    } catch (NumberFormatException e) {
                        throw new IOException("invalid content-length");
                    }
                    bodyIn = new Limited(in, len);
                } else {
                    bodyIn = in;
                }
                return new Response(status, hs, bodyIn, s);
            }
        } catch (IOException | RuntimeException e) {
            s.close();
            throw e;
        }
    }

    static String header(List<String[]> hs, String name) {
        for (String[] h : hs) {
            if (h[0].equals(name)) {
                return h[1];
            }
        }
        return null;
    }

    /** A chunked body. */
    private static final class Chunked extends InputStream {
        private final InputStream in;
        private long left;
        private boolean done;

        Chunked(InputStream in) {
            this.in = in;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n <= 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (done) {
                return -1;
            }
            if (left == 0) {
                String line = readLine(in);
                if (line == null) {
                    throw new IOException("error decoding response body: unexpected end of chunked body");
                }
                int semi = line.indexOf(';');
                String size = (semi >= 0 ? line.substring(0, semi) : line).trim();
                try {
                    left = Long.parseLong(size, 16);
                } catch (NumberFormatException e) {
                    throw new IOException("error decoding response body: invalid chunk size");
                }
                if (left == 0) {
                    String t;
                    while ((t = readLine(in)) != null && !t.isEmpty()) {
                        // Trailers are ignored.
                    }
                    done = true;
                    return -1;
                }
            }
            int n = in.read(b, off, (int) Math.min(len, left));
            if (n < 0) {
                throw new IOException("error decoding response body: unexpected end of chunked body");
            }
            left -= n;
            if (left == 0) {
                readLine(in);
            }
            return n;
        }
    }

    /** A body of a declared length. */
    private static final class Limited extends InputStream {
        private final InputStream in;
        private long left;

        Limited(InputStream in, long len) {
            this.in = in;
            this.left = len;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n <= 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (left <= 0) {
                return -1;
            }
            int n = in.read(b, off, (int) Math.min(len, left));
            if (n < 0) {
                throw new IOException("error decoding response body: connection closed before the body was complete");
            }
            left -= n;
            return n;
        }
    }

    // ---- the fetch -------------------------------------------------------------------------

    /** {@code run}. */
    static Map<String, Object> run(String appId, Request req, Scopes grant,
            Map<String, String> secrets) {
        boolean allowPrivate = grant.network() != null && grant.network().allowPrivateNet();
        Url url = req.url();
        String method = req.method();
        byte[] body = req.body();
        var headers = new ArrayList<>(req.headers());
        if (headers.stream().noneMatch(h -> h[0].equals("user-agent"))) {
            headers.add(new String[] {"user-agent", "IntentApp/" + appId});
        }
        headers.removeIf(h -> h[0].equals("accept-encoding"));
        headers.add(new String[] {"accept-encoding", "gzip, deflate"});
        List<String[]> secretValues = secretHeaderValues(req.secretHeaders(), grant, url, secrets, true);
        int hops = 0;
        while (true) {
            checkScope(grant, url, method);
            List<InetAddress> addrs = checkedAddrs(url, allowPrivate);
            var all = new ArrayList<String[]>(headers);
            all.addAll(secretValues);
            Response resp;
            try {
                resp = send(url, addrs, method, all, body,
                        req.timeoutMs());
            } catch (IOException e) {
                throw networkError("error sending request for url (" + url.asString() + "): " + FileService.ioText(e));
            }
            try (Socket s = resp.socket()) {
                int status = resp.status();
                String location = header(resp.headers(), "location");
                if (status >= 300
                        && status < 400
                        && location != null
                        && status != 304) {
                    hops++;
                    if (hops > MAX_REDIRECTS) {
                        throw networkError("too many redirects");
                    }
                    Url next = join(url, location);
                    if (next == null) {
                        throw networkError("a redirect has an invalid Location");
                    }
                    if (!next.scheme().equals("http") && !next.scheme().equals("https") || next.host().equals("@")) {
                        throw AppPrivileged.scopeDenied("a redirect leaves http(s)");
                    }
                    if (status == 303
                            || ((status == 301 || status == 302) && method.equals("POST"))) {
                        if (!method.equals("HEAD")) {
                            method = "GET";
                        }
                        body = null;
                        headers.removeIf(h -> h[0].equals("content-type"));
                    }
                    if (!next.origin().equals(url.origin())) {
                        headers.removeIf(h -> h[0].equals("authorization") || h[0].equals("cookie"));
                        secretValues = secretHeaderValues(req.secretHeaders(), grant, next, secrets, false);
                    }
                    url = next;
                    continue;
                }
                var outHeaders = new TreeMap<String, String>(AppBundle::compareBytes);
                for (String[] h : resp.headers()) {
                    String v = new String(h[1].getBytes(StandardCharsets.ISO_8859_1), StandardCharsets.UTF_8);
                    String sep = h[0].equals("set-cookie") ? "\n" : ", ";
                    outHeaders.merge(h[0], v, (a, b) -> a + sep + b);
                }
                String encoding = header(resp.headers(), "content-encoding");
                InputStream decoded;
                String enc = encoding == null ? "" : encoding.trim().toLowerCase(Locale.ROOT);
                try {
                    decoded = switch (enc) {
                                case "", "identity" -> resp.body();
                                case "gzip", "x-gzip" -> new GZIPInputStream(resp.body());
                                case "deflate" -> new InflaterInputStream(resp.body());
                                default -> throw networkError("unsupported content encoding " + enc);
                            };
                } catch (IOException e) {
                    throw networkError("body decoding failed: " + FileService.ioText(e));
                }
                var buf = new ByteArrayOutputStream();
                boolean truncated = false;
                byte[] chunk = new byte[64 * 1024];
                try {
                    int n;
                    while ((n = decoded.read(chunk)) > 0) {
                        int room = Math.max(0, req.maxResponseBytes() - buf.size());
                        if (n > room) {
                            truncated = true;
                        }
                        buf.write(chunk, 0, Math.min(n, room));
                        if (truncated) {
                            break;
                        }
                    }
                } catch (ZipException e) {
                    throw networkError("body decoding failed: " + e.getMessage());
                } catch (IOException e) {
                    String m = FileService.ioText(e);
                    throw networkError(m.startsWith("error decoding response body") ? m : "error decoding response body: " + m);
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("status", (long) status);
                out.put("statusText", reason(status));
                out.put("headers", outHeaders);
                out.put("bodyBase64", Base64.getEncoder().encodeToString(buf.toByteArray()));
                out.put("truncated", truncated);
                out.put("finalUrl", url.asString());
                return out;
            } catch (IOException e) {
                throw networkError(FileService.ioText(e));
            }
        }
    }

    /** {@code Url::join}: a Location resolved against the current URL. */
    static Url join(Url base, String location) {
        try {
            URI b = URI.create(base.asString());
            String loc = location.strip();
            URI r = b.resolve(new URI(preEncodeRef(loc)));
            return parseUrlLoose(r.toString());
        } catch (URISyntaxException | IllegalArgumentException e) {
            return null;
        }
    }

    private static String preEncodeRef(String loc) {
        int sep = loc.indexOf("://");
        if (sep > 0) {
            return loc;
        }
        return preEncode(loc);
    }

    static String reason(int code) {
        return switch (code) {
            case 100 -> "Continue";
            case 101 -> "Switching Protocols";
            case 102 -> "Processing";
            case 200 -> "OK";
            case 201 -> "Created";
            case 202 -> "Accepted";
            case 203 -> "Non Authoritative Information";
            case 204 -> "No Content";
            case 205 -> "Reset Content";
            case 206 -> "Partial Content";
            case 207 -> "Multi-Status";
            case 208 -> "Already Reported";
            case 226 -> "IM Used";
            case 300 -> "Multiple Choices";
            case 301 -> "Moved Permanently";
            case 302 -> "Found";
            case 303 -> "See Other";
            case 304 -> "Not Modified";
            case 305 -> "Use Proxy";
            case 307 -> "Temporary Redirect";
            case 308 -> "Permanent Redirect";
            case 400 -> "Bad Request";
            case 401 -> "Unauthorized";
            case 402 -> "Payment Required";
            case 403 -> "Forbidden";
            case 404 -> "Not Found";
            case 405 -> "Method Not Allowed";
            case 406 -> "Not Acceptable";
            case 407 -> "Proxy Authentication Required";
            case 408 -> "Request Timeout";
            case 409 -> "Conflict";
            case 410 -> "Gone";
            case 411 -> "Length Required";
            case 412 -> "Precondition Failed";
            case 413 -> "Payload Too Large";
            case 414 -> "URI Too Long";
            case 415 -> "Unsupported Media Type";
            case 416 -> "Range Not Satisfiable";
            case 417 -> "Expectation Failed";
            case 418 -> "I'm a teapot";
            case 421 -> "Misdirected Request";
            case 422 -> "Unprocessable Entity";
            case 423 -> "Locked";
            case 424 -> "Failed Dependency";
            case 426 -> "Upgrade Required";
            case 428 -> "Precondition Required";
            case 429 -> "Too Many Requests";
            case 431 -> "Request Header Fields Too Large";
            case 451 -> "Unavailable For Legal Reasons";
            case 500 -> "Internal Server Error";
            case 501 -> "Not Implemented";
            case 502 -> "Bad Gateway";
            case 503 -> "Service Unavailable";
            case 504 -> "Gateway Timeout";
            case 505 -> "HTTP Version Not Supported";
            case 506 -> "Variant Also Negotiates";
            case 507 -> "Insufficient Storage";
            case 508 -> "Loop Detected";
            case 510 -> "Not Extended";
            case 511 -> "Network Authentication Required";
            default -> "";
        };
    }
}
