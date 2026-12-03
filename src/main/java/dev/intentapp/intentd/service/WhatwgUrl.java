package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.net.IDN;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The parts of the {@code url} crate's WHATWG parsing that plugin URL checks
 * read: the scheme, the user info, the fragment and the host of a special
 * (http / https / ws / wss / ftp) URL, with the crate's error text
 * ({@code relative URL without a base}, {@code empty host}, {@code invalid
 * port number}, {@code invalid IPv4 address}, {@code invalid IPv6 address},
 * {@code invalid domain character}, {@code invalid international domain
 * name}). Other schemes parse without a host check. Non-ASCII hosts go
 * through {@link java.net.IDN} (IDNA 2003), not UTS 46.
 */
record WhatwgUrl(
        String scheme,
        String username,
        String password,
        String host,
        String fragment,
        int port,
        String path) {
    WhatwgUrl(String scheme, String username, String password,
              String host, String fragment) {
        this(scheme, username, password, host, fragment, -1,
                "");
    }

    /** {@code port_or_known_default}; -1 when neither. */
    int portOrDefault() {
        return port >= 0 ? port : defaultPort(scheme);
    }

    static int defaultPort(String scheme) {
        return switch (scheme) {
            case "http", "ws" -> 80;
            case "https", "wss" -> 443;
            case "ftp" -> 21;
            default -> -1;
        };
    }

    /**
     * {@code scrub_url}: the URL without user info, query and fragment, as the
     * url crate serializes a special URL (lower-case host, default port
     * dropped, an empty path as {@code /}).
     */
    static String scrub(String raw) {
        try {
            WhatwgUrl u = parse(raw);
            if (u.host() == null) {
                String noFrag = raw.strip();
                int cut = noFrag.length();
                for (char c : new char[] {'?', '#'}) {
                    int at = noFrag.indexOf(c);
                    if (at >= 0) {
                        cut = Math.min(cut, at);
                    }
                }
                return noFrag.substring(0, cut);
            }
            String path = u.path()
                           .replace('\\', '/')
                           .replace(" ", "%20");
            if (path.isEmpty()) {
                path = "/";
            }
            return u.scheme()
                    + "://"
                    + u.host()
                    + (u.port() >= 0 ? ":" + u.port() : "")
                    + path;
        } catch (Error e) {
            return "<configured url>";
        }
    }

    /**
     * {@code same_origin}: scheme, host and port (defaults normalized);
     * unparseable never matches.
     */
    static boolean sameOrigin(String a, String b) {
        try {
            WhatwgUrl x = parse(a);
            WhatwgUrl y = parse(b);
            return x.scheme().equals(y.scheme()) && Objects.equals(x.host(), y.host()) && x.portOrDefault() == y.portOrDefault();
        } catch (Error e) {
            return false;
        }
    }

    static final class Error extends Exception {
        Error(String message) {
            super(message, null, false, false);
        }
    }

    static final Set<String> SPECIAL = Set.of("http", "https", "ws", "wss", "ftp");

    static WhatwgUrl parse(String raw) throws Error {
        int a = 0;
        int b = raw.length();
        while (a < b && raw.charAt(a) <= ' ') {
            a++;
        }
        while (b > a && raw.charAt(b - 1) <= ' ') {
            b--;
        }
        var sb = new StringBuilder();
        for (int k = a; k < b; k++) {
            char c = raw.charAt(k);
            if (c != '\t' && c != '\n' && c != '\r') {
                sb.append(c);
            }
        }
        String in = sb.toString();
        int colon = -1;
        if (!in.isEmpty() && isAsciiAlpha(in.charAt(0))) {
            for (int k = 1; k < in.length(); k++) {
                char c = in.charAt(k);
                if (c == ':') {
                    colon = k;
                    break;
                }
                if (!(isAsciiAlpha(c)
                        || (c >= '0' && c <= '9')
                        || c == '+'
                        || c == '-'
                        || c == '.')) {
                    break;
                }
            }
        }
        if (colon < 0) {
            throw new Error("relative URL without a base");
        }
        String scheme = Plugins.asciiLower(in.substring(0, colon));
        String rest = in.substring(colon + 1);
        int hash = rest.indexOf('#');
        String fragment = hash >= 0 ? rest.substring(hash + 1) : null;
        boolean special = SPECIAL.contains(scheme);
        if (scheme.equals("file")) {
            if (rest.length() >= 2 && isSlash(rest.charAt(0), true) && isSlash(rest.charAt(1), true)) {
                int end = 2;
                while (end < rest.length() && "/\\?#".indexOf(rest.charAt(end)) < 0) {
                    end++;
                }
                String host = rest.substring(2, end);
                boolean drive = host.length() == 2
                        && isAsciiAlpha(host.charAt(0))
                        && (host.charAt(1) == ':' || host.charAt(1) == '|');
                if (!host.isEmpty() && !drive) {
                    parseHost(host);
                }
            }
            return new WhatwgUrl(scheme, "", null, null, fragment);
        }
        int k = 0;
        if (special) {
            while (k < rest.length() && isSlash(rest.charAt(k), true)) {
                k++;
            }
        } else if (rest.startsWith("//")) {
            k = 2;
        } else {
            return new WhatwgUrl(scheme, "", null, null, fragment);
        }
        int end = k;
        while (end < rest.length() && (special ? "/\\?#" : "/?#").indexOf(rest.charAt(end)) < 0) {
            end++;
        }
        String authority = rest.substring(k, end);
        String username = "";
        String password = null;
        int at = authority.lastIndexOf('@');
        if (at >= 0) {
            String info = authority.substring(0, at);
            int c = info.indexOf(':');
            username = c >= 0 ? info.substring(0, c) : info;
            if (c >= 0 && c + 1 < info.length()) {
                password = info.substring(c + 1);
            }
            authority = authority.substring(at + 1);
        }
        int split = authority.length();
        boolean brackets = false;
        for (int i = 0; i < authority.length(); i++) {
            char c = authority.charAt(i);
            if (c == ':' && !brackets) {
                split = i;
                break;
            }
            if (c == '[') {
                brackets = true;
            } else if (c == ']') {
                brackets = false;
            }
        }
        String hostPart = authority.substring(0, split);
        String port = split < authority.length() ? authority.substring(split + 1) : null;
        String host;
        if (special) {
            if (hostPart.isEmpty()) {
                throw new Error("empty host");
            }
            host = parseHost(hostPart);
        } else {
            if (hostPart.isEmpty()
                    && (!username.isEmpty()
                            || password != null
                            || port != null
                            || (at == 0 && end < rest.length()))) {
                throw new Error("empty host");
            }
            host = parseOpaqueHost(hostPart);
        }
        if (port != null && !port.isEmpty()) {
            if (!port.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
                throw new Error("invalid port number");
            }
            String digits = port.replaceFirst("^0+(?=.)", "");
            if (digits.length() > 5 || Integer.parseInt(digits) > 65535) {
                throw new Error("invalid port number");
            }
        }
        int portNumber = port == null || port.isEmpty()
                ? -1
                : Integer.parseInt(port.replaceFirst("^0+(?=.)", ""));
        if (portNumber == defaultPort(scheme)) {
            portNumber = -1;
        }
        String tail = rest.substring(end);
        int q = tail.length();
        for (char c : new char[] {'?', '#'}) {
            int i = tail.indexOf(c);
            if (i >= 0) {
                q = Math.min(q, i);
            }
        }
        return new WhatwgUrl(scheme, username, password, host, fragment, portNumber,
                tail.substring(0, q));
    }

    private static boolean isSlash(char c, boolean special) {
        return c == '/' || (special && c == '\\');
    }

    /** {@code parse_opaque_cow}. */
    private static String parseOpaqueHost(String input) throws Error {
        if (input.startsWith("[")) {
            if (!input.endsWith("]")) {
                throw new Error("invalid IPv6 address");
            }
            return "[" + serializeIpv6(parseIpv6(input.substring(1, input.length() - 1))) + "]";
        }
        for (char c : input.toCharArray()) {
            if ("\0\t\n\r #/:<>?@[\\]^|".indexOf(c) >= 0) {
                throw new Error("invalid domain character");
            }
        }
        return input;
    }

    private static boolean isAsciiAlpha(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z');
    }

    private static String parseHost(String input) throws Error {
        if (input.startsWith("[")) {
            if (!input.endsWith("]")) {
                throw new Error("invalid IPv6 address");
            }
            int[] pieces = parseIpv6(input.substring(1, input.length() - 1));
            return "[" + serializeIpv6(pieces) + "]";
        }
        String domain = percentDecode(input);
        if (domain == null) {
            throw new Error("invalid international domain name");
        }
        if (domain.chars().anyMatch(c -> c > 0x7f)) {
            try {
                domain = IDN.toASCII(domain, IDN.ALLOW_UNASSIGNED);
            } catch (IllegalArgumentException e) {
                throw new Error("invalid international domain name");
            }
        }
        domain = Plugins.asciiLower(domain);
        for (char c : domain.toCharArray()) {
            // idna's AsciiDenyList::URL: C0 controls, space, DEL and %#/:<>?@[\]^|
            if (c <= 0x20 || c == 0x7f || "%#/:<>?@[\\]^|".indexOf(c) >= 0) {
                throw new Error("invalid international domain name");
            }
        }
        for (String label : domain.split("\\.", -1)) {
            if (label.startsWith("xn--")) {
                String decoded;
                try {
                    decoded = IDN.toUnicode(label, IDN.ALLOW_UNASSIGNED);
                } catch (IllegalArgumentException e) {
                    throw new Error("invalid international domain name");
                }
                if (decoded.equals(label) || decoded.chars().allMatch(c -> c < 0x80)) {
                    throw new Error("invalid international domain name");
                }
            }
        }
        if (domain.isEmpty()) {
            throw new Error("empty host");
        }
        if (endsInNumber(domain)) {
            return serializeIpv4(parseIpv4(domain));
        }
        return domain;
    }

    private static String percentDecode(String s) {
        byte[] in = s.getBytes(StandardCharsets.UTF_8);
        var out = new ByteArrayOutputStream();
        for (int k = 0; k < in.length; k++) {
            if (in[k] == '%'
                    && k + 2 < in.length
                    && hex(in[k + 1]) >= 0
                    && hex(in[k + 2]) >= 0) {
                out.write(hex(in[k + 1]) * 16 + hex(in[k + 2]));
                k += 2;
            } else {
                out.write(in[k]);
            }
        }
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(out.toByteArray()))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private static int hex(byte b) {
        return b < 0 ? -1 : Character.digit(b, 16);
    }

    private static List<String> ipv4Parts(String s) {
        var parts = new ArrayList<>(List.of(s.split("\\.", -1)));
        if (parts.size() > 1 && parts.getLast().isEmpty()) {
            parts.removeLast();
        }
        return parts;
    }

    private static boolean endsInNumber(String s) {
        var parts = ipv4Parts(s);
        String last = parts.getLast();
        if (!last.isEmpty() && last.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return true;
        }
        return ipv4Number(last) != null;
    }

    /**
     * WHATWG IPv4 number: {@code 0x} hex, leading-zero octal, decimal; null
     * when invalid.
     */
    private static Long ipv4Number(String s) {
        if (s.isEmpty()) {
            return null;
        }
        int radix = 10;
        if (s.length() >= 2 && (s.startsWith("0x") || s.startsWith("0X"))) {
            s = s.substring(2);
            radix = 16;
        } else if (s.length() >= 2 && s.startsWith("0")) {
            s = s.substring(1);
            radix = 8;
        }
        if (s.isEmpty()) {
            return 0L;
        }
        for (char c : s.toCharArray()) {
            if (c > 0x7f || Character.digit(c, radix) < 0) {
                return null;
            }
        }
        var n = new BigInteger(s, radix);
        return n.bitLength() > 40 ? Long.MAX_VALUE : n.longValue();
    }

    private static long parseIpv4(String s) throws Error {
        var parts = ipv4Parts(s);
        if (parts.size() > 4) {
            throw new Error("invalid IPv4 address");
        }
        var numbers = new ArrayList<Long>();
        for (String p : parts) {
            Long n = ipv4Number(p);
            if (n == null) {
                throw new Error("invalid IPv4 address");
            }
            numbers.add(n);
        }
        for (int k = 0; k < numbers.size() - 1; k++) {
            if (numbers.get(k) > 255) {
                throw new Error("invalid IPv4 address");
            }
        }
        long last = numbers.getLast();
        if (last >= 1L << (8 * (5 - numbers.size()))) {
            throw new Error("invalid IPv4 address");
        }
        long ip = last;
        for (int k = 0; k < numbers.size() - 1; k++) {
            ip += numbers.get(k) << (8 * (3 - k));
        }
        return ip;
    }

    private static String serializeIpv4(long ip) {
        return ((ip >> 24) & 255)
                + "."
                + ((ip >> 16) & 255)
                + "."
                + ((ip >> 8) & 255)
                + "."
                + (ip & 255);
    }

    /** The WHATWG IPv6 parser. */
    static int[] parseIpv6(String s) throws Error {
        var fail = new Error("invalid IPv6 address");
        int[] address = new int[8];
        int piece = 0;
        int compress = -1;
        int p = 0;
        int n = s.length();
        if (p < n && s.charAt(p) == ':') {
            if (p + 1 >= n || s.charAt(p + 1) != ':') {
                throw fail;
            }
            p += 2;
            piece++;
            compress = piece;
        }
        while (p < n) {
            if (piece == 8) {
                throw fail;
            }
            if (s.charAt(p) == ':') {
                if (compress >= 0) {
                    throw fail;
                }
                p++;
                piece++;
                compress = piece;
                continue;
            }
            int value = 0;
            int length = 0;
            while (length < 4
                    && p < n
                    && Character.digit(s.charAt(p), 16) >= 0
                    && s.charAt(p) < 0x80) {
                value = value * 16 + Character.digit(s.charAt(p), 16);
                p++;
                length++;
            }
            if (p < n && s.charAt(p) == '.') {
                if (length == 0) {
                    throw fail;
                }
                p -= length;
                if (piece > 6) {
                    throw fail;
                }
                int seen = 0;
                while (p < n) {
                    int v4 = -1;
                    if (seen > 0) {
                        if (s.charAt(p) == '.' && seen < 4) {
                            p++;
                        } else {
                            throw fail;
                        }
                    }
                    if (p >= n || s.charAt(p) < '0' || s.charAt(p) > '9') {
                        throw fail;
                    }
                    while (p < n && s.charAt(p) >= '0' && s.charAt(p) <= '9') {
                        int d = s.charAt(p) - '0';
                        if (v4 == -1) {
                            v4 = d;
                        } else if (v4 == 0) {
                            throw fail;
                        } else {
                            v4 = v4 * 10 + d;
                        }
                        if (v4 > 255) {
                            throw fail;
                        }
                        p++;
                    }
                    address[piece] = address[piece] * 256 + v4;
                    seen++;
                    if (seen == 2 || seen == 4) {
                        piece++;
                    }
                }
                if (seen != 4) {
                    throw fail;
                }
                break;
            } else if (p < n && s.charAt(p) == ':') {
                p++;
                if (p >= n) {
                    throw fail;
                }
            } else if (p < n) {
                throw fail;
            }
            address[piece] = value;
            piece++;
        }
        if (compress >= 0) {
            int swaps = piece - compress;
            piece = 7;
            while (piece != 0 && swaps > 0) {
                int t = address[piece];
                address[piece] = address[compress + swaps - 1];
                address[compress + swaps - 1] = t;
                piece--;
                swaps--;
            }
        } else if (piece != 8) {
            throw fail;
        }
        return address;
    }

    static String serializeIpv6(int[] a) {
        int best = -1;
        int bestLen = 1;
        for (int k = 0; k < 8; ) {
            if (a[k] == 0) {
                int j = k;
                while (j < 8 && a[j] == 0) {
                    j++;
                }
                if (j - k > bestLen) {
                    best = k;
                    bestLen = j - k;
                }
                k = j;
            } else {
                k++;
            }
        }
        var out = new StringBuilder();
        boolean ignore0 = false;
        for (int k = 0; k < 8; k++) {
            if (ignore0 && a[k] == 0) {
                continue;
            }
            ignore0 = false;
            if (k == best) {
                out.append(k == 0 ? "::" : ":");
                ignore0 = true;
                continue;
            }
            out.append(Integer.toHexString(a[k]));
            if (k != 7) {
                out.append(':');
            }
        }
        return out.toString();
    }

    /** {@code IpAddr::from_str(..).is_loopback()} on a host (brackets trimmed). */
    static boolean isLoopbackIp(String host) {
        String h = host;
        while (h.startsWith("[")) {
            h = h.substring(1);
        }
        while (h.endsWith("]")) {
            h = h.substring(0, h.length() - 1);
        }
        if (h.matches("(0|[1-9][0-9]{0,2})(\\.(0|[1-9][0-9]{0,2})){3}")) {
            for (String part : h.split("\\.")) {
                if (Integer.parseInt(part) > 255) {
                    return false;
                }
            }
            return h.startsWith("127.");
        }
        if (h.contains(":") && h.chars().allMatch(c -> Character.digit(c, 16) >= 0 || c == ':' || c == '.')) {
            try {
                int[] a = parseIpv6(h);
                for (int k = 0; k < 7; k++) {
                    if (a[k] != 0) {
                        return false;
                    }
                }
                return a[7] == 1;
            } catch (Error e) {
                return false;
            }
        }
        return false;
    }
}
