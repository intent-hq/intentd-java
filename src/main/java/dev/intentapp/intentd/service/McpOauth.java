package dev.intentapp.intentd.service;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Per-MCP-server OAuth token bags (intentd {@code mcp_oauth.rs}): {@code
 * mcp.oauth.*} answers presence only, and {@link #authorizationHeader}
 * builds the outbound header, refreshing an expired bag that carries RFC
 * 6749 §6 refresh metadata (single flight per server, 60 s cooldown after a
 * failure, fail-soft).
 */
final class McpOauth {
    static final long REFRESH_SKEW_SECS = 60;
    static final long REFRESH_FAILURE_COOLDOWN_MS = 60_000;
    static final Duration REFRESH_HTTP_TIMEOUT = Duration.ofSeconds(10);
    static final double EXPIRES_AT_MS_THRESHOLD = 1e12;

    private static final Map<String, Object> REFRESH_LOCKS = new ConcurrentHashMap<>();
    private static final Map<String, Long> REFRESH_FAILED_AT = new ConcurrentHashMap<>();

    private final Store store;

    McpOauth(Store store) {
        this.store = store;
    }

    private static String requireServerId(String id) {
        if (id.isEmpty()) {
            throw RpcException.invalidParams("serverId is required");
        }
        return id;
    }

    Map<String, Object> list() {
        var tokens = new ArrayList<Object>();
        for (String id : store.tx(store::mcpOauthServerIds)) {
            var t = new LinkedHashMap<String, Object>();
            t.put("serverId", id);
            t.put("value", SettingsService.REDACTED);
            tokens.add(t);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("tokens", tokens);
        return out;
    }

    Map<String, Object> get(String serverId) {
        requireServerId(serverId);
        boolean present = token(serverId).isPresent();
        var out = new LinkedHashMap<String, Object>();
        out.put("serverId", serverId);
        out.put("value", present ? SettingsService.REDACTED : null);
        return out;
    }

    Map<String, Object> set(String serverId, Object bag) {
        requireServerId(serverId);
        if (bag instanceof Map<?, ?> obj) {
            for (String key : List.of("issuer", "resource")) {
                Object val = obj.get(key);
                if (val != null) {
                    if (!(val instanceof String raw)) {
                        throw RpcException.invalidParams("mcp oauth `" + key + "` must be a URL string");
                    }
                    validateOauthIdentifierUrl(key, raw);
                }
            }
        }
        String raw = Json.write(bag);
        store.tx(db -> {
            store.setMcpOauthToken(db, serverId, raw, Ids.now());
            return null;
        });
        REFRESH_FAILED_AT.remove(serverId);
        var out = new LinkedHashMap<String, Object>();
        out.put("serverId", serverId);
        out.put("value", SettingsService.REDACTED);
        return out;
    }

    Map<String, Object> delete(String serverId) {
        requireServerId(serverId);
        store.tx(db -> store.deleteMcpOauthToken(db, serverId));
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        return out;
    }

    private Optional<String> token(String serverId) {
        return store.tx(db -> store.mcpOauthToken(db, serverId));
    }

    private static Object parse(String raw) {
        try {
            return SerdeJson.parse(raw);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * The {@code Authorization} value from the stored bag (refreshed when due),
     * or null.
     */
    String authorizationHeader(String serverId) {
        return authorizationHeaderForUrl(serverId, null);
    }

    /**
     * Build the {@code Authorization} header for {@code serverId}, enforcing
     * RFC 8707 resource binding when both the stored bag's {@code resource} URI
     * and the target {@code serverUrl} are known.
     */
    String authorizationHeaderForUrl(String serverId, String serverUrl) {
        Optional<String> raw = token(serverId);
        if (raw.isEmpty()) {
            return null;
        }
        Object bag = parse(raw.get());
        if (!bagMatchesTargetUrl(serverId, bag, serverUrl)) {
            return null;
        }
        bag = refreshIfExpired(serverId, bag);
        if (!bagMatchesTargetUrl(serverId, bag, serverUrl)) {
            return null;
        }
        return headerFromBag(bag);
    }

    static void validateOauthIdentifierUrl(String field, String raw) {
        String trimmed = raw.strip();
        if (trimmed.isEmpty()) {
            throw RpcException.invalidParams("mcp oauth `" + field + "` must not be empty");
        }
        URI uri;
        try {
            uri = URI.create(trimmed);
        } catch (IllegalArgumentException e) {
            throw RpcException.invalidParams("mcp oauth `" + field + "` must be a valid URL");
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))
                || uri.getHost() == null) {
            throw RpcException.invalidParams("mcp oauth `" + field + "` must use http or https scheme");
        }
        if (uri.getRawFragment() != null) {
            throw RpcException.invalidParams("mcp oauth `" + field + "` must not contain a URI fragment");
        }
    }

    static boolean resourceMatchesTarget(String boundResource, String targetUrl) {
        URI bound;
        URI target;
        try {
            bound = URI.create(boundResource.strip());
            target = URI.create(targetUrl.strip());
        } catch (IllegalArgumentException e) {
            return false;
        }
        if (bound.getScheme() == null || target.getScheme() == null || !bound.getScheme().equalsIgnoreCase(target.getScheme())) {
            return false;
        }
        if (bound.getHost() == null || target.getHost() == null || !bound.getHost().equalsIgnoreCase(target.getHost())) {
            return false;
        }
        if (effectivePort(bound) != effectivePort(target)) {
            return false;
        }
        String boundPath = stripTrailingSlashes(bound.getPath() == null ? "" : bound.getPath());
        String targetPath = stripTrailingSlashes(target.getPath() == null ? "" : target.getPath());
        if (boundPath.isEmpty()) {
            return true;
        }
        return targetPath.equals(boundPath) || targetPath.startsWith(boundPath + "/");
    }

    private static int effectivePort(URI uri) {
        if (uri.getPort() != -1) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    private static String stripTrailingSlashes(String path) {
        int end = path.length();
        while (end > 0 && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(0, end);
    }

    private static boolean bagMatchesTargetUrl(String serverId, Object bag, String serverUrl) {
        if (serverUrl != null
                && !serverUrl.isEmpty()
                && bag instanceof Map<?, ?> m
                && m.get("resource") instanceof String boundResource
                && !boundResource.isEmpty()) {
            if (!resourceMatchesTarget(boundResource, serverUrl)) {
                System.err.println("mcp oauth bag resource does not match configured server URL for " + serverId + "; refusing to send credentials across origins/resources");
                return false;
            }
        }
        return true;
    }

    static String headerFromBag(Object bag) {
        if (!(bag instanceof Map<?, ?> m) || !(m.get("access_token") instanceof String token) || token.isEmpty()) {
            return null;
        }
        String type = m.get("token_type") instanceof String t && !t.isEmpty()
                ? t
                : "Bearer";
        if (type.equalsIgnoreCase("bearer")) {
            type = "Bearer";
        }
        return type + " " + token;
    }

    /** {@code parse_expires_at}: null = absent, -1 = unparseable, else epoch ms. */
    static Long expiresAtMs(Object bag) {
        if (!(bag instanceof Map<?, ?> m) || !m.containsKey("expires_at")) {
            return null;
        }
        Double n = switch (m.get("expires_at")) {
            case Number num -> num.doubleValue();
            case String s -> parseF64(s.strip());
            case null, default -> null;
        };
        if (n == null || !Double.isFinite(n)) {
            return -1L;
        }
        double ms = n > EXPIRES_AT_MS_THRESHOLD ? n : n * 1000.0;
        return (long) Math.max(ms, 0.0);
    }

    /**
     * Rust's {@code str::parse::<f64>} for the decimal forms a token response
     * uses.
     */
    static Double parseF64(String s) {
        if (!s.matches("[+-]?(\\d+\\.?\\d*|\\.\\d+)([eE][+-]?\\d+)?|[+-]?(inf|infinity|nan|Inf|Infinity|NaN|INF|INFINITY|NAN)")) {
            return null;
        }
        String l = s.toLowerCase();
        if (l.endsWith("nan")) {
            return Double.NaN;
        }
        if (l.endsWith("inf") || l.endsWith("infinity")) {
            return l.startsWith("-") ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
        }
        return Double.parseDouble(s);
    }

    private static long deadlineMs() {
        return System.currentTimeMillis() + REFRESH_SKEW_SECS * 1000;
    }

    private record RefreshParams(
            String refreshToken,
            String endpoint,
            String clientId,
            String clientSecret,
            String scope,
            String resource,
            String issuer) {
        static RefreshParams from(Object bag) {
            if (!(bag instanceof Map<?, ?> m)) {
                return null;
            }
            String rt = field(m, "refresh_token");
            String ep = field(m, "token_endpoint");
            String cid = field(m, "client_id");
            if (rt == null || ep == null || cid == null) {
                return null;
            }
            return new RefreshParams(rt, ep, cid, field(m, "client_secret"),
                    field(m, "scope"), field(m, "resource"), field(m, "issuer"));
        }

        private static String field(Map<?, ?> m, String k) {
            return m.get(k) instanceof String s && !s.isEmpty()
                    ? s
                    : null;
        }
    }

    private Object refreshIfExpired(String serverId, Object bag) {
        Long at = expiresAtMs(bag);
        if (at == null || at == -1 || at > deadlineMs()) {
            return bag;
        }
        if (RefreshParams.from(bag) == null) {
            return bag;
        }
        synchronized (REFRESH_LOCKS.computeIfAbsent(serverId, k -> new Object())) {
            Optional<String> snapshot;
            try {
                snapshot = token(serverId);
            } catch (RuntimeException e) {
                snapshot = Optional.empty();
            }
            Object fresh = snapshot.map(McpOauth::parse).orElse(null);
            if (fresh != null) {
                bag = fresh;
            }
            Long at2 = expiresAtMs(bag);
            if (at2 == null || at2 == -1 || at2 > deadlineMs()) {
                return bag;
            }
            RefreshParams params = RefreshParams.from(bag);
            if (params == null) {
                return bag;
            }
            Long failed = REFRESH_FAILED_AT.get(serverId);
            if (failed != null && System.currentTimeMillis() - failed < REFRESH_FAILURE_COOLDOWN_MS) {
                return bag;
            }
            Map<String, Object> resp;
            try {
                resp = runRefresh(params);
            } catch (RefreshFailure e) {
                REFRESH_FAILED_AT.put(serverId, System.currentTimeMillis());
                System.err.println("mcp oauth token refresh failed for " + serverId + "; using stored access token: " + e.getMessage());
                return bag;
            }
            REFRESH_FAILED_AT.remove(serverId);
            Map<String, Object> merged = mergeRefreshResponse(bag, resp);
            Optional<String> current;
            try {
                current = token(serverId);
            } catch (RuntimeException e) {
                return merged;
            }
            if (current.isPresent() && current.equals(snapshot)) {
                try {
                    store.tx(db -> {
                        store.setMcpOauthToken(db, serverId, Json.write(merged), Ids.now());
                        return null;
                    });
                } catch (RuntimeException e) {
                    System.err.println("failed to persist refreshed mcp oauth bag: " + e.getMessage());
                }
                return merged;
            }
            if (current.isPresent()) {
                return parse(current.get());
            }
            return null;
        }
    }

    static final class RefreshFailure extends Exception {
        RefreshFailure(String message) {
            super(message, null, false, false);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> runRefresh(RefreshParams p) throws RefreshFailure {
        var form = new ArrayList<String[]>(
                List.of(
                        new String[] {"grant_type", "refresh_token"},
                        new String[] {"refresh_token", p.refreshToken()},
                        new String[] {"client_id", p.clientId()}));
        if (p.clientSecret() != null) {
            form.add(new String[] {"client_secret", p.clientSecret()});
        }
        if (p.scope() != null) {
            form.add(new String[] {"scope", p.scope()});
        }
        if (p.resource() != null) {
            form.add(new String[] {"resource", p.resource()});
        }
        var body = new StringBuilder();
        for (String[] kv : form) {
            if (!body.isEmpty()) {
                body.append('&');
            }
            body.append(URLEncoder.encode(kv[0], StandardCharsets.UTF_8))
                .append('=')
                .append(URLEncoder.encode(kv[1], StandardCharsets.UTF_8));
        }
        HttpResponse<String> resp;
        try {
            var client = HttpClient.newBuilder()
                    .followRedirects(Redirect.NEVER)
                    .connectTimeout(REFRESH_HTTP_TIMEOUT)
                    .build();
            var req = HttpRequest.newBuilder(URI.create(p.endpoint()))
                    .timeout(REFRESH_HTTP_TIMEOUT)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(BodyPublishers.ofString(body.toString()))
                    .build();
            resp = client.send(req, BodyHandlers.ofString());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throw new RefreshFailure("token endpoint request failed: " + e);
        }
        if (resp.statusCode() / 100 != 2) {
            throw new RefreshFailure("token endpoint returned HTTP " + resp.statusCode());
        }
        Object parsed;
        try {
            parsed = SerdeJson.parse(resp.body());
        } catch (RuntimeException e) {
            throw new RefreshFailure("token endpoint response was not valid JSON");
        }
        if (!(parsed instanceof Map<?, ?> m)) {
            throw new RefreshFailure("token endpoint response missing access_token");
        }
        if (p.issuer() != null) {
            Object rawIss = m.get("issuer") != null ? m.get("issuer") : m.get("iss");
            if (rawIss instanceof String returnedIss && !returnedIss.equals(p.issuer())) {
                throw new RefreshFailure("token endpoint issuer mismatch (expected `" + p.issuer() + "`, got `" + returnedIss + "`)");
            }
        }
        if (!(m.get("access_token") instanceof String t) || t.isEmpty()) {
            throw new RefreshFailure("token endpoint response missing access_token");
        }
        return (Map<String, Object>) m;
    }

    /** {@code merge_refresh_response}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> mergeRefreshResponse(Object bag, Map<String, Object> resp) {
        var merged = bag instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
        for (String k : List.of("access_token", "token_type", "refresh_token")) {
            if (resp.get(k) instanceof String s && !s.isEmpty()) {
                merged.put(k, s);
            }
        }
        Long secs = expiresIn(resp);
        if (secs != null) {
            merged.put("expires_at", System.currentTimeMillis() + secs * 1000);
        } else {
            CatalogPage.swapRemove(merged, "expires_at");
        }
        return merged;
    }

    static Long expiresIn(Map<String, Object> resp) {
        if (!resp.containsKey("expires_in")) {
            return null;
        }
        Double n = switch (resp.get("expires_in")) {
            case Number num -> num.doubleValue();
            case String s -> parseF64(s.strip());
            case null, default -> null;
        };
        if (n == null || !Double.isFinite(n)) {
            return null;
        }
        return (long) Math.max(n, 0.0);
    }
}
