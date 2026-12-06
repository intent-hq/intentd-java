package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpRequest.Builder;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHubAuth.Slot;

/**
 * GitLab auth behind the provider-generic {@code sourceControl.*} methods
 * ({@code source_control_auth_ops.rs}, {@code gitlab_auth.rs}): instance
 * parsing, the PAT check, the OAuth device grant with its poll loop, the
 * stored credential with proactive and 401-triggered refresh, and revoke.
 *
 * <p>One credential gate serialises every mutation of the stored pair and
 * every credential read, as in the original. Port differences: there are
 * no repository-credential owners (no native retirement or prepared
 * connect writes) and no cross-process refresh lease; the daemon is the only
 * process that refreshes the pair.
 */
final class GitLabAuth {
    static final String TOKEN_ACCOUNT = "sourceControl.gitlab.token";
    static final String REFRESH_ACCOUNT = "sourceControl.gitlab.refreshToken";
    static final String EXPIRES_ACCOUNT = "sourceControl.gitlab.tokenExpiresAt";
    static final String API_BASE_ENV = "INTENTD_GITLAB_API_BASE_URI";
    static final String TOKEN_ENV = "GITLAB_TOKEN";
    static final String GITLAB_COM_CLIENT_ID = "039fc60c98dfdb1b25c2b2b00c7f07ee4f3f2d6a3b6aa5e6ec763cd0fa95a47e";
    static final long REFRESH_LEEWAY_SECS = 5 * 60;
    static final long SLOW_DOWN_BUMP_SECS = 5;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NORMAL)
            .build();

    private final SecretStore secrets;
    private final SettingsService settings;
    private final EventBus events;

    /** {@code GitlabCredentialGate}: lock order gate, then {@code this}. */
    private final ReentrantLock gate = new ReentrantLock();

    /** The device-grant slot and its instance; guarded by {@code this}. */
    private String flowHost;

    private Slot flow;
    private String startingHost;
    private long startingId;
    private final Set<String> unsupportedHosts = new HashSet<>();

    /** The secret store (the child-git policy grant lives next to the token). */
    SecretStore secrets() {
        return secrets;
    }

    GitLabAuth(SecretStore secrets, SettingsService settings, EventBus events) {
        this.secrets = secrets;
        this.settings = settings;
        this.events = events;
    }

    // ---------------------------------------------------------------- hosts

    /**
     * {@code GitlabHost}: the canonical authority, the logical instance
     * root and the transport root (a loopback fixture may move it).
     */
    record Host(String host, String logical, String base) {
        String apiBase() {
            return base + "/api/v4";
        }

        boolean isGitlabCom() {
            return logical.equals("https://gitlab.com");
        }

        /** {@code with_api_origin}: same identity, another transport. */
        Host withApiOrigin(String origin) {
            return new Host(host, logical, parse(origin).base);
        }
    }

    static String debug(String s) {
        var b = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> b.append(c);
            }
        }
        return b.append('"').toString();
    }

    static boolean loopbackHost(String host) {
        if (host.equals("localhost")) {
            return true;
        }
        String h = host.startsWith("[") && host.endsWith("]")
                ? host.substring(1, host.length() - 1)
                : host;
        boolean literal = h.contains(":") || h.matches("[0-9.]+");
        if (!literal) {
            return false;
        }
        try {
            return InetAddress.getByName(h).isLoopbackAddress();
        } catch (UnknownHostException e) {
            return false;
        }
    }

    /**
     * {@code GitlabHost::parse}: a bare host or a full root, https (http on
     * loopback only), without credentials, query or fragment; the trailing
     * slash of the path is dropped.
     */
    static Host parse(String input) {
        String trimmed = SkillService.rustTrim(input);
        if (trimmed.isEmpty()) {
            throw new ScError(Kind.CONFIG, "gitlab host is empty");
        }
        String full = trimmed.contains("://") ? trimmed : "https://" + trimmed;
        int sep = full.indexOf("://");
        String scheme = full.substring(0, sep).toLowerCase(Locale.ROOT);
        String rest = full.substring(sep + 3);
        if (!scheme.matches("[a-z][a-z0-9+.-]*")) {
            throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": relative URL without a base");
        }
        int end = 0;
        while (end < rest.length() && "/?#\\".indexOf(rest.charAt(end)) < 0) {
            end++;
        }
        String authority = rest.substring(0, end);
        String tail = rest.substring(end).replace('\\', '/');
        int q = tail.indexOf('?');
        int f = tail.indexOf('#');
        boolean hasQuery = q >= 0 && (f < 0 || q < f);
        boolean hasFragment = f >= 0;
        int pathEnd = tail.length();
        if (q >= 0) {
            pathEnd = Math.min(pathEnd, q);
        }
        if (f >= 0) {
            pathEnd = Math.min(pathEnd, f);
        }
        String path = tail.substring(0, pathEnd);
        boolean userinfo = authority.contains("@");
        String hostPort = userinfo ? authority.substring(authority.lastIndexOf('@') + 1) : authority;
        String host;
        String port = null;
        if (hostPort.startsWith("[")) {
            int close = hostPort.indexOf(']');
            if (close < 0) {
                throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": invalid IPv6 address");
            }
            host = hostPort.substring(0, close + 1).toLowerCase(Locale.ROOT);
            String after = hostPort.substring(close + 1);
            if (after.startsWith(":")) {
                port = after.substring(1);
            } else if (!after.isEmpty()) {
                throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": invalid port number");
            }
        } else {
            int colon = hostPort.lastIndexOf(':');
            if (colon >= 0) {
                host = hostPort.substring(0, colon);
                port = hostPort.substring(colon + 1);
            } else {
                host = hostPort;
            }
            host = host.toLowerCase(Locale.ROOT);
        }
        if (host.isEmpty()) {
            throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": empty host");
        }
        if (!host.startsWith("[") && !host.matches("[a-z0-9._~!$&'()*+,;=%-]+")) {
            throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": invalid domain character");
        }
        if (port != null && !port.isEmpty()) {
            if (!port.matches("[0-9]+") || port.length() > 5 || Integer.parseInt(port) > 65535) {
                throw new ScError(Kind.CONFIG, "invalid gitlab host " + debug(trimmed) + ": invalid port number");
            }
            int n = Integer.parseInt(port);
            port = (scheme.equals("https") && n == 443)
                            || (scheme.equals("http") && n == 80)
                    ? null
                    : Integer.toString(n);
        } else {
            port = null;
        }
        if (userinfo || hasQuery || hasFragment) {
            throw new ScError(Kind.CONFIG, "gitlab host must not carry credentials, a query, or a fragment");
        }
        boolean loopback = loopbackHost(host);
        if (!(scheme.equals("https") || (scheme.equals("http") && loopback))) {
            throw new ScError(Kind.CONFIG, "gitlab host " + debug(trimmed) + " must use https (got " + scheme + "; http is allowed only for loopback)");
        }
        while (path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        String auth = port == null ? host : host + ":" + port;
        String base = scheme + "://" + auth + path;
        return new Host(auth, base, base);
    }

    /** {@code parse_gitlab_host}: a bare {@code host[:port]} only. */
    static Host parseBare(String raw) {
        String trimmed = SkillService.rustTrim(raw);
        if (trimmed.isEmpty()) {
            throw RpcException.invalidParams("invalid params: host must not be empty");
        }
        boolean space = trimmed.codePoints().anyMatch(Character::isWhitespace);
        if (trimmed.contains("://")
                || trimmed.contains("/")
                || trimmed.contains("@")
                || trimmed.contains("?")
                || trimmed.contains("#")
                || space) {
            throw RpcException.invalidParams("invalid params: host must be a bare host[:port] without scheme or path (got " + debug(trimmed) + ")");
        }
        try {
            return parse(trimmed);
        } catch (ScError e) {
            throw RpcException.invalidParams("invalid params: invalid host: " + e.getMessage());
        }
    }

    /** {@code instance::ambiguous}. */
    private static boolean ambiguous(String input) {
        String folded = input.toLowerCase(Locale.ROOT);
        if (input.codePoints().anyMatch(c ->
                Character.isISOControl(c)
                        || Character.isWhitespace(c)
                        || c == '\\'
                        || c == '*')) {
            return true;
        }
        for (String s : List.of("%2e", "%2f", "%5c", "%25", "%00")) {
            if (folded.contains(s)) {
                return true;
            }
        }
        for (String seg : input.split("/", -1)) {
            if (seg.equals(".") || seg.equals("..")) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@code GitlabInstance::parse}: an unambiguous https root; returns its
     * canonical string form.
     */
    static String instanceRoot(String input) {
        if (input.isEmpty() || ambiguous(input)) {
            throw new ScError(Kind.CONFIG, "GitLab instance root is ambiguous");
        }
        String full = input.contains("://") ? input : "https://" + input;
        Host h;
        try {
            h = parse(full);
        } catch (ScError e) {
            throw new ScError(Kind.CONFIG, "GitLab requires an unambiguous HTTPS instance root");
        }
        String path = h.base.substring(h.base.indexOf("://") + 3 + h.host.length());
        if (!full.toLowerCase(Locale.ROOT).startsWith("https://") || path.contains("//")) {
            throw new ScError(Kind.CONFIG, "GitLab requires an unambiguous HTTPS instance root");
        }
        return h.base;
    }

    // --------------------------------------------------------------- target

    private String setting(String path) {
        return settings != null && settings.effective(path) instanceof String s
                ? s
                : null;
    }

    private static String nonBlank(String s) {
        return s == null || SkillService.rustTrim(s).isEmpty()
                ? null
                : SkillService.rustTrim(s);
    }

    /** {@code gitlab_api_base_override}. */
    static String envApiBase() {
        return nonBlank(System.getenv(API_BASE_ENV));
    }

    String configuredHost() {
        String h = setting("sourceControl.gitlab.host");
        return h == null ? "gitlab.com" : h;
    }

    private String apiOrigin() {
        String s = nonBlank(setting("sourceControl.gitlab.apiBaseUrl"));
        return s != null ? s : envApiBase();
    }

    private static Host originOverride(Host h, String origin) {
        try {
            return h.withApiOrigin(origin);
        } catch (ScError e) {
            throw RpcException.internal("gitlab api origin override rejected: " + e.getMessage());
        }
    }

    /**
     * The configured instance a checkout capture binds ({@code
     * logical_instance}).
     */
    String checkoutInstance() {
        return logicalInstance();
    }

    /** {@code logical_instance} of the settings. */
    private String logicalInstance() {
        Host bare;
        try {
            bare = parseBare(configuredHost());
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: invalid sourceControl.gitlab.host");
        }
        String root = setting("sourceControl.gitlab.instanceBaseUrl");
        String instance;
        try {
            instance = instanceRoot(root != null ? root : configuredHost());
        } catch (ScError e) {
            throw RpcException.invalidParams("invalid params: invalid sourceControl.gitlab.instanceBaseUrl");
        }
        if (!parse(instance).host.equals(bare.host)) {
            throw RpcException.invalidParams("invalid params: GitLab instanceBaseUrl and host must name the same authority");
        }
        return instance;
    }

    /**
     * {@code resolve_source_control_target(_for_instance)} for GitLab: the
     * named or bound host; the transport override applies to the bound host
     * only.
     */
    Host resolve(String host, String instanceBaseUrl) {
        String origin = apiOrigin();
        if (instanceBaseUrl != null) {
            Host target;
            try {
                target = parse(instanceRoot(instanceBaseUrl));
            } catch (ScError e) {
                throw RpcException.invalidParams("invalid params: invalid HTTPS GitLab instanceBaseUrl");
            }
            if (host != null && !parseBare(host).host.equals(target.host)) {
                throw RpcException.invalidParams("invalid params: GitLab host and instanceBaseUrl must name the same authority");
            }
            if (bound(target) && origin != null) {
                try {
                    target = target.withApiOrigin(origin);
                } catch (ScError e) {
                    throw GitHub.toRpc(e);
                }
            }
            return target;
        }
        String h = host == null ? null : nonBlank(host);
        Host boundHost;
        try {
            boundHost = parseBare(configuredHost());
        } catch (RpcException e) {
            throw RpcException.internal("sourceControl.gitlab.host is invalid: " + e.getMessage());
        }
        Host resolved = h == null ? boundHost : parseBare(h);
        boolean isBound = resolved.host.equals(boundHost.host);
        if (isBound && origin != null) {
            resolved = originOverride(resolved, origin);
        }
        if (isBound && setting("sourceControl.gitlab.instanceBaseUrl") != null) {
            Host root = parse(logicalInstance());
            if (origin != null) {
                try {
                    root = root.withApiOrigin(origin);
                } catch (ScError e) {
                    throw GitHub.toRpc(e);
                }
            }
            return root;
        }
        return resolved;
    }

    /** {@code gitlab_host_is_bound}, read now. */
    boolean bound(Host h) {
        try {
            return parseBare(configuredHost()).host.equals(h.host);
        } catch (RpcException e) {
            return false;
        }
    }

    /** {@code resolve_client_id}. */
    String clientId(Host h) {
        String configured = nonBlank(setting("sourceControl.gitlab.oauthClientId"));
        if (configured != null) {
            return configured;
        }
        return h.isGitlabCom() && !GITLAB_COM_CLIENT_ID.isEmpty()
                ? GITLAB_COM_CLIENT_ID
                : null;
    }

    // ----------------------------------------------------------------- http

    record Resp(int status, String body) {}

    static String reason(int status) {
        return switch (status) {
            case 400 -> "400 Bad Request";
            case 401 -> "401 Unauthorized";
            case 403 -> "403 Forbidden";
            case 404 -> "404 Not Found";
            case 422 -> "422 Unprocessable Entity";
            case 429 -> "429 Too Many Requests";
            case 500 -> "500 Internal Server Error";
            case 502 -> "502 Bad Gateway";
            case 503 -> "503 Service Unavailable";
            default -> Integer.toString(status);
        };
    }

    private static Resp send(Builder b) {
        try {
            HttpResponse<byte[]> r = CLIENT.send(b.timeout(GitHub.READ_TIMEOUT)
                    .header("User-Agent", "intentd")
                    .build(),
                    BodyHandlers.ofByteArray());
            return new Resp(r.statusCode(), new String(r.body(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new ScError(Kind.API, "gitlab request failed: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ScError(Kind.API, "gitlab request failed: interrupted");
        } catch (IllegalArgumentException e) {
            throw new ScError(Kind.CONFIG, "gitlab http client: " + e.getMessage());
        }
    }

    static Resp postForm(String url, Map<String, String> form) {
        var body = new StringBuilder();
        for (var e : form.entrySet()) {
            if (!body.isEmpty()) {
                body.append('&');
            }
            body.append(URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8))
                .append('=')
                .append(URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8));
        }
        return send(HttpRequest.newBuilder(URI.create(url))
                .header("Accept", "application/json")
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(BodyPublishers.ofString(body.toString())));
    }

    static Resp getBearer(String url, String token) {
        return send(HttpRequest.newBuilder(URI.create(url))
                .header("Accept", "application/json")
                .header("Authorization", "Bearer " + token)
                .GET());
    }

    static Object json(Resp r, String what) {
        try {
            return Json.parse(r.body);
        } catch (RuntimeException e) {
            throw new ScError(Kind.DECODE, what
                    + " ("
                    + reason(r.status)
                    + ") is not json: "
                    + e.getMessage());
        }
    }

    static String oauthSummary(Object body) {
        String code = body instanceof Map<?, ?> m && m.get("error") instanceof String s
                ? s
                : "unknown error";
        if (body instanceof Map<?, ?> m && m.get("error_description") instanceof String d && !d.isEmpty()) {
            return code + ": " + d;
        }
        return code;
    }

    // ----------------------------------------------------------------- user

    /** {@code GitlabUser}. */
    record User(long id, String username, String name,
                String avatarUrl) {
        Map<String, Object> wire() {
            return userWire(Long.toUnsignedString(id), username, name, avatarUrl);
        }
    }

    /** {@code source_control_user}: optional fields omitted when empty. */
    static Map<String, Object> userWire(String id, String login, String name,
            String avatar) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("login", login);
        if (name != null && !name.isEmpty()) {
            m.put("displayName", name);
        }
        if (avatar != null && !avatar.isEmpty()) {
            m.put("avatarUrl", avatar);
        }
        return m;
    }

    private static User decodeUser(Object body) {
        if (!(body instanceof Map<?, ?> m)) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: invalid type: expected struct GitlabUser");
        }
        if (!(m.get("id") instanceof Long id) || id < 0) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: missing or invalid field `id`");
        }
        if (!(m.get("username") instanceof String username)) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: missing or invalid field `username`");
        }
        Object name = m.get("name");
        if (name != null && !(name instanceof String)) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: invalid type for `name`");
        }
        Object avatar = m.containsKey("avatarUrl") ? m.get("avatarUrl") : m.get("avatar_url");
        if (avatar != null && !(avatar instanceof String)) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: invalid type for `avatarUrl`");
        }
        return new User(id, username, (String) name, (String) avatar);
    }

    /**
     * {@code validate_pat}: {@code GET /user} must succeed; scopes the
     * instance reports must include {@code api}.
     */
    static User validate(Host h, String token) {
        return validateWithScopes(h, token).user();
    }

    record Validated(User user, List<String> scopes) {}

    /** {@code validate_pat_with_scopes}: the user and the reported scopes. */
    static Validated validateWithScopes(Host h, String token) {
        String t = SkillService.rustTrim(token);
        if (t.isEmpty()) {
            throw new ScError(Kind.AUTH, "gitlab token is empty");
        }
        Resp r = getBearer(h.apiBase() + "/user", t);
        switch (r.status) {
            case 401, 403 ->
                    throw new ScError(Kind.AUTH, "gitlab rejected the token for " + h.host + " (" + reason(r.status) + ")");
            case 429 -> throw new ScError(Kind.RATE_LIMITED, "gitlab rate limited the token check for " + h.host);
            default -> {
                if (r.status < 200 || r.status >= 300) {
                    throw new ScError(Kind.API, "gitlab user lookup on " + h.host + " failed (" + reason(r.status) + ")");
                }
            }
        }
        Object body;
        try {
            body = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab user response: " + e.getMessage());
        }
        User user = decodeUser(body);
        List<String> scopes = null;
        try {
            Resp s = getBearer(h.apiBase() + "/personal_access_tokens/self", t);
            if (s.status >= 200 && s.status < 300) {
                Object sb;
                try {
                    sb = Json.parse(s.body);
                } catch (RuntimeException e) {
                    sb = null;
                }
                if (sb instanceof Map<?, ?> m && m.get("scopes") instanceof List<?> list) {
                    scopes = new ArrayList<>();
                    for (Object o : list) {
                        if (o instanceof String str) {
                            scopes.add(str);
                        }
                    }
                }
            }
        } catch (ScError ignored) {
            // An unreported scope set is not failed closed.
        }
        if (scopes != null && !scopes.contains("api")) {
            throw new ScError(Kind.AUTH, "gitlab token for "
                    + h.host
                    + " lacks the `api` scope (has: "
                    + (scopes.isEmpty() ? "none" : String.join(", ", scopes))
                    + ")");
        }
        return new Validated(user, scopes);
    }

    // ---------------------------------------------------------------- store

    private String load(String account) {
        return secrets.load(account);
    }

    private String storedToken() {
        String t = load(TOKEN_ACCOUNT);
        return t == null || SkillService.rustTrim(t).isEmpty()
                ? null
                : t;
    }

    /** {@code StoredCredential}: 0 none, 1 PAT, 2 device grant. */
    private record Cred(int kind, Long expiresAt) {
        boolean needsRefresh() {
            return kind == 2 && expiresAt != null && System.currentTimeMillis() / 1000 + REFRESH_LEEWAY_SECS >= expiresAt;
        }
    }

    private Cred storedCredential() {
        if (storedToken() == null) {
            return new Cred(0, null);
        }
        String refresh = load(REFRESH_ACCOUNT);
        if (refresh == null || SkillService.rustTrim(refresh).isEmpty()) {
            return new Cred(1, null);
        }
        String exp = load(EXPIRES_ACCOUNT);
        Long at = null;
        if (exp != null) {
            try {
                at = Long.parseUnsignedLong(SkillService.rustTrim(exp));
            } catch (NumberFormatException ignored) {
                // No recorded expiry.
            }
        }
        return new Cred(2, at);
    }

    private void persist(String access, String refresh, Long expiresAt) {
        try {
            secrets.store(TOKEN_ACCOUNT, access);
            if (refresh != null) {
                secrets.store(REFRESH_ACCOUNT, refresh);
            } else {
                secrets.delete(REFRESH_ACCOUNT);
            }
            if (expiresAt != null) {
                secrets.store(EXPIRES_ACCOUNT, Long.toUnsignedString(expiresAt));
            } else {
                secrets.delete(EXPIRES_ACCOUNT);
            }
        } catch (IOException e) {
            throw new ScError(Kind.API, "could not persist gitlab token: " + e.getMessage());
        }
    }

    private void deleteStored() {
        try {
            secrets.delete(TOKEN_ACCOUNT);
            secrets.delete(REFRESH_ACCOUNT);
            secrets.delete(EXPIRES_ACCOUNT);
        } catch (IOException e) {
            throw RpcException.internal("could not delete gitlab token: " + e.getMessage());
        }
    }

    // --------------------------------------------------------------- events

    void publishChanged(String host, String status) {
        if (events == null) {
            return;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("provider", "gitlab");
        m.put("host", host);
        m.put("status", status);
        events.publish("sourceControl:auth-changed", "", m);
    }

    /** {@code bind_gitlab_host_owned}: fail-soft. */
    private void bindHost(String host) {
        if (settings == null || host.equals(setting("sourceControl.gitlab.host"))) {
            return;
        }
        try {
            settings.applyInternal("sourceControl.gitlab.host", host);
        } catch (RuntimeException e) {
            System.err.println("could not persist sourceControl.gitlab.host: " + e.getMessage());
        }
    }

    // -------------------------------------------------------------- refresh

    private enum RefreshFailure {
        NONE,
        UNRECOVERABLE,
        TRANSIENT
    }

    record Grant(String access, String refresh, Long expiresAt) {}

    /** {@code parse_poll_response}: a grant, or null with {@code state}. */
    static Grant authorized(Object body) {
        if (body instanceof Map<?, ?> m && m.get("access_token") instanceof String t && !t.isEmpty()) {
            String refresh = m.get("refresh_token") instanceof String r && !r.isEmpty()
                    ? r
                    : null;
            Long exp = m.get("expires_in") instanceof Long l && l >= 0
                    ? System.currentTimeMillis() / 1000 + l
                    : null;
            return new Grant(t, refresh, exp);
        }
        return null;
    }

    /**
     * {@code refresh_under_lease}: exchange the stored refresh token and
     * persist the rotated pair only while the stored refresh token is still
     * the one exchanged. The caller holds the gate.
     */
    private RefreshFailure refresh(Host h) {
        String before = load(REFRESH_ACCOUNT);
        String client = clientId(h);
        if (client == null) {
            return RefreshFailure.UNRECOVERABLE;
        }
        Grant grant;
        try {
            if (before == null || SkillService.rustTrim(before).isEmpty()) {
                throw new ScError(Kind.AUTH, "no gitlab refresh token stored for " + h.host);
            }
            var form = new LinkedHashMap<String, String>();
            form.put("client_id", client);
            form.put("refresh_token", before);
            form.put("grant_type", "refresh_token");
            Resp r = postForm(h.base + "/oauth/token", form);
            Object body = json(r, "gitlab token refresh response");
            if (r.status < 200 || r.status >= 300) {
                String summary = oauthSummary(body);
                String err = body instanceof Map<?, ?> m && m.get("error") instanceof String s
                        ? s
                        : "";
                if (List.of("invalid_grant", "invalid_client", "unauthorized_client").contains(err)) {
                    throw new ScError(Kind.AUTH, "gitlab refused to refresh the token for " + h.host + ": " + summary);
                }
                throw new ScError(Kind.API, "gitlab token refresh on "
                        + h.host
                        + " failed ("
                        + reason(r.status)
                        + "): "
                        + summary);
            }
            Grant g = authorized(body);
            if (g == null) {
                throw new ScError(Kind.DECODE, "unexpected gitlab token refresh response");
            }
            grant = new Grant(g.access, g.refresh != null ? g.refresh : before, g.expiresAt);
        } catch (ScError e) {
            if (e.kind == Kind.AUTH && !Objects.equals(load(REFRESH_ACCOUNT), before)) {
                return RefreshFailure.TRANSIENT;
            }
            if (e.kind == Kind.AUTH || e.kind == Kind.CONFIG) {
                System.err.println("gitlab token refresh refused: " + e.getMessage());
                return RefreshFailure.UNRECOVERABLE;
            }
            System.err.println("gitlab token refresh failed: " + e.getMessage());
            return RefreshFailure.TRANSIENT;
        }
        if (!Objects.equals(load(REFRESH_ACCOUNT), before)) {
            return RefreshFailure.TRANSIENT;
        }
        try {
            persist(grant.access, grant.refresh, grant.expiresAt);
        } catch (ScError e) {
            throw RpcException.internal(e.getMessage());
        }
        return RefreshFailure.NONE;
    }

    // ---------------------------------------------------------------- probe

    enum Outcome {
        NOT_CONFIGURED,
        CONFIGURED,
        REJECTED
    }

    record Probe(Outcome outcome, User user, String method) {}

    private static final Probe NOT_CONFIGURED = new Probe(Outcome.NOT_CONFIGURED, null, null);

    private record Loaded(String token, String method) {}

    /** {@code load_gitlab_token}: the stored slot, then {@code GITLAB_TOKEN}. */
    private Loaded loadToken(Cred c) {
        if (c.kind != 0) {
            String t = storedToken();
            if (t != null) {
                return new Loaded(t, c.kind == 2 ? "device" : "pat");
            }
        }
        String env = nonBlank(System.getenv(TOKEN_ENV));
        return env == null ? null : new Loaded(env, "env");
    }

    /** The probe's receipt: the stored token it read is still stored. */
    private boolean current(Host h, Loaded l, BooleanSupplier bound) {
        gate.lock();
        try {
            return bound.getAsBoolean() && (l.method.equals("env") || Objects.equals(storedToken(), l.token));
        } finally {
            gate.unlock();
        }
    }

    /**
     * {@code probe_gitlab}: probe the bound host's credential against
     * {@code GET /user} with a proactive refresh of a near-expiry device
     * grant and one refresh-and-retry on a 401.
     */
    Probe probe(Host h) {
        BooleanSupplier isBound = () -> bound(h);
        Loaded l;
        boolean refreshed = false;
        gate.lock();
        try {
            if (!isBound.getAsBoolean()) {
                return NOT_CONFIGURED;
            }
            Cred c = storedCredential();
            if (c.needsRefresh()) {
                RefreshFailure f = refresh(h);
                switch (f) {
                    case NONE -> {
                        refreshed = true;
                        c = storedCredential();
                    }
                    case UNRECOVERABLE -> {
                        deleteStored();
                        publishChanged(h.host, "expired");
                        return NOT_CONFIGURED;
                    }
                    case TRANSIENT -> {}
                }
            }
            l = loadToken(c);
            if (l == null) {
                return NOT_CONFIGURED;
            }
        } finally {
            gate.unlock();
        }
        User user;
        try {
            user = validate(h, l.token);
            if (!current(h, l, isBound)) {
                return NOT_CONFIGURED;
            }
            return new Probe(Outcome.CONFIGURED, user, l.method);
        } catch (ScError e) {
            if (!current(h, l, isBound)) {
                return NOT_CONFIGURED;
            }
            if (e.kind != Kind.AUTH) {
                throw GitHub.toRpc(e);
            }
            if (!l.method.equals("device") || refreshed) {
                return new Probe(Outcome.REJECTED, null, null);
            }
        }
        Loaded retry;
        gate.lock();
        try {
            if (!isBound.getAsBoolean() || !Objects.equals(storedToken(), l.token)) {
                return NOT_CONFIGURED;
            }
            switch (refresh(h)) {
                case NONE -> {}
                case UNRECOVERABLE -> {
                    deleteStored();
                    publishChanged(h.host, "expired");
                    return NOT_CONFIGURED;
                }
                case TRANSIENT -> {
                    return new Probe(Outcome.REJECTED, null, null);
                }
            }
            retry = loadToken(storedCredential());
            if (retry == null) {
                return NOT_CONFIGURED;
            }
        } finally {
            gate.unlock();
        }
        try {
            user = validate(h, retry.token);
            if (!current(h, retry, isBound)) {
                return NOT_CONFIGURED;
            }
            return new Probe(Outcome.CONFIGURED, user, retry.method);
        } catch (ScError e) {
            if (!current(h, retry, isBound)) {
                return NOT_CONFIGURED;
            }
            if (e.kind != Kind.AUTH) {
                throw GitHub.toRpc(e);
            }
        }
        gate.lock();
        try {
            if (isBound.getAsBoolean() && Objects.equals(storedToken(), retry.token)) {
                deleteStored();
                publishChanged(h.host, "expired");
            }
        } finally {
            gate.unlock();
        }
        return NOT_CONFIGURED;
    }

    /**
     * {@code gitlab_proof_token_owned}: the stored token of the bound host
     * after the proactive refresh; never {@code GITLAB_TOKEN}.
     */
    String proofToken(Host h) {
        gate.lock();
        try {
            if (!bound(h)) {
                throw IdentityProofs.notConnected(false);
            }
            Cred c = storedCredential();
            if (c.needsRefresh()) {
                switch (refresh(h)) {
                    case NONE -> c = storedCredential();
                    case UNRECOVERABLE -> {
                        deleteStored();
                        publishChanged(h.host, "expired");
                        throw IdentityProofs.notConnected(false);
                    }
                    case TRANSIENT -> {}
                }
            }
            String t = c.kind == 0 ? null : storedToken();
            if (t == null) {
                throw IdentityProofs.notConnected(false);
            }
            return t;
        } finally {
            gate.unlock();
        }
    }

    // ------------------------------------------------------------- methods

    static RpcException unauthorized(String host) {
        var d = new LinkedHashMap<String, Object>();
        d.put("code", "source-control-unauthorized");
        d.put("provider", "gitlab");
        d.put("host", host);
        return new RpcException(RpcException.INTERNAL, "gitlab host " + host + " rejected the credential", d);
    }

    static RpcException unsupported(String host) {
        var d = new LinkedHashMap<String, Object>();
        d.put("code", "device-grant-unsupported");
        d.put("provider", "gitlab");
        d.put("host", host);
        return new RpcException(RpcException.INTERNAL, "device grant unsupported on gitlab host " + host, d);
    }

    /** {@code sourceControl.authStatus} for GitLab. */
    Map<String, Object> authStatus(Host h) {
        String client = clientId(h);
        Probe p = probe(h);
        boolean configured = p.outcome == Outcome.CONFIGURED;
        var out = new LinkedHashMap<String, Object>();
        synchronized (this) {
            Slot s = flow != null && flowHost.equals(h.logical)
                    ? flow
                    : null;
            out.put("isConfigured", configured);
            out.put("oauthUrl",
                    s != null && s.live()
                            ? s.verificationUri
                            : "");
            out.put("configuredButNeedsUpdate", false);
            out.put("updatedScopes", "");
            out.put("deviceFlow", s == null ? null : GitHubAuth.flowWire(s));
            out.put("provider", "gitlab");
            out.put("host", h.host);
            out.put("method", configured ? p.method : null);
            if (configured) {
                out.put("user", p.user.wire());
            }
            out.put("deviceGrantSupported", client != null && !unsupportedHosts.contains(h.logical));
        }
        out.put("instanceBaseUrl", h.logical);
        return out;
    }

    /** {@code sourceControl.getUser} for GitLab. */
    Map<String, Object> getUser(Host h) {
        Probe p = probe(h);
        var out = new LinkedHashMap<String, Object>();
        switch (p.outcome) {
            case CONFIGURED -> out.put("user", p.user.wire());
            case NOT_CONFIGURED -> out.put("user", null);
            case REJECTED -> throw unauthorized(h.host);
        }
        return out;
    }

    /**
     * {@code gitlab_connect_pat}: validate, persist, clear any device
     * flow, bind the host and announce {@code authorized}, all in one hold
     * of the gate.
     */
    Map<String, Object> connectPat(Host h, String token) {
        try {
            validate(h, token);
        } catch (ScError e) {
            if (e.kind == Kind.AUTH) {
                throw unauthorized(h.host);
            }
            throw GitHub.toRpc(e);
        }
        gate.lock();
        try {
            try {
                persist(token, null, null);
            } catch (ScError e) {
                throw RpcException.internal("source control api error: could not persist gitlab token: " + e.detail);
            }
            synchronized (this) {
                flow = null;
                flowHost = null;
                startingHost = null;
            }
            bindHost(h.host);
            publishChanged(h.host, "authorized");
        } finally {
            gate.unlock();
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("method", "pat");
        return out;
    }

    /** {@code gitlab_cancel_auth}: a starting or pending flow of the host. */
    synchronized Map<String, Object> cancel(Host h) {
        boolean starting = h.logical.equals(startingHost);
        boolean device = flow != null && flowHost.equals(h.logical) && flow.phase.equals("pending");
        if (starting) {
            startingHost = null;
        }
        if (device) {
            flow = null;
            flowHost = null;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("cancelled", starting || device);
        return out;
    }

    /**
     * {@code gitlab_revoke_owned}: forget the host's flow; delete the
     * stored credential only when the host is bound and something is stored.
     */
    Map<String, Object> revoke(Host h) {
        gate.lock();
        try {
            synchronized (this) {
                if (flow != null && flowHost.equals(h.logical)) {
                    flow = null;
                    flowHost = null;
                }
                if (h.logical.equals(startingHost)) {
                    startingHost = null;
                }
            }
            if (bound(h) && storedCredential().kind != 0) {
                deleteStored();
                publishChanged(h.host, "revoked");
            }
        } finally {
            gate.unlock();
        }
        return Map.of("ok", true);
    }

    record Codes(String deviceCode, String userCode, String uri,
                 long expiresIn, long interval) {}

    /** {@code start_device_grant_with_store}. */
    static Codes startGrant(Host h, String clientId) {
        var form = new LinkedHashMap<String, String>();
        form.put("client_id", clientId);
        form.put("scope", "api");
        Resp r = postForm(h.base + "/oauth/authorize_device", form);
        if (r.status == 404) {
            throw new ScError(Kind.NOT_FOUND, "\u0000unsupported");
        }
        Object body = json(r, "gitlab device authorization response");
        if (r.status < 200 || r.status >= 300) {
            if (body instanceof Map<?, ?> m && "unauthorized_client".equals(m.get("error"))) {
                throw new ScError(Kind.NOT_FOUND, "\u0000unsupported");
            }
            throw new ScError(Kind.API, "gitlab device authorization failed (" + reason(r.status) + "): " + oauthSummary(body));
        }
        if (!(body instanceof Map<?, ?> m)
                || !(m.get("device_code") instanceof String deviceCode)
                || !(m.get("user_code") instanceof String userCode)
                || !(m.get("verification_uri") instanceof String uri)
                || !(m.get("expires_in") instanceof Long expiresIn)
                || expiresIn < 0) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab device authorization response: missing field");
        }
        Object iv = m.get("interval");
        long interval = 5;
        if (iv instanceof Long l && l >= 0) {
            interval = l;
        } else if (iv != null) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab device authorization response: invalid interval");
        }
        Object complete = m.get("verification_uri_complete");
        if (complete != null && !(complete instanceof String)) {
            throw new ScError(Kind.DECODE, "unrecognized gitlab device authorization response: invalid verification_uri_complete");
        }
        return new Codes(deviceCode, userCode, complete instanceof String c ? c : uri,
                expiresIn, interval);
    }

    /**
     * {@code gitlab_connect_device}: the live flow of the host, else a new
     * grant whose poll loop runs in the background.
     */
    Map<String, Object> connectDevice(Host h) {
        long id;
        String client;
        synchronized (this) {
            if (flow != null && flowHost.equals(h.logical) && flow.live()) {
                return GitHubAuth.connectResponse(flow);
            }
            flow = null;
            flowHost = null;
            startingHost = null;
            if (unsupportedHosts.contains(h.logical)) {
                throw unsupported(h.host);
            }
            client = clientId(h);
            if (client == null) {
                throw unsupported(h.host);
            }
            id = GitHubAuth.nextFlowId();
            startingHost = h.logical;
            startingId = id;
        }
        Codes codes = null;
        ScError failure = null;
        try {
            codes = startGrant(h, client);
        } catch (ScError e) {
            failure = e;
        }
        synchronized (this) {
            if (!(h.logical.equals(startingHost) && startingId == id)) {
                if (flow != null && flowHost.equals(h.logical) && flow.live()) {
                    return GitHubAuth.connectResponse(flow);
                }
                throw RpcException.internal("GitLab device authorization was cancelled or superseded");
            }
            startingHost = null;
            if (failure != null) {
                if (failure.kind == Kind.NOT_FOUND && failure.detail.equals("\u0000unsupported")) {
                    unsupportedHosts.add(h.logical);
                    throw unsupported(h.host);
                }
                throw GitHub.toRpc(failure);
            }
            var s = new Slot(id, codes.userCode, codes.uri, codes.interval, System.nanoTime() + codes.expiresIn * 1_000_000_000L);
            flow = s;
            flowHost = h.logical;
            Codes c = codes;
            Thread.ofVirtual()
                    .name("gitlab-device-grant")
                    .start(() -> poll(s, h, client, c.deviceCode));
            return GitHubAuth.connectResponse(s);
        }
    }

    private synchronized boolean resident(long flowId) {
        return flow != null && flow.flowId == flowId;
    }

    /** {@code run_gitlab_poll_loop}. */
    private void poll(Slot s, Host h, String client,
                      String deviceCode) {
        long interval = s.interval;
        int errors = 0;
        String phase;
        while (true) {
            long remainingMs = (s.deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remainingMs <= 0) {
                phase = "expired";
                break;
            }
            try {
                Thread.sleep(Math.min(Math.max(1, interval) * 1000L, remainingMs));
            } catch (InterruptedException e) {
                return;
            }
            gate.lock();
            try {
                if (!resident(s.flowId)) {
                    return;
                }
                if (System.nanoTime() >= s.deadlineNanos) {
                    phase = "expired";
                    break;
                }
                Object body;
                try {
                    var form = new LinkedHashMap<String, String>();
                    form.put("client_id", client);
                    form.put("device_code", deviceCode);
                    form.put("grant_type", "urn:ietf:params:oauth:grant-type:device_code");
                    Resp r = postForm(h.base + "/oauth/token", form);
                    body = json(r, "gitlab device token response");
                    Grant g = authorized(body);
                    if (g != null) {
                        synchronized (this) {
                            if (flow == null || flow.flowId != s.flowId) {
                                return;
                            }
                        }
                        try {
                            persist(g.access, g.refresh, g.expiresAt);
                        } catch (ScError e) {
                            phase = "error";
                            break;
                        }
                        synchronized (this) {
                            flow = null;
                            flowHost = null;
                        }
                        bindHost(h.host);
                        publishChanged(h.host, "authorized");
                        return;
                    }
                    String error = body instanceof Map<?, ?> m && m.get("error") instanceof String e
                            ? e
                            : null;
                    if (error == null) {
                        throw new ScError(Kind.DECODE, "unrecognized gitlab device-grant poll response");
                    }
                    switch (error) {
                        case "authorization_pending" -> errors = 0;
                        case "slow_down" -> {
                            errors = 0;
                            long bumped = interval + SLOW_DOWN_BUMP_SECS;
                            Map<?, ?> m = (Map<?, ?>) body;
                            long hinted = m.get("interval") instanceof Long l && l >= 0
                                    ? l
                                    : bumped;
                            interval = Math.max(hinted, bumped);
                        }
                        case "expired_token", "access_denied" -> {}
                        default -> throw new ScError(Kind.API, "gitlab device grant error: " + oauthSummary(body));
                    }
                    if (error.equals("expired_token") || error.equals("access_denied")) {
                        phase = error.equals("expired_token") ? "expired" : "denied";
                        break;
                    }
                } catch (ScError e) {
                    if (++errors >= GitHubAuth.MAX_CONSECUTIVE_POLL_ERRORS) {
                        phase = "error";
                        break;
                    }
                }
            } finally {
                gate.unlock();
            }
        }
        gate.lock();
        try {
            synchronized (this) {
                if (flow == null || flow.flowId != s.flowId) {
                    return;
                }
                flow.phase = phase;
            }
            publishChanged(h.host, phase);
        } finally {
            gate.unlock();
        }
    }
}
