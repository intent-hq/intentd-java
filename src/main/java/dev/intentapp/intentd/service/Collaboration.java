package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHubAuth.Slot;
import dev.intentapp.intentd.service.GitLabAuth.Grant;
import dev.intentapp.intentd.service.GitLabAuth.Host;
import dev.intentapp.intentd.service.IdentityProofs.Created;
import dev.intentapp.intentd.store.Store;

/**
 * The collaboration identity ({@code identity.*}, {@code
 * collaboration_auth_ops.rs}): a forge account the primary person signs in
 * with to collaborate, kept apart from the repository credential in its own
 * secrets file per (primary principal, provider, instance). GitHub uses the
 * device flow with the {@code gist} scope; GitLab the device grant or a PAT
 * with {@code api}. {@code identity.select} makes the verified account the
 * primary principal's identity.
 *
 * <p>Port differences: the owner tasks that keep a write's outcome through
 * daemon shutdown are not ported (writes are synchronous under the
 * credential's gate). A selection publishes the presence update
 * ({@code presence_profile_changed}).
 */
final class Collaboration {
    static final String ACCOUNT = "identity.account";
    static final List<String> GITHUB_SCOPES = List.of("gist");
    static final List<String> GITLAB_SCOPES = List.of("api");

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    private final Store store;
    private final SecretStore secrets;
    private final SettingsService settings;
    private final EventBus events;
    private final GitLabAuth gitlab;
    private final PrincipalService principals;
    private final Map<String, Entry> entries = new HashMap<>();

    /** {@code identity_transition}. */
    private final ReentrantLock transition = new ReentrantLock();

    Collaboration(Store store, SecretStore secrets, SettingsService settings,
                  EventBus events, GitLabAuth gitlab, PrincipalService principals) {
        this.store = store;
        this.secrets = secrets;
        this.settings = settings;
        this.events = events;
        this.gitlab = gitlab;
        this.principals = principals;
    }

    /** {@code Credential}: guarded by {@code gate} (IO) and itself (state). */
    static final class Entry {
        final SecretStore store;
        final ReentrantLock gate = new ReentrantLock();
        long generation;
        Slot flow;
        String flowId = "";
        boolean unsupported;

        Entry(SecretStore store) {
            this.store = store;
        }
    }

    /** {@code Target}: GitHub when {@code host} is null. */
    record Target(Host host) {
        boolean github() {
            return host == null;
        }

        String provider() {
            return github() ? "github" : "gitlab";
        }

        String hostName() {
            return github() ? "github.com" : host.host();
        }

        String tokenAccount() {
            return github() ? GitHub.SECRET_ACCOUNT : GitLabAuth.TOKEN_ACCOUNT;
        }

        List<String> scopes() {
            return github() ? GITHUB_SCOPES : GITLAB_SCOPES;
        }

        RpcException notConnected() {
            return github() ? identityProof("github-not-connected", "internal error: GitHub is not connected — sign in (github.connect) before proving your identity") : identityProof("gitlab-not-connected", "internal error: GitLab is not connected for this host — sign in (sourceControl.connect) before proving your identity");
        }
    }

    static RpcException identityProof(String code, String message) {
        return new RpcException(RpcException.INTERNAL, message, Map.of("code", code));
    }

    static RpcException mismatch() {
        return new RpcException(RpcException.INVALID_PARAMS, "collaboration identity does not match the selected account",
                Map.of("code", "identity-mismatch"));
    }

    static RpcException inUse() {
        return new RpcException(RpcException.INVALID_PARAMS, "collaboration identity is already bound to another principal",
                Map.of("code", "identity-in-use"));
    }

    static RpcException unauthorized(Target t) {
        var d = new LinkedHashMap<String, Object>();
        d.put("code", "source-control-unauthorized");
        d.put("provider", t.provider());
        d.put("host", t.hostName());
        return new RpcException(RpcException.INTERNAL, t.provider() + " host " + t.hostName() + " rejected the credential", d);
    }

    void register(Router router) {
        router.register("identity.authStatus",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    return status(target(ph[0], ph[1]), false);
                });
        router.register("identity.getUser",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    return status(target(ph[0], ph[1]), true);
                });
        router.register(
                "identity.connect",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    String method = optStrStrict(p, "method");
                    String token = optStrStrict(p, "token");
                    return connect(ph[0], ph[1], method, token);
                });
        router.register("identity.cancelAuth",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    String flowId = requireStr(p, "flowId");
                    return cancel(target(ph[0], ph[1]), flowId);
                });
        router.register("identity.revoke",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    return revoke(target(ph[0], ph[1]));
                });
        router.register("identity.select",
                (p, c) -> {
                    String[] ph = providerHost(p);
                    String external = requireStr(p, "externalUserId");
                    return select(target(ph[0], ph[1]), external);
                });
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    private static String optStrStrict(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null || v instanceof String) {
            return (String) v;
        }
        throw RpcException.invalidParams(name + " must be a string");
    }

    private static String[] providerHost(Params p) {
        return new String[] {requireStr(p, "provider"), optStrStrict(p, "host")};
    }

    // --------------------------------------------------------------- targets

    /** {@code collaboration_target}: gitlab.com is the default instance. */
    private static Target target(String provider, String host) {
        boolean isGitlab = switch (SkillService.rustTrim(provider)) {
            case "github" -> false;
            case "gitlab" -> true;
            default ->
                    throw RpcException.invalidParams("invalid params: provider must be \"github\" or \"gitlab\" (got " + GitLabAuth.debug(SkillService.rustTrim(provider)) + ")");
        };
        String h = host == null ? null : SkillService.rustTrim(host);
        if (h != null && h.isEmpty()) {
            h = null;
        }
        if (!isGitlab) {
            if (h != null) {
                throw RpcException.invalidParams("invalid params: host is only accepted for provider \"gitlab\" (got " + GitLabAuth.debug(h) + ")");
            }
            return new Target(null);
        }
        return new Target(h == null ? GitLabAuth.parseBare("gitlab.com") : GitLabAuth.parseBare(h));
    }

    /**
     * {@code collaboration_connect_target}: the configured API override for
     * the configured instance, the environment seam for gitlab.com.
     */
    private Target connectTarget(String provider, String host) {
        Target t = target(provider, host);
        if (t.github()) {
            return t;
        }
        String origin = null;
        if (gitlab.bound(t.host())) {
            String s = settings != null && settings.effective("sourceControl.gitlab.apiBaseUrl") instanceof String v
                    ? v
                    : null;
            origin = s == null || SkillService.rustTrim(s).isEmpty()
                    ? null
                    : s;
        }
        if (origin == null && t.host()
                               .host()
                               .equals("gitlab.com")) {
            origin = GitLabAuth.envApiBase();
        }
        if (origin == null) {
            return t;
        }
        try {
            return new Target(t.host().withApiOrigin(origin));
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
    }

    private String clientId(Target t) {
        if (t.github()) {
            return settings != null && settings.effective("sourceControl.github.oauthClientId") instanceof String s
                    ? s
                    : GitHubAuth.DEFAULT_CLIENT_ID;
        }
        if (gitlab.bound(t.host())) {
            return gitlab.clientId(t.host());
        }
        return t.host().isGitlabCom() ? GitLabAuth.GITLAB_COM_CLIENT_ID : null;
    }

    /** {@code collaboration_credential}: one private store per target. */
    private synchronized Entry entry(Target t) {
        String primary = store.primaryPrincipalId();
        String key = primary
                + "\0"
                + t.provider()
                + "\0"
                + t.hostName()
                + "\0collaboration";
        return entries.computeIfAbsent(key,
                k -> {
                    String digest;
                    try {
                        digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(k.getBytes(StandardCharsets.UTF_8)));
                    } catch (NoSuchAlgorithmException e) {
                        throw new IllegalStateException(e);
                    }
                    Path dir = Path.of(secrets.file() + ".collaboration");
                    try {
                        return new Entry(SecretStore.atFile(dir.resolve(digest + ".json")));
                    } catch (IOException e) {
                        throw RpcException.internal("collaboration credential IO failed");
                    }
                });
    }

    private void event(Target t, String status, String flowId) {
        if (events == null) {
            return;
        }
        var d = new LinkedHashMap<String, Object>();
        d.put("provider", t.provider());
        d.put("host", t.hostName());
        d.put("purpose", "collaboration");
        d.put("status", status);
        if (flowId != null) {
            d.put("flowId", flowId);
        }
        events.publish("identity:auth-changed", "", d);
    }

    // --------------------------------------------------------------- account

    /** {@code Account}: the verified account, its grant and its binding. */
    private static final class Account {
        Map<String, Object> identity;
        Map<String, Object> user;
        String displayName;
        String generation;
        String method;
        List<String> scopes;
        String bindingBase;
        String bindingClient;
        boolean hasBinding;

        Map<String, Object> toJson() {
            var m = new LinkedHashMap<String, Object>();
            m.put("identity", identity);
            m.put("user", user);
            m.put("display_name", displayName);
            m.put("generation", generation);
            m.put("method", method);
            m.put("scopes", scopes);
            if (hasBinding) {
                var b = new LinkedHashMap<String, Object>();
                b.put("base_url", bindingBase);
                b.put("client_id", bindingClient);
                m.put("gitlab_binding", b);
            } else {
                m.put("gitlab_binding", null);
            }
            return m;
        }

        @SuppressWarnings("unchecked")
        static Account fromJson(String s) {
            try {
                if (!(Json.parse(s) instanceof Map<?, ?> m)
                        || !(m.get("identity") instanceof Map<?, ?> id)
                        || !(id.get("provider") instanceof String)
                        || !(id.get("host") instanceof String)
                        || !(id.get("externalUserId") instanceof String)
                        || !m.containsKey("user")
                        || !(m.get("generation") instanceof String g)
                        || !(m.get("method") instanceof String method)) {
                    throw mismatch();
                }
                var a = new Account();
                a.identity = new LinkedHashMap<>((Map<String, Object>) id);
                a.user = m.get("user") instanceof Map<?, ?> u ? new LinkedHashMap<>((Map<String, Object>) u) : null;
                a.displayName = m.get("display_name") instanceof String d ? d : null;
                a.generation = g;
                a.method = method;
                if (m.get("scopes") instanceof List<?> list) {
                    a.scopes = new ArrayList<>();
                    for (Object o : list) {
                        a.scopes.add(String.valueOf(o));
                    }
                }
                if (m.get("gitlab_binding") instanceof Map<?, ?> b && b.get("base_url") instanceof String base) {
                    a.hasBinding = true;
                    a.bindingBase = base;
                    a.bindingClient = b.get("client_id") instanceof String cid ? cid : null;
                }
                return a;
            } catch (RuntimeException e) {
                if (e instanceof RpcException r) {
                    throw r;
                }
                throw mismatch();
            }
        }

        String deviceClientId() {
            if (!hasBinding || bindingClient == null || SkillService.rustTrim(bindingClient).isEmpty()) {
                throw mismatch();
            }
            return bindingClient;
        }

        /** {@code bound_target}: the authorized endpoint, never settings. */
        Target boundTarget(Target requested) {
            if (!requested.provider().equals(identity.get("provider")) || !requested.hostName().equals(identity.get("host"))) {
                throw mismatch();
            }
            if (requested.github()) {
                return requested;
            }
            if (!hasBinding) {
                throw mismatch();
            }
            switch (method) {
                case "device" -> deviceClientId();
                case "pat" -> {}
                default -> throw mismatch();
            }
            try {
                return new Target(requested.host().withApiOrigin(bindingBase));
            } catch (ScError e) {
                throw mismatch();
            }
        }
    }

    private static Account account(Entry e) {
        String s = e.store.load(ACCOUNT);
        return s == null ? null : Account.fromJson(s);
    }

    private static void write(Entry e, String key, String value) {
        try {
            if (value == null) {
                e.store.delete(key);
            } else {
                e.store.store(key, value);
            }
        } catch (IOException ex) {
            throw RpcException.internal("could not write the collaboration credential: " + ex.getMessage());
        }
    }

    private static void saveAccount(Entry e, Account a) {
        write(e, ACCOUNT, Json.write(a.toJson()));
    }

    /** {@code clear}: whether a token was stored. */
    private static boolean clear(Entry e, Target t) {
        boolean present = e.store.load(t.tokenAccount()) != null;
        for (String key : List.of(t.tokenAccount(), ACCOUNT, GitLabAuth.REFRESH_ACCOUNT, GitLabAuth.EXPIRES_ACCOUNT)) {
            write(e, key, null);
        }
        return present;
    }

    static List<String> parseScopes(String s) {
        var out = new ArrayList<String>();
        for (String part : s.split("[,\\t\\n\\x0C\\r ]")) {
            if (!part.isEmpty()) {
                out.add(part);
            }
        }
        return out;
    }

    /** {@code check_scopes}: reported scopes must hold every requested one. */
    private static void checkScopes(Target t, List<String> scopes) {
        if (scopes != null && !scopes.containsAll(t.scopes())) {
            throw t.github() ? identityProof("github-scope-missing", "internal error: the stored GitHub token lacks the `gist` scope — sign in again (github.connect) to grant it") : identityProof("gitlab-scope-missing", "internal error: the stored GitLab token lacks the `api` scope — reconnect (sourceControl.connect) with a token that grants it");
        }
    }

    private record GithubUser(GitHub.User user, List<String> scopes) {}

    /** {@code get_user_with_scopes}: {@code GET /user} and X-OAuth-Scopes. */
    private static GithubUser githubUser(String token) {
        try {
            var req = HttpRequest.newBuilder(URI.create(GitHub.apiBase().replaceAll("/+$", "") + "/user"))
                    .timeout(GitHub.READ_TIMEOUT)
                    .header("Accept", "application/vnd.github+json")
                    .header("User-Agent", "intentd")
                    .header("Authorization", "Bearer " + token)
                    .GET()
                    .build();
            HttpResponse<byte[]> r = CLIENT.send(req, BodyHandlers.ofByteArray());
            String text = new String(r.body(), StandardCharsets.UTF_8);
            if (r.statusCode() >= 400) {
                throw GitHub.classify(r.statusCode(), text);
            }
            List<String> scopes = r.headers()
                                   .firstValue("x-oauth-scopes")
                                   .map(Collaboration::parseScopes)
                                   .orElse(null);
            return new GithubUser(GitHub.mapUser(Json.parse(text)), scopes);
        } catch (IOException e) {
            throw new ScError(Kind.API, "Error in the HTTP transport: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ScError(Kind.API, "interrupted");
        }
    }

    private static Map<String, Object> identityOf(String provider, String host, String external) {
        var m = new LinkedHashMap<String, Object>();
        m.put("provider", provider);
        m.put("host", host);
        m.put("externalUserId", external);
        return m;
    }

    private static Account githubAccount(GitHub.User u, List<String> scopes, String method) {
        if (u.id() == null) {
            throw mismatch();
        }
        var a = new Account();
        a.identity = identityOf("github", "github.com", Long.toString(u.id()));
        a.user = GitLabAuth.userWire(Long.toString(u.id()), u.login(), u.name(),
                u.avatarUrl());
        a.displayName = u.name();
        a.generation = UUID.randomUUID().toString();
        a.method = method;
        a.scopes = scopes;
        return a;
    }

    private static Account gitlabAccount(Target t, GitLabAuth.User u, List<String> scopes,
            String method, String client) {
        var a = new Account();
        a.identity = identityOf("gitlab", t.hostName(), Long.toUnsignedString(u.id()));
        a.user = u.wire();
        a.displayName = u.name();
        a.generation = UUID.randomUUID().toString();
        a.method = method;
        a.scopes = scopes;
        a.hasBinding = true;
        a.bindingBase = t.host().base();
        a.bindingClient = client;
        return a;
    }

    /** {@code collaboration_verify}. */
    private static Account verify(Target t, String token, String method) {
        try {
            if (t.github()) {
                GithubUser g = githubUser(token);
                checkScopes(t, g.scopes());
                return githubAccount(g.user(), g.scopes(), method);
            }
            var v = GitLabAuth.validateWithScopes(t.host(), token);
            return gitlabAccount(t, v.user(), v.scopes(), method,
                    null);
        } catch (ScError e) {
            if (e.kind == Kind.AUTH) {
                throw unauthorized(t);
            }
            throw GitHub.toRpc(e);
        }
    }

    // --------------------------------------------------------------- refresh

    /** {@code collaboration_refresh}: false when the connection expired. */
    private boolean refresh(Entry e, Target t, String client) {
        if (t.github()) {
            return false;
        }
        String before = e.store.load(GitLabAuth.REFRESH_ACCOUNT);
        Grant grant;
        List<String> scopes = null;
        try {
            if (SkillService.rustTrim(client).isEmpty()) {
                throw new ScError(Kind.CONFIG, "gitlab token refresh requires a non-empty oauth client id (sourceControl.gitlab.oauthClientId)");
            }
            if (before == null || SkillService.rustTrim(before).isEmpty()) {
                throw new ScError(Kind.AUTH, "no gitlab refresh token stored for " + t.hostName());
            }
            var form = new LinkedHashMap<String, String>();
            form.put("client_id", SkillService.rustTrim(client));
            form.put("refresh_token", before);
            form.put("grant_type", "refresh_token");
            var r = GitLabAuth.postForm(t.host().base() + "/oauth/token", form);
            Object body = GitLabAuth.json(r, "gitlab token refresh response");
            if (r.status() < 200 || r.status() >= 300) {
                String err = body instanceof Map<?, ?> m && m.get("error") instanceof String s
                        ? s
                        : "";
                if (List.of("invalid_grant", "invalid_client", "unauthorized_client").contains(err)) {
                    throw new ScError(Kind.AUTH, "gitlab refused to refresh the token for " + t.hostName() + ": " + GitLabAuth.oauthSummary(body));
                }
                throw new ScError(Kind.API, "gitlab token refresh on "
                        + t.hostName()
                        + " failed ("
                        + GitLabAuth.reason(r.status())
                        + "): "
                        + GitLabAuth.oauthSummary(body));
            }
            Grant g = GitLabAuth.authorized(body);
            if (g == null) {
                throw new ScError(Kind.DECODE, "unexpected gitlab token refresh response");
            }
            grant = new Grant(
                    g.access(),
                    g.refresh() != null ? g.refresh() : before,
                    g.expiresAt());
            if (body instanceof Map<?, ?> m && m.get("scope") instanceof String s) {
                scopes = parseScopes(s);
            }
        } catch (ScError ex) {
            if (ex.kind == Kind.AUTH) {
                clear(e, t);
                event(t, "expired", null);
                return false;
            }
            throw GitHub.toRpc(ex);
        }
        persistGitlab(e, grant);
        Account saved = account(e);
        if (saved != null) {
            saved.scopes = scopes;
            saveAccount(e, saved);
        }
        return true;
    }

    private static void persistGitlab(Entry e, Grant g) {
        write(e, GitLabAuth.TOKEN_ACCOUNT, g.access());
        write(e, GitLabAuth.REFRESH_ACCOUNT, g.refresh());
        write(e, GitLabAuth.EXPIRES_ACCOUNT,
                g.expiresAt() == null ? null : Long.toUnsignedString(g.expiresAt()));
    }

    private record Probed(Account account, String token, Target target) {}

    /** {@code collaboration_probe}; the caller holds the entry's gate. */
    private Probed probe(Entry e, Target requested) {
        Account saved = account(e);
        if (saved == null) {
            return null;
        }
        Target t = saved.boundTarget(requested);
        boolean device = false;
        boolean needsRefresh = false;
        if (!t.github()) {
            String token = e.store.load(GitLabAuth.TOKEN_ACCOUNT);
            String refresh = e.store.load(GitLabAuth.REFRESH_ACCOUNT);
            if (token != null
                    && !SkillService.rustTrim(token).isEmpty()
                    && refresh != null
                    && !SkillService.rustTrim(refresh).isEmpty()) {
                device = true;
                String exp = e.store.load(GitLabAuth.EXPIRES_ACCOUNT);
                if (exp != null) {
                    try {
                        long at = Long.parseUnsignedLong(SkillService.rustTrim(exp));
                        needsRefresh = Instant.now().getEpochSecond() + GitLabAuth.REFRESH_LEEWAY_SECS >= at;
                    } catch (NumberFormatException ignored) {
                        // No recorded expiry.
                    }
                }
            }
        }
        boolean refreshed = false;
        if (needsRefresh) {
            if (!refresh(e, t, saved.deviceClientId())) {
                return null;
            }
            saved = account(e);
            if (saved == null) {
                throw t.notConnected();
            }
            refreshed = true;
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            String token = e.store.load(t.tokenAccount());
            if (token == null) {
                return null;
            }
            Account observed;
            try {
                observed = verify(t, token, saved.method);
            } catch (RpcException ex) {
                boolean unauth = ex.data() instanceof Map<?, ?> d && "source-control-unauthorized".equals(d.get("code"));
                if (!unauth) {
                    throw ex;
                }
                if (attempt == 0 && !refreshed && device) {
                    if (!refresh(e, t, saved.deviceClientId())) {
                        return null;
                    }
                    saved = account(e);
                    if (saved == null) {
                        throw t.notConnected();
                    }
                    continue;
                }
                clear(e, t);
                event(t, "expired", null);
                return null;
            }
            if (!observed.identity.equals(saved.identity)) {
                throw mismatch();
            }
            saved.user = observed.user;
            saved.displayName = observed.displayName;
            if (observed.scopes != null) {
                saved.scopes = observed.scopes;
            }
            checkScopes(t, saved.scopes);
            saveAccount(e, saved);
            return new Probed(saved, token, t);
        }
        return null;
    }

    // --------------------------------------------------------------- methods

    /** {@code collaboration_status}: the full status, or only the user. */
    Map<String, Object> status(Target t, boolean onlyUser) {
        Entry e = entry(t);
        Probed p;
        e.gate.lock();
        try {
            p = probe(e, t);
        } finally {
            e.gate.unlock();
        }
        var out = new LinkedHashMap<String, Object>();
        if (onlyUser) {
            out.put("user", p == null ? null : p.account.user);
            return out;
        }
        synchronized (e) {
            out.put("isConfigured", p != null);
            out.put("oauthUrl",
                    e.flow != null && e.flow.live()
                            ? e.flow.verificationUri
                            : "");
            out.put("configuredButNeedsUpdate", false);
            out.put("updatedScopes", "");
            out.put("deviceFlow", e.flow == null ? null : GitHubAuth.flowWire(e.flow));
            out.put("provider", t.provider());
            out.put("host", t.hostName());
            out.put("method", p == null ? null : p.account.method);
            if (p != null) {
                out.put("user", p.account.user);
            }
            out.put("deviceGrantSupported", !e.unsupported && clientId(t) != null);
        }
        out.put("purpose", "collaboration");
        out.put("requestedScopes", t.scopes());
        out.put("grantedScopes", p == null ? null : p.account.scopes);
        return out;
    }

    Map<String, Object> cancel(Target t, String flowId) {
        Entry e = entry(t);
        boolean cancelled;
        synchronized (e) {
            cancelled = e.flow != null && e.flow.phase.equals("pending") && e.flowId.equals(flowId);
            if (cancelled) {
                e.flow = null;
                e.generation++;
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("cancelled", cancelled);
        return out;
    }

    Map<String, Object> revoke(Target t) {
        Entry e = entry(t);
        synchronized (e) {
            e.generation++;
            e.flow = null;
        }
        e.gate.lock();
        try {
            if (clear(e, t)) {
                event(t, "revoked", null);
            }
        } finally {
            e.gate.unlock();
        }
        return Map.of("ok", true);
    }

    private static Map<String, Object> flowResponse(Entry e) {
        var m = GitHubAuth.connectResponse(e.flow);
        m.put("purpose", "collaboration");
        m.put("flowId", e.flowId);
        return m;
    }

    Map<String, Object> connect(String provider, String host, String method,
            String token) {
        Target t = connectTarget(provider, host);
        Entry e = entry(t);
        String m = method == null ? "device" : method;
        if (!m.equals("device") && !m.equals("pat")) {
            throw RpcException.invalidParams("invalid params: method must be device or pat");
        }
        if (m.equals("pat") && t.github()) {
            throw RpcException.invalidParams("invalid params: GitHub supports device authorization only");
        }
        if (m.equals("device") && token != null) {
            throw RpcException.invalidParams("invalid params: token requires method pat");
        }
        if (m.equals("pat")) {
            if (token == null || SkillService.rustTrim(token).isEmpty()) {
                throw RpcException.invalidParams("invalid params: token is required for pat");
            }
            return connectPat(t, e, token);
        }
        long generation;
        synchronized (e) {
            if (e.flow != null && e.flow.live()) {
                return flowResponse(e);
            }
            generation = ++e.generation;
            e.flow = null;
        }
        String client = clientId(t);
        if (client == null) {
            throw unsupported(provider, t);
        }
        String userCode;
        String uri;
        long expires;
        long interval;
        String deviceCode;
        RpcException failure = null;
        boolean unsupported = false;
        userCode = uri = deviceCode = null;
        expires = interval = 0;
        try {
            if (t.github()) {
                if (SkillService.rustTrim(client).isEmpty()) {
                    throw new ScError(Kind.CONFIG, "github device flow requires a non-empty oauth client id (sourceControl.github.oauthClientId)");
                }
                var body = new LinkedHashMap<String, Object>();
                body.put("client_id", client);
                body.put("scope", String.join(" ", GITHUB_SCOPES));
                Map<?, ?> codes = GitHubAuth.postJson(GitHubAuth.loginBase() + "/login/device/code", body);
                if (!(codes.get("device_code") instanceof String dc)
                        || !(codes.get("user_code") instanceof String uc)
                        || !(codes.get("verification_uri") instanceof String vu)
                        || !(codes.get("expires_in") instanceof Long ex)
                        || !(codes.get("interval") instanceof Long iv)) {
                    throw new ScError(Kind.DECODE, "invalid github device code response");
                }
                deviceCode = dc;
                userCode = uc;
                uri = vu;
                expires = ex;
                interval = iv;
            } else {
                var c = GitLabAuth.startGrant(t.host(), SkillService.rustTrim(client));
                deviceCode = c.deviceCode();
                userCode = c.userCode();
                uri = c.uri();
                expires = c.expiresIn();
                interval = c.interval();
            }
        } catch (ScError ex) {
            if (ex.kind == Kind.NOT_FOUND && "\u0000unsupported".equals(ex.detail)) {
                unsupported = true;
            } else {
                failure = GitHub.toRpc(ex);
            }
        }
        synchronized (e) {
            if (e.generation != generation) {
                throw mismatch();
            }
            if (unsupported) {
                e.unsupported = true;
                throw unsupported(provider, t);
            }
            if (failure != null) {
                throw failure;
            }
            e.unsupported = false;
            e.flowId = UUID.randomUUID().toString();
            var slot = new Slot(GitHubAuth.nextFlowId(), userCode, uri, interval,
                    System.nanoTime() + expires * 1_000_000_000L);
            e.flow = slot;
            String dc = deviceCode;
            Thread.ofVirtual()
                    .name("collaboration-device-flow")
                    .start(() -> poll(e, t, generation, slot, client, dc));
            return flowResponse(e);
        }
    }

    private static RpcException unsupported(String provider, Target t) {
        var d = new LinkedHashMap<String, Object>();
        d.put("code", "device-grant-unsupported");
        d.put("provider", provider);
        d.put("host", t.hostName());
        return new RpcException(RpcException.INTERNAL, "device grant unsupported on " + provider + " host " + t.hostName(), d);
    }

    private Map<String, Object> connectPat(Target t, Entry e, String token) {
        long generation;
        synchronized (e) {
            generation = ++e.generation;
            e.flow = null;
        }
        Account account = verify(t, token, "pat");
        e.gate.lock();
        try {
            synchronized (e) {
                if (e.generation != generation) {
                    throw mismatch();
                }
            }
            write(e, ACCOUNT, null);
            write(e, t.tokenAccount(), token);
            write(e, GitLabAuth.REFRESH_ACCOUNT, null);
            write(e, GitLabAuth.EXPIRES_ACCOUNT, null);
            saveAccount(e, account);
            event(t, "authorized", null);
        } finally {
            e.gate.unlock();
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("method", "pat");
        out.put("purpose", "collaboration");
        return out;
    }

    private record Exchanged(String phase, String access, String refresh,
            Long expiresAt, List<String> scopes) {}

    private static Exchanged exchange(Target t, String client, String deviceCode,
            long[] interval) {
        Object body;
        if (t.github()) {
            var req = new LinkedHashMap<String, Object>();
            req.put("client_id", client);
            req.put("device_code", deviceCode);
            req.put("grant_type", "urn:ietf:params:oauth:grant-type:device_code");
            body = GitHubAuth.postJson(GitHubAuth.loginBase() + "/login/oauth/access_token", req);
        } else {
            var form = new LinkedHashMap<String, String>();
            form.put("client_id", client);
            form.put("device_code", deviceCode);
            form.put("grant_type", "urn:ietf:params:oauth:grant-type:device_code");
            var r = GitLabAuth.postForm(t.host().base() + "/oauth/token", form);
            body = GitLabAuth.json(r, "gitlab device token response");
        }
        Map<?, ?> m = body instanceof Map<?, ?> map ? map : Map.of();
        if (m.get("access_token") instanceof String a && !a.isEmpty()) {
            List<String> scopes = m.get("scope") instanceof String s ? parseScopes(s) : null;
            if (t.github()) {
                return new Exchanged(null, a, null, null, scopes);
            }
            Grant g = GitLabAuth.authorized(body);
            return new Exchanged(null, g.access(), g.refresh(),
                    g.expiresAt(), scopes);
        }
        if (!(m.get("error") instanceof String error)) {
            throw new ScError(Kind.DECODE, "unrecognized device-flow poll response");
        }
        return switch (error) {
            case "authorization_pending" -> new Exchanged("pending", null, null, null, null);
            case "slow_down" -> {
                long bumped = interval[0] + GitHubAuth.SLOW_DOWN_BUMP_SECS;
                long hinted = m.get("interval") instanceof Long l && l >= 0
                        ? l
                        : bumped;
                interval[0] = Math.max(hinted, bumped);
                yield new Exchanged("pending", null, null, null, null);
            }
            case "expired_token" -> new Exchanged("expired", null, null, null, null);
            case "access_denied" -> new Exchanged("denied", null, null, null, null);
            default -> throw new ScError(Kind.API, "device grant error: " + error);
        };
    }

    /** {@code collaboration_poll}. */
    private void poll(Entry e, Target t, long generation,
                      Slot s, String client, String deviceCode) {
        long[] interval = {s.interval};
        int failures = 0;
        while (true) {
            long remainingMs = (s.deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remainingMs > 0) {
                try {
                    Thread.sleep(Math.min(Math.max(1, interval[0]) * 1000L, remainingMs));
                } catch (InterruptedException ex) {
                    return;
                }
            }
            synchronized (e) {
                if (e.generation != generation) {
                    return;
                }
            }
            Exchanged x;
            if (System.nanoTime() >= s.deadlineNanos) {
                x = new Exchanged("expired", null, null, null, null);
            } else {
                try {
                    x = exchange(t, client, deviceCode, interval);
                } catch (ScError ex) {
                    if (++failures < GitHubAuth.MAX_CONSECUTIVE_POLL_ERRORS) {
                        continue;
                    }
                    x = new Exchanged("error", null, null, null, null);
                }
            }
            if ("pending".equals(x.phase)) {
                failures = 0;
                continue;
            }
            e.gate.lock();
            try {
                String phase = x.phase;
                Account account = null;
                if (phase == null) {
                    try {
                        account = verifyGrant(t, x, client);
                    } catch (RuntimeException ex) {
                        phase = "error";
                    }
                }
                synchronized (e) {
                    if (e.generation != generation || e.flow == null) {
                        return;
                    }
                    if (account != null) {
                        boolean ok;
                        try {
                            write(e, ACCOUNT, null);
                            if (t.github()) {
                                write(e, GitHub.SECRET_ACCOUNT, x.access);
                            } else {
                                persistGitlab(e, new Grant(x.access, x.refresh, x.expiresAt));
                            }
                            saveAccount(e, account);
                            ok = true;
                        } catch (RuntimeException ex) {
                            ok = false;
                        }
                        if (ok) {
                            e.flow = null;
                        } else {
                            e.flow.phase = "error";
                        }
                        event(t, ok ? "authorized" : "error", e.flowId);
                        return;
                    }
                    e.flow.phase = phase;
                    event(t, phase, e.flowId);
                    return;
                }
            } finally {
                e.gate.unlock();
            }
        }
    }

    /** {@code verify_grant}. */
    private static Account verifyGrant(Target t, Exchanged x, String client) {
        if (t.github()) {
            GithubUser g = githubUser(x.access);
            List<String> scopes = g.scopes() != null ? g.scopes() : x.scopes;
            checkScopes(t, scopes);
            return githubAccount(g.user(), scopes, "device");
        }
        var v = GitLabAuth.validateWithScopes(t.host(), x.access);
        List<String> scopes = v.scopes() != null ? v.scopes() : x.scopes;
        checkScopes(t, scopes);
        return gitlabAccount(t, v.user(), scopes, "device", client);
    }

    record ProofResult(Host host, Created created) {}

    /** {@code collaboration_proof_create}. */
    ProofResult proofCreate(String provider, String host, String nonce,
                            String label, Map<String, Object> expected) {
        Target requested = target(provider, host);
        Entry e = entry(requested);
        String n = IdentityProofs.proofLine("nonce", nonce);
        String l = IdentityProofs.proofLine("hostLabel", label);
        if (!requested.provider().equals(expected.get("provider")) || !requested.hostName().equals(expected.get("host"))) {
            throw mismatch();
        }
        long credentialGeneration;
        synchronized (e) {
            credentialGeneration = e.generation;
        }
        e.gate.lock();
        try {
            Probed p = probe(e, requested);
            if (p == null) {
                throw requested.notConnected();
            }
            if (!p.account.identity.equals(expected)) {
                throw mismatch();
            }
            Target t = p.target;
            boolean github = t.github();
            Created created = IdentityProofs.withProof(github, () -> IdentityProofs.create(t.host(), p.token, n, l));
            RuntimeException failure = null;
            try {
                Account again = verify(t, p.token, p.account.method);
                if (!again.identity.equals(expected)) {
                    failure = mismatch();
                }
            } catch (RuntimeException ex) {
                failure = ex;
            }
            if (failure == null) {
                transition.lock();
                try {
                    boolean stale;
                    synchronized (e) {
                        stale = e.generation != credentialGeneration;
                    }
                    if (stale || created.externalUserId() != null && !created.externalUserId().equals(expected.get("externalUserId"))) {
                        failure = mismatch();
                    } else {
                        try {
                            write(e, "identity.proof." + created.proofId(), p.account.generation);
                        } catch (RuntimeException ex) {
                            failure = ex;
                        }
                    }
                } finally {
                    transition.unlock();
                }
            }
            if (failure != null) {
                try {
                    IdentityProofs.delete(t.host(), p.token, created.proofId());
                } catch (RuntimeException ignored) {
                    // Best-effort cleanup, as in the original.
                }
                throw failure;
            }
            return new ProofResult(t.host(), created);
        } finally {
            e.gate.unlock();
        }
    }

    /** {@code collaboration_proof_delete}: only proofs this account made. */
    void proofDelete(String provider, String host, String proofId) {
        Target requested = target(provider, host);
        Entry e = entry(requested);
        if (!IdentityProofs.validProofId(requested.host(), proofId)) {
            throw RpcException.invalidParams("invalid params: invalid proofId");
        }
        e.gate.lock();
        try {
            Probed p = probe(e, requested);
            if (p == null) {
                throw requested.notConnected();
            }
            String receipt = e.store.load("identity.proof." + proofId);
            if (!p.account.generation.equals(receipt)) {
                throw mismatch();
            }
            IdentityProofs.withProof(p.target.github(), () -> {
                IdentityProofs.delete(p.target.host(), p.token, proofId);
                return null;
            });
        } finally {
            e.gate.unlock();
        }
    }

    /**
     * {@code collaboration_select}: the verified account becomes the
     * primary principal's identity.
     */
    Object select(Target t, String externalId) {
        Entry e = entry(t);
        long credentialGeneration;
        synchronized (e) {
            credentialGeneration = e.generation;
        }
        Probed p;
        e.gate.lock();
        try {
            p = probe(e, t);
            if (p == null) {
                throw t.notConnected();
            }
            if (!externalId.equals(p.account.identity.get("externalUserId"))) {
                throw mismatch();
            }
            transition.lock();
            try {
                synchronized (e) {
                    if (e.generation != credentialGeneration) {
                        throw mismatch();
                    }
                }
                selectPrimary(p.account);
            } finally {
                transition.unlock();
            }
        } finally {
            e.gate.unlock();
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("principal", principals.me());
        return out;
    }

    /** {@code select_primary_forge_identity_locked}. */
    private void selectPrimary(Account a) {
        String provider = (String) a.identity.get("provider");
        String host = (String) a.identity.get("host");
        String external = (String) a.identity.get("externalUserId");
        Long githubId = null;
        if (provider.equals("github") && host.equals("github.com")) {
            try {
                githubId = Long.parseLong(external);
            } catch (NumberFormatException ignored) {
                // Not a github.com numeric id.
            }
        }
        String login = a.user != null && a.user.get("login") instanceof String l
                ? l
                : "";
        String avatar = a.user != null && a.user.get("avatarUrl") instanceof String s
                ? s
                : null;
        String primary = store.primaryPrincipalId();
        Long gid = githubId;
        boolean changed = store.tx(
                db -> {
                    var other = store.rows(db, "SELECT id FROM principal WHERE identity_provider = ? AND instance_host = ? AND external_user_id = ? AND id <> ?", provider, host, external, primary);
                    if (!other.isEmpty()) {
                        throw inUse();
                    }
                    if (gid != null && !store.rows(db, "SELECT id FROM principal WHERE github_user_id = ? AND id <> ?", gid, primary).isEmpty()) {
                        throw inUse();
                    }
                    var row = store.rows(db, "SELECT * FROM principal WHERE id = ?", primary);
                    var before = row.isEmpty() ? null : Principals.identity(row.getFirst());
                    store.exec(
                            db,
                            "UPDATE principal SET identity_provider = ?, instance_host = ?, external_user_id = ?, github_user_id = ?, login = ?, display_name = ?, avatar_url = ?, updated_at = ? WHERE id = ?",
                            provider,
                            host,
                            external,
                            gid,
                            login,
                            a.displayName,
                            avatar,
                            Ids.now(),
                            primary);
                    return !Objects.equals(before, a.identity);
                });
        Presence presence = Presence.current();
        if (presence != null) {
            presence.profileChanged(primary);
        }
        if (changed && events != null) {
            var d = new LinkedHashMap<String, Object>();
            d.put("principalId", primary);
            d.put("identity", a.identity);
            events.publish("principal:identity-changed", "", d);
        }
    }
}
