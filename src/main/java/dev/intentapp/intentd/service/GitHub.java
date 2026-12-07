package dev.intentapp.intentd.service;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpRequest.Builder;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The GitHub REST engine ({@code intent-sourcecontrol} {@code github.rs},
 * {@code token.rs}, {@code error.rs}): token resolution, one authenticated
 * client per call, the status classification, and the JSON-to-model maps.
 */
final class GitHub {
    static final String SECRET_ACCOUNT = "sourceControl.github.token";
    static final String API_BASE_ENV = "INTENTD_GITHUB_API_BASE_URI";
    static final String DISABLE_GH_ENV = "INTENTD_DISABLE_GH_CREDENTIALS";
    static final String PRIVATE_PROFILE_ENV = "INTENTD_PRIVATE_TEST_PROFILE";
    static final String DEFAULT_BASE = "https://api.github.com";
    static final int REST_MAX_PER_PAGE = 100;
    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    static final Duration READ_TIMEOUT = Duration.ofSeconds(30);
    private static final long GH_CACHE_TTL_MS = 60_000;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    private static String ghCached;
    private static long ghCachedAt;

    /** {@code intent_sourcecontrol::Error}, with its display prefixes. */
    enum Kind {
        NOT_CONFIGURED("source control not configured: "),
        CONFIG("source control configuration error: "),
        AUTH("source control auth error: "),
        CONFLICT("source control conflict: "),
        NAME_TAKEN("repository name already exists: "),
        NOT_FOUND("not found: "),
        RATE_LIMITED("source control rate limited: "),
        API("source control api error: "),
        DECODE("source control decode error: ");

        final String prefix;

        Kind(String prefix) {
            this.prefix = prefix;
        }
    }

    static final class ScError extends RuntimeException {
        final Kind kind;
        final String detail;

        ScError(Kind kind, String detail) {
            super(kind.prefix + detail);
            this.kind = kind;
            this.detail = detail;
        }
    }

    /**
     * {@code forge_error} for an owner call: rate limits keep their
     * {@code data.code}; everything else is {@code Error::Internal(display)}.
     */
    static RpcException toRpc(ScError e) {
        if (e.kind == Kind.RATE_LIMITED) {
            return new RpcException(RpcException.INTERNAL, e.getMessage(), Map.of("code", "rate-limited"));
        }
        return RpcException.internal(e.getMessage());
    }

    private final String base;
    private final String token;

    /**
     * {@code CacheScope}: the authorization context a cached read belongs to
     * (API base and a token fingerprint, never the token).
     */
    String cacheScope() {
        return base
                + "|"
                + (token == null ? "-" : Integer.toHexString(token.hashCode()));
    }

    private GitHub(String base, String token) {
        this.base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
        this.token = token;
    }

    /**
     * {@code default_forge_registry}: default settings (token source auto),
     * the API base from {@link #API_BASE_ENV} when it is https or loopback
     * http.
     */
    /** {@code GitHubSourceControl::anonymous}: no credential (public reads only). */
    static GitHub anonymous() {
        return new GitHub(apiBase(), null);
    }

    static GitHub open(SecretStore secrets) {
        var skipped = new ArrayList<String>();
        String token = resolve("auto", secrets, skipped);
        if (token == null) {
            String msg = "github: no token found (set sourceControl.github.token, GITHUB_TOKEN/GH_TOKEN, or authenticate with `gh auth login`)";
            if (!skipped.isEmpty()) {
                msg += "; sources tried: " + String.join("; ", skipped);
            }
            throw new ScError(Kind.NOT_CONFIGURED, msg);
        }
        return new GitHub(apiBase(), token);
    }

    /**
     * {@code token::resolve_detailed}: one source ({@code explicit}, {@code
     * env}, {@code gh-cli}) or, for {@code auto}, the stored token, then the
     * environment, then {@code gh auth token}.
     */
    static String resolve(String source, SecretStore secrets, List<String> skipped) {
        return switch (source) {
            case "explicit" -> storedToken(secrets, skipped);
            case "env" -> envToken(skipped);
            case "gh-cli" -> ghToken(skipped);
            default -> {
                String token = storedToken(secrets, skipped);
                if (token == null) {
                    token = envToken(skipped);
                }
                if (token == null) {
                    token = ghToken(skipped);
                }
                yield token;
            }
        };
    }

    /** {@code usable_token}: trimmed, non-empty, no control characters. */
    static String usableToken(String token) {
        if (token == null) {
            return null;
        }
        String t = token.strip();
        if (t.isEmpty() || t.codePoints().anyMatch(Character::isISOControl)) {
            return null;
        }
        return t;
    }

    /** {@code is_https_github_url}. */
    static boolean isHttpsGithubUrl(String url) {
        if (url.length() < 8 || !url.substring(0, 8).equalsIgnoreCase("https://")) {
            return false;
        }
        String rest = url.substring(8);
        int end = rest.length();
        for (char c : new char[] {'/', '?', '#'}) {
            int i = rest.indexOf(c);
            if (i >= 0 && i < end) {
                end = i;
            }
        }
        String authority = rest.substring(0, end);
        String host = authority.substring(authority.lastIndexOf('@') + 1);
        int colon = host.indexOf(':');
        if (colon >= 0) {
            host = host.substring(0, colon);
        }
        return host.equalsIgnoreCase("github.com");
    }

    /** {@code token_helper_config}: git reads the token from the environment. */
    static final String TOKEN_ENV = "INTENT_GIT_GITHUB_TOKEN";

    static final String TOKEN_HELPER_CONFIG = "credential.https://github.com.helper=!f() { test \"$1\" = get || exit 0; printf 'username=x-access-token\\npassword=%s\\n' \"$" + TOKEN_ENV + "\"; }; f";

    /** {@code resolve_api_base_uri}, else api.github.com. */
    static String apiBase() {
        String env = System.getenv(API_BASE_ENV);
        if (env != null && !env.trim().isEmpty() && safeBase(env)) {
            return env;
        }
        return DEFAULT_BASE;
    }

    /** {@code is_safe_login_base_uri}. */
    static boolean safeBase(String uri) {
        if (uri.startsWith("https://")) {
            return true;
        }
        if (!uri.startsWith("http://")) {
            return false;
        }
        String rest = uri.substring("http://".length());
        int slash = rest.indexOf('/');
        String authority = slash < 0 ? rest : rest.substring(0, slash);
        String host;
        if (authority.startsWith("[::1]")) {
            host = "::1";
        } else {
            int colon = authority.indexOf(':');
            host = colon < 0 ? authority : authority.substring(0, colon);
        }
        return host.equals("127.0.0.1") || host.equals("localhost") || host.equals("::1");
    }

    private static String nonEmpty(String s) {
        if (s == null) {
            return null;
        }
        String t = s.trim();
        return t.isEmpty() ? null : t;
    }

    private static String storedToken(SecretStore secrets, List<String> skipped) {
        String v = secrets == null ? null : secrets.load(SECRET_ACCOUNT);
        if (v == null) {
            skipped.add("secrets store: no `" + SECRET_ACCOUNT + "` entry");
            return null;
        }
        String t = nonEmpty(v);
        if (t == null) {
            skipped.add("secrets store: `" + SECRET_ACCOUNT + "` entry is empty");
        }
        return t;
    }

    private static String envToken(List<String> skipped) {
        String t = nonEmpty(System.getenv("GITHUB_TOKEN"));
        if (t == null) {
            t = nonEmpty(System.getenv("GH_TOKEN"));
        }
        if (t == null) {
            skipped.add("env: GITHUB_TOKEN/GH_TOKEN unset or empty");
        }
        return t;
    }

    static boolean ghAllowed() {
        return System.getenv(DISABLE_GH_ENV) == null && System.getenv(PRIVATE_PROFILE_ENV) == null;
    }

    /** {@code find_gh_binary}: PATH, then the usual install folders. */
    static Path findGh() {
        var dirs = new LinkedHashSet<String>();
        String path = System.getenv("PATH");
        if (path != null) {
            for (String d : path.split(File.pathSeparator)) {
                if (!d.isEmpty()) {
                    dirs.add(d);
                }
            }
        }
        dirs.add("/usr/local/bin");
        dirs.add("/opt/homebrew/bin");
        dirs.add("/usr/bin");
        String home = System.getenv("HOME");
        if (home != null && !home.isEmpty()) {
            dirs.add(home + "/.local/bin");
        }
        for (String d : dirs) {
            Path p = Path.of(d, "gh");
            if (Files.isRegularFile(p) && Files.isExecutable(p)) {
                return p;
            }
        }
        return null;
    }

    private static synchronized String ghToken(List<String> skipped) {
        if (!ghAllowed()) {
            skipped.add("gh CLI: credential access disabled by process policy");
            return null;
        }
        if (ghCached != null && System.currentTimeMillis() - ghCachedAt < GH_CACHE_TTL_MS) {
            return ghCached;
        }
        Path gh = findGh();
        if (gh == null) {
            skipped.add("gh CLI: `gh` not found on the daemon's PATH or common install locations");
            return null;
        }
        try {
            var proc = new ProcessBuilder(gh.toString(), "auth", "token").start();
            proc.getOutputStream().close();
            if (!proc.waitFor(5, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                skipped.add("gh CLI: `gh auth token` timed out after 5s");
                return null;
            }
            String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            String err = new String(proc.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            if (proc.exitValue() != 0) {
                String detail = err.lines()
                                   .map(String::trim)
                                   .filter(l -> !l.isEmpty())
                                   .findFirst()
                                   .orElse("");
                if (detail.codePointCount(0, detail.length()) > 200) {
                    detail = detail.substring(0, detail.offsetByCodePoints(0, 200));
                }
                String status = "exit status: " + proc.exitValue();
                skipped.add(detail.isEmpty() ? "gh CLI (" + gh + "): `gh auth token` failed (" + status + ")" : "gh CLI (" + gh + "): `gh auth token` failed (" + status + "): " + detail);
                return null;
            }
            if (out.isEmpty()) {
                skipped.add("gh CLI (" + gh + "): `gh auth token` printed an empty token");
                return null;
            }
            ghCached = out;
            ghCachedAt = System.currentTimeMillis();
            return out;
        } catch (IOException e) {
            skipped.add("gh CLI (" + gh + "): failed to run: " + e.getMessage());
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            skipped.add("gh CLI: token lookup task failed");
            return null;
        }
    }

    /** {@code invalidate_gh_cli_cache}. */
    static synchronized void invalidateGhCache() {
        ghCached = null;
    }

    // ---- transport -------------------------------------------------------------------------

    record Response(int status, Object body, Map<String, List<String>> headers) {}

    Object get(String route, List<String[]> params) {
        return send("GET", route, params, null).body();
    }

    Response getPage(String route, List<String[]> params) {
        return send("GET", route, params, null);
    }

    Object post(String route, Object body) {
        return send("POST", route, null, body).body();
    }

    Object put(String route, Object body) {
        return send("PUT", route, null, body).body();
    }

    private Response send(String method, String route, List<String[]> params,
                          Object body) {
        return send(method, route, params, body, false);
    }

    private static boolean isStaleConnection(IOException e) {
        for (Throwable t = e;
             t != null;
             t = t.getCause()) {
            if (t instanceof EOFException) {
                return true;
            }
            String m = t.getMessage();
            if (m != null && m.contains("header parser received no bytes")) {
                return true;
            }
        }
        return false;
    }

    private Response send(String method, String route, List<String[]> params,
                          Object body, boolean retryOnStale) {
        var url = new StringBuilder(base).append(route);
        if (params != null && !params.isEmpty()) {
            url.append('?');
            for (int i = 0; i < params.size(); i++) {
                if (i > 0) {
                    url.append('&');
                }
                url.append(URLEncoder.encode(params.get(i)[0], StandardCharsets.UTF_8))
                   .append('=')
                   .append(URLEncoder.encode(params.get(i)[1], StandardCharsets.UTF_8));
            }
        }
        Builder b;
        try {
            b = HttpRequest.newBuilder(URI.create(url.toString()));
        } catch (IllegalArgumentException e) {
            throw new ScError(Kind.CONFIG, "invalid github apiBaseUrl");
        }
        b.timeout(READ_TIMEOUT)
         .header("Accept", "application/vnd.github+json")
         .header("User-Agent", "intentd");
        if (token != null) {
            b.header("Authorization", "Bearer " + token);
        }
        if (body != null) {
            b.header("Content-Type", "application/json");
            b.method(method, BodyPublishers.ofString(Json.write(body)));
        } else if (method.equals("PUT") || method.equals("POST")) {
            b.method(method, BodyPublishers.ofString(""));
        } else {
            b.method(method, BodyPublishers.noBody());
        }
        HttpRequest req = b.build();
        HttpResponse<byte[]> resp;
        for (int attempt = 0; ; attempt++) {
            try {
                resp = CLIENT.send(req, BodyHandlers.ofByteArray());
                break;
            } catch (IOException e) {
                // JDK HttpClient does not retry POST when a pooled connection closed before
                // replying; read-only GraphQL queries are safe to retry once on a fresh socket.
                if (attempt == 0 && retryOnStale && isStaleConnection(e)) {
                    continue;
                }
                throw new ScError(Kind.API, "Error in the HTTP transport: " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ScError(Kind.API, "interrupted");
            }
        }
        String text = new String(resp.body(), StandardCharsets.UTF_8);
        int status = resp.statusCode();
        if (status >= 400) {
            throw classify(status, text);
        }
        Object parsed;
        if (text.isBlank()) {
            parsed = null;
        } else {
            try {
                parsed = Json.parse(text);
            } catch (RuntimeException e) {
                throw new ScError(Kind.DECODE, e.getMessage());
            }
        }
        return new Response(status, parsed,
                resp.headers().map());
    }

    /** {@code classify_github_status} over GitHub's {@code {message, errors}}. */
    static ScError classify(int status, String text) {
        String msg;
        try {
            if (Json.parse(text) instanceof Map<?, ?> m && m.get("message") instanceof String message) {
                var details = new ArrayList<String>();
                if (m.get("errors") instanceof List<?> errs) {
                    for (Object e : errs) {
                        if (e instanceof Map<?, ?> em && em.get("message") instanceof String s && !s.isEmpty()) {
                            details.add(s);
                        }
                    }
                }
                msg = details.isEmpty() ? message : message + ": " + String.join("; ", details);
            } else {
                return new ScError(Kind.API, "HTTP " + status + ": " + text);
            }
        } catch (RuntimeException e) {
            return new ScError(Kind.API, "HTTP " + status + ": " + text);
        }
        return switch (status) {
            case 403 -> msg.toLowerCase(Locale.ROOT).contains("rate limit") ? new ScError(Kind.RATE_LIMITED, msg) : new ScError(Kind.AUTH, msg);
            case 401 -> new ScError(Kind.AUTH, msg);
            case 404 -> new ScError(Kind.NOT_FOUND, msg);
            case 409, 422 -> new ScError(Kind.CONFLICT, msg);
            case 429 -> new ScError(Kind.RATE_LIMITED, msg);
            default -> new ScError(Kind.API, status + ": " + msg);
        };
    }

    /**
     * One GraphQL request ({@code octocrab::graphql}): the {@code data}
     * payload; an {@code errors} array is a rate limit when a message names
     * one, else an API error (without octocrab's backtrace); null data is
     * {@code graphql_data}'s error.
     */
    Object graphql(String query, Map<String, Object> variables) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("query", query);
        payload.put("variables", variables);
        String trimmed = query == null ? "" : query.stripLeading();
        boolean readOnly = trimmed.startsWith("query") || trimmed.startsWith("{");
        Object resp = send("POST", "/graphql", null, payload, readOnly).body();
        if (resp instanceof Map<?, ?> m && m.get("errors") instanceof List<?> errs && !errs.isEmpty()) {
            var messages = new ArrayList<String>();
            for (Object e : errs) {
                messages.add(e instanceof Map<?, ?> em && em.get("message") instanceof String s
                        ? s
                        : "");
            }
            if (messages.stream().anyMatch(x -> x.toLowerCase(Locale.ROOT).contains("rate limit"))) {
                throw new ScError(Kind.RATE_LIMITED, String.join("; ", messages));
            }
            var text = new StringBuilder("GraphQL Error: ")
                    .append(messages.size())
                    .append(" GraphQL Error");
            for (int i = 0; i < messages.size(); i++) {
                text.append('\n')
                    .append(i + 1)
                    .append(": ")
                    .append(messages.get(i));
            }
            throw new ScError(Kind.API, text.toString());
        }
        Object data = resp instanceof Map<?, ?> m ? m.get("data") : null;
        if (data == null) {
            throw new ScError(Kind.API, "graphql response returned no data");
        }
        return data;
    }

    /** {@code json pointer} over parsed JSON. */
    static Object at(Object v, String... path) {
        for (String k : path) {
            if (!(v instanceof Map<?, ?> m)) {
                return null;
            }
            v = m.get(k);
        }
        return v;
    }

    // ---- paging ----------------------------------------------------------------------------

    /** {@code rest_page}. */
    static long restPage(String cursor) {
        if (cursor == null) {
            return 1;
        }
        try {
            long p = Long.parseUnsignedLong(cursor);
            return p >= 1 ? p : 1;
        } catch (NumberFormatException e) {
            return 1;
        }
    }

    /** {@code rest_per_page}. */
    static int restPerPage(int limit) {
        return Math.clamp(limit, 1, REST_MAX_PER_PAGE);
    }

    /** {@code rest_next_cursor}. */
    static String restNextCursor(long page, int fetched, int perPage) {
        return perPage > 0 && fetched == perPage
                ? Long.toString(page + 1)
                : null;
    }

    record Page(List<Map<String, Object>> items, String nextCursor) {}

    static String repoPath(String owner, String name, String suffix) {
        return "/repos/" + owner + "/" + name + suffix;
    }

    static List<Object> array(Object v) {
        if (v instanceof List<?> l) {
            return new ArrayList<>(l);
        }
        throw new ScError(Kind.DECODE, "invalid type: expected a sequence");
    }

    static List<Object> items(Object v) {
        return v instanceof Map<?, ?> m && m.get("items") != null
                ? array(m.get("items"))
                : List.of();
    }

    // ---- model maps ------------------------------------------------------------------------

    static Map<?, ?> obj(Object v) {
        if (v instanceof Map<?, ?> m) {
            return m;
        }
        throw new ScError(Kind.DECODE, "invalid type: expected struct");
    }

    static String str(Map<?, ?> m, String key) {
        return m.get(key) instanceof String s ? s : null;
    }

    static long number(Map<?, ?> m) {
        if (m.get("number") instanceof Long l && l >= 0) {
            return l;
        }
        throw new ScError(Kind.DECODE, "missing field `number`");
    }

    static String loginOf(Object user) {
        return user instanceof Map<?, ?> u && u.get("login") instanceof String s
                ? s
                : "unknown";
    }

    /** A {@code PullRequest} (state open, closed or merged). */
    record Pull(
            long number,
            String url,
            String title,
            String body,
            String state,
            boolean draft,
            String sourceBranch,
            String targetBranch,
            String author,
            Boolean mergeable,
            String mergeableState,
            String headSha,
            String createdAt,
            String updatedAt) {}

    /** {@code map_pull}. */
    static Pull mapPull(Object value) {
        var p = obj(value);
        long number = number(p);
        var head = p.get("head") instanceof Map<?, ?> h ? h : null;
        var base = p.get("base") instanceof Map<?, ?> b ? b : null;
        boolean merged = Boolean.TRUE.equals(p.get("merged"));
        String state;
        if (merged || p.get("merged_at") instanceof String) {
            state = "merged";
        } else if ("closed".equals(str(p, "state"))) {
            state = "closed";
        } else {
            state = "open";
        }
        return new Pull(
                number,
                orEmpty(str(p, "html_url")),
                orEmpty(str(p, "title")),
                str(p, "body"),
                state,
                Boolean.TRUE.equals(p.get("draft")),
                head == null ? "" : orEmpty(str(head, "ref")),
                base == null ? "" : orEmpty(str(base, "ref")),
                loginOf(p.get("user")),
                p.get("mergeable") instanceof Boolean bo ? bo : null,
                str(p, "mergeable_state"),
                head == null ? null : str(head, "sha"),
                orEmpty(str(p, "created_at")),
                orEmpty(str(p, "updated_at")));
    }

    record Issue(
            long number,
            String title,
            String body,
            String state,
            String url,
            String author,
            String createdAt,
            String updatedAt) {}

    /** {@code map_issue}. */
    static Issue mapIssue(Object value) {
        var i = obj(value);
        return new Issue(
                number(i),
                orEmpty(str(i, "title")),
                str(i, "body"),
                orEmpty(str(i, "state")),
                orEmpty(str(i, "html_url")),
                loginOf(i.get("user")),
                orEmpty(str(i, "created_at")),
                orEmpty(str(i, "updated_at")));
    }

    /** {@code map_repo} rendered by {@code repo_to_wire}. */
    static Map<String, Object> repoWire(Object value) {
        var r = obj(value);
        var out = new LinkedHashMap<String, Object>();
        out.put("owner",
                r.get("owner") instanceof Map<?, ?> o && o.get("login") instanceof String s
                        ? s
                        : "");
        out.put("name", orEmpty(str(r, "name")));
        putIf(out, "htmlUrl", str(r, "html_url"));
        putIf(out, "defaultBranch", str(r, "default_branch"));
        putIf(out, "createdAt", str(r, "created_at"));
        putIf(out, "updatedAt", str(r, "updated_at"));
        return out;
    }

    record User(String login, Long id, String name,
                String avatarUrl, String htmlUrl) {}

    /** {@code map_user_identity}. */
    static User mapUser(Object value) {
        var u = obj(value);
        return new User(
                orEmpty(str(u, "login")),
                u.get("id") instanceof Long l && l >= 0
                        ? l
                        : null,
                str(u, "name"),
                str(u, "avatar_url"),
                str(u, "html_url"));
    }

    private static void putIf(Map<String, Object> m, String k, String v) {
        if (v != null) {
            m.put(k, v);
        }
    }

    static String orEmpty(String s) {
        return s == null ? "" : s;
    }

    // ---- operations ------------------------------------------------------------------------

    /** {@code check_auth}: any failure is unauthenticated. */
    boolean checkAuth() {
        try {
            get("/user", null);
            return true;
        } catch (ScError e) {
            return false;
        }
    }

    User user() {
        return mapUser(get("/user", null));
    }

    Pull getPr(String owner, String name, long number) {
        return mapPull(get(repoPath(owner, name, "/pulls/" + number), null));
    }

    Pull createPr(
            String owner,
            String name,
            String title,
            String body,
            String head,
            String baseBranch,
            boolean draft) {
        var req = new LinkedHashMap<String, Object>();
        req.put("title", title);
        req.put("head", head);
        req.put("base", baseBranch);
        req.put("body", body == null ? "" : body);
        req.put("draft", draft);
        return mapPull(post(repoPath(owner, name, "/pulls"), req));
    }
}
