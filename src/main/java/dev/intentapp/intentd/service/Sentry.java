package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The Sentry integration ({@code intent-sentry}, {@code sentry_ops.rs} and
 * the {@code sentry_*} service functions): Sentry's REST API with the saved
 * {@code accounts.sentry.organization} + {@code accounts.sentry.token}, else
 * {@code SENTRY_ORG} + {@code SENTRY_API_TOKEN}. Every engine failure answers
 * {@code Error::Internal} with the engine's display text.
 *
 * <p>Bug of the original fixed (bugs note #44): issue ids are percent-encoded
 * as one path segment, so an id cannot reach another endpoint with the
 * token. Java-only test seam: {@code INTENTD_TEST_SENTRY_API_URL}.
 */
final class Sentry {
    static final String API_BASE = "https://sentry.io/api/0";
    static final String URL_ENV = "INTENTD_TEST_SENTRY_API_URL";
    static final String TOKEN_ACCOUNT = "accounts.sentry.token";
    static final String ORG_SETTING = "accounts.sentry.organization";
    static final long DEFAULT_LIMIT = 100;
    static final long MAX_LIMIT = 100;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .build();

    private final SecretStore secrets;
    private final SettingsService settings;

    Sentry(SecretStore secrets, SettingsService settings) {
        this.secrets = secrets;
        this.settings = settings;
    }

    static final class Failure extends RuntimeException {
        final String kind;

        Failure(String kind, String message) {
            super(message);
            this.kind = kind;
        }
    }

    record Creds(String token, String organization) {}

    interface Body {
        Object get();
    }

    private Object run(Body body) {
        try {
            return body.get();
        } catch (Failure e) {
            throw RpcException.internal(e.getMessage());
        }
    }

    void register(Router router) {
        router.register("sentry.authStatus", (p, c) -> run(this::authStatus));
        router.register(
                "sentry.listIssues",
                (p, c) -> {
                    String project = GitHubMethods.optStr(p, "project");
                    String status = GitHubMethods.optStr(p, "status");
                    String query = GitHubMethods.optStr(p, "query");
                    Long limit = CatalogPage.optInt(p.raw(), "limit");
                    String next = GitHubMethods.optStr(p, "nextToken");
                    if (status != null && !List.of("unresolved", "resolved", "ignored", "all").contains(status)) {
                        throw RpcException.invalidParams("status must be one of: unresolved, resolved, ignored, all");
                    }
                    return run(() -> issues(project, status, query, limit, ProxyPage.decodeCursor(next),
                            false));
                });
        router.register(
                "sentry.searchIssues",
                (p, c) -> {
                    String query = GitService.requireStr(p, "query");
                    String project = GitHubMethods.optStr(p, "project");
                    Long limit = CatalogPage.optInt(p.raw(), "limit");
                    String next = GitHubMethods.optStr(p, "nextToken");
                    return run(() -> issues(project, null, query, limit, ProxyPage.decodeCursor(next),
                            true));
                });
        router.register("sentry.listProjects",
                (p, c) -> {
                    Long limit = CatalogPage.optInt(p.raw(), "limit");
                    return run(
                            () -> {
                                var creds = creds();
                                var params = new ArrayList<String[]>();
                                params.add(new String[] {"limit", Long.toString(clamp(wireLimit(limit)))});
                                Object data = get(creds, "/organizations/" + creds.organization() + "/projects/", params)[0];
                                var out = new ArrayList<Object>();
                                if (data instanceof List<?> list) {
                                    for (Object n : list) {
                                        var pr = project(n);
                                        if (pr != null) {
                                            out.add(pr);
                                        }
                                    }
                                }
                                return out;
                            });
                });
        router.register(
                "sentry.getIssue",
                (p, c) -> {
                    String id = GitHubMethods.optStr(p, "id");
                    if (id == null) {
                        id = GitHubMethods.optStr(p, "shortId");
                    }
                    if (id == null) {
                        throw RpcException.invalidParams("Missing required parameter: id");
                    }
                    String fid = id;
                    return run(() -> getIssue(fid));
                });
        router.register("sentry.resolveIssue",
                (p, c) -> {
                    String id = nonEmpty(p, "id");
                    return run(() -> mutate(id, Map.of("status", "resolved")));
                });
        router.register("sentry.ignoreIssue",
                (p, c) -> {
                    String id = nonEmpty(p, "id");
                    return run(() -> mutate(id, Map.of("status", "ignored")));
                });
        router.register(
                "sentry.assignIssue",
                (p, c) -> {
                    String id = nonEmpty(p, "id");
                    String to = GitHubMethods.optStr(p, "assignedTo");
                    var body = new LinkedHashMap<String, Object>();
                    body.put("assignedTo", to);
                    return run(() -> mutate(id, body));
                });
    }

    private static String nonEmpty(Params p, String name) {
        if (p.raw().get(name) instanceof String s && !SkillService.rustTrim(s).isEmpty()) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    static long clamp(Long limit) {
        return Math.clamp(limit == null ? DEFAULT_LIMIT : limit, 1, MAX_LIMIT);
    }

    static Long wireLimit(Long limit) {
        return limit == null || limit < 0 || limit > 0xffffffffL
                ? null
                : limit;
    }

    private static String nonBlank(String s) {
        return s == null || s.trim().isEmpty()
                ? null
                : s.trim();
    }

    /**
     * {@code resolve_credentials}: saved token and organization, each else the
     * environment.
     */
    Creds creds() {
        String token = nonBlank(secrets == null ? null : secrets.load(TOKEN_ACCOUNT));
        String org = nonBlank(settings == null
                ? null
                : settings.effective(ORG_SETTING) instanceof String s ? s : null);
        if (token == null) {
            token = nonBlank(System.getenv("SENTRY_API_TOKEN"));
        }
        if (org == null) {
            org = nonBlank(System.getenv("SENTRY_ORG"));
        }
        if (token == null || org == null) {
            throw new Failure("config", "sentry not configured: sentry: no credentials found (set accounts.sentry.organization + " + "accounts.sentry.token, or SENTRY_ORG + SENTRY_API_TOKEN)");
        }
        return new Creds(token, org);
    }

    static String base() {
        String env = System.getenv(URL_ENV);
        return env != null && !env.isBlank() && GitHub.safeBase(env)
                ? env
                : API_BASE;
    }

    static String segment(String id) {
        return URLEncoder.encode(id, StandardCharsets.UTF_8).replace("+", "%20");
    }

    static String statusText(int status) {
        return switch (status) {
            case 400 -> "400 Bad Request";
            case 401 -> "401 Unauthorized";
            case 403 -> "403 Forbidden";
            case 404 -> "404 Not Found";
            case 429 -> "429 Too Many Requests";
            case 500 -> "500 Internal Server Error";
            case 502 -> "502 Bad Gateway";
            case 503 -> "503 Service Unavailable";
            default -> Integer.toString(status);
        };
    }

    private Object[] send(Creds creds, String method, String path,
                          List<String[]> params, Object body) {
        var url = new StringBuilder(base()).append(path);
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
        try {
            var b = HttpRequest.newBuilder(URI.create(url.toString()))
                    .header("Authorization", "Bearer " + creds.token())
                    .header("Accept", "application/json");
            if (body != null) {
                b.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
            } else {
                b.method(method, BodyPublishers.noBody());
            }
            var resp = CLIENT.send(b.build(), BodyHandlers.ofByteArray());
            int status = resp.statusCode();
            if (status == 401 || status == 403) {
                throw new Failure("auth", "sentry auth error: sentry returned " + statusText(status));
            }
            if (status == 404) {
                throw new Failure("notfound", "not found: sentry returned " + statusText(status));
            }
            if (status == 429) {
                throw new Failure("rate", "sentry rate limited: sentry returned " + statusText(status));
            }
            if (status < 200 || status >= 300) {
                throw new Failure("api", "sentry api error: sentry returned " + statusText(status));
            }
            String next = resp.headers()
                              .firstValue("link")
                              .map(Sentry::nextCursor)
                              .orElse(null);
            Object parsed;
            try {
                parsed = Json.parse(new String(resp.body(), StandardCharsets.UTF_8));
            } catch (RuntimeException e) {
                throw new Failure("decode", "sentry decode error: error decoding response body");
            }
            return new Object[] {parsed, next};
        } catch (IOException e) {
            throw new Failure("api", "sentry api error: error sending request for url (" + url + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Failure("api", "sentry api error: interrupted");
        }
    }

    private Object[] get(Creds creds, String path, List<String[]> params) {
        return send(creds, "GET", path, params, null);
    }

    /**
     * {@code parse_next_cursor}: the cursor of a {@code rel="next"} link with
     * results.
     */
    static String nextCursor(String header) {
        for (String entry : header.split(",")) {
            boolean next = false;
            boolean results = false;
            String cursor = null;
            String[] attrs = entry.split(";");
            for (int i = 1; i < attrs.length; i++) {
                int eq = attrs[i].indexOf('=');
                if (eq < 0) {
                    continue;
                }
                String key = attrs[i].substring(0, eq).trim();
                String value = attrs[i].substring(eq + 1)
                        .trim()
                        .replaceAll("^\"+|\"+$", "");
                switch (key) {
                    case "rel" -> next = value.equals("next");
                    case "results" -> results = value.equals("true");
                    case "cursor" -> cursor = value;
                    default -> {}
                }
            }
            if (next && results) {
                return cursor;
            }
        }
        return null;
    }

    // ---- operations ------------------------------------------------------------------------

    private Map<String, Object> authStatus() {
        var creds = creds();
        var out = new LinkedHashMap<String, Object>();
        try {
            get(creds, "/organizations/" + creds.organization() + "/", null);
            out.put("authenticated", true);
            out.put("organization", creds.organization());
        } catch (Failure e) {
            if (!e.kind.equals("auth") && !e.kind.equals("notfound")) {
                throw e;
            }
            out.put("authenticated", false);
            String msg = e.getMessage();
            out.put("error", msg.substring(msg.indexOf(": ") + 2));
        }
        return out;
    }

    /** {@code build_query}. */
    static String query(String status, String free) {
        String clause;
        if (status == null) {
            clause = free == null ? "is:unresolved" : null;
        } else {
            clause = switch (status) {
                        case "resolved" -> "is:resolved";
                        case "unresolved" -> "is:unresolved";
                        case "ignored" -> "is:ignored";
                        default -> null;
                    };
        }
        String f = free == null ? null : free.trim();
        if (f != null && f.isEmpty()) {
            f = null;
        }
        if (clause != null && f != null) {
            return clause + " " + f;
        }
        return clause != null ? clause : f;
    }

    private Map<String, Object> issues(String project, String status, String free,
            Long limit, String cursor, boolean search) {
        var creds = creds();
        var params = new ArrayList<String[]>();
        String q = query(status, free);
        if (q != null) {
            params.add(new String[] {"query", q});
        }
        if (project != null) {
            params.add(new String[] {"project", project});
        }
        params.add(new String[] {"limit", Long.toString(clamp(wireLimit(limit)))});
        if (cursor != null) {
            params.add(new String[] {"cursor", cursor});
        }
        Object[] r = get(creds, "/organizations/" + creds.organization() + "/issues/", params);
        var issues = new ArrayList<Object>();
        if (r[0] instanceof List<?> list) {
            for (Object n : list) {
                var i = issue(n);
                if (i != null) {
                    issues.add(i);
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("issues", issues);
        out.put("nextToken", ProxyPage.nextToken((String) r[1]));
        return out;
    }

    /** {@code looks_like_short_id}: {@code PROJ-123}. */
    static boolean shortId(String s) {
        int dash = s.indexOf('-');
        if (dash <= 0 || dash == s.length() - 1) {
            return false;
        }
        String prefix = s.substring(0, dash);
        String suffix = s.substring(dash + 1);
        char first = prefix.charAt(0);
        return first >= 'A'
                && first <= 'Z'
                && prefix.chars().allMatch(c -> (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9'))
                && suffix.chars().allMatch(c -> c >= '0' && c <= '9');
    }

    private Map<String, Object> getIssue(String id) {
        var creds = creds();
        Object node;
        if (shortId(id)) {
            var params = new ArrayList<String[]>();
            params.add(new String[] {"query", id});
            params.add(new String[] {"limit", "1"});
            Object data = get(creds, "/organizations/" + creds.organization() + "/issues/", params)[0];
            if (!(data instanceof List<?> l) || l.isEmpty()) {
                throw new Failure("notfound", "not found: issue " + id + " not found");
            }
            node = l.getFirst();
        } else {
            node = get(creds, "/organizations/"
                    + creds.organization()
                    + "/issues/"
                    + segment(id)
                    + "/",
                    null)[0];
        }
        var issue = issue(node);
        if (issue == null) {
            throw new Failure("api", "sentry api error: malformed issue payload");
        }
        return issue;
    }

    private Map<String, Object> mutate(String id, Map<String, Object> body) {
        var creds = creds();
        Object data = send(creds, "PUT", "/organizations/"
                + creds.organization()
                + "/issues/"
                + segment(id)
                + "/",
                null, body)[0];
        var issue = issue(data);
        if (issue == null) {
            throw new Failure("api", "sentry api error: malformed issue payload");
        }
        return issue;
    }

    // ---- maps ------------------------------------------------------------------------------

    static String str(Object node, String key) {
        return GitHub.at(node, key) instanceof String s ? s : null;
    }

    /** {@code map_project}: id, slug and name are required. */
    static Map<String, Object> project(Object node) {
        String id = str(node, "id");
        String slug = str(node, "slug");
        String name = str(node, "name");
        if (id == null || slug == null || name == null) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("slug", slug);
        m.put("name", name);
        if (str(node, "platform") != null) {
            m.put("platform", str(node, "platform"));
        }
        if (GitHub.at(node, "isMember") instanceof Boolean b) {
            m.put("isMember", b);
        }
        return m;
    }

    /** {@code map_issue}: an id and a known status and level are required. */
    static Map<String, Object> issue(Object node) {
        String id = str(node, "id");
        String status = str(node, "status");
        String level = str(node, "level");
        if (id == null
                || status == null
                || !List.of("resolved", "unresolved", "ignored").contains(status)
                || level == null
                || !List.of("error", "warning", "info", "fatal", "debug").contains(level)) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("shortId", GitHub.orEmpty(str(node, "shortId")));
        m.put("title", GitHub.orEmpty(str(node, "title")));
        if (str(node, "culprit") != null) {
            m.put("culprit", str(node, "culprit"));
        }
        m.put("status", status);
        m.put("level", level);
        Object count = GitHub.at(node, "count");
        m.put("count",
                count instanceof String s
                        ? s
                        : count instanceof Long l && l >= 0
                                ? l.toString()
                                : "");
        m.put("userCount",
                GitHub.at(node, "userCount") instanceof Long u && u >= 0
                        ? u
                        : 0L);
        m.put("firstSeen", GitHub.orEmpty(str(node, "firstSeen")));
        m.put("lastSeen", GitHub.orEmpty(str(node, "lastSeen")));
        Object project = GitHub.at(node, "project");
        m.put("projectName", GitHub.orEmpty(str(project, "name")));
        m.put("projectSlug", GitHub.orEmpty(str(project, "slug")));
        if (str(node, "permalink") != null) {
            m.put("url", str(node, "permalink"));
        }
        Object meta = GitHub.at(node, "metadata");
        for (String k : List.of("type", "value", "filename", "function")) {
            if (str(meta, k) != null) {
                m.put(k, str(meta, k));
            }
        }
        return m;
    }
}
