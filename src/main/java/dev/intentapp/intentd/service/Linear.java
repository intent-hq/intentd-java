package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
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
import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The Linear integration ({@code intent-linear}, {@code linear_ops.rs} and
 * the {@code linear_*} service functions): one GraphQL endpoint, the API key
 * from the stored {@code linear.token} secret or {@code LINEAR_API_KEY}.
 * Typed engine failures map to structured {@code error.data.code} values
 * ({@code not-configured}, {@code rate-limited}, {@code unauthorized} on
 * {@code -32603}; {@code not-found} on {@code -32602}); other failures answer
 * {@code Error::Internal} with the engine's display text. Java-only test seam:
 * {@code INTENTD_TEST_LINEAR_API_URL} (https or loopback http) replaces the API
 * URL.
 */
final class Linear {
    static final String API_URL = "https://api.linear.app/graphql";
    static final String SECRET_ACCOUNT = "linear.token";
    static final String URL_ENV = "INTENTD_TEST_LINEAR_API_URL";
    static final long DEFAULT_LIMIT = 50;
    static final long MAX_LIMIT = 250;
    static final String ISSUE_FIELDS =
            """

                id
                identifier
                title
                description
                url
                priority
                createdAt
                updatedAt
                team { key name }
                state { name }
                assignee { name }
                creator { name }
                project { name }
                labels { nodes { name } }
            """;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .build();

    private final SecretStore secrets;

    Linear(SecretStore secrets) {
        this.secrets = secrets;
    }

    /** Typed Linear failure categories mapped to {@code error.data.code}. */
    enum Kind {
        NOT_CONFIGURED("not-configured"),
        RATE_LIMITED("rate-limited"),
        UNAUTHORIZED("unauthorized"),
        NOT_FOUND("not-found"),
        INTERNAL(null);

        final String code;

        Kind(String code) {
            this.code = code;
        }
    }

    /** An engine failure with its kind and display text. */
    static final class Failure extends RuntimeException {
        final Kind kind;

        Failure(String message) {
            this(Kind.INTERNAL, message);
        }

        Failure(Kind kind, String message) {
            super(message);
            this.kind = kind;
        }
    }

    void register(Router router) {
        router.register("linear.authStatus", (p, c) -> run(this::authStatus));
        router.register(
                "linear.listIssues",
                (p, c) -> {
                    String filter = GitHubMethods.optStr(p, "filter");
                    Long limit = CatalogPage.optInt(p.raw(), "limit");
                    String next = GitHubMethods.optStr(p, "nextToken");
                    Map<String, Object> f = filter(filter);
                    var req = ProxyPage.request(limit, next);
                    return run(
                            () -> issuePage(
                                    graphql(
                                            "query Issues($first: Int, $after: String, $filter: IssueFilter) { " + "issues(first: $first, after: $after, filter: $filter) { nodes { " + ISSUE_FIELDS + " } pageInfo { endCursor hasNextPage } } }",
                                            vars("first", clamp((long) req.limit), "after", req.cursor, "filter",
                                                    f)),
                                    "issues",
                                    req));
                });
        router.register("linear.searchIssues",
                (p, c) -> {
                    String query = GitService.requireStr(p, "query");
                    var req = ProxyPage.request(CatalogPage.optInt(p.raw(), "limit"), GitHubMethods.optStr(p, "nextToken"));
                    return run(
                            () -> issuePage(
                                    graphql(
                                            "query Search($term: String!, $first: Int, $after: String) { " + "searchIssues(term: $term, first: $first, after: $after) { nodes { " + ISSUE_FIELDS + " } pageInfo { endCursor hasNextPage } } }",
                                            vars("term", query, "first", clamp((long) req.limit), "after",
                                                    req.cursor)),
                                    "searchIssues",
                                    req));
                });
        router.register(
                "linear.getIssue",
                (p, c) -> {
                    String id = GitHubMethods.optStr(p, "id");
                    if (id == null) {
                        id = GitHubMethods.optStr(p, "identifier");
                    }
                    if (id == null) {
                        throw RpcException.invalidParams("Missing required parameter: id");
                    }
                    String fid = id;
                    return run(() -> getIssue(fid));
                });
        router.register(
                "linear.viewer",
                (p, c) -> run(
                        () -> {
                            Object data = graphql("query { viewer { id name displayName email avatarUrl } }", Map.of());
                            Object node = GitHub.at(data, "viewer");
                            if (node == null) {
                                throw new Failure(Kind.NOT_FOUND, "not found: viewer not found");
                            }
                            var m = new LinkedHashMap<String, Object>();
                            m.put("id", str(node, "id", ""));
                            m.put("name", str(node, "name", ""));
                            putIf(m, "displayName", str(node, "displayName", null));
                            putIf(m, "email", str(node, "email", null));
                            putIf(m, "avatarUrl", str(node, "avatarUrl", null));
                            return m;
                        }));
        router.register(
                "linear.listTeams",
                (p, c) -> list(p, false, "query Teams($first: Int) { teams(first: $first) { nodes { id key name description } } }",
                        "teams", List.of("id", "key", "name"), List.of("description")));
        router.register(
                "linear.listWorkflowStates",
                (p, c) -> list(p, false, "query WorkflowStates($first: Int) { workflowStates(first: $first) " + "{ nodes { id name type description color } } }", "workflowStates",
                        List.of("id", "name", "type"), List.of("description", "color")));
        router.register(
                "linear.listProjects",
                (p, c) -> list(p, true, "query Projects($first: Int) { projects(first: $first) " + "{ nodes { id name description state url } } }", "projects",
                        List.of("id", "name"), List.of("description", "state!", "url")));
        router.register(
                "linear.listLabels",
                (p, c) -> list(p, false, "query Labels($first: Int) { issueLabels(first: $first) " + "{ nodes { id name description color } } }", "issueLabels",
                        List.of("id", "name"), List.of("description", "color")));
        router.register(
                "linear.createIssue",
                (p, c) -> {
                    nonEmpty(p, "title");
                    nonEmpty(p, "teamId");
                    var req = request(p, "createIssue", List.of("title", "description", "teamId", "assigneeId", "stateId"), true);
                    if (SkillService.rustTrim((String) req.get("title")).isEmpty()) {
                        throw RpcException.invalidParams("Missing required parameter: title");
                    }
                    var input = new LinkedHashMap<String, Object>();
                    input.put("title", req.get("title"));
                    input.put("teamId", req.get("teamId"));
                    for (String k : List.of("description", "assigneeId", "stateId", "priority", "labelIds")) {
                        if (req.get(k) != null) {
                            input.put(k, req.get(k));
                        }
                    }
                    return run(() -> mutate("mutation CreateIssue($input: IssueCreateInput!) { issueCreate(input: $input) { success issue { " + ISSUE_FIELDS + " } } }", vars("input", input), "issueCreate"));
                });
        router.register(
                "linear.updateIssue",
                (p, c) -> {
                    nonEmpty(p, "issueId");
                    var req = request(p, "updateIssue", List.of("issueId", "title", "description", "assigneeId", "stateId"), false);
                    var input = new LinkedHashMap<String, Object>();
                    for (String k : List.of("title", "description", "assigneeId", "stateId", "priority")) {
                        if (req.get(k) != null) {
                            input.put(k, req.get(k));
                        }
                    }
                    return run(() -> mutate("mutation UpdateIssue($id: String!, $input: IssueUpdateInput!) { issueUpdate(id: $id, input: $input) " + "{ success issue { " + ISSUE_FIELDS + " } } }", vars("id", req.get("issueId"), "input", input), "issueUpdate"));
                });
    }

    // ---- params ----------------------------------------------------------------------------

    private static void nonEmpty(Params p, String name) {
        if (!(p.raw().get(name) instanceof String s) || SkillService.rustTrim(s).isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: " + name);
        }
    }

    /**
     * {@code parse_create_issue} / {@code parse_update_issue}: the typed
     * request (strings, a numeric priority, string label ids).
     */
    private static Map<String, Object> request(Params p, String what, List<String> strings,
            boolean labels) {
        var out = new LinkedHashMap<String, Object>();
        for (String k : strings) {
            Object v = p.raw().get(k);
            if (v != null && !(v instanceof String)) {
                throw RpcException.invalidParams("invalid " + what + " request: invalid type: " + typeName(v) + ", expected a string");
            }
            out.put(k, v);
        }
        Object priority = p.raw().get("priority");
        if (priority != null && !(priority instanceof Number)) {
            throw RpcException.invalidParams("invalid " + what + " request: invalid type: " + typeName(priority) + ", expected f64");
        }
        out.put("priority",
                priority instanceof Long l ? (Object) l.doubleValue() : priority);
        if (labels) {
            Object ids = p.raw().get("labelIds");
            if (ids != null) {
                if (!(ids instanceof List<?> l) || l.stream().anyMatch(x -> !(x instanceof String))) {
                    throw RpcException.invalidParams("invalid " + what + " request: invalid type: " + typeName(ids) + ", expected a sequence of strings");
                }
            }
            out.put("labelIds", ids);
        }
        return out;
    }

    private static String typeName(Object v) {
        return switch (v) {
            case String s -> "string " + Toml.rustDebug(s);
            case Boolean b -> "boolean `" + b + "`";
            case Long l -> "integer `" + l + "`";
            case Double d -> "floating point `" + d + "`";
            case List<?> l -> "sequence";
            case Map<?, ?> m -> "map";
            default -> "null";
        };
    }

    /** {@code parse_filter}. */
    static Map<String, Object> filter(String filter) {
        Map<String, Object> isMe = Map.of("isMe", Map.of("eq", true));
        if (filter == null || filter.equals("assigned")) {
            return Map.of("assignee", isMe);
        }
        return switch (filter) {
            case "created" -> Map.of("creator", isMe);
            case "subscribed" -> Map.of("subscribers", isMe);
            case "team" -> Map.of("team", Map.of("members", isMe));
            case "all" -> Map.of();
            default -> throw RpcException.invalidParams("filter must be one of: assigned, created, subscribed, team, all");
        };
    }

    /** {@code clamp_limit} (1..=250, default 50) of the engine. */
    static long clamp(Long limit) {
        return Math.clamp(limit == null ? DEFAULT_LIMIT : limit, 1, MAX_LIMIT);
    }

    /** {@code wire_limit}: a u32, else absent. */
    static Long wireLimit(Long limit) {
        return limit == null || limit < 0 || limit > 0xffffffffL
                ? null
                : limit;
    }

    private static Map<String, Object> vars(Object... kv) {
        var m = new LinkedHashMap<String, Object>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    // ---- client ----------------------------------------------------------------------------

    interface Body {
        Object get();
    }

    private Object run(Body body) {
        try {
            return body.get();
        } catch (Failure e) {
            throw switch (e.kind) {
                case NOT_CONFIGURED, RATE_LIMITED, UNAUTHORIZED -> new RpcException(RpcException.INTERNAL, e.getMessage(), Map.of("code", e.kind.code));
                case NOT_FOUND -> RpcException.notFound(e.getMessage());
                case INTERNAL -> RpcException.internal(e.getMessage());
            };
        }
    }

    /** {@code token::resolve} (auto): the stored key, else {@code LINEAR_API_KEY}. */
    String apiKey() {
        String stored = secrets == null ? null : secrets.load(SECRET_ACCOUNT);
        if (stored != null && !stored.trim().isEmpty()) {
            return stored.trim();
        }
        String env = System.getenv("LINEAR_API_KEY");
        if (env != null && !env.trim().isEmpty()) {
            return env.trim();
        }
        throw new Failure(Kind.NOT_CONFIGURED, "linear not configured: linear: no API key found (set linear.token or LINEAR_API_KEY)");
    }

    static String apiUrl() {
        String env = System.getenv(URL_ENV);
        return env != null && !env.isBlank() && GitHub.safeBase(env)
                ? env
                : API_URL;
    }

    /** {@code LinearClient::graphql}. */
    Object graphql(String query, Map<String, Object> variables) {
        String key = apiKey();
        var body = new LinkedHashMap<String, Object>();
        body.put("query", query);
        body.put("variables", variables);
        try {
            var req = HttpRequest.newBuilder(URI.create(apiUrl()))
                    .header("Authorization", key.startsWith("lin_api_") ? key : "Bearer " + key)
                    .header("Content-Type", "application/json")
                    .POST(BodyPublishers.ofString(Json.write(body)))
                    .build();
            var resp = CLIENT.send(req, BodyHandlers.ofByteArray());
            int status = resp.statusCode();
            if (status == 401 || status == 403) {
                throw new Failure(Kind.UNAUTHORIZED, "linear auth error: linear returned " + statusText(status));
            }
            if (status == 429) {
                throw new Failure(Kind.RATE_LIMITED, "linear rate limited: linear returned " + statusText(status));
            }
            Object envelope;
            try {
                envelope = Json.parse(new String(resp.body(), StandardCharsets.UTF_8));
            } catch (RuntimeException e) {
                throw new Failure("linear decode error: error decoding response body");
            }
            if (GitHub.at(envelope, "errors") instanceof List<?> errors && !errors.isEmpty()) {
                Object first = errors.getFirst();
                String msg = GitHub.at(first, "message") instanceof String s ? s : "unknown GraphQL error";
                Object ext = GitHub.at(first, "extensions");
                String extCode = GitHub.at(ext, "code") instanceof String s ? s : null;
                String extType = GitHub.at(ext, "type") instanceof String s ? s : null;
                if ("RATELIMITED".equals(extCode)
                        || "RATE_LIMITED".equals(extCode)
                        || "RATE_LIMIT".equals(extCode)
                        || "Ratelimited".equals(extType)) {
                    throw new Failure(Kind.RATE_LIMITED, "linear rate limited: graphql error: " + msg);
                }
                if ("AUTHENTICATION_ERROR".equals(extCode)
                        || "UNAUTHENTICATED".equals(extCode)
                        || "AuthenticationError".equals(extCode)
                        || "AuthenticationError".equals(extType)) {
                    throw new Failure(Kind.UNAUTHORIZED, "linear auth error: graphql error: " + msg);
                }
                if ("ENTITY_NOT_FOUND".equals(extCode) || "EntityNotFound".equals(extType)) {
                    throw new Failure(Kind.NOT_FOUND, "not found: graphql error: " + msg);
                }
                throw new Failure("linear api error: graphql error: " + msg);
            }
            Object data = GitHub.at(envelope, "data");
            if (data == null) {
                throw new Failure("linear api error: graphql response returned no data");
            }
            return data;
        } catch (IOException e) {
            throw new Failure("linear api error: error sending request for url (" + apiUrl() + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Failure("linear api error: interrupted");
        }
    }

    static String statusText(int status) {
        return switch (status) {
            case 401 -> "401 Unauthorized";
            case 403 -> "403 Forbidden";
            case 429 -> "429 Too Many Requests";
            default -> Integer.toString(status);
        };
    }

    // ---- maps ------------------------------------------------------------------------------

    static String str(Object node, String key, String fallback) {
        return GitHub.at(node, key) instanceof String s ? s : fallback;
    }

    private static void putIf(Map<String, Object> m, String k, Object v) {
        if (v != null) {
            m.put(k, v);
        }
    }

    /** {@code map_issue}. */
    static Map<String, Object> issue(Object node) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", str(node, "id", ""));
        m.put("identifier", str(node, "identifier", ""));
        m.put("title", str(node, "title", ""));
        putIf(m, "description", str(node, "description", null));
        putIf(m, "url", str(node, "url", null));
        putIf(m, "teamName", str(GitHub.at(node, "team"), "name", null));
        putIf(m, "teamKey", str(GitHub.at(node, "team"), "key", null));
        putIf(m, "state", str(GitHub.at(node, "state"), "name", null));
        if (GitHub.at(node, "priority") instanceof Number n) {
            m.put("priority", n.doubleValue());
        }
        putIf(m, "assignee", str(GitHub.at(node, "assignee"), "name", null));
        if (GitHub.at(node, "labels", "nodes") instanceof List<?> labels) {
            var names = new ArrayList<Object>();
            for (Object l : labels) {
                if (str(l, "name", null) instanceof String s) {
                    names.add(s);
                }
            }
            m.put("labels", names);
        }
        putIf(m, "project", str(GitHub.at(node, "project"), "name", null));
        putIf(m, "creator", str(GitHub.at(node, "creator"), "name", null));
        putIf(m, "createdAt", str(node, "createdAt", null));
        putIf(m, "updatedAt", str(node, "updatedAt", null));
        return m;
    }

    private Map<String, Object> issuePage(Object data, String key, ProxyPage req) {
        Object conn = GitHub.at(data, key);
        var issues = new ArrayList<Object>();
        if (GitHub.at(conn, "nodes") instanceof List<?> nodes) {
            nodes.forEach(n -> issues.add(issue(n)));
        }
        String next = Boolean.TRUE.equals(GitHub.at(conn, "pageInfo", "hasNextPage")) ? str(GitHub.at(conn, "pageInfo"), "endCursor", null) : null;
        var page = req.finish(issues, next);
        var out = new LinkedHashMap<String, Object>();
        out.put("issues", page.items());
        out.put("nextToken", page.nextToken());
        return out;
    }

    /** {@code parse_identifier}: {@code KEY-123}. */
    static Object[] identifier(String s) {
        int dash = s.lastIndexOf('-');
        if (dash <= 0 || dash == s.length() - 1) {
            return null;
        }
        String key = s.substring(0, dash);
        String num = s.substring(dash + 1);
        if (!key.chars().allMatch(c -> (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9'))
                || !num.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return null;
        }
        try {
            return new Object[] {key, Long.parseUnsignedLong(num)};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private Map<String, Object> getIssue(String id) {
        Object[] ident = identifier(id);
        Object node;
        if (ident != null) {
            Object data = graphql(
                    "query IssueByKey($key: String!, $number: Float!) { issues(first: 1, filter: { team: { key: { eq: $key } }, " + "number: { eq: $number } }) { nodes { " + ISSUE_FIELDS + " } } }",
                    vars("key", ident[0], "number", ident[1]));
            node = GitHub.at(data, "issues", "nodes") instanceof List<?> l && !l.isEmpty()
                    ? l.getFirst()
                    : null;
        } else {
            Object data = graphql("query Issue($id: String!) { issue(id: $id) { " + ISSUE_FIELDS + " } }", vars("id", id));
            node = GitHub.at(data, "issue");
        }
        if (node == null) {
            throw new Failure(Kind.NOT_FOUND, "not found: issue " + id + " not found");
        }
        return issue(node);
    }

    private Object mutate(String mutation, Map<String, Object> variables, String field) {
        Object data = graphql(mutation, variables);
        Object node = GitHub.at(data, field, "issue");
        if (node == null) {
            throw new Failure("linear api error: " + field + " returned no issue");
        }
        return issue(node);
    }

    /**
     * The plain listings: required string fields default to "", optional ones
     * are omitted.
     */
    private Object list(Params p, boolean pageClamp, String query,
                        String key, List<String> required, List<String> optional) {
        Long raw = CatalogPage.optInt(p.raw(), "limit");
        long first = pageClamp ? ProxyPage.request(raw, null).limit : clamp(wireLimit(raw));
        if (pageClamp) {
            first = clamp(first);
        }
        long f = first;
        return run(() -> {
            Object data = graphql(query, vars("first", f));
            var out = new ArrayList<Object>();
            if (GitHub.at(data, key, "nodes") instanceof List<?> nodes) {
                for (Object n : nodes) {
                    var m = new LinkedHashMap<String, Object>();
                    for (String k : required) {
                        m.put(k, str(n, k, ""));
                    }
                    for (String k : optional) {
                        if (k.endsWith("!")) {
                            String name = k.substring(0, k.length() - 1);
                            m.put(name, str(n, name, ""));
                        } else {
                            putIf(m, k, str(n, k, null));
                        }
                    }
                    out.add(m);
                }
            }
            return out;
        });
    }

    private Map<String, Object> authStatus() {
        Object data;
        try {
            data = graphql("query { viewer { id name email } }", Map.of());
        } catch (Failure e) {
            if (e.kind == Kind.UNAUTHORIZED) {
                var m = new LinkedHashMap<String, Object>();
                m.put("authenticated", false);
                m.put("login", null);
                m.put("scopes", List.of());
                return m;
            }
            throw e;
        }
        Object viewer = GitHub.at(data, "viewer");
        var m = new LinkedHashMap<String, Object>();
        m.put("authenticated", viewer != null);
        String login = str(viewer, "name", null);
        m.put("login", login != null ? login : str(viewer, "email", null));
        m.put("scopes", List.of());
        return m;
    }
}
