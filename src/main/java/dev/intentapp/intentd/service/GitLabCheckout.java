package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.Router.Handler;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabAuth.Host;
import dev.intentapp.intentd.service.WorkspaceService.Qualified;
import dev.intentapp.intentd.store.Store;

/**
 * GitLab project checkout browsing (§5.53, intentd {@code
 * repository_admission/native_checkout.rs}): {@code
 * sourceControl.checkout.capture} allocates a lease on the original
 * connection (600 s, at most 16 per connection and 64 in all) bound to the
 * caller's host authority (owner or member) and the configured GitLab
 * instance; {@code projects}, {@code project} and {@code branches} read the
 * instance with the stored GitLab credential through that lease, with opaque
 * cursors bound to the lease, query, limit and project; {@code release}
 * retires it. Reads answer {@code {status: "ready", value}} or {@code
 * {status: "unavailable", reason}}; a stale or foreign reference is -32003
 * "Repository checkout unavailable".
 *
 * <p>{@code warm} fetches an observed selection into the qualified cache
 * ({@code <cache root>/qualified/<digest>}); {@code workspace.create} with
 * {@code repositoryCheckout} checks the selection out at {@code
 * <root>/<id>/<project>} (direct clone or from that cache) on the workspace
 * branch; {@code git.fetch} / {@code git.push} of such a workspace use the
 * native credential. Transfers use git over HTTPS with a one-shot {@code
 * oauth2} credential helper, no redirects and no inherited helpers.
 *
 * <p>Port differences: intentd speaks the smart HTTP protocol itself; the
 * port runs git with the credential helper. intentd's settled-connection and
 * lifecycle fences are reduced to a recheck of the caller's host role and
 * the configured instance on each bound request.
 */
final class GitLabCheckout {
    static final long TTL_MS = 600_000;
    static final Duration READ_LIMIT = Duration.ofSeconds(15);
    static final int MAX_RECORDS = 1024;
    static final int MAX_PAGES = 100;

    private final Store store;
    private final GitLabAuth gitlab;
    private final Semaphore leasesTotal = new Semaphore(64);
    private final Map<Connection, Map<String, Lease>> leases = new ConcurrentHashMap<>();
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    private final Supplier<Path> cacheParent;

    GitLabCheckout(Store store, GitLabAuth gitlab, Supplier<Path> cacheParent) {
        this.store = store;
        this.gitlab = gitlab;
        this.cacheParent = cacheParent;
    }

    // ---- errors and outcomes -----------------------------------------------------------------

    static RpcException unavailable() {
        return RpcException.forbidden("Repository checkout unavailable");
    }

    static Map<String, Object> ready(Object value) {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", "ready");
        m.put("value", value);
        return m;
    }

    static Map<String, Object> unavailable(String reason) {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", "unavailable");
        m.put("reason", reason);
        return m;
    }

    /** A GitLab request failure mapped onto a checkout outcome ({@code failure}). */
    static final class Failed extends RuntimeException {
        final String reason;
        final int status;

        Failed(String reason, int status) {
            super(reason);
            this.reason = reason;
            this.status = status;
        }
    }

    // ---- serde-style request DTOs --------------------------------------------------------------

    /**
     * One DTO field: {@code type} is {@code s} string, {@code u} u32, {@code b}
     * bool.
     */
    record Field(String name, char type, boolean required) {}

    static String serdeKind(Object v) {
        return switch (v) {
            case null -> "null";
            case Boolean b -> "boolean `" + b + "`";
            case Long l -> "integer `" + l + "`";
            case Double d ->
                    "floating point `"
                            + (d == Math.rint(d) && !Double.isInfinite(d)
                                    ? String.format("%.1f", d)
                                    : Double.toString(d))
                            + "`";
            case String s -> "string " + Json.write(s);
            case List<?> l -> "sequence";
            case Map<?, ?> m -> "map";
            default -> "value";
        };
    }

    static String expected(Field... fields) {
        if (fields.length == 0) {
            return "there are no fields";
        }
        if (fields.length == 1) {
            return "expected `" + fields[0].name() + "`";
        }
        if (fields.length == 2) {
            return "expected `"
                    + fields[0].name()
                    + "` or `"
                    + fields[1].name()
                    + "`";
        }
        var b = new StringBuilder("expected one of ");
        for (int i = 0; i < fields.length; i++) {
            b.append(i == 0 ? "" : ", ")
             .append('`')
             .append(fields[i].name())
             .append('`');
        }
        return b.toString();
    }

    /**
     * {@code serde_json::from_value} into a {@code deny_unknown_fields}
     * struct: entries in order (unknown field or type error first), then the
     * first missing required field.
     */
    static Map<String, Object> dto(Map<String, Object> raw, Field... fields) {
        var out = new LinkedHashMap<String, Object>();
        for (var e : raw.entrySet()) {
            Field f = null;
            for (Field c : fields) {
                if (c.name().equals(e.getKey())) {
                    f = c;
                }
            }
            if (f == null) {
                throw RpcException.invalidParams("unknown field `" + e.getKey() + "`, " + expected(fields));
            }
            Object v = e.getValue();
            if (v == null && !f.required()) {
                continue;
            }
            switch (f.type()) {
                case 's' -> {
                    if (!(v instanceof String)) {
                        throw RpcException.invalidParams("invalid type: " + serdeKind(v) + ", expected a string");
                    }
                }
                case 'b' -> {
                    if (!(v instanceof Boolean)) {
                        throw RpcException.invalidParams("invalid type: " + serdeKind(v) + ", expected a boolean");
                    }
                }
                case 'o' -> {
                    // Validated by the caller.
                }
                case 'm' -> {
                    if (!(v instanceof String mode)) {
                        throw RpcException.invalidParams("invalid type: " + serdeKind(v) + ", expected string or map");
                    }
                    if (!mode.equals("direct") && !mode.equals("cached")) {
                        throw RpcException.invalidParams("unknown variant `" + mode + "`, expected `direct` or `cached`");
                    }
                }
                default -> {
                    if (v instanceof Long l) {
                        if (l < 0 || l > 0xFFFF_FFFFL) {
                            throw RpcException.invalidParams("invalid value: integer `" + l + "`, expected u32");
                        }
                    } else {
                        throw RpcException.invalidParams("invalid type: " + serdeKind(v) + ", expected u32");
                    }
                }
            }
            out.put(f.name(), v);
        }
        for (Field f : fields) {
            if (f.required() && !out.containsKey(f.name())) {
                throw RpcException.invalidParams("missing field `" + f.name() + "`");
            }
        }
        return out;
    }

    // ---- leases ----------------------------------------------------------------------------------

    /**
     * One capture: its original connection, caller and instance, and what it
     * observed.
     */
    static final class Lease {
        final String id = UUID.randomUUID().toString();
        final String revision = UUID.randomUUID().toString();
        final String principal;
        final String role;
        final String instance;
        final Host host;
        final boolean avatars;
        final long deadline = System.currentTimeMillis() + TTL_MS;
        final Map<String, Map<String, Object>> projects = new LinkedHashMap<>();
        final Map<String, Map<String, Object>> branches = new LinkedHashMap<>();
        final Map<String, Object[]> cursors = new LinkedHashMap<>();

        Lease(String principal, String role, String instance,
              Host host, boolean avatars) {
            this.principal = principal;
            this.role = role;
            this.instance = instance;
            this.host = host;
            this.avatars = avatars;
        }

        synchronized void remember(Map<String, Object> project) {
            String path = (String) project.get("projectPath");
            if (projects.size() >= MAX_RECORDS && !projects.containsKey(path)) {
                projects.clear();
            }
            projects.put(path, project);
        }

        synchronized Map<String, Object> project(String path) {
            return projects.get(path);
        }

        /** The provider page a cursor names: it must belong to this scope. */
        synchronized Integer page(String scope, String cursor) {
            Object v = cursorValue(scope, cursor);
            if (v != null && !(v instanceof Integer)) {
                throw RpcException.invalidParams("invalid params: checkout cursor belongs to another connection, project or search");
            }
            return (Integer) v;
        }

        /**
         * The stored value of a cursor of this scope (a page number or a cache
         * position).
         */
        synchronized Object cursorValue(String scope, String cursor) {
            if (cursor == null) {
                return null;
            }
            Object[] c = cursors.get(cursor);
            if (c == null || !c[0].equals(scope)) {
                throw RpcException.invalidParams("invalid params: checkout cursor belongs to another connection, project or search");
            }
            return c[1];
        }

        synchronized String nextCursor(String scope, Object page) {
            if (page == null) {
                return null;
            }
            if (cursors.size() >= MAX_RECORDS) {
                cursors.clear();
            }
            String id = UUID.randomUUID().toString();
            cursors.put(id, new Object[] {scope, page});
            return id;
        }
    }

    /**
     * The caller's host role ({@code owner} / {@code member}), or the checkout
     * refusal.
     */
    private String authority(Connection c) {
        String principal = c == null ? null : c.principalId();
        if (principal == null) {
            return "owner";
        }
        var r = store.tx(db -> store.rows(db, "SELECT is_primary, EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id) AS member " + "FROM principal p WHERE id = ?", principal));
        if (r.isEmpty()) {
            throw unavailable();
        }
        if (r.getFirst().get("is_primary") instanceof Long l && l == 1) {
            return "owner";
        }
        if (r.getFirst().get("member") instanceof Long m && m == 1) {
            return "member";
        }
        throw unavailable();
    }

    private Lease bind(Connection c, String id, String revision) {
        var map = c == null ? null : leases.get(c);
        Lease lease = map == null ? null : map.get(id);
        if (lease == null || !lease.revision.equals(revision)) {
            throw unavailable();
        }
        if (System.currentTimeMillis() >= lease.deadline) {
            retire(c, lease);
            throw unavailable();
        }
        String role = authority(c);
        String instance;
        try {
            instance = gitlab.checkoutInstance();
        } catch (RpcException e) {
            throw unavailable();
        }
        if (!role.equals(lease.role) || !instance.equals(lease.instance)) {
            retire(c, lease);
            throw unavailable();
        }
        return lease;
    }

    private void retire(Connection c, Lease lease) {
        var map = leases.get(c);
        if (map != null && map.remove(lease.id) != null) {
            leasesTotal.release();
        }
    }

    // ---- registration ---------------------------------------------------------------------------

    void register(Router router) {
        router.register("sourceControl.checkout.capture", (p, c) -> capture(p, c));
        router.register("sourceControl.checkout.projects", (p, c) -> projects(p, c));
        router.register("sourceControl.checkout.project", (p, c) -> project(p, c));
        router.register("sourceControl.checkout.branches", (p, c) -> branches(p, c));
        router.register("sourceControl.checkout.release", (p, c) -> release(p, c));
        router.register("sourceControl.checkout.namespaces", (p, c) -> namespaces(p, c));
        router.register("sourceControl.checkout.repoConfig", (p, c) -> repoConfig(p, c));
        router.register("sourceControl.checkout.warm", (p, c) -> warm(p, c));
        for (String method : List.of("git.fetch", "git.push")) {
            Handler original = router.handler(method);
            if (original != null) {
                router.register(method,
                        (p, c) -> {
                            String token = nativeToken(p);
                            return token == null ? original.handle(p, c) : ScopedValue.where(GitRemoteOps.NATIVE_TOKEN, token).call(() -> original.handle(p, c));
                        });
            }
        }
        Handler create = router.handler("workspace.create");
        if (create != null) {
            router.register("workspace.create",
                    (p, c) -> p.raw().get("repositoryCheckout") == null ? create.handle(p, c) : qualifiedCreate(p, c, create));
        }
        router.register("sourceControl.checkout.createProject", (p, c) -> createProject(p, c));
    }

    private Object capture(Params p, Connection c) {
        var q = dto(p.raw(), new Field("provider", 's', true), new Field("instanceBaseUrl", 's', false),
                new Field("includeOwnerAvatar", 'b', false));
        if (!"gitlab".equals(q.get("provider"))) {
            throw RpcException.invalidParams("invalid params: checkout provider must be gitlab");
        }
        if (c == null) {
            throw unavailable();
        }
        String role = authority(c);
        String instance;
        Host host;
        try {
            instance = gitlab.checkoutInstance();
            host = gitlab.resolve(null, null);
        } catch (RpcException e) {
            throw unavailable();
        }
        if (q.get("instanceBaseUrl") instanceof String expected) {
            String parsed;
            try {
                parsed = GitLabAuth.instanceRoot(expected);
            } catch (RuntimeException e) {
                parsed = null;
            }
            if (!instance.equals(parsed)) {
                return unavailable("invalid-target");
            }
        }
        if (!leasesTotal.tryAcquire()) {
            throw unavailable();
        }
        try {
            gitlab.proofToken(host);
        } catch (RpcException e) {
            leasesTotal.release();
            return unavailable("not-connected");
        }
        var lease = new Lease(c.principalId(), role, instance, host,
                Boolean.TRUE.equals(q.get("includeOwnerAvatar")));
        var map = leases.computeIfAbsent(c, k -> {
            k.onClose(() -> {
                var gone = leases.remove(k);
                if (gone != null) {
                    leasesTotal.release(gone.size());
                }
            });
            return new ConcurrentHashMap<>();
        });
        synchronized (map) {
            if (map.size() >= 16) {
                leasesTotal.release();
                throw unavailable();
            }
            map.put(lease.id, lease);
        }
        var v = new LinkedHashMap<String, Object>();
        v.put("checkoutId", lease.id);
        v.put("revision", lease.revision);
        v.put("provider", "gitlab");
        v.put("instanceBaseUrl", instance);
        v.put("expiresAfterMs", TTL_MS);
        return ready(v);
    }

    private Object release(Params p, Connection c) {
        var q = dto(p.raw(), new Field("checkoutId", 's', true), new Field("revision", 's', true));
        if (c == null) {
            throw unavailable();
        }
        authority(c);
        var map = leases.get(c);
        Lease lease = map == null ? null : map.get((String) q.get("checkoutId"));
        if (lease == null) {
            return Map.of("released", false);
        }
        if (!lease.revision.equals(q.get("revision"))) {
            throw unavailable();
        }
        retire(c, lease);
        return Map.of("released", true);
    }

    /**
     * {@code page_scope}: trimmed search text (256 bytes, no controls) and a
     * 1-100 limit.
     */
    private static String[] pageScope(String project, Object query, Object limit,
            boolean cached) {
        String q = query instanceof String s ? s.strip() : "";
        if (q.getBytes(StandardCharsets.UTF_8).length > 256 || q.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid checkout search");
        }
        long l = limit instanceof Long n ? n : 50;
        if (l < 1 || l > 100) {
            throw RpcException.invalidParams("invalid params: checkout limit must be between 1 and 100");
        }
        String scope = Json.write(List.of(project == null ? "" : project, q, l,
                cached));
        return new String[] {scope, q, Long.toString(l)};
    }

    private Object projects(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("checkoutId", 's', true),
                new Field("revision", 's', true),
                new Field("query", 's', false),
                new Field("cursor", 's', false),
                new Field("limit", 'u', false));
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String[] scope = pageScope(null, q.get("query"), q.get("limit"), false);
        Integer page = lease.page(scope[0], (String) q.get("cursor"));
        var params = new ArrayList<String[]>();
        if (scope[1].isEmpty()) {
            params.add(new String[] {"membership", "true"});
            params.add(new String[] {"order_by", "last_activity_at"});
        } else {
            params.add(new String[] {"search", scope[1]});
            params.add(new String[] {"search_namespaces", "true"});
        }
        params.add(new String[] {"simple", "true"});
        Page result;
        try {
            result = page(lease, "projects", params, page, Integer.parseInt(scope[2]),
                    "primary");
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        var items = new ArrayList<Object>();
        for (Object v : result.items()) {
            var project = projectWire(lease, v);
            lease.remember(project);
            items.add(project);
        }
        var value = new LinkedHashMap<String, Object>();
        value.put("items", items);
        String next = lease.nextCursor(scope[0], result.next());
        if (next != null) {
            value.put("nextCursor", next);
        }
        return ready(value);
    }

    private Object project(Params p, Connection c) {
        var q = dto(p.raw(), new Field("checkoutId", 's', true), new Field("revision", 's', true),
                new Field("projectPath", 's', false), new Field("url", 's', false));
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String path;
        String context = null;
        if (q.get("projectPath") instanceof String s && !q.containsKey("url")) {
            path = s;
        } else if (q.get("url") instanceof String u && !q.containsKey("projectPath")) {
            path = projectFromUrl(lease.instance, u);
            context = u;
        } else {
            throw RpcException.invalidParams("invalid params: supply exactly one projectPath or URL");
        }
        Map<String, Object> project;
        try {
            project = loadProject(lease, path);
        } catch (Failed f) {
            return unavailable(f.reason.equals("access-denied") && f.status == 404
                    ? "not-found"
                    : f.reason);
        }
        var value = new LinkedHashMap<String, Object>();
        value.put("project", project);
        if (context != null) {
            value.put("contextUrl", context);
        }
        return ready(value);
    }

    private Object branches(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("checkoutId", 's', true),
                new Field("revision", 's', true),
                new Field("projectPath", 's', true),
                new Field("query", 's', false),
                new Field("cursor", 's', false),
                new Field("limit", 'u', false),
                new Field("cached", 'b', false));
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String path = (String) q.get("projectPath");
        Map<String, Object> project;
        try {
            project = loadProject(lease, path);
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        boolean cached = Boolean.TRUE.equals(q.get("cached"));
        String[] scope = pageScope(path, q.get("query"), q.get("limit"), cached);
        Object position = lease.cursorValue(scope[0], (String) q.get("cursor"));
        if (cached && (position == null || position instanceof String)) {
            var page = cachedBranches(lease, path, project, scope, (String) position);
            if (page != null) {
                return ready(page);
            }
            if (position != null) {
                throw RpcException.invalidParams("invalid params: cached branch cursor has expired");
            }
        }
        Integer page = position instanceof Integer n ? n : null;
        var params = new ArrayList<String[]>();
        if (!scope[1].isEmpty()) {
            params.add(new String[] {"search", "^" + scope[1]});
        }
        Page result;
        try {
            result = page(lease, projectRoute(path) + "/repository/branches", params, page,
                    Integer.parseInt(scope[2]), "primary");
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        var items = new ArrayList<Object>();
        for (Object v : result.items()) {
            var b = GitHub.obj(v);
            String name = GitHub.str(b, "name");
            String sha = GitHub.str(GitHub.obj(b.get("commit")), "id");
            if (name == null) {
                return unavailable("unreachable");
            }
            if (sha == null || sha.length() != 40 || !sha.chars().allMatch(ch -> Character.digit(ch, 16) >= 0)) {
                throw unavailable();
            }
            var item = new LinkedHashMap<String, Object>();
            item.put("name", name);
            item.put("commitSha", sha);
            item.put("protected", Boolean.TRUE.equals(b.get("protected")));
            items.add(item);
        }
        synchronized (lease) {
            if (lease.branches.size() + items.size() > MAX_RECORDS) {
                lease.branches.clear();
            }
            for (Object i : items) {
                @SuppressWarnings("unchecked")
                var item = (Map<String, Object>) i;
                lease.branches.put(path + "\u0000" + item.get("name"), item);
            }
        }
        var value = new LinkedHashMap<String, Object>();
        value.put("items", items);
        String next = lease.nextCursor(scope[0], result.next());
        if (next != null) {
            value.put("nextCursor", next);
        }
        if (project.get("defaultBranch") != null) {
            value.put("defaultBranch", project.get("defaultBranch"));
        }
        value.put("cached", false);
        return ready(value);
    }

    /**
     * {@code NativeCheckoutSelection::new}: a valid branch name and a full
     * object ID.
     */
    static void validSelection(String branch, String sha) {
        boolean ok = !branch.isEmpty() && sha.length() == 40 && sha.chars().allMatch(ch -> Character.digit(ch, 16) >= 0);
        if (ok) {
            try {
                var proc = new ProcessBuilder("git", "check-ref-format", "refs/heads/" + branch)
                        .redirectErrorStream(true)
                        .start();
                proc.getInputStream().readAllBytes();
                ok = proc.waitFor() == 0;
            } catch (IOException e) {
                ok = false;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                ok = false;
            }
        }
        if (!ok) {
            throw RpcException.invalidParams("invalid params: An observed branch and full commit SHA are required");
        }
    }

    /**
     * {@code checked_selection}: the branch and SHA this lease observed for the
     * project.
     */
    static void checkedSelection(Lease lease, String project, String branch,
            String sha) {
        validSelection(branch, sha);
        Map<String, Object> seen;
        synchronized (lease) {
            seen = lease.branches.get(project + "\u0000" + branch);
        }
        if (seen == null || !sha.equals(seen.get("commitSha"))) {
            throw RpcException.invalidParams("invalid params: checkout selection must match a branch observed on this connection");
        }
    }

    /**
     * {@code checkout_project_identity}: the project's numeric id at its exact
     * path.
     */
    private long projectIdentity(Lease lease, String path) {
        var v = GitHub.obj(get(lease, projectRoute(path), List.of(), "project").body());
        if (!path.equals(v.get("path_with_namespace"))) {
            throw new Failed("retired", 200);
        }
        if (!(v.get("id") instanceof Long id) || id <= 0) {
            throw new Failed("unreachable", 200);
        }
        return id;
    }

    /**
     * {@code checkout_branch} compared with the selection: false when moved or
     * gone.
     */
    private boolean branchMatches(Lease lease, String path, String branch,
            String sha) {
        var v = get(lease, projectRoute(path) + "/repository/branches/" + URLEncoder.encode(branch, StandardCharsets.UTF_8).replace("+", "%20"),
                List.of(), "branch")
                .body();
        if (v == null) {
            return false;
        }
        var b = GitHub.obj(v);
        if (!branch.equals(b.get("name"))) {
            throw new Failed("retired", 200);
        }
        String id = GitHub.str(GitHub.obj(b.get("commit")), "id");
        if (id == null || id.length() != 40 || !id.chars().allMatch(ch -> Character.digit(ch, 16) >= 0)) {
            throw new Failed("unreachable", 200);
        }
        return sha.equals(id);
    }

    /**
     * {@code repo_config::read}: {@code .intent/config.json} at the selected
     * SHA, with the project identity and branch-to-SHA checked before and
     * after the read.
     */
    private Object repoConfig(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("checkoutId", 's', true),
                new Field("revision", 's', true),
                new Field("projectPath", 's', true),
                new Field("branch", 's', true),
                new Field("commitSha", 's', true));
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String path = (String) q.get("projectPath");
        String branch = (String) q.get("branch");
        String sha = (String) q.get("commitSha");
        checkedSelection(lease, path, branch, sha);
        splitProject(path);
        String text;
        try {
            long original = projectIdentity(lease, path);
            if (!branchMatches(lease, path, branch, sha)) {
                return unavailable("branch-changed");
            }
            var file = get(lease, projectRoute(path) + "/repository/files/.intent%2Fconfig.json", List.<String[]>of(new String[] {"ref", sha}),
                    "config")
                    .body();
            if (file == null) {
                text = null;
            } else {
                var f = GitHub.obj(file);
                if (!".intent/config.json".equals(f.get("file_path")) || !sha.equals(f.get("commit_id"))) {
                    throw new Failed("retired", 200);
                }
                String decoded;
                try {
                    if (!"base64".equals(f.get("encoding")) || !(f.get("content") instanceof String content)) {
                        throw new IllegalArgumentException();
                    }
                    byte[] bytes = Base64.getDecoder().decode(content.replace("\n", "")
                            .replace("\r", ""));
                    decoded = StandardCharsets.UTF_8
                            .newDecoder()
                            .decode(ByteBuffer.wrap(bytes))
                            .toString();
                } catch (IllegalArgumentException | CharacterCodingException e) {
                    decoded = "{}";
                }
                text = decoded;
            }
            if (projectIdentity(lease, path) != original) {
                throw new Failed("retired", 200);
            }
            if (!branchMatches(lease, path, branch, sha)) {
                return unavailable("branch-changed");
            }
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        checkedSelection(lease, path, branch, sha);
        var value = new LinkedHashMap<String, Object>();
        value.put("projectPath", path);
        value.put("branch", branch);
        value.put("commitSha", sha);
        value.put("config", text == null ? null : tolerantConfig(text));
        value.put("exists", text != null);
        return ready(value);
    }

    /**
     * {@code parse_repo_config_tolerant}: the typed config, or empty on any
     * mismatch.
     */
    static Map<String, Object> tolerantConfig(String text) {
        try {
            if (Json.parse(text) instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                var map = (Map<String, Object>) m;
                return RepoConfigFile.normalize(map);
            }
        } catch (RuntimeException e) {
            // Tolerant, as intentd.
        }
        return new LinkedHashMap<>();
    }

    // ---- the qualified repository cache ---------------------------------------------------------

    static final Field[] SELECTION = {
        new Field("checkoutId", 's', true),
        new Field("revision", 's', true),
        new Field("projectPath", 's', true),
        new Field("branch", 's', true),
        new Field("commitSha", 's', true),
        new Field("mode", 'm', true)
    };

    /**
     * {@code NativeCheckoutSource::https}: an HTTPS clone URL without
     * credentials or ambiguous segments.
     */
    static void httpsSource(String url) {
        String lower = url.toLowerCase(Locale.ROOT);
        boolean bad = !url.startsWith("https://") || url.chars().anyMatch(ch ->
                Character.isISOControl(ch)
                        || Character.isWhitespace(ch)
                        || ch == '@'
                        || ch == '?'
                        || ch == '#'
                        || ch == '\\')
                || List.of("%2e", "%2f", "%5c", "%25", "%00")
                .stream()
                .anyMatch(lower::contains);
        if (!bad) {
            String path = URI.create(url).getRawPath();
            for (String seg : path.substring(path.isEmpty() ? 0 : 1).split("/", -1)) {
                if (seg.isEmpty() || seg.equals(".") || seg.equals("..")) {
                    bad = true;
                }
            }
        }
        if (bad) {
            throw unavailable();
        }
    }

    /**
     * {@code QualifiedRepositoryCache::new}: {@code <cache
     * root>/qualified/<sha-256 of the connection and URL>}.
     */
    Path qualifiedCache(Lease lease, String url, String token) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            digest.update("intent-qualified-repository-cache-v1".getBytes(StandardCharsets.UTF_8));
            String key = lease.instance + "\n" + Sharing.hashSecret(token);
            for (String v : List.of(key, url)) {
                byte[] b = v.getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(8)
                        .putLong(b.length)
                        .array());
                digest.update(b);
            }
            String name = HexFormat.of().formatHex(digest.digest());
            return RepoCache.cacheRoot(cacheParent.get())
                    .resolve("qualified")
                    .resolve(name);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * The one-shot helper answering {@code oauth2} and the token in {@code
     * INTENT_GITLAB_CHECKOUT_TOKEN}.
     */
    static final String CREDENTIAL_HELPER = "credential.helper=!f() { test \"$1\" = get || exit 0; printf 'username=oauth2\\npassword=%s\\n' \"$INTENT_GITLAB_CHECKOUT_TOKEN\"; }; f";

    /** A git result: exit code and the error text. */
    record Git(int code, String out, String err) {}

    /**
     * Runs git with the original GitLab credential through a one-shot
     * helper ({@code oauth2} and the token), no prompts, no redirects and
     * no inherited helpers.
     */
    static Git git(Path dir, String token, String... args) {
        var cmd = new ArrayList<String>(
                List.of(
                        "git",
                        "-C",
                        dir.toString(),
                        "-c",
                        "credential.helper=",
                        "-c",
                        CREDENTIAL_HELPER,
                        "-c",
                        "http.followRedirects=false",
                        "-c",
                        "protocol.allow=never",
                        "-c",
                        "protocol.https.allow=always",
                        "-c",
                        "protocol.file.allow=always"));
        cmd.addAll(List.of(args));
        var pb = new ProcessBuilder(cmd);
        GitCli.applyEnhancedGitPath(pb);
        pb.environment().put("LC_ALL", "C");
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        pb.environment().remove("GIT_ASKPASS");
        pb.environment().remove("SSH_ASKPASS");
        if (token != null) {
            pb.environment().put("INTENT_GITLAB_CHECKOUT_TOKEN", token);
        }
        try {
            Process proc = pb.start();
            proc.getOutputStream().close();
            var err = new String[1];
            Thread t = Thread.ofVirtual().start(() -> {
                try {
                    err[0] = new String(proc.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
                } catch (IOException e) {
                    err[0] = "";
                }
            });
            String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            boolean done = proc.waitFor(300, TimeUnit.SECONDS);
            if (!done) {
                proc.destroyForcibly();
            }
            t.join();
            return new Git(done ? proc.exitValue() : -1, out,
                    err[0] == null ? "" : err[0]);
        } catch (IOException e) {
            return new Git(-1, "", e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Git(-1, "", "interrupted");
        }
    }

    /**
     * {@code reject_transport_overrides}: URL rewrites, extra headers, proxies
     * or TLS overrides refuse.
     */
    static void rejectTransportOverrides(Path dir) {
        var r = git(dir, null, "config", "--list");
        for (String line : r.out().split("\n")) {
            String name = line.contains("=") ? line.substring(0, line.indexOf('=')).toLowerCase(Locale.ROOT) : line.toLowerCase(Locale.ROOT);
            if (name.startsWith("url.") && (name.endsWith(".insteadof") || name.endsWith(".pushinsteadof"))
                    || name.startsWith("http.")
                            && (name.endsWith("extraheader") || name.endsWith("proxy") || name.endsWith("sslverify"))) {
                throw unavailable();
            }
        }
    }

    /** A failed native transfer: a refused credential, else the generic refusal. */
    static RpcException transferFailure(Git r) {
        String e = r.err();
        if (e.contains("Authentication failed") || e.contains("could not read Username") || e.contains("The requested URL returned error: 40")) {
            return RpcException.internal("The original repository connection was refused");
        }
        return RpcException.internal("Qualified repository cache unavailable");
    }

    /**
     * {@code fetch_exact} into {@code repo}: the selected branch from the
     * original source, which must still carry the selected commit.
     */
    static void fetchExact(Path repo, String url, String branch,
                           String sha, String token) {
        rejectTransportOverrides(repo);
        var r = git(repo, token, "fetch", "--no-tags", "--prune", url,
                "+refs/heads/" + branch + ":refs/remotes/origin/" + branch);
        if (r.code() != 0) {
            throw transferFailure(r);
        }
        if (git(repo, null, "cat-file", "-e", sha + "^{commit}").code() != 0) {
            throw unavailable();
        }
    }

    /**
     * {@code QualifiedRepositoryCache::ensure}: clone or refresh the cache to
     * hold the selection.
     */
    void ensureCache(Path cache, String url, String branch,
                     String sha, String token) {
        RepoCache.withLock(cache, () -> {
            try {
                if (Files.isDirectory(cache.resolve("objects")) || Files.isDirectory(cache.resolve(".git"))) {
                    String origin = git(cache, null, "config", "--get", "remote.origin.url")
                            .out()
                            .strip();
                    if (!origin.equals(url)) {
                        throw unavailable();
                    }
                    boolean valid = git(cache, null, "cat-file", "-e", sha + "^{commit}").code() == 0 && git(cache, null, "rev-parse", "refs/remotes/origin/" + branch)
                            .out()
                            .strip()
                            .equals(sha);
                    if (valid && RepoCache.isFresh(cache, RepoCache.freshTtl())) {
                        return null;
                    }
                    fetchExact(cache, url, branch, sha, token);
                } else {
                    Files.createDirectories(cache);
                    if (git(cache, null, "init", "--bare", "-q").code() != 0 || git(cache, null, "remote", "add", "origin", url).code() != 0) {
                        RepoCache.removeTree(cache);
                        throw unavailable();
                    }
                    try {
                        fetchExact(cache, url, branch, sha, token);
                    } catch (RuntimeException e) {
                        RepoCache.removeTree(cache);
                        throw e;
                    }
                }
                RepoCache.markFresh(cache);
                return null;
            } catch (IOException e) {
                throw unavailable();
            }
        });
    }

    /**
     * {@code warm}: the selection observed on this lease, fetched into the
     * qualified cache.
     */
    private Object warm(Params p, Connection c) {
        var q = dto(p.raw(), SELECTION);
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String path = (String) q.get("projectPath");
        Map<String, Object> project;
        try {
            project = loadProject(lease, path);
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        String branch = (String) q.get("branch");
        String sha = (String) q.get("commitSha");
        checkedSelection(lease, path, branch, sha);
        String url = (String) project.get("cloneUrl");
        httpsSource(url);
        String token;
        try {
            token = gitlab.proofToken(lease.host);
        } catch (RpcException e) {
            return unavailable("not-connected");
        }
        ensureCache(qualifiedCache(lease, url, token), url, branch, sha, token);
        bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        var value = new LinkedHashMap<String, Object>();
        value.put("projectPath", path);
        value.put("branch", branch);
        value.put("commitSha", sha);
        value.put("cached", true);
        return ready(value);
    }

    // ---- qualified workspace creation ----------------------------------------------------------

    /**
     * The native credential for {@code git.fetch} / {@code git.push} of a
     * workspace created from a qualified checkout whose origin is still the
     * recorded HTTPS source under the configured instance; null otherwise.
     */
    private String nativeToken(Params p) {
        if (!(p.raw().get("workspaceId") instanceof String id)) {
            return null;
        }
        var w = store.tx(db -> store.findWorkspace(db, id));
        if (w.isEmpty()) {
            return null;
        }
        Path wt = GitService.worktreePath(w.get());
        if (wt == null || !Files.isDirectory(wt)) {
            return null;
        }
        String source = git(wt, null, "config", "--get", "intent.nativeCheckoutSource")
                .out()
                .strip();
        String origin = git(wt, null, "config", "--get", "remote.origin.url")
                .out()
                .strip();
        if (source.isEmpty() || !source.equals(origin)) {
            return null;
        }
        String instance;
        Host host;
        try {
            instance = gitlab.checkoutInstance();
            host = gitlab.resolve(null, null);
        } catch (RpcException e) {
            return null;
        }
        if (!source.startsWith(instance.replaceAll("/+$", "") + "/")) {
            return null;
        }
        try {
            return gitlab.proofToken(host);
        } catch (RpcException e) {
            return null;
        }
    }

    /**
     * {@code create::shape}: no other repository source, checkout path or
     * isolation flag.
     */
    static void shape(Map<String, Object> raw) {
        for (String k : List.of(
                "githubUrl",
                "repositoryPath",
                "repositoryOwner",
                "repositoryName",
                "worktreePath",
                "clonePath",
                "baseRef",
                "baseCommitSha",
                "remote",
                "path")) {
            if (raw.get(k) != null) {
                throw RpcException.invalidParams("invalid params: repositoryCheckout cannot be combined with another repository source or checkout path");
            }
        }
        for (String k : List.of("isRemote", "isNewRepo", "skipIsolation", "skipWorktree")) {
            if (Boolean.TRUE.equals(raw.get(k))) {
                throw RpcException.invalidParams("invalid params: repositoryCheckout cannot be combined with another repository source or checkout path");
            }
        }
        if (raw.get("branch") instanceof String b) {
            try {
                validSelection(b, "0".repeat(40));
            } catch (RpcException e) {
                throw RpcException.invalidParams("invalid params: invalid workspace branch");
            }
        }
    }

    /**
     * {@code workspace.create} with {@code repositoryCheckout}: the selection
     * must match this connection's capture; the workspace checkout is the
     * selected branch and commit (direct clone, or from the qualified cache),
     * on the workspace branch. A service failure is refused as -32003
     * "Repository checkout unavailable".
     */
    private Object qualifiedCreate(Params p, Connection c, Handler create) {
        if (!(p.raw().get("repositoryCheckout") instanceof Map<?, ?> rc)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + serdeKind(p.raw().get("repositoryCheckout")) + ", expected struct CheckoutSelection");
        }
        @SuppressWarnings("unchecked")
        var q = dto((Map<String, Object>) rc, SELECTION);
        shape(p.raw());
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        String path = (String) q.get("projectPath");
        String branch = (String) q.get("branch");
        String sha = (String) q.get("commitSha");
        boolean cached = "cached".equals(q.get("mode"));
        Map<String, Object> project;
        try {
            project = loadProject(lease, path);
        } catch (Failed f) {
            throw unavailable();
        }
        checkedSelection(lease, path, branch, sha);
        String url = (String) project.get("cloneUrl");
        String name = (String) project.get("name");
        var params = new LinkedHashMap<String, Object>(p.raw());
        params.remove("repositoryCheckout");
        if (params.get("idempotencyKey") instanceof String key) {
            params.put("idempotencyKey", idempotencyKey(lease, path, branch, sha, cached, key));
        }
        var plan = new Qualified() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public String branch() {
                return branch;
            }

            @Override
            public String sha() {
                return sha;
            }

            @Override
            public void provision(Path checkout, String workspaceBranch, CreateProgress progress) {
                bind(c, lease.id, lease.revision);
                checkedSelection(lease, path, branch, sha);
                httpsSource(url);
                String token;
                try {
                    token = gitlab.proofToken(lease.host);
                } catch (RpcException e) {
                    throw unavailable();
                }
                if (progress != null) {
                    progress.milestone("receiving", 5, cached ? "Preparing repository cache..." : "Cloning repository...");
                }
                provisionCheckout(lease, checkout, url, branch, sha, cached,
                        token);
                bind(c, lease.id, lease.revision);
                if (progress != null) {
                    progress.milestone("checkout", 88, "Checking out selected branch...");
                }
                workspaceBranch(checkout, workspaceBranch, sha, url);
                bind(c, lease.id, lease.revision);
            }
        };
        try {
            return ScopedValue.where(WorkspaceService.QUALIFIED, plan).call(() -> create.handle(new Params(params), c));
        } catch (RpcException e) {
            if (e.code() == RpcException.INVALID_PARAMS) {
                throw e;
            }
            throw unavailable();
        }
    }

    /**
     * {@code Plan::idempotency_key}: the caller's key bound to this lease and
     * selection.
     */
    static String idempotencyKey(Lease lease, String path, String branch,
            String sha, boolean cached, String key) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String part : List.of(lease.id, lease.revision, path, branch, sha, key)) {
                byte[] b = part.getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(8)
                        .putLong(b.length)
                        .array());
                digest.update(b);
            }
            digest.update((byte) (cached ? 1 : 0));
            return "native-checkout:" + Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * {@code clone_exact} (direct) or the qualified cache's {@code checkout}:
     * a new repository at {@code checkout} on the selected branch at the
     * selected commit, with {@code origin} the clone URL.
     */
    void provisionCheckout(
            Lease lease,
            Path checkout,
            String url,
            String branch,
            String sha,
            boolean cached,
            String token) {
        if (Files.exists(checkout)) {
            throw unavailable();
        }
        try {
            Files.createDirectories(checkout);
        } catch (IOException e) {
            throw unavailable();
        }
        if (git(checkout, null, "init", "-q").code() != 0 || git(checkout, null, "remote", "add", "origin", url).code() != 0) {
            throw unavailable();
        }
        if (cached) {
            var cache = qualifiedCache(lease, url, token);
            ensureCache(cache, url, branch, sha, token);
            RepoCache.withLock(cache,
                    () -> {
                        var r = git(checkout, null, "fetch", "-q", "--no-tags",
                                cache.toString(), "+refs/remotes/origin/" + branch + ":refs/remotes/origin/" + branch);
                        if (r.code() != 0) {
                            throw unavailable();
                        }
                        return null;
                    });
            if (git(checkout, null, "cat-file", "-e", sha + "^{commit}").code() != 0) {
                throw unavailable();
            }
        } else {
            fetchExact(checkout, url, branch, sha, token);
        }
        if (git(checkout, null, "update-ref", "refs/heads/" + branch, sha).code() != 0
                || git(checkout, null, "symbolic-ref", "HEAD", "refs/heads/" + branch).code() != 0
                || git(checkout, null, "reset", "-q", "--hard").code() != 0
                || !git(checkout, null, "rev-parse", "HEAD")
                        .out()
                        .strip()
                        .equals(sha)) {
            throw unavailable();
        }
    }

    /**
     * The workspace branch at the selected commit, checked out, and the native
     * source recorded.
     */
    static void workspaceBranch(Path checkout, String workspaceBranch, String sha,
            String url) {
        var existing = git(checkout, null, "rev-parse", "--verify", "-q",
                "refs/heads/" + workspaceBranch);
        if (existing.code() == 0) {
            if (!existing.out()
                         .strip()
                         .equals(sha)) {
                throw unavailable();
            }
        } else if (git(checkout, null, "branch", workspaceBranch, sha).code() != 0) {
            throw unavailable();
        }
        if (git(checkout, null, "symbolic-ref", "HEAD", "refs/heads/" + workspaceBranch).code() != 0 || git(checkout, null, "config", "intent.nativeCheckoutSource", url).code() != 0 || !git(checkout, null, "rev-parse", "HEAD")
                .out()
                .strip()
                .equals(sha)) {
            throw unavailable();
        }
    }

    /** {@code require_owner}: creation acts with the owner's GitLab credential. */
    private static void requireOwner(Lease lease) {
        if (!lease.role.equals("owner")) {
            throw RpcException.forbidden("repo-create-owner-only");
        }
    }

    /**
     * {@code list_namespaces}: the user's own namespace first (first page,
     * matching the query), then the groups {@code GET /namespaces} lists.
     */
    private Object namespaces(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("checkoutId", 's', true),
                new Field("revision", 's', true),
                new Field("query", 's', false),
                new Field("cursor", 's', false),
                new Field("limit", 'u', false));
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        requireOwner(lease);
        String[] scope = pageScope(null, q.get("query"), q.get("limit"), false);
        scope[0] = "namespaces:" + scope[0];
        Integer page = lease.page(scope[0], (String) q.get("cursor"));
        int limit = Integer.parseInt(scope[2]);
        String query = scope[1];
        var params = new ArrayList<String[]>();
        if (!query.isEmpty()) {
            params.add(new String[] {"search", query});
        }
        var items = new ArrayList<Object>();
        Integer next;
        try {
            if (page == null) {
                var user = GitHub.obj(get(lease, "user", List.of(), "primary").body());
                String username = GitHub.str(user, "username");
                if (username == null) {
                    return unavailable("unreachable");
                }
                String name = GitHub.str(user, "name") != null ? GitHub.str(user, "name") : username;
                String lower = query.toLowerCase(Locale.ROOT);
                if (query.isEmpty() || username.toLowerCase(Locale.ROOT).contains(lower) || name.toLowerCase(Locale.ROOT).contains(lower)) {
                    items.add(namespace(lease, username, name, "user", GitHub.str(user, "avatar_url")));
                    if (limit == 1) {
                        var value = new LinkedHashMap<String, Object>();
                        value.put("items", items);
                        value.put("nextCursor", lease.nextCursor(scope[0], 1));
                        return ready(value);
                    }
                }
            }
            var groups = page(lease, "namespaces", params, page, Math.max(1, limit - 1),
                    "primary");
            for (Object v : groups.items()) {
                var n = GitHub.obj(v);
                if ("group".equals(n.get("kind")) && n.get("full_path") instanceof String full && !full.isEmpty()) {
                    items.add(namespace(lease, full, n.get("name") instanceof String nm ? nm : full,
                            "group", GitHub.str(n, "avatar_url")));
                }
            }
            next = groups.next();
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        var value = new LinkedHashMap<String, Object>();
        value.put("items", items);
        String cursor = lease.nextCursor(scope[0], next);
        if (cursor != null) {
            value.put("nextCursor", cursor);
        }
        return ready(value);
    }

    private static Map<String, Object> namespace(Lease lease, String full, String name,
            String kind, String avatar) {
        var n = new LinkedHashMap<String, Object>();
        n.put("fullPath", full);
        n.put("name", name);
        n.put("kind", kind);
        String url = avatar == null ? null : avatar(lease.instance, avatar);
        if (url != null && lease.avatars) {
            n.put("avatarUrl", url);
        }
        return n;
    }

    /** {@code valid_new_project_name}. */
    static boolean validNewProjectName(String name) {
        boolean allowed = name.chars().allMatch(ch ->
                ch < 128
                        && (Character.isLetterOrDigit(ch)
                                || ch == '.'
                                || ch == '_'
                                || ch == '-'));
        String lower = name.toLowerCase(Locale.ROOT);
        return allowed
                && !name.isEmpty()
                && name.length() <= 255
                && !name.equals(".")
                && !name.equals("..")
                && !name.startsWith("-")
                && !(lower.endsWith(".git") && name.length() > 3)
                && !(lower.endsWith(".atom") && name.length() > 4);
    }

    /**
     * {@code create_project}: resolve the namespace, then {@code POST
     * /projects} initialized with a README; the created project is observed
     * on this capture.
     */
    private Object createProject(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("checkoutId", 's', true),
                new Field("revision", 's', true),
                new Field("namespacePath", 's', true),
                new Field("name", 's', true),
                new Field("visibility", 's', false));
        String visibility = q.get("visibility") instanceof String v ? v : "private";
        if (!visibility.equals("private") && !visibility.equals("public")) {
            throw RpcException.invalidParams("unknown variant `" + visibility + "`, expected `private` or `public`");
        }
        String ns = (String) q.get("namespacePath");
        String name = (String) q.get("name");
        if (!validNewProjectName(name)) {
            throw RpcException.invalidParams("invalid params: invalid GitLab project name");
        }
        try {
            splitProject(ns + "/" + name);
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: invalid GitLab namespace path");
        }
        Lease lease = bind(c, (String) q.get("checkoutId"),
                (String) q.get("revision"));
        requireOwner(lease);
        Map<String, Object> project;
        try {
            var namespace = GitHub.obj(get(lease, "namespaces/" + URLEncoder.encode(ns, StandardCharsets.UTF_8).replace("+", "%20"), List.of(), "create")
                    .body());
            if (!(namespace.get("id") instanceof Long id) || !ns.equals(namespace.get("full_path"))) {
                return unavailable("invalid-target");
            }
            var body = new LinkedHashMap<String, Object>();
            body.put("namespace_id", id);
            body.put("path", name);
            body.put("name", name);
            body.put("visibility", visibility);
            body.put("initialize_with_readme", true);
            project = projectWire(lease, send(lease, "POST", "projects", List.of(), body, "create")
                    .body());
        } catch (Failed f) {
            return unavailable(f.reason);
        }
        if (!(ns + "/" + name).equals(project.get("projectPath"))) {
            return unavailable("invalid-target");
        }
        lease.remember(project);
        return ready(Map.of("project", project));
    }

    /**
     * The {@code cached: true} branch page from the qualified cache: remote
     * branches sorted by name, filtered by the query prefix, paged by a
     * cursor bound to the cache's branch set; null on a cache miss or a busy
     * cache.
     */
    private Map<String, Object> cachedBranches(Lease lease, String path, Map<String, Object> project,
            String[] scope, String position) {
        String url = (String) project.get("cloneUrl");
        String token;
        try {
            token = gitlab.proofToken(lease.host);
        } catch (RpcException e) {
            return null;
        }
        Path cache = qualifiedCache(lease, url, token);
        var lock = RepoCache.lockFor(cache);
        if (!Files.isDirectory(cache) || !lock.tryLock()) {
            return null;
        }
        var branches = new ArrayList<String[]>();
        try {
            if (!url.equals(git(cache, null, "config", "--get", "remote.origin.url")
                    .out()
                    .strip())) {
                throw unavailable();
            }
            var refs = git(cache, null, "for-each-ref", "--format=%(refname) %(objectname)", "refs/remotes/origin");
            if (refs.code() != 0) {
                return null;
            }
            for (String line : refs.out().split("\n")) {
                String[] parts = line.split(" ");
                if (parts.length == 2 && parts[0].startsWith("refs/remotes/origin/") && !parts[0].equals("refs/remotes/origin/HEAD")) {
                    branches.add(new String[] {parts[0].substring("refs/remotes/origin/".length()), parts[1]});
                }
            }
        } finally {
            lock.unlock();
        }
        branches.sort((a, b) -> a[0].compareTo(b[0]));
        String digest;
        try {
            var d = MessageDigest.getInstance("SHA-256");
            for (String[] br : branches) {
                byte[] name = br[0].getBytes(StandardCharsets.UTF_8);
                d.update(ByteBuffer.allocate(8)
                        .putLong(name.length)
                        .array());
                d.update(name);
                d.update(br[1].getBytes(StandardCharsets.UTF_8));
            }
            digest = Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(d.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        int start = 0;
        if (position != null) {
            String prefix = "cache:" + digest + ":";
            if (!position.startsWith(prefix)) {
                throw RpcException.invalidParams("invalid params: cached branch cursor is no longer current");
            }
            try {
                start = Integer.parseInt(position.substring(prefix.length()));
            } catch (NumberFormatException e) {
                throw RpcException.invalidParams("invalid params: cached branch cursor is no longer current");
            }
        }
        var matching = branches.stream()
                               .filter(b -> b[0].startsWith(scope[1]))
                               .toList();
        if (start > matching.size()) {
            throw RpcException.invalidParams("invalid params: invalid cached branch cursor");
        }
        int end = Math.min(matching.size(), start + Integer.parseInt(scope[2]));
        var items = new ArrayList<Object>();
        synchronized (lease) {
            if (lease.branches.size() + end - start > MAX_RECORDS) {
                lease.branches.clear();
            }
            for (String[] b : matching.subList(start, end)) {
                String key = path + "\u0000" + b[0];
                var known = lease.branches.get(key);
                var item = new LinkedHashMap<String, Object>();
                item.put("name", b[0]);
                item.put("commitSha", b[1]);
                if (known != null && b[1].equals(known.get("commitSha")) && known.get("protected") != null) {
                    item.put("protected", known.get("protected"));
                }
                lease.branches.put(key, item);
                items.add(item);
            }
        }
        var value = new LinkedHashMap<String, Object>();
        value.put("items", items);
        String next = lease.nextCursor(scope[0], end < matching.size() ? "cache:" + digest + ":" + end : null);
        if (next != null) {
            value.put("nextCursor", next);
        }
        if (project.get("defaultBranch") != null) {
            value.put("defaultBranch", project.get("defaultBranch"));
        }
        value.put("cached", true);
        return value;
    }

    // ---- projects --------------------------------------------------------------------------------

    /**
     * {@code split_project}: ASCII segments of letters, digits, {@code ._-},
     * with a namespace.
     */
    static String[] splitProject(String path) {
        boolean bad = path.length() > 1024 || !path.chars().allMatch(ch -> ch < 128);
        if (!bad) {
            for (String s : path.split("/", -1)) {
                if (s.isEmpty()
                        || s.equals(".")
                        || s.equals("..")
                        || !s.chars().allMatch(ch ->
                                Character.isLetterOrDigit(ch)
                                        || ch == '.'
                                        || ch == '_'
                                        || ch == '-')) {
                    bad = true;
                    break;
                }
            }
        }
        if (bad) {
            throw RpcException.invalidParams("invalid params: invalid GitLab project path");
        }
        int i = path.lastIndexOf('/');
        if (i < 0) {
            throw RpcException.invalidParams("invalid params: GitLab project needs a namespace");
        }
        return new String[] {path.substring(0, i), path.substring(i + 1)};
    }

    static String projectRoute(String path) {
        return "projects/" + URLEncoder.encode(path, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /** {@code to_repo} then {@code project_wire}. */
    private Map<String, Object> projectWire(Lease lease, Object value) {
        var v = GitHub.obj(value);
        String full = GitHub.str(v, "path_with_namespace");
        if (full == null || full.lastIndexOf('/') < 0) {
            throw unavailable();
        }
        String owner = full.substring(0, full.lastIndexOf('/'));
        String name = full.substring(full.lastIndexOf('/') + 1);
        try {
            splitProject(full);
        } catch (RpcException e) {
            throw unavailable();
        }
        String web = lease.instance.replaceAll("/+$", "") + "/" + full;
        if (GitHub.str(v, "web_url") instanceof String url && !url.replaceAll("/+$", "").equals(web)) {
            throw unavailable();
        }
        var w = new LinkedHashMap<String, Object>();
        w.put("projectPath", full);
        w.put("name", name);
        w.put("namespace", owner);
        w.put("webUrl", web);
        w.put("cloneUrl", web + ".git");
        if (GitHub.str(v, "default_branch") instanceof String d && !d.strip().isEmpty()) {
            w.put("defaultBranch", d);
        }
        if (lease.avatars
                && v.get("namespace") instanceof Map<?, ?> ns
                && owner.equals(ns.get("full_path"))
                && ns.get("avatar_url") instanceof String raw) {
            String avatar = avatar(lease.instance, raw);
            if (avatar != null) {
                w.put("ownerAvatarUrl", avatar);
            }
        }
        return w;
    }

    /**
     * {@code avatars::validated}: an HTTPS image under the owner-avatar rules,
     * else null.
     */
    static String avatar(String instance, String raw) {
        if (raw.isEmpty() || raw.length() > 8192 || raw.chars().anyMatch(ch -> Character.isWhitespace(ch) || Character.isISOControl(ch) || ch == '\\')) {
            return null;
        }
        URI url;
        try {
            url = URI.create(instance.replaceAll("/+$", "") + "/")
                     .resolve(raw)
                     .normalize();
        } catch (IllegalArgumentException e) {
            return null;
        }
        if (!"https".equalsIgnoreCase(url.getScheme())
                || url.getHost() == null
                || url.getRawUserInfo() != null
                || url.toString().length() > 8192) {
            return null;
        }
        String authority = null;
        int colon = raw.indexOf(':');
        int slash = raw.indexOf('/');
        if (colon >= 0 && (slash < 0 || colon < slash)) {
            if (raw.substring(0, colon).equalsIgnoreCase("https")) {
                if (!raw.startsWith("//", colon + 1)) {
                    return null;
                }
                authority = raw.substring(colon + 3);
            } else {
                return null;
            }
        } else if (raw.startsWith("//")) {
            authority = raw.substring(2);
        }
        if (authority != null) {
            String a = authority.split("[/?#]", 2)[0];
            if (a.isEmpty() || a.contains("@")) {
                return null;
            }
        }
        return url.toString();
    }

    /**
     * {@code project_from_url}: the target project of a project, merge-request
     * or issue URL.
     */
    static String projectFromUrl(String instance, String raw) {
        if (raw.length() > 8192 || raw.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid GitLab URL");
        }
        String location = raw.split("[?#]", 2)[0];
        URI root = URI.create(instance);
        URI url;
        try {
            url = URI.create(location);
        } catch (IllegalArgumentException e) {
            throw unavailable();
        }
        String rootPath = root.getRawPath() == null ? "" : root.getRawPath().replaceAll("/+$", "");
        if (!"https".equalsIgnoreCase(url.getScheme())
                || url.getHost() == null
                || !url.getHost().equalsIgnoreCase(root.getHost())
                || url.getPort() != root.getPort()
                || url.getRawPath() == null
                || !(url.getRawPath().equals(rootPath) || url.getRawPath().startsWith(rootPath + "/"))) {
            throw RpcException.invalidParams("invalid params: URL is outside the selected GitLab instance");
        }
        String relative = url.getRawPath().substring(rootPath.length());
        if (!relative.startsWith("/")) {
            throw unavailable();
        }
        relative = relative.substring(1);
        String project;
        int marker = relative.indexOf("/-/");
        if (marker >= 0) {
            String[] parts = relative.substring(marker + 3)
                    .replaceAll("/+$", "")
                    .split("/", -1);
            long n = -1;
            if (parts.length == 2) {
                try {
                    n = Long.parseLong(parts[1]);
                } catch (NumberFormatException e) {
                    n = -1;
                }
            }
            if (parts.length != 2 || !(parts[0].equals("merge_requests") || parts[0].equals("issues")) || n <= 0) {
                throw RpcException.invalidParams("invalid params: unsupported GitLab resource URL");
            }
            project = relative.substring(0, marker);
        } else {
            String t = relative.replaceAll("/+$", "");
            project = t.endsWith(".git") ? t.substring(0, t.length() - 4) : t;
        }
        splitProject(project);
        return project;
    }

    private Map<String, Object> loadProject(Lease lease, String path) {
        splitProject(path);
        var known = lease.project(path);
        if (known != null) {
            return known;
        }
        Object value = get(lease, projectRoute(path), List.of(), "project").body();
        var project = projectWire(lease, value);
        if (!path.equals(project.get("projectPath"))) {
            throw unavailable();
        }
        lease.remember(project);
        return project;
    }

    // ---- GitLab HTTP ------------------------------------------------------------------------------

    record Response(Object body, Map<String, List<String>> headers) {}

    record Page(List<Object> items, Integer next) {}

    /**
     * One authenticated GET under the lease's instance; failures map to
     * checkout outcomes.
     */
    private Response get(Lease lease, String route, List<String[]> params,
                         String purpose) {
        return send(lease, "GET", route, params, null, purpose);
    }

    /**
     * One authenticated request; {@code purpose} {@code create} reads a 400's
     * bounded body for a taken path ({@code name-taken}).
     */
    private Response send(Lease lease, String method, String route,
                          List<String[]> params, Object body, String purpose) {
        String token;
        try {
            token = gitlab.proofToken(lease.host);
        } catch (RpcException e) {
            throw new Failed("not-connected", 0);
        }
        var url = new StringBuilder(lease.host.apiBase())
                .append('/')
                .append(route);
        for (int i = 0; i < params.size(); i++) {
            url.append(i == 0 ? '?' : '&')
               .append(URLEncoder.encode(params.get(i)[0], StandardCharsets.UTF_8))
               .append('=')
               .append(URLEncoder.encode(params.get(i)[1], StandardCharsets.UTF_8));
        }
        HttpResponse<byte[]> resp;
        try {
            var req = HttpRequest.newBuilder(URI.create(url.toString()))
                    .timeout(READ_LIMIT)
                    .header("Authorization", "Bearer " + token)
                    .header("Accept", "application/json")
                    .header("User-Agent", "intentd");
            if (body != null) {
                req.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
            } else {
                req.method(method, BodyPublishers.noBody());
            }
            resp = CLIENT.send(req.build(), BodyHandlers.ofByteArray());
        } catch (IOException | IllegalArgumentException e) {
            throw new Failed("unreachable", 0);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Failed("unreachable", 0);
        }
        int status = resp.statusCode();
        if (status == 400 && purpose.equals("create")) {
            boolean taken = false;
            if (resp.body().length <= 4096) {
                try {
                    if (Json.parse(new String(resp.body(), StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.get("message") instanceof Map<?, ?> msg) {
                        for (String field : List.of("path", "name")) {
                            if (msg.get(field) instanceof List<?> errors && errors.contains("has already been taken")) {
                                taken = true;
                            }
                        }
                    }
                } catch (RuntimeException ignored) {
                    // Not JSON: an ordinary 400.
                }
            }
            throw new Failed(taken ? "name-taken" : "invalid-target", status);
        }
        if (status == 404
                && (purpose.equals("config") || purpose.equals("branch"))
                && resp.body().length <= 1024) {
            String missing = purpose.equals("config") ? "404 File Not Found" : "404 Branch Not Found";
            try {
                if (Json.parse(new String(resp.body(), StandardCharsets.UTF_8)) instanceof Map<?, ?> m && m.size() == 1 && missing.equals(m.get("message"))) {
                    return new Response(null, resp.headers().map());
                }
            } catch (RuntimeException ignored) {
                // Not the exact not-found body: denial.
            }
        }
        if (status == 429) {
            throw new Failed("rate-limited", status);
        }
        if (status == 401) {
            throw new Failed("access-denied", status);
        }
        if (status == 403 || status == 404) {
            throw new Failed(purpose.equals("create") ? "invalid-target" : "access-denied", status);
        }
        if ((status == 400 || status == 409 || status == 422)
                && purpose.equals("namespace")) {
            throw new Failed("invalid-target", status);
        }
        if (status < 200 || status >= 300 || resp.body().length > 16 * 1024 * 1024) {
            throw new Failed("unreachable", status);
        }
        try {
            return new Response(Json.parse(new String(resp.body(), StandardCharsets.UTF_8)),
                    resp.headers().map());
        } catch (RuntimeException e) {
            throw new Failed("unreachable", status);
        }
    }

    /**
     * {@code page_scoped}: page-number pagination with {@code x-next-page},
     * then {@code link}, then a full page.
     */
    private Page page(Lease lease, String route, List<String[]> params,
                      Integer page, int limit, String purpose) {
        int current = page == null ? 1 : page;
        var query = new ArrayList<>(params);
        query.add(new String[] {"page", Integer.toString(current)});
        query.add(new String[] {"per_page", Integer.toString(limit)});
        var resp = get(lease, route, query, purpose);
        if (!(resp.body() instanceof List<?> list)) {
            throw new Failed("unreachable", 200);
        }
        Integer next = null;
        var header = resp.headers()
                         .entrySet()
                         .stream()
                         .filter(e -> e.getKey().equalsIgnoreCase("x-next-page"))
                         .findFirst();
        if (header.isPresent()) {
            String text = header.get()
                                .getValue()
                                .isEmpty()
                    ? "" : header.get()
                                 .getValue()
                                 .getFirst();
            if (!text.isEmpty()) {
                try {
                    next = Integer.parseInt(text);
                } catch (NumberFormatException e) {
                    throw new Failed("unreachable", 200);
                }
            }
        } else if (list.size() == limit) {
            next = current + 1;
        }
        if (next != null && (next <= current || next > MAX_PAGES)) {
            throw new Failed("unreachable", 200);
        }
        return new Page(new ArrayList<>(list), next);
    }
}
