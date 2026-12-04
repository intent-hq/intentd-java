package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabAuth.Host;
import dev.intentapp.intentd.service.GitLabCheckout.Field;
import dev.intentapp.intentd.service.PrSnapshot.Rollup;
import dev.intentapp.intentd.store.Store;

/**
 * Explicit GitLab resource reads (§5.52 {@code sourceControl.read.capture} /
 * {@code detail} / {@code release}, intentd {@code
 * repository_admission/native_resource_read.rs}): a capture binds a 300 s
 * read lifetime to the original connection and workspace, for the configured
 * GitLab instance with a stored credential; a detail reads one explicit
 * merge request (the qualified snapshot: details, approvals, pipeline and
 * jobs, discussions, project policy, with per-signal availability) or issue
 * of any project on that instance, with the observed quota; provider
 * failures are admitted results ({@code outcome.kind: "failure"}); every
 * other refusal is -32003 "Repository resource read unavailable".
 *
 * <p>Port differences: there is no shared detail cache, so every read goes
 * to the provider ({@code refresh} has no further effect); the scoped
 * capture, list, discussions and known-repository forms are not ported yet.
 */
final class ResourceRead {
    static final long TTL_MS = 300_000;
    static final int READ_LIMIT = 64;
    static final Duration READ_TIMEOUT = Duration.ofSeconds(10);
    static final String PIPELINE_CHECK = "GitLab pipeline";

    private final Store store;
    private final GitLabAuth gitlab;
    private final String daemonId = UUID.randomUUID().toString();
    private final Map<Connection, Feed> feeds = new ConcurrentHashMap<>();
    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    ResourceRead(Store store, GitLabAuth gitlab) {
        this.store = store;
        this.gitlab = gitlab;
    }

    static RpcException unavailable() {
        return RpcException.forbidden("Repository resource read unavailable");
    }

    static final class Feed {
        final Map<String, Lease> leases = new LinkedHashMap<>();
        long sequence;
        boolean closed;
    }

    static final class Lease {
        Map<String, Object> context;
        final Map<String, Object[]> cursors = new LinkedHashMap<>();
        final String id = UUID.randomUUID().toString();
        final String workspaceId;
        final String instance;
        final Host host;
        final long generation;
        final long deadline = System.currentTimeMillis() + TTL_MS;
        int reads;

        Lease(String workspaceId, String instance, Host host,
              long generation) {
            this.workspaceId = workspaceId;
            this.instance = instance;
            this.host = host;
            this.generation = generation;
        }
    }

    private RepositoryContextService context;

    void useContext(RepositoryContextService context) {
        this.context = context;
    }

    void register(Router router) {
        router.register("sourceControl.read.capture", (p, c) -> capture(p, c));
        router.register("sourceControl.read.detail", (p, c) -> detail(p, c));
        router.register("sourceControl.read.release", (p, c) -> release(p, c));
        router.register("sourceControl.read.captureScoped", (p, c) -> captureScoped(p, c));
        router.register("sourceControl.read.detailScoped", (p, c) -> detailScoped(p, c));
        router.register("sourceControl.read.releaseScoped", (p, c) -> releaseScoped(p, c));
        router.register("sourceControl.read.resolveKnownRepository", (p, c) -> resolveKnown(p, c));
        router.register("sourceControl.read.list", (p, c) -> list(p, c));
        router.register("sourceControl.read.discussions", (p, c) -> discussions(p, c));
    }

    /**
     * The {@code context}: {@code {kind: "workspace", workspaceId}} or {@code
     * {kind: "host"}}.
     */
    static Map<String, Object> context(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(raw) + ", expected internally tagged enum ReadContext");
        }
        if (!(m.get("kind") instanceof String kind)) {
            throw RpcException.invalidParams("invalid params: missing field `kind`");
        }
        var out = new LinkedHashMap<String, Object>();
        switch (kind) {
            case "workspace" -> {
                for (Object k : m.keySet()) {
                    if (!k.equals("kind") && !k.equals("workspaceId")) {
                        throw RpcException.invalidParams("invalid params: unknown field `" + k + "`, expected `workspaceId`");
                    }
                }
                if (!(m.get("workspaceId") instanceof String ws)) {
                    throw RpcException.invalidParams(m.containsKey("workspaceId") ? "invalid params: invalid type: " + GitLabCheckout.serdeKind(m.get("workspaceId")) + ", expected a string" : "invalid params: missing field `workspaceId`");
                }
                out.put("kind", "workspace");
                out.put("workspaceId", ws);
            }
            case "host" -> {
                for (Object k : m.keySet()) {
                    if (!k.equals("kind")) {
                        throw RpcException.invalidParams("invalid params: unknown field `" + k + "`, there are no fields");
                    }
                }
                out.put("kind", "host");
            }
            default -> throw RpcException.invalidParams("invalid params: unknown variant `" + kind + "`, expected `workspace` or `host`");
        }
        return out;
    }

    /**
     * The context's authority: a workspace's ({@link #authority}) or the host
     * owner's.
     */
    private long authorityFor(Connection c, Map<String, Object> ctx) {
        if (ctx.get("workspaceId") instanceof String ws) {
            return authority(c, ws);
        }
        if (c == null || c.principalId() != null) {
            throw unavailable();
        }
        var g = store.tx(db -> store.rows(db, "SELECT authorization_generation AS g FROM host_membership_state WHERE id = 1"));
        return g.isEmpty() ? 0L : (Long) g.getFirst().get("g");
    }

    static Map<String, Object> dto(Map<String, Object> raw, Field... fields) {
        try {
            return GitLabCheckout.dto(raw, fields);
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: " + e.getMessage());
        }
    }

    private Feed feed(Connection c) {
        return feeds.computeIfAbsent(c,
                k -> {
                    var f = new Feed();
                    k.onClose(() -> {
                        synchronized (f) {
                            f.closed = true;
                            f.leases.clear();
                        }
                        feeds.remove(k);
                    });
                    return f;
                });
    }

    private void retire(Connection c, Feed f, String id) {
        Map<String, Object> notice = null;
        synchronized (f) {
            if (f.leases.remove(id) != null && !f.closed) {
                f.sequence++;
                notice = new LinkedHashMap<>();
                notice.put("readLifetimeIds", List.of(id));
                notice.put("sequence", Long.toString(f.sequence));
                notice.put("allRetired", false);
                notice.put("terminal", false);
            }
        }
        if (notice != null) {
            var frame = new LinkedHashMap<String, Object>();
            frame.put("jsonrpc", "2.0");
            frame.put("method", "sourceControl.read.retired");
            frame.put("params", notice);
            c.send(Json.write(frame));
        }
    }

    /** The workspace exists and the caller is the host owner or a host member. */
    private long authority(Connection c, String ws) {
        String principal = c == null ? null : c.principalId();
        if (principal != null) {
            var r = store.tx(db -> store.rows(db, "SELECT 1 FROM host_member WHERE principal_id = ?", principal));
            if (r.isEmpty()) {
                throw unavailable();
            }
        }
        var w = store.tx(db -> store.rows(db, "SELECT (SELECT authorization_generation FROM host_membership_state WHERE id = 1) AS g FROM workspace WHERE id = ?", ws));
        if (w.isEmpty()) {
            throw unavailable();
        }
        return w.getFirst().get("g") instanceof Long l ? l : 0L;
    }

    private Map<String, Object> scope(Lease lease) {
        var s = new LinkedHashMap<String, Object>();
        s.put("daemonId", daemonId);
        s.put("authorityScopeId", lease.id);
        s.put("authorityGeneration", Long.toString(lease.generation));
        return s;
    }

    private static Map<String, Object> revision(Lease lease) {
        var r = new LinkedHashMap<String, Object>();
        r.put("epoch", lease.id);
        r.put("sequence", "1");
        return r;
    }

    private Object capture(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true));
        return captureIn(c, workspaceContext((String) q.get("workspaceId")));
    }

    static Map<String, Object> workspaceContext(String ws) {
        var ctx = new LinkedHashMap<String, Object>();
        ctx.put("kind", "workspace");
        ctx.put("workspaceId", ws);
        return ctx;
    }

    private Object captureScoped(Params p, Connection c) {
        var q = dto(p.raw(), new Field("context", 'o', true));
        var ctx = context(q.get("context"));
        var out = new LinkedHashMap<String, Object>();
        out.put("context", ctx);
        out.putAll(captureIn(c, ctx));
        return out;
    }

    private Map<String, Object> captureIn(Connection c, Map<String, Object> ctx) {
        if (c == null) {
            throw unavailable();
        }
        long generation = authorityFor(c, ctx);
        String instance;
        Host host;
        try {
            instance = gitlab.checkoutInstance();
            host = gitlab.resolve(null, null);
            gitlab.proofToken(host);
        } catch (RuntimeException e) {
            throw unavailable();
        }
        var lease = new Lease((String) ctx.get("workspaceId"), instance, host, generation);
        lease.context = ctx;
        var f = feed(c);
        long sequence;
        synchronized (f) {
            if (f.closed || f.leases.size() >= 64) {
                throw unavailable();
            }
            f.leases.put(lease.id, lease);
            sequence = f.sequence;
        }
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(TTL_MS);
            } catch (InterruptedException e) {
                return;
            }
            retire(c, f, lease.id);
        });
        var out = new LinkedHashMap<String, Object>();
        out.put("readLifetimeId", lease.id);
        out.put("scope", scope(lease));
        out.put("revision", revision(lease));
        out.put("expiresAfterMs", TTL_MS);
        out.put("retirementSequence", Long.toString(sequence));
        var desc = new LinkedHashMap<String, Object>();
        desc.put("provider", "gitlab");
        desc.put("instanceBaseUrl", instance);
        desc.put("availability", "connected");
        out.put("instances", List.of(desc));
        return out;
    }

    private Object release(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("readLifetimeId", 's', true));
        return releaseIn(c, workspaceContext((String) q.get("workspaceId")),
                (String) q.get("readLifetimeId"));
    }

    private Object releaseScoped(Params p, Connection c) {
        var q = dto(p.raw(), new Field("context", 'o', true), new Field("readLifetimeId", 's', true));
        return releaseIn(c, context(q.get("context")), (String) q.get("readLifetimeId"));
    }

    private Object releaseIn(Connection c, Map<String, Object> ctx, String id) {
        if (c == null) {
            throw unavailable();
        }
        authorityFor(c, ctx);
        var f = feed(c);
        Lease lease;
        synchronized (f) {
            lease = f.leases.get(id);
        }
        if (lease != null && !lease.context.equals(ctx)) {
            throw unavailable();
        }
        retire(c, f, id);
        return Map.of("released", true);
    }

    /** The bound lease of this connection for {@code ctx}, counting one read. */
    private Lease lease(Connection c, Map<String, Object> ctx, String id) {
        if (id.isEmpty() || id.getBytes(StandardCharsets.UTF_8).length > 128 || id.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid read lifetime");
        }
        var f = c == null ? null : feeds.get(c);
        if (f == null) {
            throw unavailable();
        }
        Lease lease;
        synchronized (f) {
            lease = f.leases.get(id);
        }
        if (lease == null || !lease.context.equals(ctx) || System.currentTimeMillis() >= lease.deadline) {
            throw unavailable();
        }
        synchronized (lease) {
            if (++lease.reads > READ_LIMIT) {
                throw unavailable();
            }
        }
        if (authorityFor(c, ctx) != lease.generation) {
            retire(c, f, lease.id);
            throw unavailable();
        }
        return lease;
    }

    private Map<String, Object> echo(Lease lease) {
        var out = new LinkedHashMap<String, Object>();
        out.put("readLifetimeId", lease.id);
        out.put("scope", scope(lease));
        out.put("revision", revision(lease));
        return out;
    }

    // ---- the detail request -------------------------------------------------------------------

    /**
     * {@code valid_target}: a GitLab merge request or issue of a well-formed
     * project path.
     */
    static Map<String, Object> target(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(raw) + ", expected struct ReviewTarget");
        }
        @SuppressWarnings("unchecked")
        var t = dto((Map<String, Object>) m, new Field("repository", 'o', true), new Field("kind", 's', true),
                new Field("number", 'o', true));
        if (!(t.get("repository") instanceof Map<?, ?> rm)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(t.get("repository")) + ", expected struct RepositoryTarget");
        }
        @SuppressWarnings("unchecked")
        var repo = dto((Map<String, Object>) rm, new Field("provider", 's', true), new Field("instanceBaseUrl", 's', true),
                new Field("projectPath", 's', true));
        String kind = (String) t.get("kind");
        if (!List.of("pull-request", "merge-request", "issue").contains(kind)) {
            throw RpcException.invalidParams("invalid params: unknown variant `" + kind + "`, expected one of `pull-request`, `merge-request`, `issue`");
        }
        if (!(t.get("number") instanceof Long n)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(t.get("number")) + ", expected u64");
        }
        String provider = (String) repo.get("provider");
        if (!provider.equals("github") && !provider.equals("gitlab")) {
            throw RpcException.invalidParams("invalid params: unknown variant `" + provider + "`, expected `github` or `gitlab`");
        }
        String instance = (String) repo.get("instanceBaseUrl");
        String path = (String) repo.get("projectPath");
        String parsed;
        try {
            parsed = GitLabAuth.instanceRoot(instance);
        } catch (RuntimeException e) {
            throw RpcException.invalidParams("invalid params: Invalid resource instance");
        }
        boolean bad = !provider.equals("gitlab")
                || !parsed.equals(instance)
                || !instance.startsWith("https://")
                || path.length() > 1024
                || path.split("/", -1).length < 2;
        for (String seg : path.split("/", -1)) {
            if (seg.isEmpty()
                    || seg.equals(".")
                    || seg.equals("..")
                    || !seg.chars().allMatch(ch ->
                            ch < 128
                                    && (Character.isLetterOrDigit(ch)
                                            || ch == '_'
                                            || ch == '-'
                                            || ch == '.'))) {
                bad = true;
            }
        }
        if (bad
                || n < 1
                || n > 9_007_199_254_740_991L
                || kind.equals("pull-request")) {
            throw RpcException.invalidParams("invalid params: Invalid explicit GitLab target");
        }
        var out = new LinkedHashMap<String, Object>();
        var r = new LinkedHashMap<String, Object>();
        r.put("provider", "gitlab");
        r.put("instanceBaseUrl", instance);
        r.put("projectPath", path);
        out.put("repository", r);
        out.put("kind", kind);
        out.put("number", n);
        return out;
    }

    private Object detail(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("readLifetimeId", 's', true),
                new Field("target", 'o', true), new Field("refresh", 'b', false));
        if (p.raw().containsKey("refresh") && p.raw().get("refresh") == null) {
            throw RpcException.invalidParams("invalid params: invalid type: null, expected a boolean");
        }
        return detailIn(c, workspaceContext((String) q.get("workspaceId")), (String) q.get("readLifetimeId"),
                q.get("target"));
    }

    private Object detailScoped(Params p, Connection c) {
        var q = dto(p.raw(), new Field("context", 'o', true), new Field("readLifetimeId", 's', true),
                new Field("target", 'o', true), new Field("refresh", 'b', false));
        if (p.raw().containsKey("refresh") && p.raw().get("refresh") == null) {
            throw RpcException.invalidParams("invalid params: invalid type: null, expected a boolean");
        }
        var ctx = context(q.get("context"));
        var out = new LinkedHashMap<String, Object>();
        out.put("context", ctx);
        out.putAll(detailIn(c, ctx, (String) q.get("readLifetimeId"),
                q.get("target")));
        return out;
    }

    private Map<String, Object> detailIn(Connection c, Map<String, Object> ctx, String id,
            Object rawTarget) {
        if (id.isEmpty() || id.getBytes(StandardCharsets.UTF_8).length > 128 || id.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid read lifetime");
        }
        var target = target(rawTarget);
        Lease lease = lease(c, ctx, id);
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        if (!lease.instance.equals(repo.get("instanceBaseUrl"))) {
            throw unavailable();
        }
        var reader = reader(lease);
        Map<String, Object> outcome;
        try {
            outcome = target.get("kind").equals("issue") ? issue(reader, target) : mergeRequest(reader, target);
        } catch (Failed e) {
            outcome = failure(e);
        }
        var out = echo(lease);
        out.put("target", target);
        out.put("outcome", outcome);
        out.put("quota", reader.quota);
        return out;
    }

    private Reader reader(Lease lease) {
        try {
            return new Reader(lease.host, gitlab.proofToken(lease.host));
        } catch (RuntimeException e) {
            throw unavailable();
        }
    }

    static Map<String, Object> failure(Failed e) {
        var outcome = new LinkedHashMap<String, Object>();
        outcome.put("kind", "failure");
        outcome.put("code", e.code);
        outcome.put("status", e.status);
        return outcome;
    }

    // ---- pages -----------------------------------------------------------------------------------

    /**
     * {@code resolveKnownRepository}: the automatic review selection of a known
     * local repository (host context).
     */
    private Object resolveKnown(Params p, Connection c) {
        var q = dto(p.raw(), new Field("context", 'o', true), new Field("readLifetimeId", 's', true),
                new Field("path", 's', true));
        var ctx = context(q.get("context"));
        String path = (String) q.get("path");
        if (path.isEmpty() || path.getBytes(StandardCharsets.UTF_8).length > 4096 || path.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid known repository path");
        }
        if (!"host".equals(ctx.get("kind"))) {
            throw unavailable();
        }
        Lease lease = lease(c, ctx, (String) q.get("readLifetimeId"));
        if (!Path.of(path).isAbsolute() || store.tx(db -> store.rows(db, "SELECT 1 FROM known_repo WHERE path = ?", path)).isEmpty() || context == null) {
            throw unavailable();
        }
        var selection = context.knownSelection(Path.of(path));
        var out = new LinkedHashMap<String, Object>();
        out.put("context", ctx);
        out.putAll(echo(lease));
        out.put("path", path);
        out.put("selection", selection);
        return out;
    }

    /** {@code repository} of a list: the detail target's repository rules. */
    static Map<String, Object> repository(Object raw) {
        var t = new LinkedHashMap<String, Object>();
        t.put("repository", raw);
        t.put("kind", "issue");
        t.put("number", 1L);
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target(t).get("repository");
        return repo;
    }

    static String limitedText(Object v, String what, int max,
            boolean allowEmpty) {
        if (!(v instanceof String s)
                || !allowEmpty && s.isEmpty()
                || s.getBytes(StandardCharsets.UTF_8).length > max
                || s.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: invalid " + what);
        }
        return s;
    }

    /** A cursor's stored page of this scope (1 without a cursor). */
    private static int cursorPage(Lease lease, String cursor, String scopeKey,
            String what) {
        if (cursor == null) {
            return 1;
        }
        Object[] saved;
        synchronized (lease) {
            saved = lease.cursors.get(cursor);
        }
        if (saved == null || !saved[0].equals(scopeKey)) {
            throw RpcException.invalidParams("invalid params: " + what + " cursor belongs to another request");
        }
        return (Integer) saved[1];
    }

    /** The next page's opaque cursor bound to this scope, or null at the end. */
    private static String nextCursor(Lease lease, Reader.Resp resp, int count,
            int limit, int page, String scopeKey) {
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
                    throw new Failed("unknown", resp.status());
                }
            }
        } else if (count == limit) {
            next = page + 1;
        }
        if (next == null) {
            return null;
        }
        if (next <= page || next > 100) {
            throw new Failed("unknown", resp.status());
        }
        String cursor = UUID.randomUUID().toString();
        synchronized (lease) {
            if (lease.cursors.size() >= 1024) {
                lease.cursors.clear();
            }
            lease.cursors.put(cursor, new Object[] {scopeKey, next});
        }
        return cursor;
    }

    private Object list(Params p, Connection c) {
        var q = dto(
                p.raw(),
                new Field("context", 'o', true),
                new Field("readLifetimeId", 's', true),
                new Field("repository", 'o', true),
                new Field("kind", 's', true),
                new Field("query", 'o', true));
        var ctx = context(q.get("context"));
        var repo = repository(q.get("repository"));
        String kind = (String) q.get("kind");
        if (!kind.equals("merge-request") && !kind.equals("issue")) {
            throw RpcException.invalidParams("invalid params: unknown variant `" + kind + "`, expected `merge-request` or `issue`");
        }
        if (!(q.get("query") instanceof Map<?, ?> rawQuery)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(q.get("query")) + ", expected struct ListQuery");
        }
        @SuppressWarnings("unchecked")
        var query = dto(
                (Map<String, Object>) rawQuery,
                new Field("state", 's', true),
                new Field("filter", 's', true),
                new Field("search", 's', true),
                new Field("limit", 'u', true),
                new Field("cursor", 's', false));
        if (rawQuery.containsKey("cursor") && rawQuery.get("cursor") == null) {
            throw RpcException.invalidParams("invalid params: invalid type: null, expected a string");
        }
        String state = (String) query.get("state");
        String filter = (String) query.get("filter");
        if (!List.of("all", "open", "closed", "merged").contains(state)) {
            throw RpcException.invalidParams("invalid params: unknown variant `" + state + "`, expected one of `all`, `open`, `closed`, `merged`");
        }
        if (!List.of("all", "created", "assigned", "review-requested", "involves").contains(filter)) {
            throw RpcException.invalidParams("invalid params: unknown variant `" + filter + "`, expected one of `all`, `created`, `assigned`, `review-requested`, `involves`");
        }
        String search = limitedText(query.get("search"), "list search", 512, true);
        long limit = (Long) query.get("limit");
        if (limit < 1 || limit > 100) {
            throw RpcException.invalidParams("invalid params: list limit must be between 1 and 100");
        }
        String cursor = query.get("cursor") == null ? null : limitedText(query.get("cursor"), "list cursor", 128, false);
        var normalized = new LinkedHashMap<String, Object>();
        normalized.put("state", state);
        normalized.put("filter", filter);
        normalized.put("search", search);
        normalized.put("limit", limit);
        if (cursor != null) {
            normalized.put("cursor", cursor);
        }
        Lease lease = lease(c, ctx, (String) q.get("readLifetimeId"));
        if (!lease.instance.equals(repo.get("instanceBaseUrl"))) {
            throw unavailable();
        }
        String scopeKey = Json.write(List.of(repo, kind, state, filter, search, limit));
        int page = cursorPage(lease, cursor, scopeKey, "list");
        var reader = reader(lease);
        Map<String, Object> outcome;
        try {
            outcome = listPage(reader, lease, repo, kind, state, filter,
                    search, (int) limit, page, scopeKey);
        } catch (Failed e) {
            outcome = failure(e);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("context", ctx);
        out.putAll(echo(lease));
        out.put("repository", repo);
        out.put("kind", kind);
        out.put("query", normalized);
        out.put("outcome", outcome);
        out.put("quota", reader.quota);
        return out;
    }

    private Map<String, Object> listPage(
            Reader r,
            Lease lease,
            Map<String, Object> repo,
            String kind,
            String state,
            String filter,
            String search,
            int limit,
            int page,
            String scopeKey) {
        boolean mr = kind.equals("merge-request");
        String scope = switch (filter) {
            case "all" -> "all";
            case "created" -> "created_by_me";
            case "assigned" -> "assigned_to_me";
            case "review-requested" -> mr ? "reviews_for_me" : null;
            default -> null;
        };
        if (scope == null || !mr && state.equals("merged")) {
            throw new Failed("unsupported", null);
        }
        var params = new ArrayList<String>();
        params.add("scope=" + scope);
        params.add("state="
                + (state.equals("open")
                        ? "opened"
                        : mr && state.equals("closed") ? "all" : state));
        if (!search.isEmpty()) {
            params.add("search=" + URLEncoder.encode(search, StandardCharsets.UTF_8).replace("+", "%20"));
        }
        params.add("page=" + page);
        params.add("per_page=" + limit);
        var target = new LinkedHashMap<String, Object>();
        target.put("repository", repo);
        target.put("kind", kind);
        target.put("number", 0L);
        Reader.Resp resp = r.send(projectRoute(target)
                + (mr ? "/merge_requests" : "/issues")
                + "?"
                + String.join("&", params));
        r.observe(resp);
        r.check(resp, false);
        if (!(resp.body() instanceof List<?> rows)) {
            throw new Failed("unknown", resp.status());
        }
        var items = new ArrayList<Object>();
        long omitted = 0;
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> v) || !(v.get("iid") instanceof Long iid) || iid < 1) {
                throw new Failed("unknown", resp.status());
            }
            if (mr && state.equals("closed") && !List.of("closed", "merged").contains(v.get("state"))) {
                continue;
            }
            target.put("number", iid);
            if (!resourceUrl(target).equals(v.get("web_url"))) {
                omitted++;
                continue;
            }
            items.add(mr ? mrItem(v) : issueItem(v));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("kind", "page");
        out.put("items", items);
        out.put(
                "nextCursor",
                nextCursor(lease, resp, rows.size(), limit, page,
                        scopeKey));
        out.put("omitted", omitted);
        return out;
    }

    /** The {@code PullRequest} serialization of a GitLab merge request row. */
    static Map<String, Object> mrItem(Map<?, ?> v) {
        String status = v.get("detailed_merge_status") instanceof String s ? s : null;
        var m = new LinkedHashMap<String, Object>();
        m.put("number", v.get("iid"));
        m.put("url", v.get("web_url"));
        m.put("title", v.get("title"));
        m.put("body", v.get("description") instanceof String s ? s : null);
        m.put("state", switch (String.valueOf(v.get("state"))) {
            case "merged" -> "merged";
            case "closed" -> "closed";
            default -> "open";
        });
        m.put("draft", Boolean.TRUE.equals(v.get("draft")));
        m.put("sourceBranch", v.get("source_branch") instanceof String s ? s : "");
        m.put("targetBranch", v.get("target_branch") instanceof String s ? s : "");
        m.put("author", author(v));
        m.put("mergeable", mergeable(status));
        m.put("mergeableState", status == null ? null : normalizedStatus(status));
        m.put("headSha", v.get("sha") instanceof String s ? s : null);
        m.put("createdAt", v.get("created_at"));
        m.put("updatedAt", v.get("updated_at"));
        return m;
    }

    static Map<String, Object> issueItem(Map<?, ?> v) {
        var m = new LinkedHashMap<String, Object>();
        m.put("number", v.get("iid"));
        m.put("title", v.get("title"));
        m.put("body", v.get("description") instanceof String s ? s : null);
        m.put("state", "opened".equals(v.get("state")) ? "open" : v.get("state"));
        m.put("url", v.get("web_url"));
        m.put("author", author(v));
        m.put("createdAt", v.get("created_at"));
        m.put("updatedAt", v.get("updated_at"));
        return m;
    }

    private Object discussions(Params p, Connection c) {
        var q = dto(p.raw(), new Field("context", 'o', true), new Field("readLifetimeId", 's', true),
                new Field("target", 'o', true), new Field("page", 'o', true));
        var ctx = context(q.get("context"));
        var target = target(q.get("target"));
        if (!target.get("kind").equals("merge-request")) {
            throw RpcException.invalidParams("invalid params: discussions need a merge request target");
        }
        if (!(q.get("page") instanceof Map<?, ?> rawPage)) {
            throw RpcException.invalidParams("invalid params: invalid type: " + GitLabCheckout.serdeKind(q.get("page")) + ", expected struct PageQuery");
        }
        @SuppressWarnings("unchecked")
        var pq = dto((Map<String, Object>) rawPage, new Field("limit", 'u', true), new Field("cursor", 's', false));
        if (rawPage.containsKey("cursor") && rawPage.get("cursor") == null) {
            throw RpcException.invalidParams("invalid params: invalid type: null, expected a string");
        }
        long limit = (Long) pq.get("limit");
        if (limit < 1 || limit > 100) {
            throw RpcException.invalidParams("invalid params: page limit must be between 1 and 100");
        }
        String cursor = pq.get("cursor") == null ? null : limitedText(pq.get("cursor"), "page cursor", 128, false);
        var normalized = new LinkedHashMap<String, Object>();
        normalized.put("limit", limit);
        if (cursor != null) {
            normalized.put("cursor", cursor);
        }
        Lease lease = lease(c, ctx, (String) q.get("readLifetimeId"));
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        if (!lease.instance.equals(repo.get("instanceBaseUrl"))) {
            throw unavailable();
        }
        String scopeKey = Json.write(List.of("discussions", target, limit));
        int page = cursorPage(lease, cursor, scopeKey, "page");
        var reader = reader(lease);
        Map<String, Object> outcome;
        try {
            outcome = discussionPage(reader, lease, target, (int) limit, page,
                    scopeKey);
        } catch (Failed e) {
            outcome = failure(e);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("context", ctx);
        out.putAll(echo(lease));
        out.put("target", target);
        out.put("page", normalized);
        out.put("outcome", outcome);
        out.put("quota", reader.quota);
        return out;
    }

    static String encode(Object value) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(Json.write(value).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * {@code complete_discussions}: one page of user notes grouped by provider
     * discussion.
     */
    private Map<String, Object> discussionPage(Reader r, Lease lease, Map<String, Object> target,
            int limit, int page, String scopeKey) {
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        Reader.Resp resp = r.send(projectRoute(target)
                + "/merge_requests/"
                + target.get("number")
                + "/discussions?page="
                + page
                + "&per_page="
                + limit);
        r.observe(resp);
        r.check(resp, true);
        if (!(resp.body() instanceof List<?> threads)) {
            throw new Failed("unknown", resp.status());
        }
        var seenThreads = new HashSet<String>();
        var seenNotes = new HashSet<Long>();
        var items = new ArrayList<Object>();
        for (Object t : threads) {
            if (!(t instanceof Map<?, ?> thread)
                    || !(thread.get("id") instanceof String rawId)
                    || rawId.isEmpty()
                    || !seenThreads.add(rawId)
                    || !(thread.get("individual_note") instanceof Boolean individual)
                    || !(thread.get("notes") instanceof List<?> notes)) {
                throw new Failed("unknown", resp.status());
            }
            var out = new ArrayList<Map<String, Object>>();
            for (Object n : notes) {
                if (!(n instanceof Map<?, ?> note)) {
                    throw new Failed("unknown", resp.status());
                }
                if (Boolean.TRUE.equals(note.get("system"))) {
                    continue;
                }
                if (!(note.get("id") instanceof Long noteId)
                        || noteId == 0
                        || !seenNotes.add(noteId)
                        || !(note.get("resolvable") instanceof Boolean resolvable)
                        || !(note.get("body") instanceof String body)
                        || !(note.get("created_at") instanceof String created)) {
                    throw new Failed("unknown", resp.status());
                }
                Map<?, ?> position = note.get("position") instanceof Map<?, ?> pm ? pm : Map.of();
                var m = new LinkedHashMap<String, Object>();
                m.put("id", "gitlab-note:" + encode(List.of(repo.get("instanceBaseUrl"), repo.get("projectPath"), target.get("number"),
                        noteId)));
                m.put("inReplyToId",
                        individual || out.isEmpty()
                                ? null
                                : out.getFirst().get("id"));
                m.put("author", author(note));
                m.put("body", body);
                m.put("createdAt", created);
                m.put("path",
                        position.get("new_path") instanceof String np
                                ? np
                                : position.get("old_path") instanceof String op ? op : null);
                m.put("line",
                        position.get("new_line") instanceof Long nl
                                ? nl
                                : position.get("old_line") instanceof Long ol ? ol : null);
                m.put("positionHeadSha", position.get("head_sha") instanceof String hs ? hs : null);
                m.put("url", note.get("url") instanceof String u ? u : null);
                m.put("resolvable", resolvable);
                m.put("resolved", resolvable && note.get("resolved") instanceof Boolean rb ? rb : null);
                out.add(m);
            }
            if (individual && out.size() > 1) {
                throw new Failed("unknown", resp.status());
            }
            if (!out.isEmpty()) {
                var item = new LinkedHashMap<String, Object>();
                item.put("id", "gitlab:" + encode(List.of(repo.get("instanceBaseUrl"), repo.get("projectPath"), target.get("number"),
                        rawId)));
                item.put("individualNote", individual);
                item.put("notes", out);
                items.add(item);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("kind", "page");
        out.put("items", items);
        out.put(
                "nextCursor",
                nextCursor(lease, resp, threads.size(), limit, page,
                        scopeKey));
        out.put("omitted", 0L);
        return out;
    }

    /**
     * A provider failure of the primary read: an admitted {@code failure}
     * outcome.
     */
    static final class Failed extends RuntimeException {
        final String code;
        final Integer status;

        Failed(String code, Integer status) {
            super(code);
            this.code = code;
            this.status = status;
        }
    }

    /**
     * GitLab reads with the lease's credential, tracking the primary response's
     * quota.
     */
    static final class Reader {
        final Host host;
        final String token;
        final Map<String, Object> quota = new LinkedHashMap<>();

        Reader(Host host, String token) {
            this.host = host;
            this.token = token;
            quota.put("resetAt", null);
            quota.put("remaining", null);
            quota.put("limit", null);
        }

        record Resp(int status, Object body, Map<String, List<String>> headers) {}

        Resp send(String route) {
            HttpResponse<byte[]> resp;
            try {
                resp = CLIENT.send(
                        HttpRequest.newBuilder(URI.create(host.apiBase() + "/" + route))
                                .timeout(READ_TIMEOUT)
                                .header("Authorization", "Bearer " + token)
                                .header("Accept", "application/json")
                                .header("User-Agent", "intentd")
                                .GET()
                                .build(),
                        BodyHandlers.ofByteArray());
            } catch (IOException | IllegalArgumentException e) {
                return new Resp(-1, null, Map.of());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new Resp(-1, null, Map.of());
            }
            Object body;
            try {
                body = resp.body().length == 0 ? null : Json.parse(new String(resp.body(), StandardCharsets.UTF_8));
            } catch (RuntimeException e) {
                body = Failed.class;
            }
            return new Resp(resp.statusCode(), body,
                    resp.headers().map());
        }

        void observe(Resp r) {
            for (String[] k : new String[][] {{"ratelimit-reset", "resetAt"}, {"ratelimit-remaining", "remaining"}, {"ratelimit-limit", "limit"}}) {
                for (var e : r.headers().entrySet()) {
                    if (e.getKey().equalsIgnoreCase(k[0]) && !e.getValue().isEmpty()) {
                        try {
                            quota.put(k[1],
                                    Long.toUnsignedString(Long.parseUnsignedLong(e.getValue()
                                            .getFirst()
                                            .strip())));
                        } catch (NumberFormatException ignored) {
                            // Not a decimal: no observation.
                        }
                    }
                }
            }
        }

        /**
         * A list read's status: the optional purpose (discussions) maps 403/404
         * to optional failures.
         */
        void check(Resp r, boolean optional) {
            if (r.status() == -1) {
                throw new Failed("transient", null);
            }
            if (r.status() == 429) {
                throw new Failed("rate-limited", null);
            }
            if (r.status() == 401) {
                throw new Failed("authentication", 401);
            }
            if (r.status() == 403) {
                throw new Failed(optional ? "optional-restricted" : "resource-denied", 403);
            }
            if (r.status() == 404
                    || optional && (r.status() == 405 || r.status() == 501)) {
                throw new Failed(optional ? "optional-unavailable" : "resource-denied", r.status());
            }
            if (r.status() == 408 || r.status() >= 500) {
                throw new Failed("transient", r.status());
            }
            if (r.status() < 200 || r.status() >= 300 || r.body() == Failed.class) {
                throw new Failed("unknown", r.status());
            }
        }

        /**
         * A mandatory read: {@code project} purpose denies as project-denied,
         * else resource-denied.
         */
        Object required(String route, boolean project) {
            Resp r = send(route);
            observe(r);
            if (r.status() == -1) {
                throw new Failed("transient", null);
            }
            if (r.status() == 429) {
                throw new Failed("rate-limited", null);
            }
            if (r.status() == 401) {
                throw new Failed("authentication", 401);
            }
            if (r.status() == 403 || r.status() == 404) {
                throw new Failed(project ? "project-denied" : "resource-denied", r.status());
            }
            if (r.status() == 408 || r.status() >= 500) {
                throw new Failed("transient", r.status());
            }
            if (r.status() < 200 || r.status() >= 300 || r.body() == Failed.class) {
                throw new Failed("unknown", r.status());
            }
            return r.body();
        }

        /** An optional read: {value, availability}. */
        Object[] optional(String route) {
            Resp r = send(route);
            if (r.status() == -1) {
                return new Object[] {null, "transient"};
            }
            if (r.status() == 429) {
                return new Object[] {null, "rate-limited"};
            }
            if (r.status() == 401) {
                throw new Failed("authentication", 401);
            }
            if (r.status() == 403) {
                return new Object[] {null, "restricted"};
            }
            if (r.status() == 404 || r.status() == 405 || r.status() == 501) {
                return new Object[] {null, "unavailable"};
            }
            if (r.status() == 408 || r.status() >= 500) {
                return new Object[] {null, "transient"};
            }
            if (r.status() < 200 || r.status() >= 300 || r.body() == Failed.class) {
                return new Object[] {null, "unknown"};
            }
            return new Object[] {r.body(), "available"};
        }

        /** An optional list over every page (100 per page, at most 100 pages). */
        Object[] optionalAll(String route) {
            var all = new ArrayList<Object>();
            for (int page = 1; page <= 100; page++) {
                Object[] r = optional(route
                        + (route.contains("?") ? "&" : "?")
                        + "per_page=100&page="
                        + page);
                if (!"available".equals(r[1])) {
                    return r;
                }
                if (!(r[0] instanceof List<?> l)) {
                    return new Object[] {null, "unknown"};
                }
                all.addAll(l);
                if (l.size() < 100) {
                    break;
                }
            }
            return new Object[] {all, "available"};
        }
    }

    static String projectRoute(Map<String, Object> target) {
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        return "projects/" + URLEncoder.encode((String) repo.get("projectPath"), StandardCharsets.UTF_8).replace("+", "%20");
    }

    static String resourceUrl(Map<String, Object> target) {
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        return repo.get("instanceBaseUrl")
                + "/"
                + repo.get("projectPath")
                + "/-/"
                + (target.get("kind").equals("issue") ? "issues" : "merge_requests")
                + "/"
                + target.get("number");
    }

    /** {@code to_issue} with the identity check. */
    private Map<String, Object> issue(Reader r, Map<String, Object> target) {
        var v = GitHub.obj(r.required(projectRoute(target) + "/issues/" + target.get("number"), false));
        String state = switch (String.valueOf(v.get("state"))) {
            case "opened" -> "open";
            case "closed" -> "closed";
            default -> throw new Failed("unknown", 200);
        };
        if (!target.get("number").equals(v.get("iid")) || !resourceUrl(target).equals(v.get("web_url"))) {
            throw unavailable();
        }
        if (!(v.get("title") instanceof String) || !(v.get("created_at") instanceof String) || !(v.get("updated_at") instanceof String)) {
            throw new Failed("unknown", 200);
        }
        var issue = new LinkedHashMap<String, Object>();
        issue.put("number", target.get("number"));
        issue.put("title", v.get("title"));
        issue.put("body", v.get("description") instanceof String s ? s : null);
        issue.put("state", state);
        issue.put("url", v.get("web_url"));
        issue.put("author", author(v));
        issue.put("createdAt", v.get("created_at"));
        issue.put("updatedAt", v.get("updated_at"));
        var out = new LinkedHashMap<String, Object>();
        out.put("kind", "issue");
        out.put("issue", issue);
        return out;
    }

    static String author(Map<?, ?> v) {
        return v.get("author") instanceof Map<?, ?> a && a.get("username") instanceof String u
                ? u
                : "ghost";
    }

    static Boolean mergeable(String status) {
        if (status == null) {
            return null;
        }
        return switch (status) {
            case "mergeable" -> true;
            case "conflict", "need_rebase", "not_approved", "requested_changes", "ci_must_pass", "ci_still_running", "discussions_not_resolved", "draft_status", "blocked_status", "not_open", "broken_status", "external_status_checks", "locked_paths" ->
                    false;
            default -> null;
        };
    }

    static String normalizedStatus(String status) {
        return switch (status) {
            case "mergeable" -> "clean";
            case "conflict" -> "dirty";
            case "need_rebase" -> "behind";
            case "ci_still_running", "ci_must_pass" -> "unstable";
            case "not_approved", "requested_changes", "discussions_not_resolved", "draft_status", "blocked_status", "not_open", "broken_status", "external_status_checks", "locked_paths" ->
                    "blocked";
            default -> "unknown";
        };
    }

    static boolean knownCheckStatus(Object s) {
        return s instanceof String v && List.of(
                "created",
                "waiting_for_resource",
                "preparing",
                "pending",
                "running",
                "success",
                "failed",
                "canceled",
                "skipped",
                "manual",
                "scheduled")
                .contains(v);
    }

    static String checkState(String v) {
        return switch (v) {
            case "success" -> "success";
            case "failed" -> "failure";
            case "canceled" -> "cancelled";
            case "skipped" -> "skipped";
            default -> "pending";
        };
    }

    static Rollup pipelineCheck(Map<?, ?> pipeline,
            Map<?, ?> policy) {
        boolean required = policy != null && Boolean.TRUE.equals(policy.get("only_allow_merge_if_pipeline_succeeds"));
        String status = pipeline != null && pipeline.get("status") instanceof String s
                ? s
                : "";
        String state = status.equals("skipped") && required
                ? Boolean.TRUE.equals(policy.get("allow_merge_on_skipped_pipeline")) ? "success" : "failure"
                : checkState(status);
        String started = pipeline == null
                ? null
                : pipeline.get("started_at") instanceof String s
                        ? s
                        : pipeline.get("created_at") instanceof String c ? c : null;
        return new Rollup(
                PIPELINE_CHECK,
                false,
                state,
                required,
                pipeline != null && pipeline.get("web_url") instanceof String u
                        ? u
                        : null,
                started);
    }

    /**
     * {@code mr_checks}: the head pipeline and its jobs, with the checks
     * availability.
     */
    private Object[] checks(Reader r, Map<String, Object> target,
                            Map<?, ?> head, Map<?, ?> policy) {
        boolean required = policy != null && Boolean.TRUE.equals(policy.get("only_allow_merge_if_pipeline_succeeds"));
        if (!(head.get("head_pipeline") instanceof Map<?, ?> pipeline)) {
            return new Object[] {required ? List.of(pipelineCheck(null, policy)) : List.of(),
                    policy != null && Boolean.FALSE.equals(policy.get("only_allow_merge_if_pipeline_succeeds"))
                    ? "available"
                    : "unknown"};
        }
        String pipelineHead = pipeline.get("sha") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String headSha = head.get("sha") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (pipelineHead == null || !pipelineHead.equals(headSha)) {
            return new Object[] {List.of(), "unknown"};
        }
        if (!(pipeline.get("id") instanceof Long id) || id <= 0) {
            return new Object[] {List.of(), "unknown"};
        }
        if (!knownCheckStatus(pipeline.get("status"))
                || required && "skipped".equals(pipeline.get("status")) && !(policy.get("allow_merge_on_skipped_pipeline") instanceof Boolean)) {
            return new Object[] {List.of(pipelineCheck(pipeline, policy)), "unknown"};
        }
        String project = pipeline.get("project_id") instanceof Long pid ? "projects/" + pid : projectRoute(target);
        Object[] jobs = r.optionalAll(project + "/pipelines/" + id + "/jobs");
        var checks = new ArrayList<Rollup>(List.of(pipelineCheck(pipeline, policy)));
        if (jobs[0] instanceof List<?> list) {
            for (Object j : list) {
                if (!(j instanceof Map<?, ?> job)
                        || !knownCheckStatus(job.get("status"))
                        || !(job.get("allow_failure") instanceof Boolean allow)
                        || !(job.get("name") instanceof String name)) {
                    return new Object[] {checks, "unknown"};
                }
                String status = (String) job.get("status");
                String state = allow && List.of("failed", "manual", "canceled").contains(status)
                        ? "neutral"
                        : checkState(status);
                checks.add(
                        new Rollup(
                                name,
                                false,
                                state,
                                required && !allow,
                                job.get("web_url") instanceof String u ? u : null,
                                job.get("started_at") instanceof String s ? s : null));
            }
        }
        return new Object[] {checks, jobs[1]};
    }

    /** {@code observe_review} then {@code qualified_review_snapshot}. */
    private Map<String, Object> mergeRequest(Reader r, Map<String, Object> target) {
        String mr = projectRoute(target) + "/merge_requests/" + target.get("number");
        var head = GitHub.obj(r.required(mr, false));
        String rawState = head.get("state") instanceof String s ? s : null;
        if (!List.of("opened", "locked", "merged", "closed").contains(String.valueOf(rawState))
                || !(head.get("iid") instanceof Long iid)
                || !(head.get("web_url") instanceof String url)
                || !(head.get("title") instanceof String title)
                || !(head.get("created_at") instanceof String createdAt)
                || !(head.get("updated_at") instanceof String updatedAt)) {
            throw new Failed("unknown", 200);
        }
        if (!target.get("number").equals(iid) || !resourceUrl(target).equals(url)) {
            throw unavailable();
        }
        if (title.isEmpty() || createdAt.isEmpty() || updatedAt.isEmpty()) {
            throw RpcException.internal("Invalid qualified review observation");
        }
        Object[] policyRead;
        {
            Reader.Resp p = r.send(projectRoute(target));
            if (p.status() == 401) {
                throw new Failed("authentication", 401);
            }
            if (p.status() == 403 || p.status() == 404) {
                throw new Failed("project-denied", p.status());
            }
            policyRead = p.status() == 429
                    ? new Object[] {null, "rate-limited"}
                    : p.status() == -1 || p.status() == 408 || p.status() >= 500
                            ? new Object[] {null, "transient"}
                            : p.status() >= 200 && p.status() < 300 && p.body() instanceof Map<?, ?>
                                    ? new Object[] {p.body(), "available"}
                                    : new Object[] {null, "unknown"};
        }
        Map<?, ?> policy = policyRead[0] instanceof Map<?, ?> pm ? pm : null;
        String policyState = (String) policyRead[1];
        if (policy != null && (!(policy.get("only_allow_merge_if_pipeline_succeeds") instanceof Boolean) || !(policy.get("only_allow_merge_if_all_discussions_are_resolved") instanceof Boolean))) {
            policyState = "unknown";
        }
        Object[] approvalsRead = r.optional(mr + "/approvals");
        Map<?, ?> approvals = approvalsRead[0] instanceof Map<?, ?> am ? am : null;
        String approvalsState = (String) approvalsRead[1];
        Object[] checksRead = policyState.equals("rate-limited") ? new Object[] {List.of(), "rate-limited"} : checks(r, target, head, policy);
        @SuppressWarnings("unchecked")
        var rollups = (List<Rollup>) checksRead[0];
        String checksState = (String) checksRead[1];
        long[] aggregate = null;
        if (approvals != null) {
            if (approvals.get("approved_by") instanceof List<?> by && by.stream().allMatch(e ->
                    e instanceof Map<?, ?> m && m.get("user") instanceof Map<?, ?> u && u.get("username") instanceof String)) {
                aggregate = new long[] {by.stream()
                        .map(e -> ((Map<?, ?>) ((Map<?, ?>) e).get("user")).get("username"))
                        .distinct()
                        .count(),
                        0
                    };
            } else {
                approvalsState = "unknown";
            }
            if (!(approvals.get("approvals_required") instanceof Long req && req >= 0 && req <= 0xFFFFFFFFL) || !(approvals.get("approvals_left") instanceof Long left && left >= 0)) {
                approvalsState = "unknown";
            }
        }
        String detailedStatus = head.get("detailed_merge_status") instanceof String s ? s : null;
        String decision;
        if ("requested_changes".equals(detailedStatus)) {
            decision = "changes_requested";
        } else if (approvals != null && approvalsState.equals("available")) {
            decision = Boolean.TRUE.equals(approvals.get("approved"))
                    ? "approved"
                    : (approvals.get("approvals_left") instanceof Long l && l > 0)
                                    || (approvals.get("approvals_required") instanceof Long q && q > 0)
                            ? "review_required"
                            : null;
        } else {
            decision = null;
        }
        boolean checksKnown = checksState.equals("available") && policy != null && policy.get("only_allow_merge_if_pipeline_succeeds") instanceof Boolean;
        String checksHead = head.get("head_pipeline") == null
                ? (head.get("sha") instanceof String s ? s : null)
                : head.get("head_pipeline") instanceof Map<?, ?> pl && pl.get("sha") instanceof String s && !s.isEmpty()
                        ? s
                        : null;
        Object[] discussionsRead = r.optionalAll(mr + "/discussions");
        String discussionsState = (String) discussionsRead[1];
        long[] tally = null;
        if (discussionsRead[0] instanceof List<?> discussions) {
            tally = discussionTally(discussions);
            if (tally == null) {
                discussionsState = "unknown";
            }
        }
        String headSha = head.get("sha") instanceof String s ? s : null;
        boolean coherent = checksHead == null || !checksHead.isEmpty() && checksHead.equals(headSha);
        if (!coherent) {
            checksState = "unknown";
        }
        Map<String, Object> checks = coherent && checksState.equals("available") && checksKnown
                ? PrSnapshot.checksFromItems(PrSnapshot.dedupe(rollups), true)
                : null;
        Map<String, Object> checksJson = checks;
        if (checksJson == null) {
            checksJson = new LinkedHashMap<>();
            for (String k : List.of("total", "passed", "failed", "pending", "skipped", "items",
                    "failingRequired", "pendingRequired")) {
                checksJson.put(k, null);
            }
            checksJson.put("requiredKnown", false);
        }
        String state = switch (rawState) {
            case "opened" -> Boolean.TRUE.equals(head.get("draft")) ? "draft" : "open";
            case "locked" -> "locked";
            case "closed" -> "closed";
            default -> "merged";
        };
        Boolean draft = head.get("draft") instanceof Boolean b ? b : null;
        Boolean mergeableFlag = mergeable(detailedStatus);
        String mergeableState = detailedStatus == null ? null : normalizedStatus(detailedStatus);
        boolean rulesKnown = policy != null && policyState.equals("available");
        var approvalsJson = new LinkedHashMap<String, Object>();
        approvalsJson.put("decision", decision);
        approvalsJson.put("have", aggregate == null ? null : aggregate[0]);
        approvalsJson.put("changesRequested", aggregate == null ? null : aggregate[1]);
        if (rulesKnown
                && approvals != null
                && approvals.get("approvals_required") instanceof Long need
                && need <= 0xFFFFFFFFL) {
            approvalsJson.put("needed", need);
        }
        Long conversation = tally == null ? null : tally[2];
        Long reviewComments = tally == null ? null : tally[0];
        var comments = new LinkedHashMap<String, Object>();
        comments.put("conversationCount", conversation);
        comments.put("reviewCommentCount", reviewComments);
        comments.put("totalCount",
                conversation == null || reviewComments == null
                        ? null
                        : conversation + reviewComments);
        var threads = new LinkedHashMap<String, Object>();
        if (tally != null) {
            comments.put("unresolvedThreadCount", tally[1]);
            threads.put("unresolved", tally[1]);
        }
        if (rulesKnown && policy.get("only_allow_merge_if_all_discussions_are_resolved") instanceof Boolean res) {
            threads.put("resolutionRequired", res);
        }
        Boolean conflicts = condition(mergeableState, detailedStatus, "dirty", List.of("DIRTY", "conflict"));
        Boolean behind = condition(mergeableState, detailedStatus, "behind", List.of("BEHIND", "need_rebase"));
        String blocked = null;
        if (List.of("open", "draft", "locked").contains(state)) {
            blocked = PrSnapshot.blockedReason(state, mergeableFlag,
                    Boolean.TRUE.equals(conflicts)
                            ? "dirty"
                            : Boolean.TRUE.equals(behind) ? "behind" : "unknown");
            if ("draft PRs cannot be merged".equals(blocked)) {
                blocked = "draft MRs cannot be merged";
            }
        }
        var requirements = new LinkedHashMap<String, Object>();
        requirements.put("state", state);
        requirements.put("isDraft", draft);
        requirements.put("hasConflicts", conflicts);
        requirements.put("isBehind", behind);
        requirements.put("checks", checksJson);
        requirements.put("approvals", approvalsJson);
        requirements.put("threads", threads);
        requirements.put("rulesKnown", rulesKnown);
        if (mergeableFlag != null) {
            requirements.put("mergeable", mergeableFlag);
        }
        if (detailedStatus != null) {
            requirements.put("mergeStateStatus", detailedStatus);
        }
        if (blocked != null) {
            requirements.put("mergeBlockedReason", blocked);
        }
        if (head.get("merge_train") instanceof Map<?, ?>) {
            requirements.put("isInMergeQueue", true);
        }
        var details = new LinkedHashMap<String, Object>();
        details.put("resource", target);
        details.put("url", url);
        details.put("title", title);
        details.put("body", head.get("description") instanceof String s ? s : null);
        details.put("state", switch (rawState) {
            case "opened" -> "open";
            default -> rawState;
        });
        details.put("draft", draft);
        details.put("sourceBranch",
                head.get("source_branch") instanceof String s && !s.isEmpty()
                        ? s
                        : null);
        details.put("targetBranch",
                head.get("target_branch") instanceof String s && !s.isEmpty()
                        ? s
                        : null);
        details.put("source", branchIdentity(target, head, "source_project_id", "source_branch"));
        details.put("target", branchIdentity(target, head, "target_project_id", "target_branch"));
        String author = author(head);
        details.put("author", author.isEmpty() ? null : author);
        details.put("mergeable", mergeableFlag);
        details.put("mergeableState", mergeableState);
        details.put("headSha", headSha);
        details.put("createdAt", createdAt);
        details.put("updatedAt", updatedAt);
        var availability = new LinkedHashMap<String, Object>();
        availability.put("policy", policyState);
        availability.put("approvals", approvalsState);
        availability.put("checks", checksState);
        availability.put("discussions", discussionsState);
        var snapshot = new LinkedHashMap<String, Object>();
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        snapshot.put("repo", repo.get("projectPath"));
        snapshot.put("prNumber", iid);
        snapshot.put("title", title);
        snapshot.put("url", url);
        snapshot.put("state", state);
        snapshot.put("isDraft", draft);
        snapshot.put("isMerged", rawState.equals("merged"));
        snapshot.put("isClosed", rawState.equals("closed"));
        snapshot.put("headSha", headSha);
        snapshot.put("updatedAt", updatedAt);
        snapshot.put("mergeable", mergeableFlag);
        snapshot.put("mergeableState", mergeableState);
        snapshot.put("mergeBlockedReason", blocked);
        var checksFlat = new LinkedHashMap<String, Object>();
        for (String k : List.of("total", "passed", "failed", "pending", "skipped")) {
            checksFlat.put(k, checks == null ? null : checks.get(k));
        }
        checksFlat.put("failedNames", checks == null ? null : names(checks, "failed"));
        checksFlat.put("skippedNames", checks == null ? null : names(checks, "skipped"));
        snapshot.put("checks", checksFlat);
        var reviews = new LinkedHashMap<String, Object>();
        reviews.put("decision", decision);
        reviews.put("approvals", aggregate == null ? null : aggregate[0]);
        reviews.put("changesRequested", aggregate == null ? null : aggregate[1]);
        snapshot.put("reviews", reviews);
        snapshot.put("comments", comments);
        snapshot.put("requirements", requirements);
        snapshot.put("resource", target);
        snapshot.put("details", details);
        snapshot.put("availability", availability);
        var out = new LinkedHashMap<String, Object>();
        out.put("kind", "merge-request");
        out.put("snapshot", snapshot);
        return out;
    }

    private static List<Object> names(Map<String, Object> checks, String status) {
        @SuppressWarnings("unchecked")
        var items = (List<Map<String, Object>>) checks.get("items");
        return items.stream()
                    .filter(i -> status.equals(i.get("status")))
                    .map(i -> i.get("name"))
                    .toList();
    }

    static Boolean condition(String normalized, String raw, String positive,
            List<String> rawPositive) {
        if (positive.equals(normalized) || raw != null && rawPositive.contains(raw)) {
            return true;
        }
        if ("clean".equals(normalized) || "CLEAN".equals(raw) || "mergeable".equals(raw)) {
            return false;
        }
        return null;
    }

    private static Map<String, Object> branchIdentity(Map<String, Object> target, Map<?, ?> head,
            String projectKey, String branchKey) {
        if (!(head.get(projectKey) instanceof Long id)
                || id <= 0
                || !(head.get(branchKey) instanceof String branch)
                || branch.isEmpty()) {
            return null;
        }
        @SuppressWarnings("unchecked")
        var repo = (Map<String, Object>) target.get("repository");
        var b = new LinkedHashMap<String, Object>();
        b.put("provider", "gitlab");
        b.put("instanceBaseUrl", repo.get("instanceBaseUrl"));
        b.put("projectId", Long.toUnsignedString(id));
        b.put("projectPath", null);
        b.put("branch", branch);
        return b;
    }

    /**
     * {@code discussion_tally}: {review comments, unresolved threads,
     * conversation notes}, or null when unknown.
     */
    static long[] discussionTally(List<?> discussions) {
        long review = 0;
        long unresolved = 0;
        long conversation = 0;
        for (Object d : discussions) {
            if (!(d instanceof Map<?, ?> dm) || !(dm.get("notes") instanceof List<?> notes)) {
                return null;
            }
            boolean thread = false;
            boolean open = false;
            long count = 0;
            for (Object n : notes) {
                if (!(n instanceof Map<?, ?> note)
                        || !(note.get("system") instanceof Boolean system)
                        || !(note.get("resolvable") instanceof Boolean resolvable)
                        || resolvable && !(note.get("resolved") instanceof Boolean)) {
                    return null;
                }
                thread |= resolvable;
                open |= resolvable && !Boolean.TRUE.equals(note.get("resolved"));
                if (!system) {
                    count++;
                }
            }
            if (thread) {
                review += count;
                if (open) {
                    unresolved++;
                }
            } else {
                conversation += count;
            }
        }
        return new long[] {review, unresolved, conversation};
    }
}
