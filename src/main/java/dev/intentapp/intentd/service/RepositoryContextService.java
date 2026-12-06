package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabCheckout.Field;
import dev.intentapp.intentd.store.Store;

/**
 * Local repository context (§5.x {@code workspace.repositoryContext*}, intentd
 * {@code repository_admission/native_wire.rs} and {@code
 * repository_context_reader.rs}): a capture binds a 300 s lease to the original
 * connection, the workspace (and optionally one registered git root); a read
 * observes each admitted root's branch, HEAD, remotes (fetch URLs through
 * {@code ls-remote --get-url}, push URLs from {@code remote -v}), canonical
 * targets (github.com and the configured GitLab instance) and the review
 * selection; a changed observation retires the lease. Retirements are announced
 * on the connection as {@code workspace.repositoryContext.retired}. Every
 * refusal is -32003 "Repository context unavailable".
 *
 * <p>Port differences: the authority generation is the host authorization
 * generation (it advances on every revocation); GitLab target facts are {@code
 * connected} when a GitLab credential is stored for the configured instance,
 * without a connection scope; the torn-read guard rereads config and HEAD once
 * after the remote reads, as intentd does.
 */
final class RepositoryContextService {
    static final long TTL_MS = 300_000;
    static final int ROOT_LIMIT = 128;
    static final int READ_LIMIT = 64;
    static final int NOTICE_LIMIT = 64;
    static final String CONFIG_KEYS = "^(remote\\..*\\.(url|pushurl|partialclonefilter)|url\\..*\\.(insteadof|pushinsteadof)|include\\.path|includeif\\..*\\.path|extensions\\.worktreeconfig|core\\.(bare|worktree))$";

    private final Store store;
    private final GitLabAuth gitlab;
    private final String daemonId = UUID.randomUUID().toString();
    private final Map<Connection, ConnState> conns = new ConcurrentHashMap<>();

    RepositoryContextService(Store store, GitLabAuth gitlab) {
        this.store = store;
        this.gitlab = gitlab;
    }

    static RpcException unavailable() {
        return RpcException.forbidden("Repository context unavailable");
    }

    /** One connection's leases and retirement feed. */
    static final class ConnState {
        final Map<String, Lease> leases = new LinkedHashMap<>();
        long sequence;
        boolean closed;
    }

    static final class Lease {
        final String id = UUID.randomUUID().toString();
        final String workspaceId;
        final String gitRootId;
        final long generation;
        final List<Map<String, Object>> roots;
        final long deadline = System.currentTimeMillis() + TTL_MS;
        int reads;
        long sequence;
        String observed;

        Lease(String workspaceId, String gitRootId, long generation,
              List<Map<String, Object>> roots) {
            this.workspaceId = workspaceId;
            this.gitRootId = gitRootId;
            this.generation = generation;
            this.roots = roots;
        }
    }

    void register(Router router) {
        router.register("workspace.repositoryContext.capture", (p, c) -> capture(p, c));
        router.register("workspace.repositoryContext", (p, c) -> read(p, c));
        router.register("workspace.repositoryContext.release", (p, c) -> release(p, c));
    }

    /**
     * {@code serde_json::from_value} with intentd's {@code invalid params: }
     * prefix.
     */
    static Map<String, Object> dto(Map<String, Object> raw, Field... fields) {
        try {
            return GitLabCheckout.dto(raw, fields);
        } catch (RpcException e) {
            throw RpcException.invalidParams("invalid params: " + e.getMessage());
        }
    }

    private ConnState state(Connection c) {
        return conns.computeIfAbsent(c,
                k -> {
                    var s = new ConnState();
                    k.onClose(() -> {
                        synchronized (s) {
                            s.closed = true;
                            s.leases.clear();
                        }
                        conns.remove(k);
                    });
                    return s;
                });
    }

    /** {@code retire_id}: drop the lease and announce it on the original feed. */
    private void retire(Connection c, ConnState s, String id) {
        Map<String, Object> notice = null;
        synchronized (s) {
            if (s.leases.remove(id) != null && !s.closed) {
                s.sequence++;
                notice = new LinkedHashMap<>();
                notice.put("lifetimeIds", List.of(id));
                notice.put("sequence", Long.toString(s.sequence));
                notice.put("allRetired", false);
                notice.put("terminal", false);
            }
        }
        if (notice != null) {
            var frame = new LinkedHashMap<String, Object>();
            frame.put("jsonrpc", "2.0");
            frame.put("method", "workspace.repositoryContext.retired");
            frame.put("params", notice);
            c.send(Json.write(frame));
        }
    }

    /**
     * The workspace's authority facts: it exists (and the caller may see it);
     * its revision.
     */
    private long authority(String workspaceId) {
        var r = store.tx(db -> store.rows(db, "SELECT (SELECT authorization_generation FROM host_membership_state WHERE id = 1) AS g FROM workspace WHERE id = ?", workspaceId));
        if (r.isEmpty()) {
            throw unavailable();
        }
        return r.getFirst().get("g") instanceof Long l ? l : 0L;
    }

    private Object capture(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("gitRootId", 's', false));
        if (c == null) {
            throw unavailable();
        }
        String ws = (String) q.get("workspaceId");
        String gitRoot = (String) q.get("gitRootId");
        long generation = authority(ws);
        var roots = new ArrayList<Map<String, Object>>();
        if (gitRoot != null) {
            if (store.tx(db -> store.rows(db, "SELECT 1 FROM workspace_git_root WHERE id = ? AND workspace_id = ?", gitRoot, ws)).isEmpty()) {
                throw unavailable();
            }
            roots.add(rootId(ws, gitRoot));
        } else {
            roots.add(rootId(ws, null));
            var registered = store.tx(db -> store.rows(db, "SELECT id FROM workspace_git_root WHERE workspace_id = ? ORDER BY id", ws));
            if (registered.size() >= ROOT_LIMIT) {
                throw unavailable();
            }
            for (var r : registered) {
                roots.add(rootId(ws, (String) r.get("id")));
            }
        }
        var lease = new Lease(ws, gitRoot, generation, roots);
        var s = state(c);
        long sequence;
        synchronized (s) {
            if (s.closed) {
                throw unavailable();
            }
            s.leases.put(lease.id, lease);
            sequence = s.sequence;
        }
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(TTL_MS);
            } catch (InterruptedException e) {
                return;
            }
            retire(c, s, lease.id);
        });
        var out = new LinkedHashMap<String, Object>();
        out.put("lifetimeId", lease.id);
        out.put("scope", scope(lease));
        var coverage = new LinkedHashMap<String, Object>();
        coverage.put("kind", gitRoot == null ? "workspaceInventory" : "registeredRoot");
        coverage.put("workspaceId", ws);
        if (gitRoot != null) {
            coverage.put("gitRootId", gitRoot);
        }
        out.put("coverage", coverage);
        out.put("retirementSequence", Long.toString(sequence));
        out.put("expiresAfterMs", TTL_MS);
        return out;
    }

    private Map<String, Object> scope(Lease lease) {
        var scope = new LinkedHashMap<String, Object>();
        scope.put("daemonId", daemonId);
        scope.put("authorityScopeId", lease.id);
        scope.put("authorityGeneration", Long.toString(lease.generation));
        return scope;
    }

    static Map<String, Object> rootId(String ws, String gitRoot) {
        var id = new LinkedHashMap<String, Object>();
        id.put("workspaceId", ws);
        id.put("kind", gitRoot == null ? "primary" : "registered");
        if (gitRoot != null) {
            id.put("gitRootId", gitRoot);
        }
        return id;
    }

    /** The bound lease of this connection for exactly these params. */
    private Lease find(Connection c, Map<String, Object> q) {
        var s = c == null ? null : conns.get(c);
        if (s == null) {
            throw unavailable();
        }
        Lease lease;
        synchronized (s) {
            lease = s.leases.get((String) q.get("repositoryLifetimeId"));
        }
        if (lease == null || !lease.workspaceId.equals(q.get("workspaceId")) || !Objects.equals(lease.gitRootId, q.get("gitRootId"))) {
            throw unavailable();
        }
        if (System.currentTimeMillis() >= lease.deadline) {
            retire(c, s, lease.id);
            throw unavailable();
        }
        return lease;
    }

    private Object read(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("gitRootId", 's', false),
                new Field("repositoryLifetimeId", 's', true));
        Lease lease = find(c, q);
        var s = conns.get(c);
        try {
            synchronized (lease) {
                if (++lease.reads > READ_LIMIT) {
                    throw unavailable();
                }
                if (authority(lease.workspaceId) != lease.generation) {
                    throw unavailable();
                }
                var roots = new ArrayList<Object>();
                for (var root : lease.roots) {
                    roots.add(observe(root));
                }
                String observed = Json.write(roots);
                if (lease.observed != null && !lease.observed.equals(observed)) {
                    throw unavailable();
                }
                if (lease.observed == null) {
                    lease.sequence++;
                    lease.observed = observed;
                }
                var revision = new LinkedHashMap<String, Object>();
                revision.put("epoch", lease.id);
                revision.put("sequence", Long.toString(lease.sequence));
                var out = new LinkedHashMap<String, Object>();
                out.put("revision", revision);
                out.put("scope", scope(lease));
                out.put("roots", roots);
                return out;
            }
        } catch (RuntimeException e) {
            retire(c, s, lease.id);
            throw unavailable();
        }
    }

    private Object release(Params p, Connection c) {
        var q = dto(p.raw(), new Field("workspaceId", 's', true), new Field("gitRootId", 's', false),
                new Field("repositoryLifetimeId", 's', true));
        if (c == null) {
            throw unavailable();
        }
        var s = state(c);
        Lease old;
        synchronized (s) {
            if (s.closed) {
                throw unavailable();
            }
            old = s.leases.get((String) q.get("repositoryLifetimeId"));
        }
        if (old != null) {
            if (!old.workspaceId.equals(q.get("workspaceId")) || !Objects.equals(old.gitRootId, q.get("gitRootId"))) {
                throw unavailable();
            }
            retire(c, s, old.id);
        }
        return Map.of("released", true);
    }

    // ---- observing a root -----------------------------------------------------------------------

    private Path rootPath(Map<String, Object> root) {
        String ws = (String) root.get("workspaceId");
        if (root.get("gitRootId") instanceof String id) {
            var r = store.tx(db -> store.rows(db, "SELECT path FROM workspace_git_root WHERE id = ? AND workspace_id = ?",
                    id, ws));
            if (r.isEmpty()) {
                throw unavailable();
            }
            return Path.of((String) r.getFirst().get("path"));
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(RepositoryContextService::unavailable);
        Path wt = GitService.worktreePath(w);
        if (wt == null) {
            throw unavailable();
        }
        return wt;
    }

    record Git(int code, String out) {}

    static Git git(Path dir, String... args) {
        var cmd = new ArrayList<String>(List.of("git", "-C", dir.toString()));
        cmd.addAll(List.of(args));
        var pb = new ProcessBuilder(cmd).redirectError(Redirect.DISCARD);
        for (String k : List.of("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_CONFIG")) {
            pb.environment().remove(k);
        }
        pb.environment().put("GIT_OPTIONAL_LOCKS", "0");
        pb.environment().put("LC_ALL", "C");
        try {
            Process proc = pb.start();
            proc.getOutputStream().close();
            byte[] out = proc.getInputStream().readAllBytes();
            if (!proc.waitFor(30, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                throw unavailable();
            }
            return new Git(proc.exitValue(), new String(out, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw unavailable();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        }
    }

    static String run(Path dir, boolean allowAbsent, String... args) {
        var r = git(dir, args);
        if (!(r.code() == 0 || allowAbsent && r.code() == 1)) {
            throw unavailable();
        }
        return r.out();
    }

    static String line(Path dir, boolean allowAbsent, String... args) {
        String v = run(dir, allowAbsent, args);
        while (v.endsWith("\n")) {
            v = v.substring(0, v.length() - 1);
        }
        if (v.contains("\n") || v.contains("\r") || v.contains("\0")) {
            throw unavailable();
        }
        return v.isEmpty() ? null : v;
    }

    static List<String[]> nulPairs(String value) {
        var out = new ArrayList<String[]>();
        if (value.isEmpty()) {
            return out;
        }
        if (!value.endsWith("\0")) {
            throw unavailable();
        }
        String[] fields = value.substring(0, value.length() - 1).split("\0", -1);
        if (fields.length % 2 != 0) {
            throw unavailable();
        }
        for (int i = 0; i < fields.length; i += 2) {
            out.add(new String[] {fields[i], fields[i + 1]});
        }
        return out;
    }

    /** {@code read_context_root_with_resolver} for one admitted root. */
    private Map<String, Object> observe(Map<String, Object> root) {
        Path path;
        try {
            path = rootPath(root).toRealPath();
        } catch (IOException e) {
            throw unavailable();
        }
        return observeAt(
                path,
                root,
                RepositorySelectionService.savedChoice(store, (String) root.get("workspaceId"),
                        (String) root.get("gitRootId")));
    }

    /**
     * The review selection of a local repository root at {@code path} for the
     * automatic choice ({@code resolveKnownRepository}).
     */
    Map<String, Object> knownSelection(Path path) {
        Path real;
        try {
            real = path.toRealPath();
        } catch (IOException e) {
            throw unavailable();
        }
        @SuppressWarnings("unchecked")
        var selection = (Map<String, Object>) observeAt(real, null, Map.of("mode", "automatic")).get("reviewSelection");
        return selection;
    }

    private Map<String, Object> observeAt(Path path, Map<String, Object> root, Map<String, Object> saved) {
        return observeAt(path, root, saved, null, null);
    }

    /**
     * The context a native review preparation observes ({@code
     * read_context_root_with_resolver}): the root at its real path, the saved
     * choice or an explicit per-call target, and in {@code privateOut} the
     * facts that never reach the wire ({@code sourceRef}, {@code gitDir},
     * {@code commonDir}, the configured {@code fetchConfig} / {@code
     * pushConfig} URLs per remote).
     */
    Map<String, Object> observeForReview(Map<String, Object> root, Map<String, Object> saved, Map<String, Object> explicit,
            Map<String, Object> privateOut) {
        Path path;
        try {
            path = rootPath(root).toRealPath();
        } catch (IOException e) {
            throw unavailable();
        }
        privateOut.put("path", path);
        return observeAt(path, root, saved, explicit, privateOut);
    }

    /** The root's worktree path (unavailable when it is gone). */
    Path reviewRootPath(Map<String, Object> root) {
        return rootPath(root);
    }

    private Map<String, Object> observeAt(Path path, Map<String, Object> root, Map<String, Object> saved,
            Map<String, Object> explicit, Map<String, Object> privateOut) {
        String top = line(path, false, "rev-parse", "--show-toplevel");
        try {
            if (top == null || !Path.of(top)
                    .toRealPath()
                    .equals(path)) {
                throw unavailable();
            }
        } catch (IOException e) {
            throw unavailable();
        }
        String gitDir = line(path, false, "rev-parse", "--path-format=absolute", "--git-dir");
        String commonDir = line(path, false, "rev-parse", "--path-format=absolute", "--git-common-dir");
        String originsBefore = run(path, false, "config", "--null", "--show-origin", "--name-only",
                "--includes", "--list");
        String relevantBefore = run(path, true, "config", "--null", "--show-origin", "--includes",
                "--get-regexp", CONFIG_KEYS);
        String branch = line(path, true, "symbolic-ref", "--quiet", "--short", "HEAD");
        String head = line(path, true, "rev-parse", "--verify", "--quiet", "HEAD");
        String sourceRef = line(path, true, "symbolic-ref", "--quiet", "HEAD");
        var remoteNames = new TreeSet<String>();
        for (String[] pair : nulPairs(originsBefore)) {
            String key = pair[1];
            if (key.codePoints().anyMatch(Character::isISOControl)) {
                throw unavailable();
            }
            if (key.startsWith("remote.") && key.lastIndexOf('.') > "remote.".length() - 1) {
                String rest = key.substring("remote.".length());
                int dot = rest.lastIndexOf('.');
                if (dot > 0) {
                    remoteNames.add(rest.substring(0, dot));
                }
            }
        }
        var fetchConfigured = new TreeMap<String, List<String>>();
        for (String[] pair : nulPairs(relevantBefore)) {
            int nl = pair[1].indexOf('\n');
            if (nl < 0) {
                throw unavailable();
            }
            String key = pair[1].substring(0, nl);
            String value = pair[1].substring(nl + 1);
            if (value.codePoints().anyMatch(Character::isISOControl) || key.codePoints().anyMatch(Character::isISOControl)) {
                throw unavailable();
            }
            if (key.startsWith("remote.") && key.endsWith(".url")) {
                fetchConfigured.computeIfAbsent(key.substring("remote.".length(), key.length() - ".url".length()),
                        k -> new ArrayList<>())
                               .add(value);
            }
        }
        var pushUrls = new TreeMap<String, List<String>>();
        for (String l : run(path, false, "remote", "--verbose").split("\n")) {
            if (l.isEmpty()) {
                continue;
            }
            int tab = l.indexOf('\t');
            if (tab < 0) {
                throw unavailable();
            }
            String v = l.substring(tab + 1);
            if (v.endsWith(" (push)")) {
                pushUrls.computeIfAbsent(l.substring(0, tab), k -> new ArrayList<>()).add(v.substring(0, v.length() - " (push)".length()));
            }
        }
        var resolver = new RemoteResolver(gitlabInstance());
        var remotes = new ArrayList<Map<String, Object>>();
        var targets = new TreeMap<String, Map<String, Object>>();
        for (String name : remoteNames) {
            var fetch = new ArrayList<Object>();
            for (String url : fetchConfigured.getOrDefault(name, List.of())) {
                if (remoteNames.contains(url)) {
                    throw unavailable();
                }
                String effective = line(path, false, "ls-remote", "--get-url", "--", url);
                if (effective == null) {
                    throw unavailable();
                }
                fetch.add(endpoint(effective, resolver, targets));
            }
            var push = new ArrayList<Object>();
            for (String url : pushUrls.getOrDefault(name, List.of())) {
                push.add(endpoint(url, resolver, targets));
            }
            var remote = new LinkedHashMap<String, Object>();
            remote.put("name", name);
            remote.put("fetch", fetch);
            remote.put("push", push);
            remotes.add(remote);
        }
        var selection = explicit != null ? explicitSelection(saved, remotes, explicit) : selection(saved, remotes);
        if (selection.get("outcome") instanceof Map<?, ?> o && o.get("target") instanceof Map<?, ?> t) {
            @SuppressWarnings("unchecked")
            var target = (Map<String, Object>) t;
            targets.putIfAbsent(targetKey(target), target);
        }
        String originsAfter = run(path, false, "config", "--null", "--show-origin", "--name-only",
                "--includes", "--list");
        String relevantAfter = run(path, true, "config", "--null", "--show-origin", "--includes",
                "--get-regexp", CONFIG_KEYS);
        if (!originsAfter.equals(originsBefore)
                || !relevantAfter.equals(relevantBefore)
                || !Objects.equals(branch, line(path, true, "symbolic-ref", "--quiet", "--short", "HEAD"))
                || !Objects.equals(head, line(path, true, "rev-parse", "--verify", "--quiet", "HEAD"))
                || !Objects.equals(sourceRef, line(path, true, "symbolic-ref", "--quiet", "HEAD"))
                || !Objects.equals(gitDir, line(path, false, "rev-parse", "--path-format=absolute", "--git-dir"))
                || !Objects.equals(commonDir, line(path, false, "rev-parse", "--path-format=absolute", "--git-common-dir"))) {
            throw unavailable();
        }
        if (privateOut != null) {
            privateOut.put("sourceRef", sourceRef);
            privateOut.put("gitDir", gitDir);
            privateOut.put("commonDir", commonDir);
            var fetchConfig = new LinkedHashMap<String, List<String>>();
            var pushConfig = new LinkedHashMap<String, List<String>>();
            for (String name : remoteNames) {
                var fetchUrls = fetchConfigured.getOrDefault(name, List.of());
                fetchConfig.put(name, List.copyOf(fetchUrls));
                var pushConfigured = new ArrayList<String>();
                String raw = run(path, true, "config", "--null", "--get-all",
                        "remote." + name + ".pushurl");
                for (String v : raw.split("\0")) {
                    if (!v.isEmpty()) {
                        pushConfigured.add(v);
                    }
                }
                pushConfig.put(name, pushConfigured.isEmpty() ? List.copyOf(fetchUrls) : pushConfigured);
            }
            privateOut.put("fetchConfig", fetchConfig);
            privateOut.put("pushConfig", pushConfig);
            privateOut.put(
                    "observed",
                    List.of(
                            String.valueOf(originsBefore),
                            String.valueOf(relevantBefore),
                            String.valueOf(branch),
                            String.valueOf(head),
                            String.valueOf(sourceRef),
                            String.valueOf(gitDir),
                            String.valueOf(commonDir)));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("root", root);
        if (branch != null) {
            out.put("branch", branch);
        }
        if (head != null) {
            out.put("headSha", head);
        }
        out.put("remotes", remotes);
        var targetContexts = new ArrayList<Object>();
        for (var t : targets.values()) {
            targetContexts.add(targetContext(t));
        }
        out.put("targets", targetContexts);
        out.put("reviewSelection", selection);
        return out;
    }

    /**
     * Sort key of {@code RepositoryTarget}'s derived order: provider, instance,
     * project path.
     */
    static String targetKey(Map<String, Object> t) {
        return t.get("provider")
                + "\0"
                + t.get("instanceBaseUrl")
                + "\0"
                + t.get("projectPath");
    }

    /**
     * {@code endpoint}: file and unparsable URLs are unsupported; the display
     * URL is sanitized.
     */
    static Map<String, Object> endpoint(String original, RemoteResolver resolver, Map<String, Map<String, Object>> targets) {
        int sep = original.indexOf("://");
        boolean file = sep >= 0 && original.substring(0, sep).equalsIgnoreCase("file");
        var resolution = new LinkedHashMap<String, Object>();
        if (file || GitRemoteUrl.parse(original) == null) {
            resolution.put("state", "unresolved");
            resolution.put("reason", "unsupported-transport");
        } else {
            Object r = resolver.resolve(original);
            if (r instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                var target = (Map<String, Object>) m;
                resolution.put("state", "resolved");
                resolution.put("target", target);
                targets.putIfAbsent(targetKey(target), target);
            } else {
                resolution.put("state", "unresolved");
                resolution.put("reason", r);
            }
        }
        String display = original.split("[?#]", 2)[0];
        var e = new LinkedHashMap<String, Object>();
        e.put("url", GitCli.redactCredentials(display));
        e.put("resolution", resolution);
        return e;
    }

    /**
     * {@code resolve_review_selection} with an explicit per-call target: it
     * resolves to that target ({@code explicit-call}); the saved choice is
     * reported unchanged.
     */
    static Map<String, Object> explicitSelection(Map<String, Object> saved, List<Map<String, Object>> remotes, Map<String, Object> target) {
        var outcome = new LinkedHashMap<String, Object>();
        outcome.put("state", "resolved");
        outcome.put("target", target);
        outcome.put("source", "explicit-call");
        var out = new LinkedHashMap<String, Object>();
        out.put("saved", saved);
        out.put("noRemotes", remotes.isEmpty());
        out.put("outcome", outcome);
        return out;
    }

    /** {@code resolve_review_selection} for the saved choice. */
    static Map<String, Object> selection(Map<String, Object> saved, List<Map<String, Object>> remotes) {
        var outcome = new LinkedHashMap<String, Object>();
        boolean automatic = "automatic".equals(saved.get("mode"));
        boolean explicit = "explicit-remote".equals(saved.get("mode"));
        if (remotes.isEmpty()) {
            outcome.put("state", "repository-unavailable");
            outcome.put("reason", "no-remote");
            outcome.put("selectionRequired", !automatic);
        } else if (explicit && remotes.stream().noneMatch(r -> r.get("name").equals(saved.get("remoteName")))) {
            outcome.put("state", "selection-required");
            outcome.put("reason", "missing-selected-remote");
        } else if (!automatic && !explicit) {
            outcome.put("state", "selection-required");
            outcome.put("reason", "unresolved-historical-choice");
        } else {
            var found = new TreeMap<String, Object>();
            boolean unresolved = false;
            for (var remote : explicit ? remotes.stream()
                    .filter(r -> r.get("name").equals(saved.get("remoteName")))
                    .toList()
                    : remotes) {
                var fetch = (List<?>) remote.get("fetch");
                unresolved |= fetch.isEmpty();
                for (Object f : fetch) {
                    var res = (Map<?, ?>) ((Map<?, ?>) f).get("resolution");
                    if ("resolved".equals(res.get("state"))) {
                        @SuppressWarnings("unchecked")
                        var t = (Map<String, Object>) res.get("target");
                        found.put(targetKey(t), t);
                    } else {
                        unresolved = true;
                    }
                }
            }
            if (unresolved) {
                outcome.put("state", "selection-required");
                outcome.put("reason", "unresolved-candidates");
            } else if (found.size() == 1) {
                outcome.put("state", "resolved");
                outcome.put("target", found.firstEntry().getValue());
                outcome.put("source", explicit ? "explicit-remote" : "automatic");
            } else {
                outcome.put("state", "selection-required");
                outcome.put("reason", "ambiguous-targets");
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("saved", saved);
        out.put("noRemotes", remotes.isEmpty());
        out.put("outcome", outcome);
        return out;
    }

    /**
     * The configured GitLab instance a resolver admits (with a stored
     * credential), or null.
     */
    private String gitlabInstance() {
        try {
            String instance = gitlab.checkoutInstance();
            gitlab.proofToken(gitlab.resolve(null, null));
            return instance;
        } catch (RpcException e) {
            return null;
        }
    }

    /**
     * {@code target_context}: GitLab targets of the connected instance are
     * connected; all else unknown.
     */
    private Map<String, Object> targetContext(Map<String, Object> target) {
        var t = new LinkedHashMap<String, Object>();
        t.put("target", target);
        String instance = "gitlab".equals(target.get("provider")) ? gitlabInstance() : null;
        t.put("availability",
                instance != null && instance.equals(target.get("instanceBaseUrl"))
                        ? "connected"
                        : "unknown");
        var caps = new ArrayList<Object>();
        for (String op : List.of("read-review", "read-issue", "create-review", "clone", "fetch", "push")) {
            var cap = new LinkedHashMap<String, Object>();
            cap.put("operation", op);
            cap.put("state", "unknown");
            caps.add(cap);
        }
        t.put("capabilities", caps);
        return t;
    }

    // ---- canonical remote resolution (intent-sourcecontrol remote_project.rs) -----------------

    /** {@code TransportEndpoint}. */
    record Endpoint(String transport, String host, int port,
                    String user, boolean absolute, String path) {
        String relativeTo(Endpoint root) {
            if (!transport.equals(root.transport)
                    || !host.equals(root.host)
                    || port != root.port
                    || !Objects.equals(user, root.user)
                    || absolute != root.absolute) {
                return null;
            }
            if (root.path.isEmpty()) {
                return path;
            }
            return path.startsWith(root.path + "/") ? path.substring(root.path.length() + 1) : null;
        }
    }

    static boolean safeSegment(String v) {
        return !(v.isEmpty()
                || v.equals(".")
                || v.equals("..")
                || v.equals("-"))
                && v.chars().allMatch(ch ->
                ch < 128
                        && (Character.isLetterOrDigit(ch)
                                || ch == '_'
                                || ch == '-'
                                || ch == '.'));
    }

    /** {@code parse_transport}: an endpoint, or the unresolved reason. */
    static Object parseTransport(String input, boolean root) {
        if (input.isEmpty()
                || !input.chars().allMatch(ch -> ch < 128)
                || input.chars().anyMatch(ch -> Character.isWhitespace(ch) || Character.isISOControl(ch))
                || input.contains("\\")
                || input.contains("%")
                || input.contains("?")
                || input.contains("#")) {
            return "invalid-remote";
        }
        String transport;
        String authority;
        String rawPath;
        int sep = input.indexOf("://");
        if (sep >= 0) {
            transport = switch (input.substring(0, sep).toLowerCase(Locale.ROOT)) {
                        case "http" -> "http";
                        case "https" -> "https";
                        case "ssh" -> "ssh";
                        default -> null;
                    };
            if (transport == null) {
                return "unsupported-transport";
            }
            String rest = input.substring(sep + 3);
            int slash = rest.indexOf('/');
            authority = slash < 0 ? rest : rest.substring(0, slash);
            rawPath = slash < 0 ? "" : rest.substring(slash);
        } else {
            if (input.startsWith("/")
                    || input.startsWith(".")
                    || input.startsWith("~")
                    || input.contains("::") && !input.contains("[")) {
                return "unsupported-transport";
            }
            boolean bracketed = false;
            int boundary = -1;
            for (int i = 0; i < input.length(); i++) {
                char ch = input.charAt(i);
                if (ch == '[') {
                    bracketed = true;
                } else if (ch == ']') {
                    bracketed = false;
                } else if (ch == ':' && !bracketed) {
                    boundary = i;
                    break;
                }
            }
            if (boundary < 0) {
                return "unsupported-transport";
            }
            authority = input.substring(0, boundary);
            String rest = input.substring(boundary);
            if (authority.contains("/") || authority.length() == 1 && rest.startsWith(":/")) {
                return "unsupported-transport";
            }
            transport = "scp";
            rawPath = rest.substring(1);
        }
        if (authority.isEmpty() || authority.chars()
                .filter(ch -> ch == '@')
                .count()
                > 1
                || authority.endsWith(":")) {
            return "invalid-remote";
        }
        boolean ssh = transport.equals("ssh") || transport.equals("scp");
        String userinfo = authority.contains("@") ? authority.substring(0, authority.indexOf('@')) : null;
        String hostPort = authority.contains("@") ? authority.substring(authority.indexOf('@') + 1) : authority;
        String host;
        Integer port = null;
        if (hostPort.startsWith("[")) {
            int close = hostPort.indexOf(']');
            if (close < 0) {
                return "invalid-remote";
            }
            host = hostPort.substring(0, close + 1);
            String after = hostPort.substring(close + 1);
            if (after.startsWith(":")) {
                try {
                    port = Integer.parseInt(after.substring(1));
                } catch (NumberFormatException e) {
                    return "invalid-remote";
                }
            } else if (!after.isEmpty()) {
                return "invalid-remote";
            }
        } else {
            int colon = hostPort.lastIndexOf(':');
            if (colon >= 0) {
                try {
                    port = Integer.parseInt(hostPort.substring(colon + 1));
                } catch (NumberFormatException e) {
                    return "invalid-remote";
                }
                host = hostPort.substring(0, colon);
            } else {
                host = hostPort;
            }
        }
        if (host.isEmpty()
                || port != null && (port < 0 || port > 65535)
                || !host.startsWith("[") && !host.chars().allMatch(ch ->
                        Character.isLetterOrDigit(ch)
                                || ch == '.'
                                || ch == '-'
                                || ch == '_')) {
            return "invalid-remote";
        }
        String password = userinfo != null && userinfo.contains(":")
                ? userinfo.substring(userinfo.indexOf(':') + 1)
                : null;
        String username = userinfo == null
                ? ""
                : userinfo.contains(":") ? userinfo.substring(0, userinfo.indexOf(':')) : userinfo;
        if (ssh && password != null
                || root && !ssh && authority.contains("@")) {
            return "invalid-remote";
        }
        String user = null;
        if (ssh && !username.isEmpty()) {
            if (!safeSegment(username)) {
                return "invalid-remote";
            }
            user = username;
        }
        if (ssh && authority.contains("@") && user == null) {
            return "invalid-remote";
        }
        int effective = port != null ? port : switch (transport) {
                    case "http" -> 80;
                    case "https" -> 443;
                    default -> 22;
                };
        if (effective == 0 || transport.equals("scp") && port != null) {
            return "invalid-remote";
        }
        boolean absolute = !transport.equals("scp") || rawPath.startsWith("/");
        String path = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
        while (path.endsWith("/")) {
            path = path.substring(0, path.length() - 1);
        }
        if (rawPath.contains("//")
                || !path.isEmpty() && !Arrays.stream(path.split("/", -1)).allMatch(RepositoryContextService::safeSegment)
                || !root && path.isEmpty()) {
            return "invalid-remote";
        }
        return new Endpoint(ssh ? "ssh-" + transport : transport, host.toLowerCase(Locale.ROOT),
                effective, user, absolute, path);
    }

    /**
     * {@code CanonicalRemoteResolver} over github.com (with its aliases) and
     * the configured GitLab instance.
     */
    static final class RemoteResolver {
        record Mapping(String provider, String root, Endpoint endpoint) {}

        final List<Mapping> mappings = new ArrayList<>();

        RemoteResolver(String gitlabInstance) {
            add("github", "https://github.com", "https://github.com");
            for (String e : List.of("https://www.github.com/", "http://github.com/", "http://www.github.com/",
                    "ssh://git@github.com/", "git@github.com:", "ssh://git@ssh.github.com:443/")) {
                add("github", "https://github.com", e);
            }
            if (gitlabInstance != null) {
                add("gitlab", gitlabInstance, gitlabInstance);
            }
        }

        private void add(String provider, String root, String transport) {
            if (parseTransport(transport, true) instanceof Endpoint e) {
                mappings.add(new Mapping(provider, root, e));
            }
        }

        /** A target map, or the unresolved reason. */
        Object resolve(String url) {
            Object parsed = parseTransport(url, false);
            if (!(parsed instanceof Endpoint endpoint)) {
                return parsed;
            }
            var candidates = new ArrayList<Map<String, Object>>();
            boolean invalid = false;
            for (var m : mappings) {
                String rel = endpoint.relativeTo(m.endpoint());
                if (rel == null) {
                    continue;
                }
                String project = projectPath(rel, m.provider());
                if (project == null) {
                    invalid = true;
                    continue;
                }
                var t = new LinkedHashMap<String, Object>();
                t.put("provider", m.provider());
                t.put("instanceBaseUrl", m.root());
                t.put("projectPath", project);
                if (!candidates.contains(t)) {
                    candidates.add(t);
                }
            }
            if (candidates.isEmpty()) {
                return invalid ? "invalid-remote" : "unknown-instance";
            }
            if (candidates.size() == 1 && !invalid) {
                return candidates.getFirst();
            }
            return "ambiguous-mapping";
        }
    }

    /**
     * {@code project_path}: drop a {@code .git} suffix; GitHub is case-folded
     * owner/name.
     */
    static String projectPath(String path, String provider) {
        var parts = new ArrayList<>(List.of(path.split("/", -1)));
        String name = parts.getLast();
        if (name.length() >= 4) {
            String suffix = name.substring(name.length() - 4);
            if (provider.equals("github") ? suffix.equalsIgnoreCase(".git") : suffix.equals(".git")) {
                parts.set(parts.size() - 1, name.substring(0, name.length() - 4));
            }
        }
        if (parts.size() < 2 || !parts.stream().allMatch(RepositoryContextService::safeSegment)) {
            return null;
        }
        if (provider.equals("github")) {
            return parts.size() == 2 ? parts.get(0).toLowerCase(Locale.ROOT) + "/" + parts.get(1).toLowerCase(Locale.ROOT) : null;
        }
        return String.join("/", parts);
    }
}
