package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitLabAuth.Host;
import dev.intentapp.intentd.service.GitLabAuth.Outcome;
import dev.intentapp.intentd.store.Store;

/**
 * Native review for GitLab merge requests (PROTOCOL change-tracking "Native
 * review preparation and receipts" and "Commit companion preparation";
 * intentd {@code repository_admission/native_review.rs}): the qualified
 * branch of {@code accept-changes.prepare} / {@code .execute} (requests that
 * carry {@code review}), {@code accept-changes.reconcile} / {@code .release},
 * and the original socket's private {@code accept-changes.retired} feed.
 *
 * <p>A preparation observes the explicit root, its saved (or explicit)
 * GitLab target, the source branch, the push destinations and the confirmed
 * project, and retains one operation on its socket for 300 s. One execute
 * frame claims the immutable command and runs its stages (commit, HTTPS push
 * to every original destination with the native credential, same-project
 * merge request create or reuse); the receipt keeps each completed primitive.
 * A marked commit ({@code review.companion}) may, after its normal completion
 * and reply, admit one {@code afterCommit} create preparation on the same
 * socket.
 *
 * <p>Port differences: stages run on one worker thread per execute and the
 * comparison guards are the observed Git and selection facts, not intentd's
 * lifecycle fences; the GitLab connection scope is derived as for the child
 * git policy ({@code connectionGeneration} 1).
 */
final class NativeReview {
    static final int RECORDS = 32;
    static final int GLOBAL_RECORDS = 256;
    static final int WORKERS = 2;
    static final int GLOBAL_WORKERS = 8;
    static final int OBSERVATIONS = 64;
    static final int COMMAND_BYTES = 65_536;
    static final long LEASE_MS = 300_000;
    static final long RECEIPT_MS = 600_000;
    static final long EXECUTE_WAIT_MS = 360_000;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .followRedirects(Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(10))
            .build();

    private final Store store;
    private final GitLabAuth gitlab;
    private final RepositoryContextService context;
    private final AcceptChanges accept;
    private final String daemonId = UUID.randomUUID().toString();
    private final Map<Connection, Feed> feeds = new ConcurrentHashMap<>();
    private final AtomicInteger records = new AtomicInteger();
    private final AtomicInteger workers = new AtomicInteger();
    private final Map<String, ReentrantLock> createLocks = new ConcurrentHashMap<>();

    NativeReview(Store store, GitLabAuth gitlab, RepositoryContextService context,
                 AcceptChanges accept) {
        this.store = store;
        this.gitlab = gitlab;
        this.context = context;
        this.accept = accept;
    }

    static RpcException unavailable() {
        return RpcException.forbidden("Repository review unavailable");
    }

    static RpcException invalid() {
        return RpcException.invalidParams("invalid params: Unsupported or changed native review parameters");
    }

    static RpcException malformed() {
        return RpcException.invalidParams("Invalid native review parameters");
    }

    void register(Router router) {
        router.register("accept-changes.reconcile", (p, c) -> reconcile(p, c));
        router.register("accept-changes.release", (p, c) -> release(p, c));
    }

    // ---- strict decoding (intent-core repository_request.rs) ----------------------------------------

    /** A decoded preparation (presence matters only for the companion forms). */
    record Prepare(
            String workspaceId,
            String action,
            List<String> files,
            boolean filesPresent,
            boolean stageUnstaged,
            boolean pushAfterCommit,
            boolean createAfterPush,
            boolean optionsPresent,
            Map<String, Object> root,
            String choice,
            Map<String, Object> target,
            String afterOperation,
            String afterCapture,
            String targetBranch,
            boolean targetBranchPresent,
            String pushRemote,
            boolean pushRemotePresent,
            boolean companion) {
        /** The serialized command (its canonical form; bounded to 64 KiB). */
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", workspaceId);
            m.put("action", action);
            if (files != null) {
                m.put("files", files);
            }
            boolean marked = companion || "afterCommit".equals(choice);
            if (!marked) {
                var o = new LinkedHashMap<String, Object>();
                o.put("stageUnstaged", stageUnstaged);
                o.put("pushAfterCommit", pushAfterCommit);
                o.put("createPRAfterPush", createAfterPush);
                m.put("options", o);
            }
            var r = new LinkedHashMap<String, Object>();
            r.put("root", root);
            var ch = new LinkedHashMap<String, Object>();
            ch.put("kind", choice);
            if (target != null) {
                ch.put("target", target);
            }
            if (afterOperation != null) {
                ch.put("operationId", afterOperation);
                ch.put("captureId", afterCapture);
            }
            r.put("choice", ch);
            if (targetBranch != null) {
                r.put("targetBranch", targetBranch);
            }
            if (pushRemote != null) {
                r.put("pushRemote", pushRemote);
            }
            if (companion) {
                r.put("companion", Map.of("kind", "create-pr"));
            }
            m.put("review", r);
            return m;
        }

        /** The inherited child of a companion: create-pr, no companion. */
        Prepare child() {
            return new Prepare(
                    workspaceId,
                    "create-pr",
                    files,
                    filesPresent,
                    stageUnstaged,
                    pushAfterCommit,
                    createAfterPush,
                    optionsPresent,
                    root,
                    choice,
                    target,
                    null,
                    null,
                    targetBranch,
                    targetBranchPresent,
                    pushRemote,
                    pushRemotePresent,
                    false);
        }
    }

    record Execute(
            String workspaceId,
            String action,
            String operationId,
            Map<String, Object> root,
            String commitMessage,
            String prTitle,
            String prBody) {
        Map<String, Object> wire() {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", workspaceId);
            m.put("action", action);
            m.put("review", Map.of("operationId", operationId, "root", root));
            if (commitMessage != null) {
                m.put("commitMessage", commitMessage);
            }
            if (prTitle != null) {
                m.put("prTitle", prTitle);
            }
            if (prBody != null) {
                m.put("prBody", prBody);
            }
            return m;
        }
    }

    record Bound(String workspaceId, String operationId, Map<String, Object> root) {}

    private static Map<?, ?> object(Object raw, Set<String> allowed) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw malformed();
        }
        for (Object k : m.keySet()) {
            if (!allowed.contains(k)) {
                throw malformed();
            }
        }
        return m;
    }

    private static String string(Map<?, ?> m, String key) {
        if (!(m.get(key) instanceof String s)) {
            throw malformed();
        }
        return s;
    }

    /** An optional string: absent or null is null. */
    private static String optString(Map<?, ?> m, String key) {
        Object v = m.get(key);
        if (v == null) {
            return null;
        }
        if (!(v instanceof String s)) {
            throw malformed();
        }
        return s;
    }

    private static String action(Object raw) {
        if (raw instanceof String s && List.of("commit", "push", "create-pr").contains(s)) {
            return s;
        }
        throw malformed();
    }

    /** {@code native_review_root}: primary or registered, strictly. */
    static Map<String, Object> root(Object raw) {
        if (!(raw instanceof Map<?, ?> m) || !(m.get("kind") instanceof String kind)) {
            throw malformed();
        }
        var out = new LinkedHashMap<String, Object>();
        switch (kind) {
            case "primary" -> {
                object(m, Set.of("kind", "workspaceId"));
                out.put("workspaceId", string(m, "workspaceId"));
                out.put("kind", "primary");
            }
            case "registered" -> {
                object(m, Set.of("kind", "workspaceId", "gitRootId"));
                out.put("workspaceId", string(m, "workspaceId"));
                out.put("kind", "registered");
                out.put("gitRootId", string(m, "gitRootId"));
            }
            default -> throw malformed();
        }
        return out;
    }

    /** {@code native_review_target}: a provider target. */
    static Map<String, Object> target(Object raw) {
        var m = object(raw, Set.of("provider", "instanceBaseUrl", "projectPath"));
        String provider = string(m, "provider");
        if (!provider.equals("github") && !provider.equals("gitlab")) {
            throw malformed();
        }
        String instance = string(m, "instanceBaseUrl");
        String path = string(m, "projectPath");
        if (instance.isEmpty()
                || path.isEmpty()
                || !instance.startsWith("https://")
                || instance.endsWith("/")
                || path.startsWith("/")
                || path.endsWith("/")
                || !path.contains("/")) {
            throw malformed();
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("provider", provider);
        out.put("instanceBaseUrl", instance);
        out.put("projectPath", path);
        return out;
    }

    private static boolean canonicalUuid(String id) {
        if (id.length() != 36 || !id.equals(id.toLowerCase())) {
            return false;
        }
        try {
            return UUID.fromString(id)
                       .toString()
                       .equals(id);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    static Prepare decodePrepare(Map<String, Object> raw) {
        var m = object(raw, Set.of("workspaceId", "action", "files", "options", "review"));
        String ws = string(m, "workspaceId");
        String action = action(m.get("action"));
        boolean filesPresent = m.containsKey("files");
        List<String> files = null;
        if (m.get("files") != null) {
            if (!(m.get("files") instanceof List<?> l)) {
                throw malformed();
            }
            files = new ArrayList<>();
            for (Object f : l) {
                if (!(f instanceof String s)) {
                    throw malformed();
                }
                files.add(s);
            }
        }
        boolean optionsPresent = m.containsKey("options");
        boolean stageUnstaged = false;
        boolean push = false;
        boolean create = false;
        if (optionsPresent) {
            var o = object(m.get("options"), Set.of("stageUnstaged", "pushAfterCommit", "createPRAfterPush"));
            for (Object k : o.keySet()) {
                if (!(o.get(k) instanceof Boolean)) {
                    throw malformed();
                }
            }
            stageUnstaged = Boolean.TRUE.equals(o.get("stageUnstaged"));
            push = Boolean.TRUE.equals(o.get("pushAfterCommit"));
            create = Boolean.TRUE.equals(o.get("createPRAfterPush"));
        }
        var r = object(m.get("review"), Set.of("root", "choice", "targetBranch", "pushRemote", "companion"));
        var root = root(r.get("root"));
        if (!(r.get("choice") instanceof Map<?, ?> choice) || !(choice.get("kind") instanceof String kind)) {
            throw malformed();
        }
        Map<String, Object> target = null;
        String afterOp = null;
        String afterCapture = null;
        switch (kind) {
            case "saved" -> object(choice, Set.of("kind"));
            case "explicitTarget" -> {
                object(choice, Set.of("kind", "target"));
                target = target(choice.get("target"));
            }
            case "afterCommit" -> {
                object(choice, Set.of("kind", "operationId", "captureId"));
                afterOp = string(choice, "operationId");
                afterCapture = string(choice, "captureId");
            }
            default -> throw malformed();
        }
        boolean branchPresent = r.containsKey("targetBranch");
        String targetBranch = optString(r, "targetBranch");
        boolean remotePresent = r.containsKey("pushRemote");
        String pushRemote = optString(r, "pushRemote");
        boolean companion = r.containsKey("companion");
        if (companion) {
            var c = object(r.get("companion"), Set.of("kind"));
            if (!"create-pr".equals(c.get("kind"))) {
                throw malformed();
            }
        }
        boolean child = kind.equals("afterCommit");
        if (child) {
            if (!action.equals("create-pr")
                    || filesPresent
                    || optionsPresent
                    || branchPresent
                    || remotePresent
                    || companion
                    || !canonicalUuid(afterOp)
                    || !canonicalUuid(afterCapture)) {
                throw malformed();
            }
        } else if (companion
                && (!action.equals("commit")
                        || filesPresent
                        || optionsPresent
                        || remotePresent
                        || targetBranch == null
                        || targetBranch.isEmpty())) {
            throw malformed();
        }
        return new Prepare(
                ws,
                action,
                files,
                filesPresent,
                stageUnstaged,
                push,
                create,
                optionsPresent,
                root,
                kind,
                target,
                afterOp,
                afterCapture,
                targetBranch,
                branchPresent,
                pushRemote,
                remotePresent,
                companion);
    }

    static Execute decodeExecute(Map<String, Object> raw) {
        var m = object(raw, Set.of("workspaceId", "action", "review", "commitMessage", "prTitle", "prBody"));
        String ws = string(m, "workspaceId");
        String action = action(m.get("action"));
        var r = object(m.get("review"), Set.of("operationId", "root"));
        return new Execute(
                ws,
                action,
                string(r, "operationId"),
                root(r.get("root")),
                optString(m, "commitMessage"),
                optString(m, "prTitle"),
                optString(m, "prBody"));
    }

    static Bound decodeBound(Map<String, Object> raw) {
        var m = object(raw, Set.of("workspaceId", "operationId", "root"));
        return new Bound(string(m, "workspaceId"), string(m, "operationId"), root(m.get("root")));
    }

    /** {@code stages}: the plan of a preparation, or the invalid refusal. */
    static List<String> stages(Prepare q) {
        if (q.companion()
                && (!q.action().equals("commit")
                        || q.files() != null
                        || q.stageUnstaged()
                        || q.pushAfterCommit()
                        || q.createAfterPush()
                        || q.pushRemote() != null
                        || q.targetBranch() == null
                        || q.targetBranch().isEmpty()
                        || q.choice().equals("afterCommit"))) {
            throw invalid();
        }
        if (q.choice().equals("afterCommit")
                && (!q.action().equals("create-pr")
                        || q.files() != null
                        || q.stageUnstaged()
                        || q.pushAfterCommit()
                        || q.createAfterPush()
                        || q.targetBranch() != null
                        || q.pushRemote() != null)) {
            throw invalid();
        }
        var plan = new ArrayList<String>();
        plan.add(q.action());
        if (q.pushAfterCommit()) {
            if (!q.action().equals("commit")) {
                throw invalid();
            }
            plan.add("push");
        }
        if (q.createAfterPush()) {
            if (!q.action().equals("commit")) {
                throw invalid();
            }
            plan.add("create-pr");
        }
        if (!q.action().equals("commit") && (q.stageUnstaged() || q.files() != null)) {
            throw invalid();
        }
        if (bytes(q.wire()) > COMMAND_BYTES) {
            throw invalid();
        }
        return plan;
    }

    private static int bytes(Object value) {
        return Json.write(value).getBytes(StandardCharsets.UTF_8).length;
    }

    // ---- per-socket feed and operations --------------------------------------------------------------

    /** The original socket's records and its private retirement feed. */
    final class Feed {
        final Connection connection;
        long sequence;
        boolean closed;
        final Map<String, Op> ops = new LinkedHashMap<>();
        int workers;

        Feed(Connection connection) {
            this.connection = connection;
        }

        /** {@code ConnectionState::notice}: one operation retired. */
        void notice(String id) {
            String seq;
            synchronized (this) {
                if (closed) {
                    return;
                }
                sequence++;
                seq = Long.toUnsignedString(sequence);
            }
            var params = new LinkedHashMap<String, Object>();
            params.put("operationIds", List.of(id));
            params.put("sequence", seq);
            params.put("allRetired", false);
            params.put("terminal", false);
            var frame = new LinkedHashMap<String, Object>();
            frame.put("jsonrpc", "2.0");
            frame.put("method", "accept-changes.retired");
            frame.put("params", params);
            try {
                connection.send(Json.write(frame));
            } catch (RuntimeException e) {
                // A lost feed closes with the socket.
            }
        }

        void close() {
            List<Op> all;
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
                all = new ArrayList<>(ops.values());
                ops.clear();
            }
            for (Op op : all) {
                op.writeRetired = true;
                op.disclosureRetired = true;
                if (op.companion != null) {
                    synchronized (op) {
                        op.companion.closed = true;
                    }
                }
                records.decrementAndGet();
            }
        }
    }

    private Feed feed(Connection c) {
        return feeds.computeIfAbsent(c,
                k -> {
                    var f = new Feed(k);
                    k.onClose(() -> {
                        f.close();
                        feeds.remove(k);
                    });
                    return f;
                });
    }

    /** The companion intent of a marked commit. */
    static final class Companion {
        String witnessSha;
        String witnessStaging;
        boolean normal;
        boolean delivered;
        boolean closed;
        String capture;
    }

    /** One retained native review operation. */
    final class Op {
        final String id;
        final Feed feed;
        final Prepare query;
        final Path path;
        final Map<String, Object> preparation;
        final List<String> plan;
        final List<String> files;
        final String contentFingerprint;
        final String stagingFingerprint;
        final List<String> observed;
        final Map<String, Object> selectionRow;
        final String accountId;
        final String sourceRef;
        final List<String> fetch;
        final List<String> push;
        final String remoteName;
        final long created = System.currentTimeMillis();
        final Companion companion;
        final Op parent;
        volatile boolean writeRetired;
        volatile boolean disclosureRetired;
        boolean noticed;
        Map<String, Object> command;
        boolean started;
        Long settledAt;
        final List<Map<String, Object>> receipts = new ArrayList<>();
        Map<String, Object> outcome = Map.of("status", "not-attempted");
        Map<String, Object> publication;
        int observations;

        Op(
                String id,
                Feed feed,
                Prepare query,
                Path path,
                Map<String, Object> preparation,
                List<String> plan,
                List<String> files,
                String contentFingerprint,
                String stagingFingerprint,
                List<String> observed,
                Map<String, Object> selectionRow,
                String accountId,
                String sourceRef,
                List<String> fetch,
                List<String> push,
                String remoteName,
                boolean companion,
                Op parent) {
            this.id = id;
            this.feed = feed;
            this.query = query;
            this.path = path;
            this.preparation = preparation;
            this.plan = plan;
            this.files = files;
            this.contentFingerprint = contentFingerprint;
            this.stagingFingerprint = stagingFingerprint;
            this.observed = observed;
            this.selectionRow = selectionRow;
            this.accountId = accountId;
            this.sourceRef = sourceRef;
            this.fetch = fetch;
            this.push = push;
            this.remoteName = remoteName;
            this.companion = companion ? new Companion() : null;
            this.parent = parent;
            var pub = new LinkedHashMap<String, Object>();
            pub.put("state", "unknown");
            pub.put("localHeadSha", preparation.get("localHeadSha"));
            pub.put("remoteSourceSha", null);
            this.publication = pub;
        }

        /** {@code retire_write}: future stage admission ends; one notice. */
        void retireWrite() {
            writeRetired = true;
            boolean send;
            synchronized (this) {
                send = !noticed;
                noticed = true;
            }
            if (send) {
                feed.notice(id);
            }
        }

        /** {@code retire}: the write and the companion intent end. */
        void retire() {
            if (companion != null) {
                synchronized (this) {
                    companion.closed = true;
                }
            }
            retireWrite();
        }

        boolean writeCurrent() {
            return !writeRetired && !feed.closed && System.currentTimeMillis() < created + LEASE_MS;
        }

        void budget() {
            synchronized (this) {
                if (observations >= OBSERVATIONS) {
                    throw unavailable();
                }
                observations++;
            }
        }

        synchronized Map<String, Object> state(boolean admin) {
            var v = new LinkedHashMap<String, Object>();
            v.put("operationId", id);
            v.put("root", query.root());
            v.put("state",
                    settledAt != null
                            ? "settled"
                            : command != null ? "pending" : "prepared");
            if (settledAt != null) {
                var e = new LinkedHashMap<String, Object>();
                e.put("requestId", id);
                e.put("preparation", project(preparation, admin));
                e.put("gitReceipts", new ArrayList<>(receipts));
                e.put("outcome", outcome);
                e.put("publication", publication);
                v.put("reviewExecution", e);
            }
            return v;
        }

        synchronized void receipt(Map<String, Object> r) {
            if (!receipts.contains(r)) {
                receipts.add(r);
            }
        }

        synchronized void settle() {
            if (settledAt == null) {
                settledAt = System.currentTimeMillis();
            }
            notifyAll();
        }
    }

    /**
     * {@code project}: the connection scope is disclosed to the administrator
     * only.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> project(Map<String, Object> preparation, boolean admin) {
        var v = new LinkedHashMap<>(preparation);
        if (!admin) {
            for (String k : List.of("source", "target")) {
                var t = new LinkedHashMap<>((Map<String, Object>) v.get(k));
                t.remove("connection");
                v.put(k, t);
            }
        }
        return v;
    }

    /** The host owner's own connections see the connection scope. */
    private static boolean admin(Connection c) {
        return c.principalId() == null;
    }

    private Op find(Connection c, String id, Map<String, Object> root) {
        var f = feeds.get(c);
        if (f == null) {
            return null;
        }
        synchronized (f) {
            Op op = f.ops.get(id);
            return op != null && op.query.root().equals(root)
                    ? op
                    : null;
        }
    }

    // ---- authority and provider facts ---------------------------------------------------------------

    /**
     * The workspace's authority generation: intentd's {@code workspace}
     * authority revision when kept, else the host membership generation.
     */
    private long authority(Map<String, Object> root) {
        String ws = (String) root.get("workspaceId");
        var r = store.tx(db -> store.rows(db, "SELECT (SELECT revision FROM repository_authority_revision WHERE kind = 'workspace' AND subject_id = w.id AND member_id = '') AS r, " + "(SELECT authorization_generation FROM host_membership_state WHERE id = 1) AS g FROM workspace w WHERE w.id = ?",
                ws));
        if (r.isEmpty()) {
            throw unavailable();
        }
        if (r.getFirst().get("r") instanceof Long rev) {
            return rev;
        }
        return r.getFirst().get("g") instanceof Long g ? g : 0L;
    }

    private Map<String, Object> selectionRow(Map<String, Object> root) {
        String ws = (String) root.get("workspaceId");
        String gitRoot = (String) root.get("gitRootId");
        var row = store.tx(db -> RepositorySelectionService.stateRow(store, db, ws, gitRoot));
        if (row == null || !Long.valueOf(1).equals(row.get("root_present"))) {
            throw unavailable();
        }
        return row;
    }

    /**
     * {instance, account id, token, host} of the connected GitLab instance,
     * else unavailable.
     */
    private Object[] provider() {
        try {
            String instance = gitlab.checkoutInstance();
            Host host = gitlab.resolve(null, null);
            var probe = gitlab.probe(host);
            if (probe.outcome() != Outcome.CONFIGURED || probe.user() == null) {
                throw unavailable();
            }
            String token = gitlab.proofToken(host);
            return new Object[] {instance, Long.toUnsignedString(probe.user().id()), token, host};
        } catch (RpcException e) {
            throw unavailable();
        } catch (RuntimeException e) {
            throw unavailable();
        }
    }

    // ---- Git observations -----------------------------------------------------------------------------

    /** {@code content_fingerprint}: the named worktree files' bytes. */
    static String contentFingerprint(Path path, List<String> files) {
        MessageDigest hash = sha256();
        long total = 0;
        for (String file : files) {
            Path rel = Path.of(file);
            if (file.isEmpty() || rel.isAbsolute()) {
                throw invalid();
            }
            for (Path part : rel) {
                String s = part.toString();
                if (s.equals("..") || s.equals(".") || s.isEmpty()) {
                    throw invalid();
                }
            }
            byte[] name = file.getBytes(StandardCharsets.UTF_8);
            hash.update(longBytes(name.length));
            hash.update(name);
            Path p = path.resolve(file);
            if (!Files.exists(p, LinkOption.NOFOLLOW_LINKS)) {
                hash.update((byte) 0);
                continue;
            }
            try {
                if (!Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) || Files.size(p) > 64L * 1024 * 1024) {
                    throw invalid();
                }
                byte[] bytes = Files.readAllBytes(p);
                total += bytes.length;
                if (total > 64L * 1024 * 1024) {
                    throw invalid();
                }
                hash.update((byte) 1);
                hash.update(bytes);
            } catch (IOException e) {
                throw unavailable();
            }
        }
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(hash.digest());
    }

    /** {@code fingerprint}: the index entries (mode, object, stage and path). */
    static String stagingFingerprint(Path path) {
        var r = RepositoryContextService.git(path, "ls-files", "--stage", "--debug", "-z");
        if (r.code() != 0) {
            throw unavailable();
        }
        MessageDigest hash = sha256();
        hash.update(r.out().getBytes(StandardCharsets.UTF_8));
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(hash.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] longBytes(long v) {
        byte[] out = new byte[8];
        for (int i = 0; i < 8; i++) {
            out[i] = (byte) (v >>> (8 * i));
        }
        return out;
    }

    /**
     * {@code build_native_prepare_value}: the display shape with empty
     * suggestions.
     */
    static Map<String, Object> display(Path path, Prepare q) {
        boolean stagedOnly = q.action().equals("commit")
                && !q.stageUnstaged()
                && (q.files() == null || q.files().isEmpty());
        boolean head = RepositoryContextService.git(path, "rev-parse", "--verify", "--quiet", "HEAD").code() == 0;
        String base = head ? "HEAD" : "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
        var files = new ArrayList<Object>();
        long additions = 0;
        long deletions = 0;
        for (boolean staged : new boolean[] {true, false}) {
            var r = staged ? RepositoryContextService.git(path, "diff", "--cached", "--numstat", "-z", "--no-renames",
                    base)
                    : RepositoryContextService.git(path, "diff", "--numstat", "-z", "--no-renames");
            if (r.code() != 0) {
                throw unavailable();
            }
            // The workdir side lists untracked files too, with their lines as additions (libgit2's
            // include_untracked + show_untracked_content), in path order.
            var rows = new TreeMap<String, long[]>();
            for (String entry : r.out().split("\0")) {
                if (entry.isEmpty()) {
                    continue;
                }
                String[] parts = entry.split("\t", 3);
                if (parts.length < 3) {
                    continue;
                }
                rows.put(
                        parts[2],
                        new long[] {parts[0].equals("-") ? 0 : Long.parseLong(parts[0]),
                                parts[1].equals("-") ? 0 : Long.parseLong(parts[1])});
            }
            if (!staged) {
                var others = RepositoryContextService.git(path, "ls-files", "--others", "--exclude-standard", "-z");
                if (others.code() != 0) {
                    throw unavailable();
                }
                for (String file : others.out().split("\0")) {
                    if (!file.isEmpty()) {
                        rows.put(file, new long[] {untrackedLines(path.resolve(file)), 0});
                    }
                }
            }
            if (stagedOnly && !staged) {
                continue;
            }
            for (var row : rows.entrySet()) {
                String file = row.getKey();
                if (q.files() != null && !q.files().isEmpty() && !q.files().contains(file)) {
                    continue;
                }
                long a = row.getValue()[0];
                long d = row.getValue()[1];
                additions += a;
                deletions += d;
                var f = new LinkedHashMap<String, Object>();
                f.put("path", file);
                f.put("staged", staged);
                f.put("additions", a);
                f.put("deletions", d);
                files.add(f);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("valid", true);
        out.put("warnings", new ArrayList<>());
        out.put("errors", new ArrayList<>());
        out.put("files", files);
        out.put("filesCount", (long) files.size());
        out.put("additions", additions);
        out.put("deletions", deletions);
        out.put("suggestedCommitMessage", "");
        out.put("suggestedPRTitle", "");
        out.put("suggestedPRBody", "");
        return out;
    }

    /** The lines of an untracked text file (a binary file counts none). */
    static long untrackedLines(Path file) {
        try {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                return 0;
            }
            byte[] b = Files.readAllBytes(file);
            long lines = 0;
            for (byte x : b) {
                if (x == 0) {
                    return 0;
                }
                if (x == '\n') {
                    lines++;
                }
            }
            return b.length > 0 && b[b.length - 1] != '\n'
                    ? lines + 1
                    : lines;
        } catch (IOException e) {
            return 0;
        }
    }

    static boolean validBranch(Path path, String branch) {
        return !branch.isEmpty() && RepositoryContextService.git(path, "check-ref-format", "refs/heads/" + branch).code() == 0;
    }

    /**
     * {@code https} of native_push.rs: an HTTPS URL without userinfo, query or
     * fragment.
     */
    static boolean https(String v) {
        if (!v.startsWith("https://")) {
            return false;
        }
        String rest = v.substring("https://".length());
        int slash = rest.indexOf('/');
        if (slash <= 0 || slash == rest.length() - 1) {
            return false;
        }
        return v.chars().noneMatch(ch ->
                Character.isISOControl(ch)
                        || Character.isWhitespace(ch)
                        || ch == '@'
                        || ch == '?'
                        || ch == '#'
                        || ch == '\\');
    }

    /** {@code PreparedNativePush::prepare} / {@code check}. */
    static boolean pushReady(Path path, String remote, String reference,
            String sha, List<String> fetch, List<String> push) {
        if (!reference.startsWith("refs/heads/")
                || RepositoryContextService.git(path, "check-ref-format", reference).code() != 0
                || sha == null
                || !sha.matches("[0-9a-f]{40}([0-9a-f]{24})?")
                || push.isEmpty()
                || push.size() > 16
                || fetch.size() > 16
                || !push.stream().allMatch(NativeReview::https)
                || !fetch.stream().allMatch(NativeReview::https)) {
            return false;
        }
        if (!reference.equals(RepositoryContextService.line(path, true, "symbolic-ref", "--quiet", "HEAD")) || !sha.equals(RepositoryContextService.line(path, true, "rev-parse", "--verify", "--quiet", reference))) {
            return false;
        }
        try {
            GitLabCheckout.rejectTransportOverrides(path);
        } catch (RpcException e) {
            return false;
        }
        var urls = new ArrayList<String>();
        for (String v : RepositoryContextService.run(path, true, "config", "--null", "--get-all",
                "remote." + remote + ".url")
                .split("\0")) {
            if (!v.isEmpty()) {
                urls.add(v);
            }
        }
        var pushUrls = new ArrayList<String>();
        for (String v : RepositoryContextService.run(path, true, "config", "--null", "--get-all",
                "remote." + remote + ".pushurl")
                .split("\0")) {
            if (!v.isEmpty()) {
                pushUrls.add(v);
            }
        }
        if (pushUrls.isEmpty()) {
            pushUrls.addAll(urls);
        }
        return urls.equals(fetch) && pushUrls.equals(push);
    }

    // ---- GitLab API ------------------------------------------------------------------------------------

    record Resp(int status, Object body) {}

    static final class ProviderFailure extends RuntimeException {
        final boolean uncertain;

        ProviderFailure(String message, boolean uncertain) {
            super(message, null, false, false);
            this.uncertain = uncertain;
        }
    }

    private static Resp api(Host host, String token, String method,
                            String route, Object body) {
        var b = HttpRequest.newBuilder(URI.create(host.apiBase() + "/" + route))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + token)
                .header("Accept", "application/json")
                .header("User-Agent", "intentd");
        if (body != null) {
            b.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(body)));
        } else {
            b.method(method, BodyPublishers.noBody());
        }
        try {
            var resp = CLIENT.send(b.build(), BodyHandlers.ofByteArray());
            Object parsed = null;
            if (resp.body().length > 0) {
                try {
                    parsed = Json.parse(new String(resp.body(), StandardCharsets.UTF_8));
                } catch (RuntimeException e) {
                    parsed = null;
                }
            }
            return new Resp(resp.statusCode(), parsed);
        } catch (IOException | IllegalArgumentException e) {
            return new Resp(-1, null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Resp(-1, null);
        }
    }

    static String encode(String v) {
        return URLEncoder.encode(v, StandardCharsets.UTF_8).replace("+", "%20");
    }

    /** {@code confirmed_project_identity}: {id, path_with_namespace}. */
    private static Object[] project(Host host, String token, String projectPath) {
        var r = api(host, token, "GET", "projects/" + encode(projectPath), null);
        if (r.status() != 200
                || !(r.body() instanceof Map<?, ?> m)
                || !(m.get("id") instanceof Long id)
                || !(m.get("path_with_namespace") instanceof String path)) {
            throw new ProviderFailure("GitLab project identity is unconfirmed or changed", false);
        }
        return new Object[] {id, path};
    }

    /** The remote branch's commit SHA, null when the branch is absent. */
    private static String remoteBranch(Host host, String token, long projectId,
            String branch) {
        var r = api(host, token, "GET", "projects/" + projectId + "/repository/branches/" + encode(branch), null);
        if (r.status() == 404) {
            return null;
        }
        if (r.status() != 200
                || !(r.body() instanceof Map<?, ?> m)
                || !branch.equals(m.get("name"))
                || !(m.get("commit") instanceof Map<?, ?> commit)
                || !(commit.get("id") instanceof String sha)
                || sha.isEmpty()) {
            throw new ProviderFailure("GitLab remote branch is not confirmed", false);
        }
        return sha;
    }

    /** {@code details}: a merge request as the receipt's observed review. */
    static Map<String, Object> review(Map<String, Object> repository, String instance,
            Map<?, ?> v, String path) {
        if (!(v.get("iid") instanceof Long iid) || !(v.get("web_url") instanceof String url) || !(v.get("title") instanceof String title)) {
            throw new ProviderFailure("GitLab review metadata is incomplete", true);
        }
        var resource = new LinkedHashMap<String, Object>();
        resource.put("repository", repository);
        resource.put("kind", "merge-request");
        resource.put("number", iid);
        var out = new LinkedHashMap<String, Object>();
        out.put("resource", resource);
        out.put("url", url);
        out.put("title", title);
        out.put("body", v.get("description") instanceof String d ? d : null);
        out.put("state", switch (String.valueOf(v.get("state"))) {
            case "opened" -> "open";
            case "locked" -> "locked";
            case "closed" -> "closed";
            case "merged" -> "merged";
            default -> null;
        });
        out.put("draft", v.get("draft") instanceof Boolean d ? d : null);
        var source = branchIdentity(instance, v.get("source_project_id"), path, v.get("source_branch"));
        var target = branchIdentity(instance, v.get("target_project_id"), path, v.get("target_branch"));
        out.put("sourceBranch", source == null ? null : source.get("branch"));
        out.put("targetBranch", target == null ? null : target.get("branch"));
        out.put("source", source);
        out.put("target", target);
        String author = ResourceRead.author(v);
        out.put("author",
                author == null || author.isEmpty()
                        ? null
                        : author);
        String status = v.get("detailed_merge_status") instanceof String s
                ? s
                : v.get("merge_status") instanceof String s2 ? s2 : null;
        out.put("mergeable", status == null ? null : ResourceRead.mergeable(status));
        out.put("mergeableState", status == null ? null : ResourceRead.normalizedStatus(status));
        out.put("headSha", v.get("sha") instanceof String sha ? sha : null);
        out.put("createdAt", v.get("created_at") instanceof String c ? c : null);
        out.put("updatedAt", v.get("updated_at") instanceof String u ? u : null);
        return out;
    }

    private static Map<String, Object> branchIdentity(String instance, Object projectId, String path,
            Object branch) {
        if (!(projectId instanceof Long id) || !(branch instanceof String b) || b.isEmpty()) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("provider", "gitlab");
        m.put("instanceBaseUrl", instance);
        m.put("projectId", Long.toString(id));
        m.put("projectPath", path);
        m.put("branch", b);
        return m;
    }

    /**
     * {@code create_same_project}: reuse the one matching open merge request
     * of the branch pair, else POST once.
     */
    private Object[] createSameProject(
            Host host,
            String token,
            String instance,
            Map<String, Object> repository,
            long projectId,
            String projectPath,
            String source,
            String target,
            String title,
            String body) {
        Object[] confirmed = project(host, token, projectPath);
        if ((Long) confirmed[0] != projectId || !projectPath.equals(confirmed[1])) {
            throw new ProviderFailure("GitLab submitted project no longer matches", false);
        }
        Map<String, Object> matched = null;
        for (int page = 1; page <= 20; page++) {
            var r = api(host, token, "GET", "projects/"
                    + projectId
                    + "/merge_requests?state=opened&scope=all&source_branch="
                    + encode(source)
                    + "&target_branch="
                    + encode(target)
                    + "&per_page=100&page="
                    + page,
                    null);
            if (r.status() != 200 || !(r.body() instanceof List<?> items)) {
                throw new ProviderFailure("GitLab candidates are unavailable", false);
            }
            for (Object item : items) {
                if (!(item instanceof Map<?, ?> v)) {
                    throw new ProviderFailure("GitLab candidate is malformed", false);
                }
                var details = review(repository, instance, v, null);
                String state = (String) details.get("state");
                if ("closed".equals(state) || "merged".equals(state)) {
                    continue;
                }
                if (!"open".equals(state)
                        || details.get("draft") == null
                        || details.get("source") == null
                        || details.get("target") == null) {
                    throw new ProviderFailure("GitLab candidate has unconfirmed or locked review metadata", false);
                }
                @SuppressWarnings("unchecked")
                var s = (Map<String, Object>) details.get("source");
                @SuppressWarnings("unchecked")
                var t = (Map<String, Object>) details.get("target");
                if (!source.equals(s.get("branch")) || !target.equals(t.get("branch"))) {
                    continue;
                }
                if (Long.toString(projectId).equals(s.get("projectId")) && Long.toString(projectId).equals(t.get("projectId"))) {
                    if (matched != null) {
                        throw new ProviderFailure("GitLab returned multiple matching open reviews", false);
                    }
                    matched = details;
                }
            }
            if (items.size() < 100) {
                break;
            }
        }
        if (matched != null) {
            return new Object[] {"reused", matched};
        }
        for (String b : List.of(source, target)) {
            if (remoteBranch(host, token, projectId, b) == null) {
                throw new ProviderFailure("GitLab remote branch is not confirmed", false);
            }
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("title", title);
        payload.put("description", body);
        payload.put("source_branch", source);
        payload.put("target_branch", target);
        var r = api(host, token, "POST", "projects/" + projectId + "/merge_requests", payload);
        if (r.status() == -1
                || r.status() >= 500
                || r.status() == 409 && r.body() == null) {
            throw new ProviderFailure("GitLab write completion is uncertain", true);
        }
        if (r.status() != 201 && r.status() != 200) {
            throw new ProviderFailure("GitLab refused the review", false);
        }
        if (!(r.body() instanceof Map<?, ?> v)) {
            throw new ProviderFailure("GitLab write completion is uncertain", true);
        }
        Map<String, Object> details;
        try {
            details = review(repository, instance, v, projectPath);
        } catch (ProviderFailure e) {
            throw new ProviderFailure("GitLab write completion is uncertain", true);
        }
        @SuppressWarnings("unchecked")
        var s = (Map<String, Object>) details.get("source");
        @SuppressWarnings("unchecked")
        var t = (Map<String, Object>) details.get("target");
        if (!"open".equals(details.get("state"))
                || s == null
                || t == null
                || !source.equals(s.get("branch"))
                || !target.equals(t.get("branch"))) {
            throw new ProviderFailure("GitLab write completion is uncertain", true);
        }
        return new Object[] {"created", details};
    }

    // ---- prepare -----------------------------------------------------------------------------------------

    /** {@code accept-changes.prepare} with {@code review}. */
    Object prepare(Params p, Connection c) {
        var q = decodePrepare(p.raw());
        if (c == null || !q.root()
                           .get("workspaceId")
                           .equals(q.workspaceId())) {
            throw unavailable();
        }
        if (bytes(q.wire()) > COMMAND_BYTES) {
            throw invalid();
        }
        var f = feed(c);
        if (f.closed) {
            throw unavailable();
        }
        Op parent = null;
        if (q.choice().equals("afterCommit")) {
            parent = find(c, q.afterOperation(), q.root());
            if (parent == null || parent.companion == null) {
                throw unavailable();
            }
            parent.budget();
            synchronized (parent) {
                var s = parent.companion;
                if (System.currentTimeMillis() >= parent.created + LEASE_MS
                        || s.closed
                        || !s.normal
                        || !s.delivered
                        || s.witnessSha == null
                        || s.capture != null) {
                    throw unavailable();
                }
                s.capture = q.afterCapture();
            }
        }
        stages(q);
        synchronized (f) {
            if (f.workers >= WORKERS) {
                throw unavailable();
            }
            if (workers.incrementAndGet() > GLOBAL_WORKERS) {
                workers.decrementAndGet();
                throw unavailable();
            }
            f.workers++;
        }
        try {
            return acquire(c, f,
                    parent == null ? q : parent.query.child(), parent);
        } finally {
            synchronized (f) {
                f.workers--;
            }
            workers.decrementAndGet();
        }
    }

    @SuppressWarnings("unchecked")
    private Object acquire(Connection c, Feed f, Prepare q,
                           Op parent) {
        synchronized (f) {
            if (f.ops.size() >= RECORDS) {
                throw unavailable();
            }
        }
        if (records.incrementAndGet() > GLOBAL_RECORDS) {
            records.decrementAndGet();
            throw unavailable();
        }
        boolean installed = false;
        try {
            long generation = authority(q.root());
            var selection = selectionRow(q.root());
            Object[] provider = provider();
            String instance = (String) provider[0];
            String account = (String) provider[1];
            String token = (String) provider[2];
            Host host = (Host) provider[3];
            if (parent != null
                    && (generation != authority(parent.query.root()) || !selection.equals(parent.selectionRow) || !account.equals(parent.accountId))) {
                throw unavailable();
            }
            var saved = RepositorySelectionService.savedChoice(store, (String) q.root().get("workspaceId"),
                    (String) q.root().get("gitRootId"));
            var hidden = new LinkedHashMap<String, Object>();
            var ctx = context.observeForReview(q.root(), saved, q.target(), hidden);
            Path path = (Path) hidden.get("path");
            List<String> files;
            if (q.files() != null && !q.files().isEmpty()) {
                files = q.files();
            } else if (q.stageUnstaged()) {
                files = GitService.changedPaths(path);
            } else {
                files = List.of();
            }
            String content = contentFingerprint(path, files);
            String staging = stagingFingerprint(path);
            var response = display(path, q);
            var observed = (List<String>) hidden.get("observed");
            if (parent != null) {
                String head = (String) ctx.get("headSha");
                synchronized (parent) {
                    if (!Objects.equals(head, parent.companion.witnessSha) || !staging.equals(parent.companion.witnessStaging) || !files.isEmpty()) {
                        throw unavailable();
                    }
                }
            }
            var outcome = (Map<String, Object>) ((Map<String, Object>) ctx.get("reviewSelection")).get("outcome");
            if (!"resolved".equals(outcome.get("state"))) {
                throw invalid();
            }
            var target = (Map<String, Object>) outcome.get("target");
            if (!"gitlab".equals(target.get("provider")) || !instance.equals(target.get("instanceBaseUrl"))) {
                throw invalid();
            }
            var plan = stages(q);
            String sourceRef = (String) hidden.get("sourceRef");
            if (sourceRef == null || !sourceRef.startsWith("refs/heads/")) {
                throw invalid();
            }
            String sourceBranch = sourceRef.substring("refs/heads/".length());
            String targetBranch = q.targetBranch() != null ? q.targetBranch() : sourceBranch;
            boolean creates = plan.contains("create-pr") || q.companion();
            if (creates && (targetBranch.equals(sourceBranch) || !validBranch(path, targetBranch))) {
                throw invalid();
            }
            var fetchConfig = (Map<String, List<String>>) hidden.get("fetchConfig");
            var pushConfig = (Map<String, List<String>>) hidden.get("pushConfig");
            var remotes = (List<Map<String, Object>>) ctx.get("remotes");
            String remote;
            if (q.pushRemote() != null) {
                remote = fetchConfig.containsKey(q.pushRemote()) ? q.pushRemote() : null;
            } else if (plan.contains("push")) {
                throw invalid();
            } else {
                var found = new ArrayList<String>();
                for (var r : remotes) {
                    for (Object e : (List<Object>) r.get("fetch")) {
                        var res = (Map<String, Object>) ((Map<String, Object>) e).get("resolution");
                        if ("resolved".equals(res.get("state")) && target.equals(res.get("target"))) {
                            found.add((String) r.get("name"));
                            break;
                        }
                    }
                }
                if (found.size() > 1) {
                    throw invalid();
                }
                remote = found.isEmpty() ? null : found.getFirst();
            }
            if (!remotes.isEmpty() && remote == null) {
                throw invalid();
            }
            Map<String, Object> transport = null;
            List<String> fetch = List.of();
            List<String> push = List.of();
            if (remote != null) {
                Map<String, Object> shown = null;
                for (var r : remotes) {
                    if (remote.equals(r.get("name"))) {
                        shown = r;
                    }
                }
                if (shown == null) {
                    throw invalid();
                }
                transport = new LinkedHashMap<>();
                transport.put("remoteName", remote);
                transport.put("fetchUrls",
                        ((List<Object>) shown.get("fetch"))
                                .stream()
                                .map(e -> ((Map<String, Object>) e).get("url"))
                                .toList());
                transport.put("pushUrls",
                        ((List<Object>) shown.get("push"))
                                .stream()
                                .map(e -> ((Map<String, Object>) e).get("url"))
                                .toList());
                fetch = fetchConfig.getOrDefault(remote, List.of());
                push = pushConfig.getOrDefault(remote, List.of());
            }
            if (plan.contains("push") && !pushReady(path, remote, sourceRef, (String) ctx.get("headSha"),
                    fetch, push)) {
                throw invalid();
            }
            String id = UUID.randomUUID().toString();
            Object[] confirmed;
            try {
                confirmed = project(host, token, (String) target.get("projectPath"));
            } catch (ProviderFailure e) {
                throw unavailable();
            }
            if (!target.get("projectPath").equals(confirmed[1])) {
                throw invalid();
            }
            long projectId = (Long) confirmed[0];
            if (creates) {
                String sha;
                try {
                    sha = remoteBranch(host, token, projectId, targetBranch);
                } catch (ProviderFailure e) {
                    throw unavailable();
                }
                if (sha == null) {
                    throw invalid();
                }
            }
            var connection = new LinkedHashMap<String, Object>();
            connection.put("connectionId", GitLabChildGit.connectionId(instance, account));
            connection.put("accountId", account);
            connection.put("connectionGeneration", "1");
            var scope = new LinkedHashMap<String, Object>();
            scope.put("daemonId", daemonId);
            scope.put("authorityScopeId", id);
            scope.put("authorityGeneration", Long.toString(generation));
            var revision = new LinkedHashMap<String, Object>();
            revision.put("epoch", id);
            revision.put("sequence", "1");
            var preparation = new LinkedHashMap<String, Object>();
            preparation.put("operationId", id);
            preparation.put("scope", scope);
            preparation.put("contextRevision", revision);
            preparation.put("root", q.root());
            preparation.put("worktreeId", UUID.randomUUID().toString());
            preparation.put("source", branchTarget(target, projectId, connection, sourceBranch));
            preparation.put("target", branchTarget(target, projectId, connection, targetBranch));
            preparation.put("localHeadSha", ctx.get("headSha"));
            preparation.put("transport", transport);
            if (parent != null) {
                if (!Objects.equals(sourceRef, parent.sourceRef)
                        || !fetch.equals(parent.fetch)
                        || !push.equals(parent.push)
                        || !preparation.get("source").equals(parent.preparation.get("source"))
                        || !preparation.get("target").equals(parent.preparation.get("target"))
                        || !Objects.equals(transport, parent.preparation.get("transport"))) {
                    throw unavailable();
                }
                if (System.currentTimeMillis() >= parent.created + LEASE_MS) {
                    throw unavailable();
                }
            }
            var op = new Op(
                    id,
                    f,
                    q,
                    path,
                    preparation,
                    plan,
                    files,
                    content,
                    staging,
                    observed,
                    selection,
                    account,
                    sourceRef,
                    fetch,
                    push,
                    remote,
                    q.companion(),
                    parent);
            long sequence;
            synchronized (f) {
                if (f.closed) {
                    throw unavailable();
                }
                f.ops.put(id, op);
                sequence = f.sequence;
            }
            installed = true;
            response.put("reviewPreparation", project(preparation, admin(c)));
            var operation = new LinkedHashMap<String, Object>();
            operation.put("operationId", id);
            operation.put("root", q.root());
            operation.put("retirementSequence", Long.toUnsignedString(sequence));
            operation.put("expiresAfterMs", LEASE_MS);
            response.put("reviewOperation", operation);
            monitor(op);
            return response;
        } finally {
            if (!installed) {
                records.decrementAndGet();
            }
        }
    }

    private static Map<String, Object> branchTarget(Map<String, Object> target, long projectId, Map<String, Object> connection,
            String branch) {
        var m = new LinkedHashMap<String, Object>();
        m.put("repository", target);
        m.put("providerProjectId", Long.toString(projectId));
        m.put("connection", connection);
        m.put("branch", branch);
        return m;
    }

    /**
     * {@code monitor}: the write lease ends 300 s after preparation; the
     * record (and its receipt) goes 600 s after settlement, or with the lease
     * when no command claimed it.
     */
    private void monitor(Op op) {
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(LEASE_MS);
                op.retireWrite();
                synchronized (op) {
                    while (op.command != null && op.settledAt == null) {
                        op.wait();
                    }
                }
                Long settled;
                synchronized (op) {
                    settled = op.settledAt;
                }
                if (settled != null) {
                    long wait = settled + RECEIPT_MS - System.currentTimeMillis();
                    if (wait > 0) {
                        Thread.sleep(wait);
                    }
                }
            } catch (InterruptedException e) {
                return;
            }
            op.disclosureRetired = true;
            synchronized (op.feed) {
                if (op.feed.ops.remove(op.id) != null) {
                    records.decrementAndGet();
                }
            }
        });
    }

    // ---- execute -----------------------------------------------------------------------------------------

    /** {@code accept-changes.execute} with {@code review}. */
    Object execute(Params p, Connection c) {
        var q = decodeExecute(p.raw());
        if (c == null || !q.root()
                           .get("workspaceId")
                           .equals(q.workspaceId())) {
            throw unavailable();
        }
        if (bytes(q.wire()) > COMMAND_BYTES) {
            throw invalid();
        }
        var f = feeds.get(c);
        if (f == null || f.closed) {
            throw unavailable();
        }
        Op op = find(c, q.operationId(), q.root());
        if (op == null || op.disclosureRetired) {
            throw unavailable();
        }
        if (!q.action().equals(op.query.action())) {
            throw invalid();
        }
        var command = q.wire();
        boolean initiator = false;
        synchronized (op) {
            if (op.command != null) {
                if (!op.command.equals(command)) {
                    throw invalid();
                }
                op.budget();
            } else {
                if (!op.writeCurrent()) {
                    throw unavailable();
                }
                op.command = command;
                initiator = true;
            }
        }
        if (initiator) {
            try {
                if (q.action().equals("commit") && (q.commitMessage() == null || q.commitMessage().isBlank())) {
                    throw invalid();
                }
                selectionRow(q.root());
                synchronized (f) {
                    if (f.workers >= WORKERS) {
                        throw unavailable();
                    }
                    if (workers.incrementAndGet() > GLOBAL_WORKERS) {
                        workers.decrementAndGet();
                        throw unavailable();
                    }
                    f.workers++;
                }
            } catch (RpcException e) {
                op.retire();
                synchronized (op) {
                    if (!op.started) {
                        op.outcome = failed(op.query.action(), "repository-admission-retired", "Repository operation could not start");
                        op.settle();
                    }
                }
                throw e;
            }
            synchronized (op) {
                op.started = true;
            }
            Thread.ofVirtual()
                    .name("native-review-" + op.id)
                    .start(() -> {
                        boolean normal = false;
                        try {
                            normal = run(op, q);
                        } catch (RuntimeException e) {
                            normal = false;
                        } finally {
                            synchronized (f) {
                                f.workers--;
                            }
                            workers.decrementAndGet();
                            complete(op, normal);
                        }
                    });
        }
        long deadline = System.currentTimeMillis() + EXECUTE_WAIT_MS;
        synchronized (op) {
            while (op.settledAt == null && System.currentTimeMillis() < deadline) {
                try {
                    op.wait(Math.max(1, deadline - System.currentTimeMillis()));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        var state = op.state(admin(c));
        var reply = executeResponse(state);
        if (initiator) {
            // The original reply is the companion's guarded transfer; then the write retires (one notice).
            boolean companionNormal;
            synchronized (op) {
                companionNormal = op.companion != null && op.companion.normal && !op.companion.closed;
                if (companionNormal) {
                    op.companion.delivered = true;
                }
            }
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    return;
                }
                if (companionNormal) {
                    op.retireWrite();
                } else {
                    op.retire();
                }
            });
        }
        return reply;
    }

    static Map<String, Object> failed(String stage, String code, String message) {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", "failed");
        m.put("stage", stage);
        m.put("code", code);
        m.put("message", message);
        return m;
    }

    static Map<String, Object> uncertain(String stage, String message) {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", "uncertain");
        m.put("stage", stage);
        m.put("message", message);
        return m;
    }

    /**
     * {@code complete_owned}: settle once; a normal marked commit keeps its
     * companion intent.
     */
    private void complete(Op op, boolean normal) {
        synchronized (op) {
            if (op.companion != null
                    && normal
                    && op.writeCurrent()
                    && !op.companion.closed
                    && "not-attempted".equals(op.outcome.get("status"))
                    && op.receipts.size() == 1
                    && op.receipts.getFirst().containsKey("commitHash")
                    && op.companion.witnessSha != null) {
                op.companion.normal = true;
            }
            op.settle();
        }
    }

    /** {@code run_stages}: false when a stage failed or stopped. */
    private boolean run(Op op, Execute command) {
        try {
            if (!contentFingerprint(op.path, op.files).equals(op.contentFingerprint)) {
                synchronized (op) {
                    op.outcome = failed(op.query.action(), "repository-binding-changed", "Repository operation could not continue");
                }
                return false;
            }
        } catch (RpcException e) {
            synchronized (op) {
                op.outcome = failed(op.query.action(), "repository-binding-changed", "Repository operation could not continue");
            }
            return false;
        }
        for (String stage : op.plan) {
            String code = preflight(op);
            if (code != null) {
                synchronized (op) {
                    op.outcome = failed(stage, code, "Repository operation could not continue");
                }
                return false;
            }
            boolean ok = switch (stage) {
                case "commit" -> commit(op, command);
                case "push" -> push(op);
                default -> create(op, command);
            };
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    /**
     * The stage admission check: the lease, the selection binding and the
     * provider account.
     */
    private String preflight(Op op) {
        if (!op.writeCurrent()) {
            return "repository-admission-retired";
        }
        try {
            if (!selectionRow(op.query.root()).equals(op.selectionRow)) {
                return "repository-binding-changed";
            }
            Object[] provider = provider();
            if (!op.accountId.equals(provider[1])) {
                return "repository-authority-unavailable";
            }
            authority(op.query.root());
        } catch (RpcException e) {
            return "repository-authority-unavailable";
        }
        return null;
    }

    private boolean commit(Op op, Execute command) {
        String hash;
        try {
            if (!op.files.isEmpty()) {
                GitStage.stage(op.path, op.files);
            }
            var outcome = GitCommit.commitIndex(op.path, GitCommit.buildMessage(command.commitMessage(), null, null));
            hash = outcome.hash();
            op.receipt(Map.of("stage", "commit", "commitHash", hash));
            String after;
            try {
                after = stagingFingerprint(op.path);
            } catch (RpcException e) {
                after = null;
            }
            synchronized (op) {
                var pub = new LinkedHashMap<String, Object>();
                pub.put("state", "unknown");
                pub.put("localHeadSha", hash);
                pub.put("remoteSourceSha", null);
                op.publication = pub;
                if (op.companion != null && after != null && hash.equals(RepositoryContextService.line(op.path, true, "rev-parse", "--verify", "--quiet", "HEAD"))) {
                    op.companion.witnessSha = hash;
                    op.companion.witnessStaging = after;
                }
            }
            String ws = op.query.workspaceId();
            for (String file : outcome.files()) {
                String key = FileTracking.normalizePath(file);
                try {
                    store.tx(db -> store.exec(db, "UPDATE tracked_changes SET stage = 'committed', updated_at = ? WHERE workspace_id = ? AND path = ? AND stage IN ('staged', 'unstaged')",
                            Ids.now(), ws, key));
                } catch (RuntimeException e) {
                    synchronized (op) {
                        if (op.companion != null) {
                            op.companion.witnessSha = null;
                        }
                    }
                }
            }
            return true;
        } catch (RuntimeException e) {
            synchronized (op) {
                op.outcome = uncertain("commit", "Git commit completion could not be confirmed");
            }
            return false;
        }
    }

    private boolean push(Op op) {
        String sha;
        synchronized (op) {
            sha = null;
            for (var r : op.receipts) {
                if (r.get("commitHash") instanceof String h) {
                    sha = h;
                }
            }
        }
        if (sha == null) {
            sha = (String) op.preparation.get("localHeadSha");
        }
        if (op.remoteName == null || !pushReady(op.path, op.remoteName, op.sourceRef, sha, op.fetch, op.push)) {
            synchronized (op) {
                op.outcome = failed("push", "repository-binding-changed", "Repository operation could not continue");
            }
            return false;
        }
        String token;
        try {
            token = (String) provider()[2];
        } catch (RpcException e) {
            synchronized (op) {
                op.outcome = failed("push", "repository-authority-unavailable", "Repository operation could not continue");
            }
            return false;
        }
        String ref = op.sourceRef;
        for (String destination : op.push) {
            var r = GitLabCheckout.git(op.path, token, "push", "--porcelain", "--no-verify", destination,
                    ref + ":" + ref);
            if (r.code() != 0 || !pushConfirmed(r.out(), ref)) {
                synchronized (op) {
                    op.outcome = uncertain("push", "HTTPS push completion could not be confirmed for every destination");
                }
                return false;
            }
        }
        op.receipt(Map.of("stage", "push", "pushedSha", sha));
        String branch = ref.substring("refs/heads/".length());
        RepositoryContextService.git(op.path, "update-ref", "refs/remotes/" + op.remoteName + "/" + branch, sha);
        accept.moveStage(op.query.workspaceId(), "committed", "pushed");
        return true;
    }

    /** The porcelain push names the original reference as updated or up to date. */
    static boolean pushConfirmed(String out, String ref) {
        for (String line : out.split("\n")) {
            String[] parts = line.split("\t");
            if (parts.length >= 2 && parts[1].equals(ref + ":" + ref)) {
                String flag = parts[0];
                return flag.equals(" ") || flag.equals("=") || flag.equals("*");
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private boolean create(Op op, Execute command) {
        Object[] provider;
        try {
            provider = provider();
        } catch (RpcException e) {
            synchronized (op) {
                op.outcome = failed("create-pr", "repository-authority-unavailable", "Repository operation could not continue");
            }
            return false;
        }
        String instance = (String) provider[0];
        String token = (String) provider[2];
        Host host = (Host) provider[3];
        var source = (Map<String, Object>) op.preparation.get("source");
        var target = (Map<String, Object>) op.preparation.get("target");
        var repository = (Map<String, Object>) target.get("repository");
        long projectId = Long.parseLong((String) target.get("providerProjectId"));
        String projectPath = (String) repository.get("projectPath");
        String key = Json.write(List.of(daemonId, instance, op.accountId, repository, projectId,
                source.get("branch"), target.get("branch")));
        var lock = createLocks.computeIfAbsent(key, k -> new ReentrantLock());
        boolean locked;
        try {
            locked = lock.tryLock(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            locked = false;
        }
        if (!locked) {
            synchronized (op) {
                op.outcome = failed("create-pr", "repository-admission-retired", "Repository operation could not continue");
            }
            return false;
        }
        try {
            String local = null;
            synchronized (op) {
                for (var r : op.receipts) {
                    if (r.get("commitHash") instanceof String h) {
                        local = h;
                    }
                }
            }
            if (local == null) {
                local = (String) op.preparation.get("localHeadSha");
            }
            String remote;
            boolean known = true;
            try {
                remote = remoteBranch(host, token, projectId, (String) source.get("branch"));
            } catch (ProviderFailure e) {
                remote = null;
                known = false;
            }
            var pub = publication(op.path, local, remote, known);
            synchronized (op) {
                op.publication = pub;
            }
            String title = command.prTitle() != null && !command.prTitle().isBlank()
                    ? command.prTitle()
                    : (String) source.get("branch");
            try {
                Object[] result = createSameProject(
                        host,
                        token,
                        instance,
                        repository,
                        projectId,
                        projectPath,
                        (String) source.get("branch"),
                        (String) target.get("branch"),
                        title,
                        command.prBody());
                var outcome = new LinkedHashMap<String, Object>();
                outcome.put("status", result[0]);
                outcome.put("review", result[1]);
                synchronized (op) {
                    op.outcome = outcome;
                }
                return true;
            } catch (ProviderFailure e) {
                synchronized (op) {
                    op.outcome = e.uncertain ? uncertain("create-pr", "GitLab write completion is uncertain; this operation will not retry") : failed("create-pr", "repository-provider-refused", "GitLab review could not complete");
                }
                return false;
            }
        } finally {
            lock.unlock();
        }
    }

    /** {@code publication}: the local head against the remote source branch. */
    static Map<String, Object> publication(Path path, String local, String remote,
            boolean known) {
        var m = new LinkedHashMap<String, Object>();
        if (known && remote == null) {
            m.put("state", "remote-branch-missing");
            m.put("localHeadSha", local);
            return m;
        }
        if (!known || local == null) {
            m.put("state", "unknown");
            m.put("localHeadSha", local);
            m.put("remoteSourceSha", remote);
            return m;
        }
        String state;
        if (local.equals(remote)) {
            state = "included";
        } else {
            boolean hasBoth = RepositoryContextService.git(path, "cat-file", "-e", local + "^{commit}").code() == 0 && RepositoryContextService.git(path, "cat-file", "-e", remote + "^{commit}").code() == 0;
            if (!hasBoth) {
                state = "unknown";
            } else {
                boolean remoteInLocal = RepositoryContextService.git(path, "merge-base", "--is-ancestor", remote, local).code() == 0;
                boolean localInRemote = RepositoryContextService.git(path, "merge-base", "--is-ancestor", local, remote).code() == 0;
                state = remoteInLocal && !localInRemote
                        ? "local-ahead"
                        : !remoteInLocal && localInRemote
                                ? "included"
                                : !remoteInLocal ? "diverged" : "unknown";
            }
        }
        m.put("state", state);
        m.put("localHeadSha", local);
        m.put("remoteSourceSha", remote);
        return m;
    }

    /** {@code execute_response}: the legacy steps and result over the receipt. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> executeResponse(Map<String, Object> state) {
        var steps = new ArrayList<Object>();
        if (state.get("reviewExecution") instanceof Map<?, ?> raw) {
            var execution = (Map<String, Object>) raw;
            var outcome = (Map<String, Object>) execution.get("outcome");
            String status = (String) outcome.get("status");
            boolean bad = "failed".equals(status) || "uncertain".equals(status);
            var result = new LinkedHashMap<String, Object>();
            for (Object o : (List<Object>) execution.get("gitReceipts")) {
                var effect = (Map<String, Object>) o;
                if (effect.get("commitHash") instanceof String hash) {
                    result.put("commitHash", hash);
                    steps.add(step("commit", "Commit", "completed", hash, null));
                }
                if (effect.get("pushedSha") instanceof String sha) {
                    result.put("pushedSha", sha);
                    steps.add(step("push", "Push", "completed", sha, null));
                }
            }
            if ("created".equals(status) || "reused".equals(status)) {
                var review = (Map<String, Object>) outcome.get("review");
                result.put("prNumber", ((Map<String, Object>) review.get("resource")).get("number"));
                result.put("prUrl", review.get("url"));
                steps.add(step("create-pr", "Create review", "completed", (String) review.get("url"),
                        null));
            }
            if (bad) {
                String message = outcome.get("message") instanceof String m ? m : "Repository review did not complete";
                String stage = outcome.get("stage") instanceof String s ? s : "create-pr";
                steps.add(step(stage, stage, "failed", null, message));
                state.put("error", message);
            }
            state.put("success", !bad);
            state.put("result", result);
        } else {
            state.put("success", false);
            state.put("error", "Repository review outcome is pending; reconcile the original socket");
        }
        state.put("steps", steps);
        return state;
    }

    static Map<String, Object> step(String id, String name, String status,
            String message, String error) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("name", name);
        m.put("status", status);
        if (message != null) {
            m.put("message", message);
        }
        if (error != null) {
            m.put("error", error);
        }
        return m;
    }

    // ---- reconcile and release ---------------------------------------------------------------------------

    private Object reconcile(Params p, Connection c) {
        var q = decodeBound(p.raw());
        if (c == null || !q.root()
                           .get("workspaceId")
                           .equals(q.workspaceId())) {
            throw unavailable();
        }
        var f = feeds.get(c);
        if (f == null || f.closed) {
            throw unavailable();
        }
        Op op = find(c, q.operationId(), q.root());
        if (op == null || op.disclosureRetired) {
            throw unavailable();
        }
        op.budget();
        authority(q.root());
        synchronized (op) {
            if (op.settledAt != null && System.currentTimeMillis() >= op.settledAt + RECEIPT_MS) {
                throw unavailable();
            }
        }
        return op.state(admin(c));
    }

    private Object release(Params p, Connection c) {
        var q = decodeBound(p.raw());
        if (c == null || !q.root()
                           .get("workspaceId")
                           .equals(q.workspaceId())) {
            throw unavailable();
        }
        Op op = find(c, q.operationId(), q.root());
        if (op != null) {
            op.retire();
            // A released parent retires its published child's future admission too.
            var f = op.feed;
            List<Op> children = new ArrayList<>();
            synchronized (f) {
                for (Op o : f.ops.values()) {
                    if (o.parent == op) {
                        children.add(o);
                    }
                }
            }
            children.forEach(Op::retire);
        } else {
            authority(q.root());
        }
        return Map.of("released", true);
    }
}
