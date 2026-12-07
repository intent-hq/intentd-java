package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.AppGate;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppBundle.Bundle;
import dev.intentapp.intentd.service.AppBundle.Manifest;
import dev.intentapp.intentd.service.AppPaths.Policy;
import dev.intentapp.intentd.service.AppPaths.Root;
import dev.intentapp.intentd.service.AppScopes.ExecutionPolicy;
import dev.intentapp.intentd.service.AppScopes.Risk;
import dev.intentapp.intentd.service.AppScopes.Scopes;
import dev.intentapp.intentd.service.AttachmentService.PackageClaim;
import dev.intentapp.intentd.store.Store;

/**
 * Intent apps, phase 1 ({@code app_ops.rs}, PROTOCOL §5.60, Labs): the app
 * library under {@code <data dir>/apps}, approval bound to the bundle hash,
 * app sessions with their tokens, the {@code app.session.attach} binding of
 * a connection to an app principal (level allowlists), {@code
 * app.storage.*} and {@code app.notify}. This port is a non-privileged build:
 * level 3 answers level-unavailable and no scope is ever granted.
 */
final class AppLibrary implements AppGate {
    static final long STORAGE_QUOTA_BYTES = 10L * 1024 * 1024;
    static final int STORAGE_VALUE_MAX_BYTES = 256 * 1024;
    static final int STORAGE_KEY_MAX_BYTES = 256;
    static final int NOTIFY_LIMIT = 10;
    static final Duration NOTIFY_WINDOW = Duration.ofSeconds(60);
    static final List<String> LEVEL1_METHODS = List.of("app.storage.delete", "app.storage.get", "app.storage.list", "app.storage.set", "principal.me");
    static final List<String> LEVEL3_METHODS = List.of(
            "app.complete",
            "app.exec.run",
            "app.fs.delete",
            "app.fs.list",
            "app.fs.mkdir",
            "app.fs.read",
            "app.fs.stat",
            "app.fs.write",
            "app.models.list",
            "app.network.fetch",
            "app.notify",
            "app.secrets.list",
            "app.secrets.request",
            "app.storage.delete",
            "app.storage.get",
            "app.storage.list",
            "app.storage.set",
            "app.workspaces.get",
            "app.workspaces.list",
            "principal.me");
    static final List<String> LEVEL2_METHODS = List.of(
            "app.complete",
            "app.models.list",
            "app.notify",
            "app.storage.delete",
            "app.storage.get",
            "app.storage.list",
            "app.storage.set",
            "app.workspaces.get",
            "app.workspaces.list",
            "principal.me");

    /** The app principal an attached connection runs as. */
    record Principal(String appId, String name, String bundleHash,
                     long level, List<String> features, String sessionId) {
        boolean hasFeature(String f) {
            return features.contains(f);
        }
    }

    static final ScopedValue<Principal> APP = ScopedValue.newInstance();

    static final String FEATURE_MODELS = "models";
    static final List<String> ONE_SHOT_PROVIDERS = List.of("auggie", "claude-code", "codex", "pi");
    static final int COMPLETE_MAX_IN_FLIGHT = 2;
    static final long COMPLETE_DEFAULT_TIMEOUT_MS = 120_000;

    private final Store store;
    private final EventBus events;
    private final Path root;
    private final AgentService agents;
    private final ProviderService providers;
    private final AttachmentService attachments;

    /** M3: the blocked and sensitive paths. */
    final Policy policy;

    /** M3: the privileged calls, prompts, path grants and audit log. */
    AppPrivileged privileged;

    Object libraryLock() {
        return library;
    }

    Object sessionsLock() {
        return sessions;
    }

    /** The live session (callers hold {@link #sessionsLock()}). */
    Session sessionLocked(String sessionId) {
        return sessions.get(sessionId);
    }

    Session session(String sessionId) {
        synchronized (sessions) {
            return sessions.get(sessionId);
        }
    }

    /**
     * M3: provided secret values per app, memory only. This port has no OS
     * credential store backend: it is intentd's documented fallback (the
     * value is kept in memory, {@code persisted: false}).
     */
    private final Map<String, TreeMap<String, String>> secretMemory = new HashMap<>();

    /** The secret values of the app held in memory (a copy). */
    Map<String, String> memorySecretValues(String appId) {
        synchronized (secretMemory) {
            var m = secretMemory.get(appId);
            return m == null ? Map.of() : new TreeMap<>(m);
        }
    }

    /** {@code app_secret_values}: every provided value (memory only here). */
    Map<String, String> secretValues(String appId) {
        return memorySecretValues(appId);
    }

    /** {@code app_secret_state}: the provided names (none is persisted here). */
    Set<String> providedSecretNames(String appId) {
        return new TreeSet<>(memorySecretValues(appId).keySet());
    }

    void putSecret(String appId, String name, String value) {
        synchronized (secretMemory) {
            secretMemory.computeIfAbsent(appId, k -> new TreeMap<>()).put(name, value);
        }
    }

    /**
     * {@code app_drop_secrets}: drop every value of the app not in {@code
     * keep} (null: all); publishes {@code app:secrets-changed}; returns the
     * count.
     */
    int dropSecrets(String appId, Collection<String> keep) {
        var dropped = new TreeSet<String>(AppBundle::compareBytes);
        synchronized (secretMemory) {
            var values = secretMemory.get(appId);
            if (values != null) {
                values.keySet().removeIf(n -> {
                    if (keep != null && keep.contains(n)) {
                        return false;
                    }
                    dropped.add(n);
                    return true;
                });
                if (values.isEmpty()) {
                    secretMemory.remove(appId);
                }
            }
        }
        if (!dropped.isEmpty() && privileged != null) {
            privileged.publishTransient("app:secrets-changed", secretsChanged(appId, new ArrayList<>(dropped)));
        }
        return dropped.size();
    }

    static Map<String, Object> secretsChanged(String appId, List<String> names) {
        var d = new LinkedHashMap<String, Object>();
        d.put("appId", appId);
        d.put("names", names);
        return d;
    }

    /** {@code app_secret_requests}: name to requestId of the app's open session. */
    Map<String, String> secretRequests(String appId) {
        synchronized (sessions) {
            String sid = appsOpen.get(appId);
            Session s = sid == null ? null : sessions.get(sid);
            var out = new LinkedHashMap<String, String>();
            if (s != null) {
                for (String[] r : s.secretRequests()) {
                    out.put(r[0], r[1]);
                }
            }
            return out;
        }
    }

    /** The open session of an app (callers hold {@link #sessionsLock()}). */
    Session openSessionLocked(String appId) {
        String sid = appsOpen.get(appId);
        return sid == null ? null : sessions.get(sid);
    }

    /**
     * Publish {@code app:secrets-changed} for the pending requests of an ended
     * session.
     */
    private void endedRequests(Session s) {
        if (s != null && !s.secretRequests().isEmpty() && privileged != null) {
            var names = new ArrayList<String>();
            for (String[] r : s.secretRequests()) {
                names.add(r[0]);
            }
            String appId = s.principal().appId();
            Thread.ofVirtual().start(() -> privileged.publishTransient("app:secrets-changed", secretsChanged(appId, names)));
        }
    }

    private void audit(String appId, String action, String summary) {
        if (privileged != null) {
            privileged.audit(appId, null, action, "ok", null, summary,
                    null);
        }
    }

    /** App id → running {@code app.complete} calls; guarded by itself. */
    private final Map<String, Integer> inFlight = new HashMap<>();

    private final Object library = new Object();
    private final SecureRandom random = new SecureRandom();

    /** Session id → entry; guarded by {@code sessions}. */
    private final Map<String, Session> sessions = new HashMap<>();

    private final Map<String, String> tokens = new HashMap<>();
    private final Map<String, String> appsOpen = new HashMap<>();
    private final Map<String, ArrayDeque<Long>> notify = new HashMap<>();
    private final Map<Connection, Principal> bound = new ConcurrentHashMap<>();

    /**
     * A live session: its principal, token hash, {@code AppSession} result
     * (without the token) and connections, and the M3 state: the approved
     * grant and execution policy, whether the request has {@code $USER_PICK}
     * for read / write, the session path grants, the pending secret
     * requests ({@code [name, requestId]}) and the host's blocked paths.
     */
    record Session(
            Principal principal,
            String tokenHash,
            Map<String, Object> result,
            List<Connection> connections,
            Scopes grant,
            ExecutionPolicy execPolicy,
            boolean pickRead,
            boolean pickWrite,
            List<Root> pathGrants,
            List<String[]> secretRequests,
            List<Path> hostBlocked,
            CompletableFuture<Void> ended) {}

    AppLibrary(Store store, EventBus events, Path dataDir,
               AgentService agents, ProviderService providers, AttachmentService attachments) {
        this.store = store;
        this.events = events;
        this.agents = agents;
        this.providers = providers;
        this.attachments = attachments;
        this.policy = Policy.forDaemon(dataDir);
        this.root = dataDir.resolve("apps");
    }

    // ---- errors ----------------------------------------------------------------------------

    static RpcException refusal(String code, String message) {
        return AppBundle.appError(code, message, null);
    }

    static RpcException invalidParams(String detail) {
        return AppBundle.appError("invalid-params", "invalid params: " + detail, Map.of("detail", detail));
    }

    static RpcException levelUnavailable() {
        return refusal("level-unavailable", "full access (level 3) is not available on this daemon");
    }

    static RpcException notFound() {
        return refusal("app-not-found", "app not found");
    }

    static RpcException hashMismatch(String installed) {
        return AppBundle.appError("hash-mismatch", "the bundle hash does not match the installed bundle", Map.of("bundleHash", installed));
    }

    static RpcException pathNotFound(String detail) {
        return AppBundle.appError("path-not-found", "path not found: " + detail, Map.of("detail", detail));
    }

    static String reqStr(Params p, String key) {
        Object v = p.raw().get(key);
        if (v instanceof String s) {
            return s;
        }
        if (v == null) {
            throw invalidParams(key + " is required");
        }
        throw invalidParams(key + " must be a string");
    }

    static String optStr(Params p, String key) {
        Object v = p.raw().get(key);
        if (v == null || v instanceof String) {
            return (String) v;
        }
        throw invalidParams(key + " must be a string");
    }

    static boolean optBool(Params p, String key) {
        Object v = p.raw().get(key);
        if (v == null) {
            return false;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        throw invalidParams(key + " must be a boolean");
    }

    /** {@code require_user}: an agent may not approve or open sessions. */
    static void requireUser() {
        if (CallerAgent.id() != null) {
            throw RpcException.forbidden("user-only");
        }
    }

    static Principal requireApp() {
        Principal app = APP.isBound() ? APP.get() : null;
        if (app == null) {
            throw RpcException.forbidden("app principal required");
        }
        return app;
    }

    Principal liveApp() {
        Principal app = requireApp();
        synchronized (sessions) {
            if (!sessions.containsKey(app.sessionId())) {
                throw RpcException.forbidden("app session ended");
            }
        }
        return app;
    }

    // ---- records ---------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    Map<String, Object> load(String appId) {
        var rows = store.tx(db -> store.rows(db, "SELECT record_json FROM intent_app WHERE app_id = ?", appId));
        if (rows.isEmpty()) {
            return null;
        }
        try {
            return (Map<String, Object>) Json.parse((String) rows.getFirst().get("record_json"));
        } catch (RuntimeException e) {
            throw RpcException.internal("app record " + appId + " is unreadable: " + e.getMessage());
        }
    }

    private void save(Map<String, Object> record) {
        store.tx(
                db -> store.exec(db, "INSERT INTO intent_app (app_id, record_json, updated_at) VALUES (?, ?, ?) ON CONFLICT(app_id) DO UPDATE " + "SET record_json = excluded.record_json, updated_at = excluded.updated_at",
                        record.get("id"), Json.write(record), record.get("updatedAt")));
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> approval(Map<String, Object> record) {
        return (Map<String, Object>) record.get("approval");
    }

    static boolean approvedForInstalledHash(Map<String, Object> record) {
        var a = approval(record);
        return "approved".equals(a.get("status")) && record.get("bundleHash").equals(a.get("bundleHash"));
    }

    static Map<String, Object> pendingApproval() {
        var a = new LinkedHashMap<String, Object>();
        a.put("status", "pending");
        a.put("level", null);
        a.put("features", List.of());
        a.put("bundleHash", null);
        a.put("approvedAt", null);
        a.put("grantedScopes", null);
        a.put("executionPolicy", null);
        return a;
    }

    private boolean isOpen(String appId) {
        synchronized (sessions) {
            return appsOpen.containsKey(appId);
        }
    }

    private boolean sourcePresent(Map<String, Object> record) {
        if (!(record.get("source") instanceof Map<?, ?> s) || !(s.get("workspaceId") instanceof String ws)) {
            return false;
        }
        return store.tx(db -> store.findWorkspace(db, ws)).isPresent();
    }

    /** {@code AppRecord::to_wire}. */
    @SuppressWarnings("unchecked")
    Map<String, Object> wire(Map<String, Object> record, boolean open, boolean sourcePresent) {
        var v = (Map<String, Object>) Json.parse(Json.write(record));
        if (!sourcePresent) {
            v.put("source", null);
        }
        v.put("open", open);
        var perms = (Map<String, Object>) record.get("permissions");
        var requested = Scopes.fromWire(perms.get("scopes"));
        v.put("risk", AppScopes.risk((List<String>) perms.get("features"), requested == null ? Scopes.EMPTY : requested, policy)
                .wire());
        var grant = Scopes.fromWire(approval(record).get("grantedScopes"));
        var secrets = new ArrayList<Object>();
        if (grant != null && grant.secrets() != null) {
            for (String n : grant.secrets().names()) {
                var e = new LinkedHashMap<String, Object>();
                e.put("name", n);
                e.put("provided", secretProvided(record, n));
                e.put("persisted", secretPersisted(record, n));
                e.put("requestId", secretRequestId(record, n));
                secrets.add(e);
            }
        }
        v.put("secrets", secrets);
        if (v.get("publisher") instanceof Map<?, ?> p) {
            ((Map<String, Object>) p).put("verified", false);
        }
        if (v.get("signature") instanceof Map<?, ?> sig) {
            ((Map<String, Object>) sig).put("status", "unverified");
            ((Map<String, Object>) sig).put("verified", false);
        }
        return v;
    }

    private Map<String, Object> wire(Map<String, Object> record) {
        return wire(record, isOpen((String) record.get("id")), sourcePresent(record));
    }

    private void publish(String type, Map<String, Object> data) {
        if (events != null) {
            events.publish(type, "", data);
        }
    }

    private void publishApprovalChanged(Map<String, Object> record) {
        var a = approval(record);
        var d = new LinkedHashMap<String, Object>();
        d.put("appId", record.get("id"));
        d.put("bundleHash", record.get("bundleHash"));
        d.put("status", a.get("status"));
        d.put("level", a.get("level"));
        d.put("features", a.get("features"));
        publish("app:approval-changed", d);
    }

    Path appDir(String appId) {
        return root.resolve(appId);
    }

    Path bundleDir(String appId, String hash) {
        return appDir(appId).resolve(AppBundle.hashHex(hash));
    }

    // ---- library methods -------------------------------------------------------------------

    void register(Router router) {
        router.register("app.install", (p, c) -> install(p));
        router.register("app.uninstall", (p, c) -> uninstall(p));
        router.register("app.list", (p, c) -> list());
        router.register("app.get",
                (p, c) -> {
                    var record = load(reqStr(p, "appId"));
                    if (record == null) {
                        throw notFound();
                    }
                    return Map.of("app", wire(record));
                });
        router.register("app.approve", (p, c) -> approve(p));
        router.register("app.revoke", (p, c) -> revoke(p));
        router.register("app.readBundle", (p, c) -> readBundle(p));
        router.register("app.session.open", (p, c) -> sessionOpen(p));
        router.register("app.session.close",
                (p, c) -> {
                    String id = reqStr(p, "sessionId");
                    return Map.of("closed", end(id));
                });
        router.register("app.storage.get", (p, c) -> storageGet(p));
        router.register("app.storage.set", (p, c) -> storageSet(p));
        router.register("app.storage.delete", (p, c) -> storageDelete(p));
        router.register("app.storage.list", (p, c) -> storageList(p));
        router.register("app.notify", (p, c) -> notify(p));
        router.register("app.models.list", (p, c) -> modelsList());
        router.register("app.workspaces.list", (p, c) -> workspacesList(p));
        router.register("app.workspaces.get", (p, c) -> workspacesGet(p));
        privileged = new AppPrivileged(this, store, events);
        privileged.register(router);
        router.register("app.complete", (p, c) -> complete(p));
        router.useAppGate(this);
    }

    /**
     * {@code install_source}: a folder under the workspace root holding a
     * manifest.
     */
    private Path installSource(String workspaceId, String path) {
        var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElseThrow(() -> RpcException.notFound("not found: workspace " + workspaceId));
        Path wt = GitService.worktreePath(w);
        String rootStr = wt == null ? null : wt.toString();
        if (rootStr == null || rootStr.isEmpty()) {
            throw pathNotFound("the workspace has no folder");
        }
        String rel = path.strip();
        if (rel.startsWith("/") || rel.contains("\\") || rel.contains("\0")) {
            throw pathNotFound("path must be relative to the workspace root");
        }
        Path canonRoot;
        try {
            canonRoot = Path.of(rootStr).toRealPath();
        } catch (IOException e) {
            throw pathNotFound("the workspace folder is missing");
        }
        Path joined = rel.isEmpty() || rel.equals(".")
                ? canonRoot
                : canonRoot.resolve(rel);
        Path canon;
        try {
            canon = joined.toRealPath();
        } catch (IOException e) {
            throw pathNotFound("the bundle directory does not exist");
        }
        if (!canon.startsWith(canonRoot)) {
            throw pathNotFound("the path is outside the workspace root");
        }
        if (!Files.isDirectory(canon)) {
            throw pathNotFound("the path is not a directory");
        }
        Path manifest = canon.resolve(AppBundle.MANIFEST_FILE);
        if (Files.isSymbolicLink(manifest)) {
            throw AppBundle.invalidBundle("symlinks are not allowed", AppBundle.MANIFEST_FILE);
        }
        if (!Files.isRegularFile(manifest, LinkOption.NOFOLLOW_LINKS)) {
            throw pathNotFound("intent-app.json is missing");
        }
        return canon;
    }

    private Map<String, Object> install(Params p) {
        boolean replace = optBool(p, "replace");
        boolean dryRun = optBool(p, "dryRun");
        Object preview = p.raw().get("previewGrant");
        if (preview != null) {
            if (!(preview instanceof Map<?, ?> m)) {
                throw invalidParams("previewGrant must be an object");
            }
            requireUser();
            if (!dryRun) {
                throw invalidParams("previewGrant needs dryRun: true");
            }
            for (Object k : m.keySet()) {
                if (!List.of("level", "features", "grantedScopes", "executionPolicy").contains(k)) {
                    throw invalidParams("previewGrant: unknown key " + Toml.rustDebug((String) k));
                }
            }
        }
        boolean hasUpload = p.raw().get("uploadId") != null;
        if (hasUpload) {
            if (p.raw().get("workspaceId") != null || p.raw().get("path") != null) {
                throw invalidParams("give exactly one source: workspaceId and path, or uploadId");
            }
            String uploadId = reqStr(p, "uploadId");
            return installPackage(uploadId, replace, dryRun,
                    preview instanceof Map<?, ?> m ? m : null);
        }
        if (p.raw().get("path") != null && p.raw().get("workspaceId") == null) {
            throw invalidParams("path needs workspaceId");
        }
        String workspaceId = reqStr(p, "workspaceId");
        String path = reqStr(p, "path");
        Path dir = installSource(workspaceId, path);
        var bundle = AppBundle.read(dir);
        var manifest = AppBundle.parseManifest(bundle);
        Map<String, Object> signature = bundle.signature() == null ? null : AppBundle.parseSignature(bundle.signature());
        var source = new LinkedHashMap<String, Object>();
        source.put("workspaceId", workspaceId);
        source.put("path", path);
        return installBundle(bundle, manifest, signature, source, replace, dryRun,
                preview instanceof Map<?, ?> m ? m : null);
    }

    static RpcException uploadInvalid(String detail) {
        return AppBundle.appError("upload-invalid", "upload invalid: " + detail, Map.of("detail", detail));
    }

    /**
     * {@code app.install { uploadId }} (§5.60 "App packages"): user-only.
     * Claims and verifies the app-package upload, unpacks it into a private
     * scratch directory and installs it as a workspace source would be. A
     * successful install that is not a dry run ends the upload; a dry run
     * and every failure keep it.
     */
    private Map<String, Object> installPackage(String uploadId, boolean replace, boolean dryRun,
            Map<?, ?> preview) {
        requireUser();
        PackageClaim claim;
        try {
            claim = attachments.claimPackage(uploadId);
        } catch (IllegalStateException e) {
            throw uploadInvalid(e.getMessage());
        }
        Map<String, Object> result;
        try {
            Path scratch;
            try {
                scratch = Files.createTempDirectory("intent-app-package-", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            } catch (IOException e) {
                throw RpcException.internal("app package scratch dir failed: " + FileService.ioText(e));
            }
            Bundle bundle;
            Manifest manifest;
            Map<String, Object> signature;
            try {
                AppPackage.unpack(claim.pkg(), scratch);
                bundle = AppBundle.read(scratch);
                manifest = AppBundle.parseManifest(bundle);
                signature = bundle.signature() == null ? null : AppBundle.parseSignature(bundle.signature());
            } finally {
                AppBundle.deleteTree(scratch);
            }
            result = installBundle(bundle, manifest, signature, null, replace, dryRun,
                    preview);
        } catch (RuntimeException e) {
            attachments.releasePackage(uploadId);
            throw e;
        }
        if (dryRun) {
            attachments.releasePackage(uploadId);
        } else {
            attachments.finishPackage(uploadId);
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> installBundle(
            Bundle bundle,
            Manifest manifest,
            Map<String, Object> signature,
            Map<String, Object> source,
            boolean replace,
            boolean dryRun,
            Map<?, ?> preview) {
        if (manifest.level() == 3 && !AppBundle.APPS_PRIVILEGED) {
            throw levelUnavailable();
        }
        synchronized (library) {
            var existing = load(manifest.id());
            if (existing != null && !replace) {
                throw refusal("app-exists", "an app with this id is installed");
            }
            String now = Ids.now();
            boolean reset = existing != null && !existing.get("bundleHash").equals(bundle.hash());
            Map<String, Object> approval = existing != null && !reset && !dryRun
                    ? approval(existing)
                    : pendingApproval();
            var permissions = new LinkedHashMap<String, Object>();
            permissions.put("level", manifest.level());
            permissions.put("features", manifest.features());
            permissions.put("scopes", manifest.scopes().wire());
            var record = new LinkedHashMap<String, Object>();
            record.put("id", manifest.id());
            record.put("name", manifest.name());
            record.put("version", manifest.version());
            record.put("description", manifest.description());
            record.put("icon", manifest.icon());
            record.put("entry", manifest.entry());
            record.put("bundleHash", bundle.hash());
            record.put("fileCount", (long) bundle.files().size());
            record.put("sizeBytes", bundle.sizeBytes());
            record.put("permissions", permissions);
            record.put("window", manifest.window());
            record.put("approval", approval);
            record.put("source", source);
            record.put("installedAt", existing != null ? existing.get("installedAt") : now);
            record.put("updatedAt", now);
            record.put("publisher", manifest.publisher());
            record.put("updateUrl", manifest.updateUrl());
            record.put("signature", signature);
            boolean replaced = existing != null;
            if (dryRun) {
                var out = new LinkedHashMap<String, Object>();
                if (preview != null) {
                    var grant = proposedGrant(record, preview, policy);
                    var shown = new LinkedHashMap<>(record);
                    shown.put("approval",
                            approvedApproval(manifest.level(), grant, bundle.hash()));
                    out.put("app", wire(shown, false, true));
                    out.put("replaced", replaced);
                    out.put("approvalReset", reset);
                    out.put("dryRun", true);
                    out.put("risk", grant.risk(policy).wire());
                    return out;
                }
                out.put("app", wire(record, false, true));
                out.put("replaced", replaced);
                out.put("approvalReset", reset);
                out.put("dryRun", true);
                return out;
            }
            Path target = bundleDir(manifest.id(), bundle.hash());
            if (!Files.isDirectory(target)) {
                try {
                    AppBundle.write(bundle, target);
                } catch (IOException e) {
                    throw RpcException.internal("app bundle write failed: " + e.getMessage());
                }
            }
            save(record);
            if (replaced) {
                endApp(manifest.id());
            }
            if (existing != null && reset) {
                AppBundle.deleteTree(bundleDir(manifest.id(), (String) existing.get("bundleHash")));
            }
            var installed = new LinkedHashMap<String, Object>();
            installed.put("appId", record.get("id"));
            installed.put("version", record.get("version"));
            installed.put("bundleHash", record.get("bundleHash"));
            installed.put("replaced", replaced);
            publish("app:installed", installed);
            if (reset) {
                dropSecrets(manifest.id(), null);
                audit(manifest.id(), "approval-reset", "new bundle " + bundle.hash());
                publishApprovalChanged(record);
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("app", wire(record));
            out.put("replaced", replaced);
            out.put("approvalReset", reset);
            out.put("dryRun", false);
            return out;
        }
    }

    /** The would-be grant of {@code app.approve} / a preview. */
    record Grant(List<String> features, Scopes scopes, ExecutionPolicy policy) {
        Risk risk(Policy paths) {
            return AppScopes.risk(features, scopes == null ? Scopes.EMPTY : scopes, paths);
        }

        Object scopesWire() {
            return scopes == null ? null : scopes.wire();
        }

        Object policyWire() {
            return policy == null ? null : policy.wire();
        }
    }

    static Map<String, Object> approvedApproval(long level, Grant grant, String hash) {
        var a = new LinkedHashMap<String, Object>();
        a.put("status", "approved");
        a.put("level", level);
        a.put("features", grant.features());
        a.put("bundleHash", hash);
        a.put("approvedAt", Ids.now());
        a.put("grantedScopes", grant.scopesWire());
        a.put("executionPolicy", grant.policyWire());
        return a;
    }

    /**
     * {@code proposed_grant}: the level must equal the manifest's, the
     * features are a unique subset, and the scopes and execution policy pass
     * the grant rules.
     */
    @SuppressWarnings("unchecked")
    static Grant proposedGrant(Map<String, Object> record, Map<?, ?> params,
            Policy policy) {
        Object rawLevel = params.get("level");
        if (rawLevel == null) {
            throw invalidParams("level is required");
        }
        if (!(rawLevel instanceof Long level) || level < 0) {
            throw invalidParams("level must be an integer");
        }
        Object rawFeatures = params.get("features");
        if (rawFeatures == null) {
            throw invalidParams("features is required");
        }
        if (!(rawFeatures instanceof List<?> items)) {
            throw invalidParams("features must be an array");
        }
        var features = new ArrayList<String>();
        for (Object it : items) {
            if (!(it instanceof String s)) {
                throw invalidParams("features must be strings");
            }
            features.add(s);
        }
        features.sort(AppBundle::compareBytes);
        if (features.stream()
                    .distinct()
                    .count()
                != features.size()) {
            throw invalidParams("features must be unique");
        }
        if (level == 3 && !AppBundle.APPS_PRIVILEGED) {
            throw levelUnavailable();
        }
        var perms = (Map<String, Object>) record.get("permissions");
        if (level != ((Number) perms.get("level")).longValue()) {
            throw invalidParams("level must equal permissions.level");
        }
        if (!((List<?>) perms.get("features")).containsAll(features)) {
            throw invalidParams("features must be a subset of permissions.features");
        }
        var requested = Scopes.fromWire(perms.get("scopes"));
        var grant = AppScopes.checkGrant(requested == null ? Scopes.EMPTY : requested, features,
                params.get("grantedScopes"), policy);
        var execPolicy = AppScopes.checkExecutionPolicy(grant, params.get("executionPolicy"));
        return new Grant(features, grant, execPolicy);
    }

    /** {@code -32602 risk-not-acknowledged { flags }}. */
    static RpcException riskNotAcknowledged(List<String> flags) {
        return AppBundle.appError("risk-not-acknowledged", "the granted scopes have critical flags: riskAcknowledged must be true",
                Map.of("flags", flags));
    }

    static Object norm(Object v) {
        return v == null ? null : Json.parse(Json.write(v));
    }

    boolean secretProvided(Map<String, Object> record, String name) {
        return memorySecretValues((String) record.get("id")).containsKey(name);
    }

    boolean secretPersisted(Map<String, Object> record, String name) {
        return false;
    }

    String secretRequestId(Map<String, Object> record, String name) {
        return secretRequests((String) record.get("id")).get(name);
    }

    private Map<String, Object> uninstall(Params p) {
        String appId = reqStr(p, "appId");
        synchronized (library) {
            endApp(appId);
            if (load(appId) != null) {
                dropSecrets(appId, null);
            }
            int removed = store.tx(db -> {
                store.exec(db, "DELETE FROM intent_app_storage WHERE app_id = ?", appId);
                store.exec(db, "DELETE FROM intent_app_audit WHERE app_id = ?", appId);
                store.exec(db, "DELETE FROM intent_app_secret_index WHERE app_id = ? AND pending_delete = 0", appId);
                return store.exec(db, "DELETE FROM intent_app WHERE app_id = ?", appId);
            });
            if (removed == 0) {
                return Map.of("removed", false);
            }
            if (AppBundle.isAppId(appId)) {
                AppBundle.deleteTree(appDir(appId));
            }
            publish("app:removed", new LinkedHashMap<>(Map.of("appId", appId)));
            return Map.of("removed", true);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> list() {
        var records = new ArrayList<Map<String, Object>>();
        for (var r : store.tx(db -> store.rows(db, "SELECT record_json FROM intent_app"))) {
            try {
                records.add((Map<String, Object>) Json.parse((String) r.get("record_json")));
            } catch (RuntimeException e) {
                throw RpcException.internal("app record is unreadable: " + e.getMessage());
            }
        }
        records.sort((a, b) -> {
            int c = ((String) a.get("name"))
                    .toLowerCase(Locale.ROOT)
                    .compareTo(((String) b.get("name")).toLowerCase(Locale.ROOT));
            return c != 0 ? c : ((String) a.get("id")).compareTo((String) b.get("id"));
        });
        return Map.of("apps",
                records.stream()
                       .map(r -> (Object) wire(r))
                       .toList());
    }

    private Map<String, Object> approve(Params p) {
        requireUser();
        String appId = reqStr(p, "appId");
        String hash = reqStr(p, "bundleHash");
        synchronized (library) {
            var record = load(appId);
            if (record == null) {
                throw notFound();
            }
            if (!hash.equals(record.get("bundleHash"))) {
                throw hashMismatch((String) record.get("bundleHash"));
            }
            var grant = proposedGrant(record, p.raw(), policy);
            var features = grant.features();
            boolean riskAcknowledged = optBool(p, "riskAcknowledged");
            boolean dryRun = optBool(p, "dryRun");
            long level = ((Number) ((Map<?, ?>) record.get("permissions")).get("level"))
                    .longValue();
            if (dryRun) {
                var preview = new LinkedHashMap<>(record);
                preview.put("approval", approvedApproval(level, grant, hash));
                var out = new LinkedHashMap<String, Object>();
                out.put("app", wire(preview));
                out.put("dryRun", true);
                out.put("risk", grant.risk(policy).wire());
                return out;
            }
            List<String> flags = grant.scopes() == null ? List.of() : AppScopes.criticalFlags(grant.scopes(), policy);
            if (!flags.isEmpty() && !riskAcknowledged) {
                throw riskNotAcknowledged(flags);
            }
            var a = approval(record);
            boolean sameScopes = Objects.equals(norm(grant.scopesWire()), norm(a.get("grantedScopes"))) && Objects.equals(norm(grant.policyWire()), norm(a.get("executionPolicy")));
            if (approvedForInstalledHash(record)
                    && Long.valueOf(level).equals(a.get("level"))
                    && features.equals(a.get("features"))
                    && sameScopes) {
                return Map.of("app", wire(record));
            }
            boolean grantChanged = "approved".equals(a.get("status")) && (!features.equals(a.get("features")) || !sameScopes);
            record.put("approval", approvedApproval(level, grant, hash));
            record.put("updatedAt", Ids.now());
            save(record);
            if (grantChanged) {
                endApp(appId);
            }
            dropSecrets(appId,
                    grant.scopes() != null && grant.scopes().secrets() != null
                            ? grant.scopes()
                                   .secrets()
                                   .names()
                            : List.of());
            audit(appId, "approve", "level " + level + ", features [" + String.join(", ", features) + "]");
            publishApprovalChanged(record);
            return Map.of("app", wire(record));
        }
    }

    private Map<String, Object> revoke(Params p) {
        String appId = reqStr(p, "appId");
        synchronized (library) {
            var record = load(appId);
            if (record == null) {
                throw notFound();
            }
            endApp(appId);
            var out = new LinkedHashMap<String, Object>();
            if (!"approved".equals(approval(record).get("status"))) {
                out.put("app", wire(record));
                out.put("revoked", false);
                return out;
            }
            approval(record).put("status", "revoked");
            record.put("updatedAt", Ids.now());
            save(record);
            audit(appId, "revoke", "");
            publishApprovalChanged(record);
            out.put("app", wire(record));
            out.put("revoked", true);
            return out;
        }
    }

    private Map<String, Object> readBundle(Params p) {
        String appId = reqStr(p, "appId");
        String path = reqStr(p, "path");
        String expected = optStr(p, "bundleHash");
        var record = load(appId);
        if (record == null) {
            throw notFound();
        }
        String hash = (String) record.get("bundleHash");
        if (expected != null && !expected.equals(hash)) {
            throw hashMismatch(hash);
        }
        byte[] bytes = AppBundle.readInstalled(bundleDir(appId, hash), path);
        if (bytes == null) {
            throw refusal("file-not-found", "no such file in the bundle");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("path", path);
        out.put("mimeType", AppBundle.mimeType(path));
        out.put("sizeBytes", (long) bytes.length);
        out.put("contentBase64", Base64.getEncoder().encodeToString(bytes));
        return out;
    }

    // ---- sessions --------------------------------------------------------------------------

    private Map<String, Object> sessionOpen(Params p) {
        requireUser();
        String appId = reqStr(p, "appId");
        Object blocked = p.raw().get("hostBlockedPaths");
        var hostBlocked = new ArrayList<Path>();
        if (blocked != null) {
            if (!(blocked instanceof List<?> items)) {
                throw invalidParams("hostBlockedPaths must be an array");
            }
            if (items.size() > 8) {
                throw invalidParams("hostBlockedPaths has more than 8 entries");
            }
            for (Object it : items) {
                if (!(it instanceof String s)
                        || !AppScopes.isAbsoluteSyntax(s)
                        || s.getBytes(StandardCharsets.UTF_8).length > AppPaths.MAX_PATH_BYTES
                        || s.contains("\0")) {
                    throw invalidParams("hostBlockedPaths entries must be absolute paths of at most 4096 bytes without NUL");
                }
                hostBlocked.add(Path.of(s));
            }
        }
        synchronized (library) {
            var record = load(appId);
            if (record == null) {
                throw notFound();
            }
            if (!approvedForInstalledHash(record)) {
                throw refusal("not-approved", "the app is not approved for its installed bundle");
            }
            byte[] raw = new byte[32];
            random.nextBytes(raw);
            String token = AppBundle.hex(raw);
            String sessionId = "as_" + UUID.randomUUID()
                    .toString()
                    .replace("-", "");
            var a = approval(record);
            long level = a.get("level") instanceof Number n ? n.longValue() : ((Number) ((Map<?, ?>) record.get("permissions")).get("level"))
                    .longValue();
            @SuppressWarnings("unchecked")
            var features = new ArrayList<String>((List<String>) a.get("features"));
            var principal = new Principal(appId, (String) record.get("name"),
                    (String) record.get("bundleHash"), level, features, sessionId);
            var result = new LinkedHashMap<String, Object>();
            result.put("sessionId", sessionId);
            result.put("appId", appId);
            result.put("bundleHash", record.get("bundleHash"));
            result.put("level", level);
            result.put("features", features);
            result.put("grantedScopes", a.get("grantedScopes"));
            result.put("executionPolicy", a.get("executionPolicy"));
            result.put("entry", record.get("entry"));
            result.put("window", record.get("window"));
            synchronized (sessions) {
                endAppLocked(appId);
                String hash = AppBundle.hex(AppBundle.sha256(token.getBytes(StandardCharsets.UTF_8)));
                tokens.put(hash, sessionId);
                appsOpen.put(appId, sessionId);
                var reqFs = Scopes.fromWire(((Map<?, ?>) record.get("permissions"))
                        .get("scopes"));
                var fs = reqFs == null ? null : reqFs.fs();
                boolean pickRead = fs != null && fs.read() != null && fs.read().contains(AppScopes.USER_PICK);
                boolean pickWrite = fs != null && fs.write() != null && fs.write().contains(AppScopes.USER_PICK);
                var granted = Scopes.fromWire(a.get("grantedScopes"));
                var execPolicy = a.get("executionPolicy") instanceof Map<?, ?> ep && ep.get("exec") instanceof String e
                        ? new ExecutionPolicy(e)
                        : null;
                sessions.put(
                        sessionId,
                        new Session(
                                principal,
                                hash,
                                result,
                                new ArrayList<>(),
                                granted,
                                execPolicy,
                                pickRead,
                                pickWrite,
                                new ArrayList<>(),
                                new ArrayList<>(),
                                hostBlocked,
                                new CompletableFuture<>()));
            }
            var out = new LinkedHashMap<String, Object>(result);
            out.put("token", token);
            return out;
        }
    }

    boolean end(String sessionId) {
        List<Connection> close;
        synchronized (sessions) {
            Session s = sessions.remove(sessionId);
            if (s == null) {
                return false;
            }
            tokens.remove(s.tokenHash());
            if (sessionId.equals(appsOpen.get(s.principal().appId()))) {
                appsOpen.remove(s.principal().appId());
            }
            close = new ArrayList<>(s.connections());
            s.ended().complete(null);
            endedRequests(s);
        }
        for (var c : close) {
            bound.remove(c);
            c.close();
        }
        return true;
    }

    private void endApp(String appId) {
        String id;
        synchronized (sessions) {
            id = appsOpen.get(appId);
        }
        if (id != null) {
            end(id);
        }
    }

    private void endAppLocked(String appId) {
        String id = appsOpen.get(appId);
        if (id == null) {
            return;
        }
        Session s = sessions.remove(id);
        appsOpen.remove(appId);
        if (s != null) {
            tokens.remove(s.tokenHash());
            s.ended().complete(null);
            endedRequests(s);
            for (var c : s.connections()) {
                bound.remove(c);
                Thread.ofVirtual().start(c::close);
            }
        }
    }

    // ---- Router.AppGate --------------------------------------------------------------------

    /** {@code app_session_attach_op}: bind the connection to the token's session. */
    @Override
    public Map<String, Object> attach(Map<String, Object> params, Connection connection) {
        if (!(params.get("token") instanceof String token)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "invalid-params");
            data.put("detail", "token is required");
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: token is required", data);
        }
        if (token.length() != 64 || !token.chars().allMatch(ch -> Character.digit(ch, 16) >= 0)) {
            throw refusal("session-invalid", "the app session is unknown or ended");
        }
        synchronized (sessions) {
            String id = tokens.get(AppBundle.hex(AppBundle.sha256(token.getBytes(StandardCharsets.UTF_8))));
            Session s = id == null ? null : sessions.get(id);
            if (s == null) {
                throw refusal("session-invalid", "the app session is unknown or ended");
            }
            s.connections().add(connection);
            bound.put(connection, s.principal());
            connection.onClose(() -> bound.remove(connection));
            return s.result();
        }
    }

    @Override
    public boolean isApp(Connection connection) {
        return connection != null && bound.containsKey(connection);
    }

    @Override
    public boolean allows(Connection connection, String method) {
        Principal p = bound.get(connection);
        if (p == null || method.isEmpty()) {
            return false;
        }
        return switch ((int) p.level()) {
            case 1 -> LEVEL1_METHODS.contains(method);
            case 2 -> LEVEL2_METHODS.contains(method);
            case 3 -> LEVEL3_METHODS.contains(method);
            default -> false;
        };
    }

    @Override
    public <T> T runAs(Connection connection, Supplier<T> body) {
        Principal p = bound.get(connection);
        if (p == null) {
            return body.get();
        }
        return ScopedValue.where(APP, p).call(body::get);
    }

    @Override
    public Object principalMe(Connection connection) {
        Principal p = bound.get(connection);
        return p == null ? null : me(p);
    }

    /** {@code app_principal_me}. */
    static Map<String, Object> me(Principal app) {
        var m = new LinkedHashMap<String, Object>();
        m.put("kind", "app");
        m.put("id", "app:" + app.appId());
        m.put("appId", app.appId());
        m.put("bundleHash", app.bundleHash());
        m.put("level", app.level());
        m.put("features", app.features());
        m.put("sessionId", app.sessionId());
        m.put("isAdministrator", false);
        m.put("login", null);
        m.put("displayName", app.name());
        m.put("avatarUrl", null);
        return m;
    }

    // ---- storage ---------------------------------------------------------------------------

    static String storageKey(Params p) {
        if (!(p.raw().get("key") instanceof String key)) {
            throw refusal("invalid-key", "key must be a string");
        }
        if (key.isEmpty() || key.getBytes(StandardCharsets.UTF_8).length > STORAGE_KEY_MAX_BYTES || key.codePoints().anyMatch(AppBundle::isControl)) {
            throw refusal("invalid-key", "key must be 1–256 UTF-8 bytes without control characters");
        }
        return key;
    }

    /**
     * {@code session_still_granted}: the stored record still approves this
     * session's bundle.
     */
    private boolean stillGranted(Principal app) {
        var record = load(app.appId());
        return record != null && app.bundleHash().equals(record.get("bundleHash")) && approvedForInstalledHash(record);
    }

    private Map<String, Object> storageGet(Params p) {
        var app = liveApp();
        String key = storageKey(p);
        var rows = store.tx(db -> store.rows(db, "SELECT value_json FROM intent_app_storage WHERE app_id = ? AND key = ?",
                app.appId(), key));
        var out = new LinkedHashMap<String, Object>();
        if (rows.isEmpty()) {
            out.put("found", false);
            out.put("value", null);
        } else {
            out.put("found", true);
            out.put("value", Json.parse((String) rows.getFirst().get("value_json")));
        }
        return out;
    }

    private synchronized Map<String, Object> storageSet(Params p) {
        var app = liveApp();
        String key = storageKey(p);
        if (!p.raw().containsKey("value")) {
            throw invalidParams("value is required");
        }
        String encoded = Json.write(p.raw().get("value"));
        int encodedLen = encoded.getBytes(StandardCharsets.UTF_8).length;
        if (encodedLen > STORAGE_VALUE_MAX_BYTES) {
            throw refusal("value-too-large", "the serialized value is larger than 256 KiB");
        }
        long size = key.getBytes(StandardCharsets.UTF_8).length + (long) encodedLen;
        if (!stillGranted(app)) {
            throw RpcException.forbidden("app session ended");
        }
        long[] result = store.tx(
                db -> {
                    long used = ((Number) store.rows(db, "SELECT COALESCE(SUM(size_bytes), 0) AS u FROM intent_app_storage WHERE app_id = ?", app.appId())
                            .getFirst()
                            .get("u"))
                            .longValue();
                    var old = store.rows(db, "SELECT size_bytes FROM intent_app_storage WHERE app_id = ? AND key = ?", app.appId(), key);
                    long after = used
                            - (old.isEmpty() ? 0 : ((Number) old.getFirst().get("size_bytes"))
                                    .longValue())
                            + size;
                    if (after > STORAGE_QUOTA_BYTES) {
                        return new long[] {0, used};
                    }
                    store.exec(db, "INSERT INTO intent_app_storage (app_id, key, value_json, size_bytes) VALUES (?,?,?,?) ON CONFLICT(app_id, key) DO UPDATE " + "SET value_json = excluded.value_json, size_bytes = excluded.size_bytes",
                            app.appId(), key, encoded, size);
                    return new long[] {1, after};
                });
        if (result[0] == 0) {
            var extra = new LinkedHashMap<String, Object>();
            extra.put("limitBytes", STORAGE_QUOTA_BYTES);
            extra.put("usedBytes", result[1]);
            throw AppBundle.appError("quota-exceeded", "the app storage quota is exceeded", extra);
        }
        return Map.of("usedBytes", result[1]);
    }

    private synchronized Map<String, Object> storageDelete(Params p) {
        var app = liveApp();
        String key = storageKey(p);
        if (!stillGranted(app)) {
            throw RpcException.forbidden("app session ended");
        }
        int n = store.tx(db -> store.exec(db, "DELETE FROM intent_app_storage WHERE app_id = ? AND key = ?",
                app.appId(), key));
        return Map.of("deleted", n > 0);
    }

    /** {@code prefix_upper_bound}. */
    static String prefixUpperBound(String prefix) {
        int[] cps = prefix.codePoints().toArray();
        int len = cps.length;
        while (len > 0) {
            int next = cps[len - 1] + 1;
            len--;
            if (next >= 0xD800 && next < 0xE000) {
                next = 0xE000;
            }
            if (next <= 0x10FFFF) {
                var sb = new StringBuilder();
                for (int i = 0; i < len; i++) {
                    sb.appendCodePoint(cps[i]);
                }
                sb.appendCodePoint(next);
                return sb.toString();
            }
        }
        return null;
    }

    private Map<String, Object> storageList(Params p) {
        var app = liveApp();
        String prefix = optStr(p, "prefix");
        if (prefix == null) {
            prefix = "";
        }
        String cursor = optStr(p, "cursor");
        String after = cursor == null ? null : decodeCursor(cursor);
        Object rawLimit = p.raw().get("limit");
        long limit = 100;
        if (rawLimit != null) {
            if (!(rawLimit instanceof Long l) || l < 0) {
                throw invalidParams("limit must be a non-negative integer");
            }
            limit = l;
        }
        if (limit < 1 || limit > 1000) {
            throw invalidParams("limit must be 1–1000");
        }
        String upper = prefixUpperBound(prefix);
        String pf = prefix;
        long lim = limit;
        var rows = store.tx(
                db -> store.rows(
                        db,
                        "SELECT key FROM intent_app_storage WHERE app_id = ? AND key >= ? AND (? IS NULL OR key < ?) " + "AND (? IS NULL OR key > ?) ORDER BY key LIMIT ?",
                        app.appId(),
                        pf,
                        upper,
                        upper,
                        after,
                        after,
                        lim + 1));
        var keys = new ArrayList<String>();
        rows.forEach(r -> keys.add((String) r.get("key")));
        String next = null;
        if (keys.size() > limit) {
            keys.subList((int) limit, keys.size()).clear();
            next = AppBundle.hex(keys.getLast().getBytes(StandardCharsets.UTF_8));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("keys", keys);
        out.put("nextCursor", next);
        return out;
    }

    static String decodeCursor(String cursor) {
        if (cursor.isEmpty() || cursor.length() % 2 != 0) {
            throw invalidParams("cursor is invalid");
        }
        byte[] bytes = new byte[cursor.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            int hi = Character.digit(cursor.charAt(2 * i), 16);
            int lo = Character.digit(cursor.charAt(2 * i + 1), 16);
            if (hi < 0 || lo < 0) {
                throw invalidParams("cursor is invalid");
            }
            bytes[i] = (byte) (hi * 16 + lo);
        }
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            throw invalidParams("cursor is invalid");
        }
    }

    // ---- notify ----------------------------------------------------------------------------

    private Map<String, Object> notify(Params p) {
        var app = liveApp();
        if (!app.hasFeature("notifications")) {
            throw RpcException.forbidden("feature notifications not approved");
        }
        String title = SkillService.rustTrim(reqStr(p, "title"));
        int len = title.codePointCount(0, title.length());
        if (len == 0 || len > 128) {
            throw invalidParams("title must be 1–128 chars");
        }
        String body = optStr(p, "body");
        if (body != null && body.codePointCount(0, body.length()) > 1024) {
            throw invalidParams("body must be at most 1024 chars");
        }
        String tag = optStr(p, "tag");
        if (tag != null) {
            int t = tag.codePointCount(0, tag.length());
            if (t < 1 || t > 64) {
                throw invalidParams("tag must be 1–64 chars");
            }
        }
        synchronized (notify) {
            long now = System.nanoTime();
            var window = notify.computeIfAbsent(app.appId(), k -> new ArrayDeque<>());
            while (!window.isEmpty() && now - window.peekFirst() >= NOTIFY_WINDOW.toNanos()) {
                window.pollFirst();
            }
            if (window.size() >= NOTIFY_LIMIT) {
                long wait = Math.max(1, (NOTIFY_WINDOW.toNanos() - (now - window.peekFirst())) / 1_000_000);
                var data = new LinkedHashMap<String, Object>();
                data.put("code", "rate-limited");
                data.put("retryAfterMs", wait);
                throw new RpcException(RpcException.INTERNAL, "rate limited", data);
            }
            window.addLast(now);
        }
        return Map.of("notificationId", "an_" + UUID.randomUUID()
                .toString()
                .replace("-", ""));
    }

    // ---- models ----------------------------------------------------------------------------

    static RpcException serviceError(String code, String message, Map<String, Object> extra) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", code);
        if (extra != null) {
            data.putAll(extra);
        }
        return new RpcException(RpcException.INTERNAL, message, data);
    }

    private static void requireModels(Principal app) {
        if (!app.hasFeature(FEATURE_MODELS)) {
            throw RpcException.forbidden("feature " + FEATURE_MODELS + " not approved");
        }
    }

    /** The provider rows and the effective default ({@code app_model_providers}). */
    private Map<String, Object> modelProviders() {
        var refs = new ArrayList<String[]>();
        for (String id : ONE_SHOT_PROVIDERS) {
            var cfg = AgentService.provider(id);
            if (cfg != null) {
                refs.add(new String[] {id, (String) cfg.get("displayName")});
            }
        }
        if (providers != null) {
            for (var meta : providers.profilesOrEmpty()) {
                var cfg = AgentService.provider(meta.baseProvider());
                if (ONE_SHOT_PROVIDERS.contains(meta.baseProvider()) && cfg != null) {
                    refs.add(new String[] {meta.ref(), cfg.get("displayName") + " (" + meta.name() + ")"});
                }
            }
        }
        var catalog = agents.modelCatalog();
        var rows = new ArrayList<Object>();
        for (String[] ref : refs) {
            String providerRef = ref[0];
            String reason = null;
            try {
                if (CompleteOnce.base(providerRef).equals("auggie")) {
                    if (agents.providerDisabled(providerRef)) {
                        agents.ensureProviderAvailable("app.complete", providerRef);
                    }
                    reason = "auggie one-shot completions run auggie --print, which intentd-java does not port";
                } else {
                    agents.ensureProviderAvailable("app.complete", providerRef);
                }
            } catch (RpcException e) {
                reason = e.getMessage();
            }
            boolean profile = providerRef.contains("@");
            List<Map<String, Object>> models = profile || catalog == null
                    ? null
                    : catalog.cachedCatalogRows(providerRef);
            var row = new LinkedHashMap<String, Object>();
            row.put("providerId", providerRef);
            row.put("displayName", ref[1]);
            row.put("available", reason == null);
            row.put("reason", reason);
            row.put("defaultModel",
                    profile || catalog == null
                            ? null
                            : catalog.cachedDefaultModel(providerRef));
            row.put("models", models == null ? List.of() : models);
            row.put("webTools", false);
            rows.add(row);
        }
        String derived = agents.derivedDefaultProvider();
        String def = derived != null && refs.stream().anyMatch(r -> r[0].equals(derived))
                ? derived
                : null;
        var out = new LinkedHashMap<String, Object>();
        out.put("defaultProvider", def);
        out.put("providers", rows);
        return out;
    }

    private Object modelsList() {
        requireModels(liveApp());
        return modelProviders();
    }

    static Long optU64(Params p, String key) {
        Object v = p.raw().get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof Long l && l >= 0) {
            return l;
        }
        throw invalidParams(key + " must be a non-negative integer");
    }

    /** {@code opt_complete_tools}: null when absent, else whether web was asked. */
    private static Boolean optTools(Params p) {
        Object v = p.raw().get("tools");
        if (v == null) {
            return null;
        }
        if (!(v instanceof List<?> items) || items.size() > 8) {
            throw invalidParams("tools must be an array of tool names (\"web\")");
        }
        boolean web = false;
        for (Object item : items) {
            if (!(item instanceof String name)) {
                throw invalidParams("tools must be an array of strings");
            }
            if (!name.equals("web")) {
                throw invalidParams("unknown tool: " + name);
            }
            web = true;
        }
        return web;
    }

    /**
     * {@code app.complete}: one stateless completion on the shared one-shot
     * route, in a private temporary directory. Web tools are not ported, so a
     * call that asks for them runs without tools and says so.
     */
    @SuppressWarnings("unchecked")
    private Object complete(Params p) {
        var app = liveApp();
        requireModels(app);
        String prompt = reqStr(p, "prompt");
        int promptLen = prompt.codePointCount(0, prompt.length());
        if (promptLen == 0 || promptLen > 200_000) {
            throw invalidParams("prompt must be 1\u2013200000 chars");
        }
        String system = optStr(p, "system");
        if (system != null && system.codePointCount(0, system.length()) > 50_000) {
            throw invalidParams("system must be at most 50000 chars");
        }
        String effort = optStr(p, "reasoningEffort");
        Boolean requestedTools = optTools(p);
        Long requestedTimeout = optU64(p, "timeoutMs");
        if (requestedTimeout != null && (requestedTimeout < 1000 || requestedTimeout > 300_000)) {
            throw invalidParams("timeoutMs must be 1000\u2013300000");
        }
        String provider = optStr(p, "provider");
        String model = optStr(p, "model");
        var listed = modelProviders();
        var rows = (List<Map<String, Object>>) listed.get("providers");
        String providerId = provider != null ? provider : (String) listed.get("defaultProvider");
        if (providerId == null) {
            return CompleteOnce.unavailable("No default model provider is set.");
        }
        Map<String, Object> row = rows.stream()
                .filter(r -> providerId.equals(r.get("providerId")))
                .findFirst()
                .orElseThrow(() -> refusal("provider-unknown", "unknown provider"));
        String runModel;
        if (model != null) {
            boolean known = ((List<Map<String, Object>>) row.get("models"))
                    .stream()
                    .anyMatch(m -> model.equals(m.get("id")));
            if (!known) {
                throw refusal("model-unknown", "unknown model");
            }
            runModel = model;
        } else {
            runModel = (String) row.get("defaultModel");
        }
        if (Boolean.FALSE.equals(row.get("available"))) {
            return CompleteOnce.unavailable(row.get("reason") instanceof String r ? r : "The provider is not available.");
        }
        long timeoutMs = requestedTimeout != null ? requestedTimeout : COMPLETE_DEFAULT_TIMEOUT_MS;
        var runner = agents.completeOnce;
        if (runner == null) {
            throw RpcException.internal("app.complete: the one-shot runner is not wired");
        }
        synchronized (inFlight) {
            int n = inFlight.getOrDefault(app.appId(), 0);
            if (n >= COMPLETE_MAX_IN_FLIGHT) {
                throw serviceError("rate-limited", "rate limited", Map.of("retryAfterMs", 1000L));
            }
            inFlight.put(app.appId(), n + 1);
        }
        try {
            Path cwd;
            try {
                cwd = Files.createTempDirectory("intent-app-");
            } catch (IOException e) {
                throw RpcException.internal("app.complete temp dir failed: " + FileService.ioText(e));
            }
            long inner = timeoutMs + 5_000;
            var task = new FutureTask<Map<String, Object>>(() -> {
                try {
                    return runner.onRoute(providerId, runModel, () -> cwd, prompt, system,
                            inner, effort);
                } finally {
                    AppBundle.deleteTree(cwd);
                }
            });
            Thread.ofVirtual()
                    .name("app-complete")
                    .start(task);
            Map<String, Object> result;
            try {
                result = task.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                task.cancel(true);
                throw serviceError("timeout", "the model call timed out", null);
            } catch (InterruptedException e) {
                task.cancel(true);
                Thread.currentThread().interrupt();
                throw RpcException.internal("app.complete interrupted");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RpcException r) {
                    if (r.getMessage() != null && r.getMessage().contains("timed out")) {
                        throw serviceError("timeout", "the model call timed out", null);
                    }
                    throw r;
                }
                throw RpcException.internal("app.complete task failed: " + e.getCause());
            }
            if (Boolean.FALSE.equals(result.get("available"))) {
                return CompleteOnce.unavailable((String) result.get("reason"));
            }
            var reply = new LinkedHashMap<String, Object>();
            reply.put("available", true);
            reply.put("text", result.get("text") instanceof String t ? t : "");
            reply.put("provider", providerId);
            reply.put("model",
                    result.get("model") instanceof String m
                            ? m
                            : runModel == null ? "" : runModel);
            if (requestedTools != null) {
                reply.put("tools", List.of());
                reply.put("toolUses", List.of());
            }
            return reply;
        } finally {
            synchronized (inFlight) {
                int n = inFlight.getOrDefault(app.appId(), 1) - 1;
                if (n <= 0) {
                    inFlight.remove(app.appId());
                } else {
                    inFlight.put(app.appId(), n);
                }
            }
        }
    }

    private static final int WORKSPACES_PER_MINUTE = 60;
    private static final long WORKSPACES_WINDOW_MS = 60_000L;
    private static final int WORKSPACES_DEFAULT_LIMIT = 50;
    private static final int WORKSPACES_MAX_LIMIT = 200;
    private final Map<String, ArrayDeque<Long>> workspaceReadStarts = new HashMap<>();

    private void admitWorkspaceRead(Principal app) {
        if (!app.hasFeature("workspaceRead")) {
            throw RpcException.forbidden("app does not have the workspaceRead feature");
        }
        if (!stillGranted(app)) {
            throw RpcException.forbidden("app session ended");
        }
        long now = System.currentTimeMillis();
        synchronized (workspaceReadStarts) {
            var q = workspaceReadStarts.computeIfAbsent(app.appId(), k -> new ArrayDeque<>());
            while (!q.isEmpty() && now - q.peekFirst() >= WORKSPACES_WINDOW_MS) {
                q.pollFirst();
            }
            if (q.size() >= WORKSPACES_PER_MINUTE) {
                long wait = Math.max(1L, WORKSPACES_WINDOW_MS - (now - q.peekFirst()));
                throw AppBundle.appError("rate-limited", "app.workspaces rate limit exceeded", Map.of("retryAfterMs", wait));
            }
            q.addLast(now);
        }
    }

    private Map<String, Object> workspacesList(Params p) {
        var app = liveApp();
        admitWorkspaceRead(app);
        boolean includeArchived = Boolean.TRUE.equals(p.raw().get("includeArchived"));
        if (p.raw().get("includeArchived") != null && !(p.raw().get("includeArchived") instanceof Boolean)) {
            throw invalidParams("includeArchived must be a boolean");
        }
        boolean includeRetired = Boolean.TRUE.equals(p.raw().get("includeRetired"));
        if (p.raw().get("includeRetired") != null && !(p.raw().get("includeRetired") instanceof Boolean)) {
            throw invalidParams("includeRetired must be a boolean");
        }
        int limit = WORKSPACES_DEFAULT_LIMIT;
        Object rawLimit = p.raw().get("limit");
        if (rawLimit != null) {
            if (!(rawLimit instanceof Number n) || n.doubleValue() != n.longValue()) {
                throw invalidParams("limit must be an integer");
            }
            long v = n.longValue();
            if (v < 1 || v > WORKSPACES_MAX_LIMIT) {
                throw invalidParams("limit must be 1–" + WORKSPACES_MAX_LIMIT);
            }
            limit = (int) v;
        }
        String cursor = optStr(p, "cursor");
        String afterCreated = null;
        String afterId = null;
        if (cursor != null && !cursor.isEmpty()) {
            try {
                String decoded = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
                int sep = decoded.indexOf('\0');
                if (sep <= 0 || sep >= decoded.length() - 1) {
                    throw invalidParams("invalid cursor");
                }
                afterCreated = decoded.substring(0, sep);
                afterId = decoded.substring(sep + 1);
            } catch (IllegalArgumentException e) {
                throw invalidParams("invalid cursor");
            }
        }
        final String fAfterCreated = afterCreated;
        final String fAfterId = afterId;
        final int fetchLimit = limit + 1;
        var rows = store.tx(
                db -> {
                    var sql = new StringBuilder("SELECT * FROM workspace WHERE id != '__chief__' AND id NOT LIKE '__home_%' AND status != 'Deleted'");
                    var args = new ArrayList<Object>();
                    if (!includeArchived && !includeRetired) {
                        sql.append(" AND archived = 0 AND status = 'Active'");
                    } else if (!includeArchived) {
                        sql.append(" AND (status = 'Active' OR status = 'Retired')");
                    } else if (!includeRetired) {
                        sql.append(" AND status != 'Retired'");
                    }
                    if (fAfterCreated != null) {
                        sql.append(" AND (created_at < ? OR (created_at = ? AND id < ?))");
                        args.add(fAfterCreated);
                        args.add(fAfterCreated);
                        args.add(fAfterId);
                    }
                    sql.append(" ORDER BY created_at DESC, id DESC LIMIT ?");
                    args.add(fetchLimit);
                    return store.rows(db, sql.toString(), args.toArray());
                });
        boolean hasMore = rows.size() > limit;
        if (hasMore) {
            rows = rows.subList(0, limit);
        }
        var outList = new ArrayList<Map<String, Object>>(rows.size());
        for (var r : rows) {
            outList.add(appWorkspaceWire(r));
        }
        String nextCursor = null;
        if (hasMore && !rows.isEmpty()) {
            var last = rows.getLast();
            String raw = String.valueOf(last.get("created_at")) + '\0' + last.get("id");
            nextCursor = Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        }
        var res = new LinkedHashMap<String, Object>();
        res.put("workspaces", outList);
        res.put("nextCursor", nextCursor);
        return res;
    }

    private Map<String, Object> workspacesGet(Params p) {
        var app = liveApp();
        admitWorkspaceRead(app);
        String wsId = reqStr(p, "workspaceId");
        if (wsId.isEmpty()) {
            throw invalidParams("workspaceId must be a non-empty string");
        }
        if ("__chief__".equals(wsId) || wsId.startsWith("__home_")) {
            throw AppBundle.appError("not-found", "workspace not found: " + wsId, null);
        }
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM workspace WHERE id = ? AND status != 'Deleted'", wsId));
        if (rows.isEmpty()) {
            throw AppBundle.appError("not-found", "workspace not found: " + wsId, null);
        }
        return Map.of("workspace", appWorkspaceWire(rows.getFirst()));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> appWorkspaceWire(Map<String, Object> r) {
        String id = String.valueOf(r.get("id"));
        String rawTitle = r.get("title") instanceof String s ? s.strip() : "";
        boolean hasTitle = !rawTitle.isEmpty() && !rawTitle.equals(id);
        String title = rawTitle.isEmpty() ? id : rawTitle;
        String status = r.get("status") instanceof String s ? s : "Active";
        boolean isRemote = r.get("is_remote") instanceof Number n && n.intValue() != 0;
        boolean archived = (r.get("archived") instanceof Number n && n.intValue() != 0)
                || "Archived".equals(status)
                || "Retired".equals(status);
        String statusMessage = r.get("status_message") instanceof String s && !s.isBlank()
                ? s.strip()
                : null;
        String worktreePath = null;
        if (!isRemote && !"Retired".equals(status)) {
            for (String col : List.of("worktree_path", "path", "repository_path")) {
                if (r.get(col) instanceof String s && !s.isEmpty()) {
                    worktreePath = s;
                    break;
                }
            }
        }
        List<Object> tags = List.of();
        if (r.get("tags") instanceof String tj && !tj.isEmpty()) {
            try {
                if (Json.parse(tj) instanceof List<?> l) {
                    tags = (List<Object>) l;
                }
            } catch (RuntimeException ignored) {
                tags = List.of();
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("title", title);
        m.put("hasTitle", hasTitle);
        m.put("status", status);
        m.put("archived", archived);
        m.put("statusMessage", statusMessage);
        m.put("branch", r.get("branch"));
        m.put("repositoryName", r.get("repository_name"));
        m.put("worktreePath", worktreePath);
        m.put("createdAt", r.get("created_at"));
        m.put("updatedAt", r.get("updated_at"));
        m.put("lastActivity", r.get("last_activity"));
        m.put("tags", tags);
        return m;
    }
}
