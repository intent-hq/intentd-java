package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AppExec.Prepared;
import dev.intentapp.intentd.service.AppExec.Request;
import dev.intentapp.intentd.service.AppFs.Ctx;
import dev.intentapp.intentd.service.AppLibrary.Principal;
import dev.intentapp.intentd.service.AppLibrary.Session;
import dev.intentapp.intentd.service.AppPaths.Access;
import dev.intentapp.intentd.service.AppPaths.Policy;
import dev.intentapp.intentd.service.AppPaths.Root;
import dev.intentapp.intentd.service.AppScopes.ExecutionPolicy;
import dev.intentapp.intentd.service.AppScopes.Scopes;
import dev.intentapp.intentd.store.Store;

/**
 * The privileged app calls ({@code app_ops/privileged.rs}): the dispatch and
 * audit of the level 3 methods, the per-app in-flight caps, the session view
 * (grant, roots, policy, end signal), the permission prompts ({@code
 * app.pendingPermissions} / {@code app.respondPermission}), session path
 * grants and {@code app.audit.list}.
 */
final class AppPrivileged {
    static final int FETCH_MAX_IN_FLIGHT = 4;
    static final int FETCH_PER_MINUTE = 60;
    static final int EXEC_MAX_IN_FLIGHT = 2;
    static final int FS_MAX_IN_FLIGHT = 8;
    static final int MAX_PATH_GRANTS = 64;
    static final long AUDIT_KEEP_DAYS = 30;
    static final int AUDIT_MAX_ROWS = 10_000;
    static final int AUDIT_SUMMARY_CHARS = 1024;
    static final int PROMPT_DESCRIPTION_CHARS = 2048;
    static final Duration PROMPT_TIMEOUT = Duration.ofMinutes(5);
    static final List<String> PRIVILEGED_APP_METHODS = List.of(
            "app.exec.run",
            "app.fs.delete",
            "app.fs.list",
            "app.fs.mkdir",
            "app.fs.read",
            "app.fs.stat",
            "app.fs.write",
            "app.network.fetch",
            "app.secrets.list",
            "app.secrets.request");
    private static final DateTimeFormatter ISO_MILLIS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final AppLibrary lib;
    private final Store store;
    private final EventBus events;
    private final AtomicLong auditSeq = new AtomicLong();
    private final AtomicLong promptSeq = new AtomicLong();
    private final Map<String, Integer> slots = new HashMap<>();
    private final Map<String, ArrayDeque<Long>> fetchStarts = new HashMap<>();
    private final Map<String, Prompt> prompts = new TreeMap<>();

    /** An open permission prompt (memory only). */
    record Prompt(String appId, String sessionId, Map<String, Object> request,
                  CompletableFuture<Boolean> answer) {}

    /** What a privileged call of one session may use. */
    record View(Scopes grant, Policy paths, ExecutionPolicy policy,
                List<Root> roots, CompletableFuture<Void> ended) {}

    AppPrivileged(AppLibrary lib, Store store, EventBus events) {
        this.lib = lib;
        this.store = store;
        this.events = events;
    }

    void register(Router router) {
        for (String m : List.of(
                "app.fs.stat",
                "app.fs.list",
                "app.fs.read",
                "app.fs.write",
                "app.fs.mkdir",
                "app.fs.delete",
                "app.exec.run",
                "app.network.fetch",
                "app.secrets.list",
                "app.secrets.request")) {
            router.register(m, (p, c) -> call(m, p));
        }
        router.register("app.session.grantPath", (p, c) -> grantPath(p));
        router.register("app.secrets.provide", (p, c) -> secretsProvide(p));
        router.register("app.secrets.dismiss", (p, c) -> secretsDismiss(p));
        router.register("app.secrets.forget", (p, c) -> secretsForget(p));
        router.register("app.pendingPermissions", (p, c) -> pendingPermissions(p));
        router.register("app.respondPermission", (p, c) -> respondPermission(p));
        router.register("app.audit.list", (p, c) -> auditList(p));
    }

    // ---- errors ----------------------------------------------------------------------------

    static boolean deniedCode(String code) {
        return List.of("scope-denied", "private-network-blocked", "path-outside-root",
                "secret-not-bound", "user-denied", "risk-not-acknowledged")
                .contains(code);
    }

    static RpcException userDenied() {
        return AppLibrary.refusal("user-denied", "the user did not allow the command");
    }

    static RpcException sessionInvalid() {
        return AppLibrary.refusal("session-invalid", "the app session is unknown or ended");
    }

    static RpcException scopeDenied(String detail) {
        return AppBundle.appError("scope-denied", "outside the granted scope: " + detail, Map.of("detail", detail));
    }

    static String clip(String s, int max) {
        if (s.codePointCount(0, s.length()) <= max) {
            return s;
        }
        return s.substring(0, s.offsetByCodePoints(0, Math.max(0, max - 1))) + "…";
    }

    /**
     * {@code exec::redact}: secret values replaced by {@code [REDACTED:NAME]},
     * longest first.
     */
    static String redact(String text, Map<String, String> secrets) {
        var pairs = new ArrayList<Entry<String, String>>();
        new TreeMap<>(secrets)
                .entrySet()
                .forEach(e -> {
                    if (!e.getValue().isEmpty()) {
                        pairs.add(e);
                    }
                });
        pairs.sort(Comparator.comparingInt((Entry<String, String> e) -> e.getValue().getBytes(StandardCharsets.UTF_8).length)
                .reversed());
        String out = text;
        for (var e : pairs) {
            if (out.contains(e.getValue())) {
                out = out.replace(e.getValue(), "[REDACTED:" + e.getKey() + "]");
            }
        }
        return out;
    }

    static String commandLine(String command, List<String> args) {
        var sb = new StringBuilder(command);
        for (String a : args) {
            sb.append(' ').append(a);
        }
        return sb.toString();
    }

    /**
     * {@code call_summary}: the audit summary of a privileged call, before
     * redaction.
     */
    static String callSummary(String method, Map<String, Object> params) {
        Function<String, String> s = k -> params.get(k) instanceof String v ? v : "";
        return switch (method) {
            case "app.network.fetch" -> (params.get("method") instanceof String m ? m : "GET")
                    + " "
                    + auditUrl(s.apply("url"));
            case "app.exec.run" -> {
                var args = new ArrayList<String>();
                if (params.get("args") instanceof List<?> l) {
                    for (Object o : l) {
                        if (o instanceof String a) {
                            args.add(a);
                        }
                    }
                }
                yield commandLine(s.apply("command"), args);
            }
            case "app.secrets.request" -> s.apply("name");
            default -> method.startsWith("app.fs.") ? s.apply("path") : "";
        };
    }

    /** {@code network::audit_url}: no query, fragment or user info. */
    static String auditUrl(String raw) {
        try {
            var u = new URI(raw);
            if (u.getScheme() != null && u.getHost() != null && u.isAbsolute()) {
                String host = u.getRawAuthority();
                int at = host.lastIndexOf('@');
                if (at >= 0) {
                    host = host.substring(at + 1);
                }
                String path = u.getRawPath() == null || u.getRawPath().isEmpty()
                        ? "/"
                        : u.getRawPath();
                return u.getScheme().toLowerCase(Locale.ROOT) + "://" + host.toLowerCase(Locale.ROOT) + path;
            }
        } catch (URISyntaxException ignored) {
            // Not a URL: cut at ? or #.
        }
        int cut = raw.length();
        for (char c : new char[] {'?', '#'}) {
            int i = raw.indexOf(c);
            if (i >= 0 && i < cut) {
                cut = i;
            }
        }
        return raw.substring(0, cut);
    }

    /** {@code grant_flags}: the critical flags of a session path grant. */
    static List<String> grantFlags(Policy policy, Path canon, Access access) {
        var flags = new ArrayList<String>();
        if (policy.isSensitive(canon)) {
            flags.add("fs-sensitive");
        }
        boolean broad = AppScopes.isRootOrEmpty(canon) || (policy.home() != null && AppPaths.within(policy.home(), canon));
        if (access == Access.WRITE && broad) {
            flags.add("fs-write-broad");
        }
        flags.sort(AppBundle::compareBytes);
        return flags;
    }

    // ---- audit -----------------------------------------------------------------------------

    /** {@code app_audit}: append one row; never fails the call. */
    void audit(
            String appId,
            String sessionId,
            String action,
            String outcome,
            String code,
            String summary,
            Long durationMs) {
        long ms = System.currentTimeMillis();
        long seq = auditSeq.getAndIncrement() & 0xffff_ffffL;
        String id = String.format("aud_%012x%08x", ms, seq);
        String at = ISO_MILLIS.format(Instant.ofEpochMilli(ms));
        String clipped = clip(redact(summary, lib.memorySecretValues(appId)), AUDIT_SUMMARY_CHARS);
        var entry = new LinkedHashMap<String, Object>();
        entry.put("id", id);
        entry.put("appId", appId);
        entry.put("at", at);
        entry.put("sessionId", sessionId);
        entry.put("action", action);
        entry.put("outcome", outcome);
        entry.put("code", code);
        entry.put("summary", clipped);
        entry.put("durationMs", durationMs);
        String keepFrom = ISO_MILLIS.format(Instant.ofEpochMilli(ms).minus(Duration.ofDays(AUDIT_KEEP_DAYS)));
        try {
            store.tx(db -> {
                store.exec(db, "INSERT OR IGNORE INTO intent_app_audit (app_id, id, at, entry_json) VALUES (?,?,?,?)",
                        appId, id, at, Json.write(entry));
                store.exec(db, "DELETE FROM intent_app_audit WHERE app_id = ? AND (at < ? OR id < COALESCE((SELECT id FROM intent_app_audit WHERE app_id = ? ORDER BY id DESC LIMIT 1 OFFSET ?), ''))",
                        appId, keepFrom, appId, (long) (AUDIT_MAX_ROWS - 1));
                return null;
            });
        } catch (RuntimeException e) {
            System.getLogger(AppPrivileged.class.getName()).log(Level.WARNING, "app audit append failed for " + appId + ": " + e.getMessage());
        }
    }

    /** {@code app.audit.list}. */
    private Map<String, Object> auditList(Params p) {
        String appId = AppLibrary.reqStr(p, "appId");
        if (lib.load(appId) == null) {
            throw AppLibrary.notFound();
        }
        String cursor = AppLibrary.optStr(p, "cursor");
        if (cursor != null && (!cursor.startsWith("aud_") || cursor.length() != 24)) {
            throw AppLibrary.invalidParams("cursor is invalid");
        }
        Long rawLimit = AppLibrary.optU64(p, "limit");
        long limit = rawLimit == null ? 100 : rawLimit;
        if (limit < 1 || limit > 500) {
            throw AppLibrary.invalidParams("limit must be 1–500");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT id, entry_json FROM intent_app_audit WHERE app_id = ? AND (? IS NULL OR id < ?) ORDER BY id DESC LIMIT ?",
                appId, cursor, cursor, limit + 1));
        String next = null;
        var list = new ArrayList<>(rows);
        if (list.size() > limit) {
            list.subList((int) limit, list.size()).clear();
            next = (String) list.getLast().get("id");
        }
        var entries = new ArrayList<Object>();
        for (var r : list) {
            try {
                entries.add(Json.parse((String) r.get("entry_json")));
            } catch (RuntimeException ignored) {
                // An unreadable row is skipped.
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("entries", entries);
        out.put("nextCursor", next);
        return out;
    }

    // ---- caps ------------------------------------------------------------------------------

    /** One in-flight slot; closing releases it. */
    AutoCloseable acquireSlot(String kind, String appId, int max,
            long retryAfterMs) {
        String key = kind + "\0" + appId;
        synchronized (slots) {
            int n = slots.getOrDefault(key, 0);
            if (n >= max) {
                throw AppLibrary.serviceError("rate-limited", "rate limited", Map.of("retryAfterMs", retryAfterMs));
            }
            slots.put(key, n + 1);
        }
        return () -> {
            synchronized (slots) {
                int n = slots.getOrDefault(key, 1) - 1;
                if (n <= 0) {
                    slots.remove(key);
                } else {
                    slots.put(key, n);
                }
            }
        };
    }

    void admitFetchStart(String appId) {
        synchronized (fetchStarts) {
            long now = System.nanoTime();
            var window = fetchStarts.computeIfAbsent(appId, k -> new ArrayDeque<>());
            while (!window.isEmpty() && now - window.peekFirst() >= TimeUnit.SECONDS.toNanos(60)) {
                window.pollFirst();
            }
            if (window.size() >= FETCH_PER_MINUTE) {
                long wait = Math.max(1, (TimeUnit.SECONDS.toNanos(60) - (now - window.peekFirst())) / 1_000_000);
                throw AppLibrary.serviceError("rate-limited", "rate limited", Map.of("retryAfterMs", wait));
            }
            window.addLast(now);
        }
    }

    /** {@code session_view}. */
    View view(Principal app) {
        Session s = lib.session(app.sessionId());
        if (s == null) {
            throw RpcException.forbidden("app session ended");
        }
        Scopes grant = s.grant() == null ? Scopes.EMPTY : s.grant();
        var roots = new ArrayList<Root>();
        if (grant.fs() != null) {
            if (grant.fs().read() != null) {
                for (String r : grant.fs().read()) {
                    roots.add(new Root(Path.of(r), Access.READ));
                }
            }
            if (grant.fs().write() != null) {
                for (String r : grant.fs().write()) {
                    roots.add(new Root(Path.of(r), Access.WRITE));
                }
            }
        }
        synchronized (lib.sessionsLock()) {
            roots.addAll(s.pathGrants());
        }
        Policy paths = s.hostBlocked().isEmpty() ? lib.policy : lib.policy.withBlocked(s.hostBlocked());
        return new View(grant, paths, s.execPolicy(), roots,
                s.ended());
    }

    // ---- dispatch --------------------------------------------------------------------------

    /** {@code app_privileged_call}: run one privileged method and audit it. */
    Object call(String method, Params params) {
        Principal app = lib.liveApp();
        long started = System.nanoTime();
        String outcome = "ok";
        String code = null;
        try {
            return inner(app, method, params);
        } catch (RpcException e) {
            if (e.code() == -32003) {
                outcome = "denied";
                code = "forbidden";
            } else if (e.data() instanceof Map<?, ?> d && d.get("code") instanceof String c) {
                code = c;
                outcome = deniedCode(code) ? "denied" : "error";
            } else {
                outcome = "error";
                code = "internal";
            }
            throw e;
        } catch (RuntimeException e) {
            outcome = "error";
            code = "internal";
            throw e;
        } finally {
            audit(app.appId(), app.sessionId(), method, outcome,
                    code, callSummary(method, params.raw()), (System.nanoTime() - started) / 1_000_000);
        }
    }

    private static void requireFeature(Principal app, String feature) {
        if (!app.hasFeature(feature)) {
            throw RpcException.forbidden("feature " + feature + " not approved");
        }
    }

    private Object inner(Principal app, String method, Params params) {
        return switch (method) {
            case "app.fs.stat", "app.fs.list", "app.fs.read" -> {
                requireFeature(app, "fsRead");
                yield fs(app, method, params);
            }
            case "app.fs.write", "app.fs.mkdir", "app.fs.delete" -> {
                requireFeature(app, "fsWrite");
                yield fs(app, method, params);
            }
            case "app.exec.run" -> exec(app, params);
            case "app.network.fetch" -> fetch(app, params);
            case "app.secrets.list" -> secretsList(app);
            case "app.secrets.request" -> secretsRequest(app, params);
            default -> throw RpcException.notFound("method " + method);
        };
    }

    /** {@code app_network_fetch}: the fetch under its timeout and the session end. */
    private Object fetch(Principal app, Params params) {
        requireFeature(app, "network");
        View view = view(app);
        AppNetwork.Request req = AppNetwork.parse(params);
        try (var slot = acquireSlot("fetch", app.appId(), FETCH_MAX_IN_FLIGHT, 1000)) {
            admitFetchStart(app.appId());
            Map<String, String> secrets = lib.secretValues(app.appId());
            var task = new FutureTask<Map<String, Object>>(() -> AppNetwork.run(app.appId(), req, view.grant(), secrets));
            Thread worker = Thread.ofVirtual()
                    .name("app-fetch")
                    .start(task);
            var done = new CompletableFuture<Boolean>();
            Thread.ofVirtual().start(() -> {
                try {
                    task.get();
                } catch (Exception ignored) {
                    // Reported below.
                }
                done.complete(false);
            });
            view.ended().thenRun(() -> done.complete(true));
            boolean ended;
            try {
                ended = done.get(req.timeoutMs(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                task.cancel(true);
                worker.interrupt();
                throw AppLibrary.serviceError("timeout", "the request timed out", null);
            }
            if (ended && !task.isDone()) {
                task.cancel(true);
                worker.interrupt();
                throw RpcException.forbidden("app session ended");
            }
            try {
                return task.get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof RpcException r) {
                    throw r;
                }
                throw RpcException.internal("app.network.fetch failed: " + e.getCause());
            }
        } catch (RpcException e) {
            throw e;
        } catch (Exception e) {
            throw RpcException.internal("app.network.fetch failed: " + e);
        }
    }

    /** {@code app_exec_run}. */
    private Object exec(Principal app, Params params) {
        requireFeature(app, "exec");
        View view = view(app);
        Request req = AppExec.parse(params);
        String entry = AppExec.checkScope(view.grant(), req);
        String cwdMode = view.grant().exec() == null ? "temp" : view.grant()
                .exec()
                .cwdMode();
        Path cwd = null;
        if (req.cwd() != null) {
            if (cwdMode.equals("temp")) {
                throw scopeDenied("cwd needs cwdMode approved-dirs or any");
            }
            Path resolved = AppPaths.resolve(req.cwd());
            if (!Files.isDirectory(resolved)) {
                throw AppLibrary.invalidParams("cwd is not an existing directory");
            }
            if (cwdMode.equals("approved-dirs")) {
                try {
                    AppPaths.checkAccess(view.paths(), view.roots(), resolved, Access.READ);
                } catch (RpcException e) {
                    AppPaths.checkAccess(view.paths(), view.roots(), resolved, Access.WRITE);
                }
            } else if (view.paths().isBlocked(resolved)) {
                throw AppPaths.outsideRoot("blocked", resolved);
            }
            cwd = resolved;
        }
        Map<String, String> secrets = lib.secretValues(app.appId());
        List<String[]> secretEnv = AppExec.secretEnvValues(view.grant(), entry, req.secretEnv(), secrets);
        try (var slot = acquireSlot("exec", app.appId(), EXEC_MAX_IN_FLIGHT, 1000)) {
            Path temp = null;
            try {
                if (cwd == null) {
                    try {
                        temp = Files.createTempDirectory("intent-app-exec-");
                    } catch (IOException e) {
                        throw RpcException.internal("app.exec.run temp dir failed: " + FileService.ioText(e));
                    }
                }
                Path runDir = cwd != null ? cwd : temp;
                Prepared prepared = AppExec.prepare(req, runDir, secretEnv);
                if (view.policy() != null && view.policy().prompts()) {
                    var description = new StringBuilder(req.shell() ? AppExec.SHELL_PREFIX + " " + req.command() : commandLine(req.command(), req.args()));
                    description.append(" (cwd ")
                               .append(runDir)
                               .append(')');
                    if (!req.secretEnv().isEmpty()) {
                        description.append(" secrets: ").append(String.join(", ",
                                req.secretEnv()
                                   .stream()
                                   .map(kv -> kv[1])
                                   .toList()));
                    }
                    prompt(app, view.ended(), clip(redact(description.toString(), secrets), PROMPT_DESCRIPTION_CHARS));
                }
                return AppExec.run(req, prepared, secrets, view.ended());
            } finally {
                if (temp != null) {
                    AppBundle.deleteTree(temp);
                }
            }
        } catch (RpcException e) {
            throw e;
        } catch (Exception e) {
            throw RpcException.internal("app.exec.run failed: " + e);
        }
    }

    private Object fs(Principal app, String method, Params params) {
        View view = view(app);
        try (var slot = acquireSlot("fs", app.appId(), FS_MAX_IN_FLIGHT, 100)) {
            var ctx = new Ctx(view.paths(), view.roots());
            return switch (method) {
                case "app.fs.stat" -> AppFs.stat(ctx, params);
                case "app.fs.list" -> AppFs.list(ctx, params);
                case "app.fs.read" -> AppFs.read(ctx, params);
                case "app.fs.write" -> AppFs.write(ctx, params);
                case "app.fs.mkdir" -> AppFs.mkdir(ctx, params);
                case "app.fs.delete" -> AppFs.delete(ctx, params);
                default -> throw RpcException.notFound("method " + method);
            };
        } catch (RpcException e) {
            throw e;
        } catch (Exception e) {
            throw RpcException.internal("app.fs task failed: " + e);
        }
    }

    // ---- secrets ---------------------------------------------------------------------------

    static final int MAX_SECRET_REQUESTS = 4;
    static final int MAX_SECRET_BYTES = 8192;

    /** {@code app.secrets.list}. */
    private Object secretsList(Principal app) {
        requireFeature(app, "secrets");
        View view = view(app);
        var provided = lib.providedSecretNames(app.appId());
        var out = new ArrayList<Object>();
        if (view.grant().secrets() != null) {
            for (String n : view.grant()
                                .secrets()
                                .names()) {
                var b = AppScopes.effectiveBinding(view.grant(), n);
                var m = new LinkedHashMap<String, Object>();
                m.put("name", n);
                m.put("provided", provided.contains(n));
                m.put("persisted", false);
                m.put("origins", b.origins());
                m.put("commands", b.commands());
                out.add(m);
            }
        }
        return Map.of("secrets", out);
    }

    /** {@code app.secrets.request}. */
    private Object secretsRequest(Principal app, Params params) {
        requireFeature(app, "secrets");
        String name = AppLibrary.reqStr(params, "name");
        String reason = AppLibrary.optStr(params, "reason");
        if (reason != null && reason.codePointCount(0, reason.length()) > 280) {
            throw AppLibrary.invalidParams("reason must be at most 280 chars");
        }
        View view = view(app);
        boolean granted = view.grant().secrets() != null && view.grant()
                .secrets()
                .names()
                .contains(name);
        if (!granted) {
            throw AppExec.secretNotBound(name);
        }
        if (lib.providedSecretNames(app.appId()).contains(name)) {
            var m = new LinkedHashMap<String, Object>();
            m.put("provided", true);
            m.put("requestId", null);
            return m;
        }
        String requestId;
        boolean created;
        synchronized (lib.sessionsLock()) {
            Session s = lib.sessionLocked(app.sessionId());
            if (s == null) {
                throw RpcException.forbidden("app session ended");
            }
            String[] existing = s.secretRequests()
                                 .stream()
                                 .filter(r -> r[0].equals(name))
                                 .findFirst()
                                 .orElse(null);
            if (existing != null) {
                requestId = existing[1];
                created = false;
            } else {
                if (s.secretRequests().size() >= MAX_SECRET_REQUESTS) {
                    throw AppLibrary.serviceError("rate-limited", "rate limited", Map.of("retryAfterMs", 1000L));
                }
                requestId = "asreq_" + UUID.randomUUID()
                        .toString()
                        .replace("-", "");
                s.secretRequests().add(new String[] {name, requestId});
                created = true;
            }
        }
        if (created) {
            var d = new LinkedHashMap<String, Object>();
            d.put("appId", app.appId());
            d.put("requestId", requestId);
            d.put("name", name);
            d.put("reason", reason);
            publishTransient("app:secret-requested", d);
            publishTransient("app:secrets-changed",
                    AppLibrary.secretsChanged(app.appId(), List.of(name)));
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("provided", false);
        m.put("requestId", requestId);
        return m;
    }

    /**
     * {@code app.secrets.provide} (user-only): kept in memory ({@code
     * persisted: false}).
     */
    private Object secretsProvide(Params p) {
        AppLibrary.requireUser();
        String appId = AppLibrary.reqStr(p, "appId");
        String name = AppLibrary.reqStr(p, "name");
        if (!(p.raw().get("value") instanceof String value)) {
            throw AppLibrary.invalidParams("value must be a string");
        }
        int bytes = value.getBytes(StandardCharsets.UTF_8).length;
        if (value.isEmpty() || bytes > MAX_SECRET_BYTES || value.contains("\0")) {
            throw AppLibrary.invalidParams("value must be 1\u20138192 UTF-8 bytes without NUL");
        }
        AppLibrary.optStr(p, "requestId");
        boolean wasProvided;
        boolean hadRequest;
        synchronized (lib.libraryLock()) {
            var record = lib.load(appId);
            if (record == null) {
                throw AppLibrary.notFound();
            }
            if (!AppLibrary.approvedForInstalledHash(record)) {
                throw AppLibrary.refusal("not-approved", "the app is not approved for its installed bundle");
            }
            var grant = Scopes.fromWire(AppLibrary.approval(record).get("grantedScopes"));
            boolean granted = grant != null && grant.secrets() != null && grant.secrets()
                    .names()
                    .contains(name);
            if (!granted) {
                throw AppExec.secretNotBound(name);
            }
            wasProvided = lib.providedSecretNames(appId).contains(name);
            lib.putSecret(appId, name, value);
            synchronized (lib.sessionsLock()) {
                Session s = lib.openSessionLocked(appId);
                hadRequest = s != null && s.secretRequests().removeIf(r -> r[0].equals(name));
            }
        }
        if (!wasProvided || hadRequest) {
            publishTransient("app:secrets-changed", AppLibrary.secretsChanged(appId, List.of(name)));
        }
        audit(appId, null, "secret-provide", "ok", null, name,
                null);
        var m = new LinkedHashMap<String, Object>();
        m.put("provided", true);
        m.put("persisted", false);
        return m;
    }

    /**
     * {@code app.secrets.dismiss}: the user closed the masked input without a
     * value.
     */
    private Object secretsDismiss(Params p) {
        String appId = AppLibrary.reqStr(p, "appId");
        String requestId = AppLibrary.reqStr(p, "requestId");
        if (lib.load(appId) == null) {
            throw AppLibrary.notFound();
        }
        String dismissed = null;
        synchronized (lib.sessionsLock()) {
            Session s = lib.openSessionLocked(appId);
            if (s != null) {
                for (int i = 0; i < s.secretRequests().size(); i++) {
                    if (s.secretRequests()
                         .get(i)[1]
                         .equals(requestId)) {
                        dismissed = s.secretRequests().remove(i)[0];
                        break;
                    }
                }
            }
        }
        if (dismissed != null) {
            publishTransient("app:secrets-changed", AppLibrary.secretsChanged(appId, List.of(dismissed)));
        }
        return Map.of("dismissed", dismissed != null);
    }

    /** {@code app.secrets.forget}: one name, or every value of the app. */
    private Object secretsForget(Params p) {
        String appId = AppLibrary.reqStr(p, "appId");
        String name = AppLibrary.optStr(p, "name");
        if (lib.load(appId) == null) {
            throw AppLibrary.notFound();
        }
        List<String> keep = null;
        if (name != null) {
            keep = lib.providedSecretNames(appId)
                      .stream()
                      .filter(x -> !x.equals(name))
                      .toList();
        }
        int forgotten = lib.dropSecrets(appId, keep);
        audit(appId, null, "secret-forget", "ok", null,
                name == null ? "*" : name, null);
        return Map.of("forgotten", (long) forgotten);
    }

    // ---- prompts ---------------------------------------------------------------------------

    static Duration promptTimeout() {
        String v = System.getenv("INTENTD_TEST_APP_PROMPT_TIMEOUT_MS");
        if (v != null) {
            try {
                return Duration.ofMillis(Long.parseLong(v));
            } catch (NumberFormatException ignored) {
                // The default.
            }
        }
        return PROMPT_TIMEOUT;
    }

    /**
     * {@code app_prompt}: ask the user; throws {@code user-denied} unless
     * allowed.
     */
    void prompt(Principal app, CompletableFuture<Void> ended, String description) {
        long nowMs = System.currentTimeMillis();
        long n = promptSeq.incrementAndGet();
        String requestId = "aperm_" + nowMs + "_" + n;
        var request = new LinkedHashMap<String, Object>();
        request.put("requestId", requestId);
        request.put("appId", app.appId());
        request.put("sessionId", app.sessionId());
        request.put("title", "Run command");
        request.put("description", description);
        request.put("options",
                List.of(option("allow_once", "Allow", false), option("reject_once", "Deny", true)));
        request.put("agentName", null);
        request.put("riskLevel", "high");
        request.put("timestamp", nowMs);
        var answer = new CompletableFuture<Boolean>();
        synchronized (prompts) {
            prompts.put(requestId,
                    new Prompt(app.appId(), app.sessionId(), request, answer));
        }
        publishTransient("app:permission-request", request);
        ended.thenRun(() -> answer.complete(false));
        boolean allowed;
        try {
            allowed = answer.get(promptTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            allowed = false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            allowed = false;
        } catch (ExecutionException e) {
            allowed = false;
        }
        synchronized (prompts) {
            prompts.remove(requestId);
        }
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("appId", app.appId());
        resolved.put("requestId", requestId);
        resolved.put("outcome", allowed ? "allowed" : "denied");
        publishTransient("app:permission-resolved", resolved);
        if (!allowed) {
            throw userDenied();
        }
    }

    private static Map<String, Object> option(String id, String label, boolean destructive) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("label", label);
        m.put("description", null);
        m.put("destructive", destructive);
        m.put("kind", id);
        return m;
    }

    void publishTransient(String type, Map<String, Object> data) {
        if (events != null) {
            events.publishTransient(type, "", data);
        }
    }

    /** {@code app.pendingPermissions}. */
    private Map<String, Object> pendingPermissions(Params p) {
        String appId = AppLibrary.optStr(p, "appId");
        if (appId != null && lib.load(appId) == null) {
            throw AppLibrary.notFound();
        }
        var requests = new ArrayList<Map<String, Object>>();
        synchronized (prompts) {
            for (var pr : prompts.values()) {
                if (appId == null || appId.equals(pr.appId())) {
                    requests.add(pr.request());
                }
            }
        }
        requests.sort(Comparator.comparingLong((Map<String, Object> r) -> (Long) r.get("timestamp"))
                .thenComparing(r -> (String) r.get("requestId"), AppBundle::compareBytes));
        return Map.of("requests", requests);
    }

    /** {@code app.respondPermission} (user-only). */
    private Map<String, Object> respondPermission(Params p) {
        AppLibrary.requireUser();
        String requestId = AppLibrary.reqStr(p, "requestId");
        if (!(p.raw().get("outcome") instanceof Map<?, ?> outcome)) {
            throw AppLibrary.invalidParams("outcome must be an object");
        }
        boolean allowed;
        Object o = outcome.get("outcome");
        if ("cancelled".equals(o)) {
            allowed = false;
        } else if ("selected".equals(o)) {
            Object opt = outcome.get("optionId");
            if ("allow_once".equals(opt)) {
                allowed = true;
            } else if ("reject_once".equals(opt)) {
                allowed = false;
            } else {
                throw AppLibrary.invalidParams("outcome.optionId is not an option");
            }
        } else {
            throw AppLibrary.invalidParams("outcome.outcome must be selected or cancelled");
        }
        Prompt prompt;
        synchronized (prompts) {
            prompt = prompts.remove(requestId);
        }
        if (prompt == null) {
            return Map.of("resolved", false);
        }
        boolean resolved = prompt.answer().complete(allowed);
        if (resolved) {
            audit(
                    prompt.appId(),
                    prompt.sessionId(),
                    "prompt-answer",
                    allowed ? "ok" : "denied",
                    null,
                    prompt.request().get("description") instanceof String d ? d : "",
                    null);
        }
        return Map.of("resolved", resolved);
    }

    // ---- path grants -----------------------------------------------------------------------

    /** {@code app.session.grantPath} (user-only). */
    private Map<String, Object> grantPath(Params p) {
        AppLibrary.requireUser();
        String sessionId = AppLibrary.reqStr(p, "sessionId");
        String raw = AppLibrary.reqStr(p, "path");
        String rawAccess = AppLibrary.reqStr(p, "access");
        Access access = switch (rawAccess) {
            case "read" -> Access.READ;
            case "write" -> Access.WRITE;
            default -> throw AppLibrary.invalidParams("access must be read or write");
        };
        boolean riskAcknowledged = AppLibrary.optBool(p, "riskAcknowledged");
        String appId;
        boolean allowed;
        List<Path> hostBlocked;
        synchronized (lib.sessionsLock()) {
            Session s = lib.sessionLocked(sessionId);
            if (s == null) {
                throw sessionInvalid();
            }
            String feature = access == Access.READ ? "fsRead" : "fsWrite";
            boolean pick = access == Access.READ ? s.pickRead() : s.pickWrite();
            appId = s.principal().appId();
            allowed = s.principal().hasFeature(feature) && pick;
            hostBlocked = List.copyOf(s.hostBlocked());
        }
        Map<String, Object> result = null;
        RpcException error = null;
        try {
            if (!allowed) {
                throw scopeDenied((access == Access.READ ? "read" : "write")
                        + " picks are not granted ("
                        + AppScopes.USER_PICK
                        + ")");
            }
            Policy policy = lib.policy.withBlocked(hostBlocked);
            Path path;
            try {
                path = Path.of(raw);
            } catch (InvalidPathException e) {
                throw AppLibrary.invalidParams("path must be an absolute path of at most 4096 bytes without NUL");
            }
            Path canon = policy.canonicalRoot(path, false);
            List<String> flags = grantFlags(policy, canon, access);
            if (!flags.isEmpty() && !riskAcknowledged) {
                throw AppLibrary.riskNotAcknowledged(flags);
            }
            synchronized (lib.sessionsLock()) {
                Session s = lib.sessionLocked(sessionId);
                if (s == null) {
                    throw sessionInvalid();
                }
                if (s.pathGrants().size() >= MAX_PATH_GRANTS) {
                    throw AppLibrary.invalidParams("a session has at most 64 path grants");
                }
                var root = new Root(canon, access);
                if (!s.pathGrants().contains(root)) {
                    s.pathGrants().add(root);
                }
            }
            result = Map.of("path", AppPaths.shown(canon));
            return result;
        } catch (RpcException e) {
            error = e;
            throw e;
        } finally {
            String outcome;
            String code = null;
            if (error == null) {
                outcome = "ok";
            } else if (error.data() instanceof Map<?, ?> d && d.get("code") instanceof String c) {
                outcome = "denied";
                code = c;
            } else {
                outcome = "error";
            }
            audit(appId, sessionId, "grant-path", outcome, code, raw,
                    null);
        }
    }
}
