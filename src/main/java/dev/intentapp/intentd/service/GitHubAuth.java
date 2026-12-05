package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;

/**
 * The GitHub OAuth device flow behind {@code github.connect}, {@code
 * github.cancelAuth} and {@code github.revoke} ({@code github_auth_ops.rs},
 * {@code device_flow.rs}). The daemon owns one flow: connect returns the
 * user code, a background poll stores the token when the user authorizes,
 * and every terminal transition is broadcast as {@code github:auth-changed}
 * and {@code sourceControl:auth-changed}. An authorized device flow offers
 * the token to the {@code gh} CLI and a revoke logs {@code gh} out when it
 * holds that token. Port difference: the multiplayer primary-identity lock is
 * not ported.
 */
final class GitHubAuth {
    static final String LOGIN_BASE_ENV = "INTENTD_GITHUB_LOGIN_BASE_URI";
    static final String DEFAULT_LOGIN_BASE = "https://github.com";
    static final String TOKEN_METHOD_ACCOUNT = "sourceControl.github.tokenMethod";
    static final String DEFAULT_CLIENT_ID = "Ov23li8bvmPsd4B4pW38";
    static final List<String> DEFAULT_SCOPES = List.of("repo", "read:org", "workflow", "gist");
    static final int MAX_CONSECUTIVE_POLL_ERRORS = 3;
    static final long SLOW_DOWN_BUMP_SECS = 5;

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();
    private static final AtomicLong NEXT_FLOW = new AtomicLong(1);

    private final SecretStore secrets;
    private final SettingsService settings;
    private final EventBus events;

    /** The resident flow, or null; guarded by {@code this}. */
    private Slot slot;

    GitHubAuth(SecretStore secrets, SettingsService settings, EventBus events) {
        this.secrets = secrets;
        this.settings = settings;
        this.events = events;
    }

    static final class Slot {
        final long flowId;
        final String userCode;
        final String verificationUri;
        final long interval;
        final long deadlineNanos;
        String phase = "pending";

        Slot(long flowId, String userCode, String verificationUri,
             long interval, long deadlineNanos) {
            this.flowId = flowId;
            this.userCode = userCode;
            this.verificationUri = verificationUri;
            this.interval = interval;
            this.deadlineNanos = deadlineNanos;
        }

        long remainingSecs() {
            return Math.max(0, (deadlineNanos - System.nanoTime()) / 1_000_000_000L);
        }

        boolean live() {
            return phase.equals("pending") && remainingSecs() > 0;
        }
    }

    /** {@code next_flow_id}: shared by the GitHub and GitLab flows. */
    static long nextFlowId() {
        return NEXT_FLOW.getAndIncrement();
    }

    /** {@code resolve_login_base_uri}. */
    static String loginBase() {
        String env = System.getenv(LOGIN_BASE_ENV);
        if (env != null && !env.trim().isEmpty() && GitHub.safeBase(env)) {
            return env.endsWith("/") ? env.substring(0, env.length() - 1) : env;
        }
        return DEFAULT_LOGIN_BASE;
    }

    /** {@code connect_response}. */
    static Map<String, Object> connectResponse(Slot s) {
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", true);
        m.put("flowId", Long.toString(s.flowId));
        m.put("userCode", s.userCode);
        m.put("verificationUri", s.verificationUri);
        m.put("expiresIn", s.remainingSecs());
        m.put("interval", s.interval);
        return m;
    }

    /** {@code flow_to_wire}. */
    static Map<String, Object> flowWire(Slot s) {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", s.phase);
        m.put("userCode", s.userCode);
        m.put("verificationUri", s.verificationUri);
        m.put("expiresIn", s.remainingSecs());
        m.put("interval", s.interval);
        return m;
    }

    /** {@code auth_status_to_wire} with the resident flow. */
    synchronized Map<String, Object> statusWire(boolean configured) {
        var out = new LinkedHashMap<String, Object>();
        out.put("isConfigured", configured);
        out.put("oauthUrl",
                slot != null && slot.live()
                        ? slot.verificationUri
                        : "");
        out.put("configuredButNeedsUpdate", false);
        out.put("updatedScopes", "");
        out.put("deviceFlow", slot == null ? null : flowWire(slot));
        return out;
    }

    static Map<?, ?> postJson(String url, Map<String, Object> body) {
        try {
            var req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(GitHub.READ_TIMEOUT)
                    .header("Accept", "application/json")
                    .header("Content-Type", "application/json")
                    .header("User-Agent", "intentd")
                    .POST(BodyPublishers.ofString(Json.write(body)))
                    .build();
            var resp = CLIENT.send(req, BodyHandlers.ofByteArray());
            String text = new String(resp.body(), StandardCharsets.UTF_8);
            if (resp.statusCode() >= 400) {
                throw GitHub.classify(resp.statusCode(), text);
            }
            if (Json.parse(text) instanceof Map<?, ?> m) {
                return m;
            }
            throw new ScError(Kind.DECODE, "invalid type: expected struct");
        } catch (IOException e) {
            throw new ScError(Kind.API, "Error in the HTTP transport: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ScError(Kind.API, "interrupted");
        } catch (IllegalArgumentException e) {
            throw new ScError(Kind.CONFIG, "invalid github login base url");
        }
    }

    /** {@code github_connect}: the live flow's codes, else a new flow. */
    Map<String, Object> connect() {
        synchronized (this) {
            if (slot != null && slot.live()) {
                return connectResponse(slot);
            }
            slot = null;
        }
        String clientId = settings == null
                ? DEFAULT_CLIENT_ID
                : settings.effective("sourceControl.github.oauthClientId") instanceof String s ? s : DEFAULT_CLIENT_ID;
        if (clientId.trim().isEmpty()) {
            throw GitHub.toRpc(new ScError(Kind.CONFIG, "github device flow requires a non-empty oauth client id (sourceControl.github.oauthClientId)"));
        }
        String base = loginBase();
        Map<?, ?> codes;
        try {
            var body = new LinkedHashMap<String, Object>();
            body.put("client_id", clientId);
            body.put("scope", String.join(" ", DEFAULT_SCOPES));
            codes = postJson(base + "/login/device/code", body);
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
        if (!(codes.get("device_code") instanceof String deviceCode)
                || !(codes.get("user_code") instanceof String userCode)
                || !(codes.get("verification_uri") instanceof String uri)
                || !(codes.get("expires_in") instanceof Long expiresIn)
                || !(codes.get("interval") instanceof Long interval)) {
            throw GitHub.toRpc(new ScError(Kind.DECODE, "invalid github device code response"));
        }
        synchronized (this) {
            if (slot != null && slot.live()) {
                return connectResponse(slot);
            }
            var s = new Slot(nextFlowId(), userCode, uri, interval,
                    System.nanoTime() + expiresIn * 1_000_000_000L);
            slot = s;
            Thread.ofVirtual()
                    .name("github-device-flow")
                    .start(() -> poll(s, base, clientId, deviceCode));
            return connectResponse(s);
        }
    }

    private synchronized boolean resident(long flowId) {
        return slot != null && slot.flowId == flowId;
    }

    /** {@code run_poll_algorithm}. */
    private void poll(Slot s, String base, String clientId,
                      String deviceCode) {
        long interval = s.interval;
        int errors = 0;
        String outcome;
        String token = null;
        loop:
        while (true) {
            long remainingMs = (s.deadlineNanos - System.nanoTime()) / 1_000_000L;
            if (remainingMs <= 0) {
                outcome = "expired";
                break loop;
            }
            try {
                Thread.sleep(Math.min(Math.max(1, interval) * 1000L, remainingMs));
            } catch (InterruptedException e) {
                return;
            }
            if (!resident(s.flowId)) {
                return;
            }
            if (System.nanoTime() >= s.deadlineNanos) {
                outcome = "expired";
                break loop;
            }
            try {
                var body = new LinkedHashMap<String, Object>();
                body.put("client_id", clientId);
                body.put("device_code", deviceCode);
                body.put("grant_type", "urn:ietf:params:oauth:grant-type:device_code");
                Map<?, ?> resp = postJson(base + "/login/oauth/access_token", body);
                if (resp.get("access_token") instanceof String t && !t.isEmpty()) {
                    token = t;
                    if (!identityOk(t)) {
                        outcome = "identity-locked";
                        token = null;
                        break loop;
                    }
                    outcome = null;
                    break loop;
                }
                String error = resp.get("error") instanceof String e ? e : null;
                if (error == null) {
                    throw new ScError(Kind.DECODE, "unrecognized github device-flow poll response");
                }
                switch (error) {
                    case "authorization_pending" -> errors = 0;
                    case "slow_down" -> {
                        errors = 0;
                        long bumped = interval + SLOW_DOWN_BUMP_SECS;
                        long hinted = resp.get("interval") instanceof Long l && l >= 0
                                ? l
                                : bumped;
                        interval = Math.max(hinted, bumped);
                    }
                    case "expired_token" -> {
                        outcome = "expired";
                        break loop;
                    }
                    case "access_denied" -> {
                        outcome = "denied";
                        break loop;
                    }
                    default -> throw new ScError(Kind.API, "github device flow error: " + error);
                }
            } catch (ScError e) {
                if (++errors >= MAX_CONSECUTIVE_POLL_ERRORS) {
                    outcome = "error";
                    break loop;
                }
            }
        }
        finish(s, outcome, token);
    }

    /**
     * The identity guard's first step: the granted token must read the
     * account ({@code get_user}); a failure refuses the grant.
     */
    private static boolean identityOk(String token) {
        try {
            var req = HttpRequest.newBuilder(URI.create(GitHub.apiBase() + "/user"))
                    .timeout(GitHub.READ_TIMEOUT)
                    .header("Accept", "application/vnd.github+json")
                    .header("User-Agent", "intentd")
                    .header("Authorization", "Bearer " + token)
                    .GET()
                    .build();
            return CLIENT.send(req, BodyHandlers.discarding()).statusCode() < 400;
        } catch (IOException | IllegalArgumentException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Ends a flow: an authorized grant is stored only while the flow is still
     * resident; a terminal phase stays on the slot for {@code authStatus}.
     */
    private void finish(Slot s, String outcome, String token) {
        synchronized (this) {
            if (slot == null || slot.flowId != s.flowId) {
                return;
            }
            if (outcome == null) {
                try {
                    secrets.store(GitHub.SECRET_ACCOUNT, token);
                    secrets.store(TOKEN_METHOD_ACCOUNT, "device");
                } catch (IOException e) {
                    s.phase = "error";
                    publishChanged("error");
                    return;
                }
                GitHub.invalidateGhCache();
                slot = null;
            } else {
                s.phase = outcome;
            }
        }
        publishChanged(outcome == null ? "authorized" : outcome);
        // gh_sync: only for the production login host (a mock host's token never reaches a real gh), never on an
        // orchestrator (the host's gh login is the operator's).
        if (outcome == null && DEFAULT_LOGIN_BASE.equals(loginBase()) && !DaemonMode.orchestrator()) {
            Thread.ofVirtual()
                    .name("gh-sync")
                    .start(this::syncTokenToGh);
        }
    }

    // ---- the gh CLI (intent-sourcecontrol gh_sync.rs) ---------------------------------------------

    static final Duration GH_SYNC_TIMEOUT = Duration.ofSeconds(10);

    /**
     * Runs {@code gh} with {@code stdin} (never argv) and a bounded wait; its
     * output, or null on failure.
     */
    private static String gh(Path gh, String stdin, String... args) {
        var argv = new ArrayList<String>();
        argv.add(gh.toString());
        argv.addAll(List.of(args));
        try {
            var pb = new ProcessBuilder(argv);
            pb.redirectError(ProcessBuilder.Redirect.DISCARD);
            pb.environment().put("GH_PROMPT_DISABLED", "1");
            Process p = pb.start();
            try (var in = p.getOutputStream()) {
                if (stdin != null) {
                    in.write(stdin.getBytes(StandardCharsets.UTF_8));
                }
            }
            var out = CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            return new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                        } catch (IOException e) {
                            return "";
                        }
                    },
                    Thread::startVirtualThread);
            if (!p.waitFor(GH_SYNC_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                p.destroyForcibly();
                return null;
            }
            return p.exitValue() == 0 ? out.join() : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * {@code sync_token_to_gh}: offers the stored token to a local {@code gh}
     * ({@code gh auth login --with-token}, the token on stdin) unless {@code gh}
     * already has a github.com login (never clobbered). Fail-soft.
     */
    void syncTokenToGh() {
        if (!GitHub.ghAllowed()) {
            return;
        }
        String token;
        try {
            token = secrets.load(GitHub.SECRET_ACCOUNT);
        } catch (RuntimeException e) {
            return;
        }
        if (token == null || token.isBlank()) {
            return;
        }
        Path gh = GitHub.findGh();
        if (gh == null || gh(gh, null, "auth", "status", "--hostname", "github.com") != null) {
            return;
        }
        if (gh(gh, token, "auth", "login", "--with-token", "--hostname",
                "github.com")
                != null) {
            GitHub.invalidateGhCache();
            System.getLogger("intentd.github").log(Level.INFO, "synced github token into the gh CLI");
        } else {
            System.getLogger("intentd.github").log(Level.WARNING, "gh CLI token sync failed (gh auth login); device flow unaffected");
        }
    }

    /**
     * {@code parse_active_login}: the github.com account marked active in
     * {@code gh auth status}.
     */
    static String parseActiveLogin(String status) {
        String candidate = null;
        for (String line : status.split("\n")) {
            int at = line.indexOf("Logged in to github.com account ");
            if (at >= 0) {
                String rest = line.substring(at + "Logged in to github.com account ".length()).strip();
                candidate = rest.isEmpty() ? null : rest.split("\\s+")[0];
            }
            if (line.contains("Active account: true") && candidate != null) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * {@code logout_gh_after_revoke}: logs {@code gh} out of github.com only
     * when its active token is exactly the revoked one (the login the sync
     * made). Tokens are compared in memory only. Fail-soft.
     */
    static void logoutGhAfterRevoke(String revoked) {
        if (!GitHub.ghAllowed() || revoked == null || revoked.isBlank()) {
            return;
        }
        Path gh = GitHub.findGh();
        if (gh == null) {
            return;
        }
        String status = gh(gh, null, "auth", "status", "--hostname", "github.com");
        String user = status == null ? null : parseActiveLogin(status);
        String active = user == null ? gh(gh, null, "auth", "token", "--hostname", "github.com") : gh(gh, null, "auth", "token", "--hostname", "github.com",
                "--user", user);
        if (active == null || !MessageDigest.isEqual(active.strip().getBytes(StandardCharsets.UTF_8),
                revoked.strip().getBytes(StandardCharsets.UTF_8))) {
            return;
        }
        String out = user == null ? gh(gh, null, "auth", "logout", "--hostname", "github.com") : gh(gh, null, "auth", "logout", "--hostname", "github.com",
                "--user", user);
        if (out != null) {
            GitHub.invalidateGhCache();
            System.getLogger("intentd.github").log(Level.INFO, "logged the gh CLI out of github.com after token revoke");
        }
    }

    /** {@code publish_auth_changed} for GitHub. */
    void publishChanged(String status) {
        if (events == null) {
            return;
        }
        var g = new LinkedHashMap<String, Object>();
        g.put("status", status);
        events.publish("github:auth-changed", "", g);
        var sc = new LinkedHashMap<String, Object>();
        sc.put("provider", "github");
        sc.put("host", "github.com");
        sc.put("status", status);
        events.publish("sourceControl:auth-changed", "", sc);
    }

    /** {@code github_cancel_auth}: only a pending flow, and only the named one. */
    synchronized Map<String, Object> cancel(String flowId) {
        boolean cancelled = false;
        if (slot != null
                && slot.phase.equals("pending")
                && (flowId == null || flowId.equals(Long.toString(slot.flowId)))) {
            slot = null;
            cancelled = true;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("cancelled", cancelled);
        return out;
    }

    /** {@code github_revoke_owned}: forget the flow and the stored token. */
    Map<String, Object> revoke() {
        synchronized (this) {
            slot = null;
        }
        // The token is read before it is deleted, to log gh out only if gh holds this very token.
        String revoked = null;
        if (!DaemonMode.orchestrator()) {
            try {
                revoked = secrets.load(GitHub.SECRET_ACCOUNT);
            } catch (RuntimeException e) {
                revoked = null;
            }
        }
        try {
            secrets.delete(GitHub.SECRET_ACCOUNT);
            secrets.delete(TOKEN_METHOD_ACCOUNT);
        } catch (IOException e) {
            throw RpcException.internal("could not delete github token: " + e.getMessage());
        }
        GitHub.invalidateGhCache();
        publishChanged("revoked");
        if (revoked != null) {
            String token = revoked;
            Thread.ofVirtual()
                    .name("gh-logout")
                    .start(() -> logoutGhAfterRevoke(token));
        }
        return Map.of("ok", true);
    }
}
