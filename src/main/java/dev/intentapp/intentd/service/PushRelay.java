package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.NamedParameterSpec;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Presence.Desk;
import dev.intentapp.intentd.store.Store;

/**
 * Push relay linking (§5.58 {@code push.createLink} / {@code revokeLink} /
 * {@code status}, intentd {@code push_relay.rs}): an Ed25519 daemon key in
 * the secret store (daemon id: base64url SHA-256 of the public key) signs
 * {@code IntentProof} requests to the relay ({@code INTENTD_PUSH_RELAY_URL},
 * https or loopback http, else {@code https://push.intentapp.dev}); a link
 * subject per principal; revocations retry with backoff and follow a
 * principal's credential revocation. While {@code push.relayEnabled} is on
 * and a link exists, a publisher sends each ordinary workspace's state
 * (title, status, running, display status, attention, active agent, last
 * activity, and {@code done} / {@code needs_attention} /
 * {@code review_required} notices), coalesced per workspace per second,
 * with a full set on start and after the relay was unreachable; it pauses
 * when the relay reports no linked phone and no unused link.
 * The full set carries at most 500 workspaces, most recent first.
 */
public final class PushRelay {
    static final String DEFAULT_RELAY_URL = "https://push.intentapp.dev";
    static final String RELAY_URL_ENV = "INTENTD_PUSH_RELAY_URL";
    static final String KEY_ACCOUNT = "push.relay.daemonKey";
    static final String STATE_ACCOUNT = "push.relay.state";
    static final int MAX_WORKSPACES = 500;
    static final Duration DEBOUNCE = Duration.ofSeconds(1);
    static final long ATTENTION_IDLE_SUPPRESS_MS = 5_000L;
    static final Duration MAX_BACKOFF = Duration.ofSeconds(300);
    static final long DESKTOP_GRACE_NANOS = Duration.ofSeconds(120).toNanos();
    static final String HEADER = "{\"alg\":\"EdDSA\",\"typ\":\"intent-daemon+jwt\"}";

    private final Store store;
    private final SecretStore secrets;
    private final SettingsService settings;
    private final WorkspaceService workspaces;
    private final AgentService agents;
    private Presence presence;
    private volatile long lastVisibleNanos;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(10))
            .followRedirects(Redirect.NEVER)
            .build();
    private final LinkedBlockingQueue<Map<String, Object>> wake = new LinkedBlockingQueue<>();
    private volatile boolean dormant;
    private volatile boolean publishing;
    private volatile Long linkedDevices;
    private PrivateKey key;
    private String cachedState;
    private byte[] publicKey;

    /** The wired instance, for revocations from sharing. */
    static volatile PushRelay instance;

    public PushRelay(Store store, SecretStore secrets, SettingsService settings,
                     WorkspaceService workspaces, AgentService agents) {
        this.store = store;
        this.secrets = secrets;
        this.settings = settings;
        this.workspaces = workspaces;
        this.agents = agents;
    }

    public PushRelay usePresence(Presence presence) {
        this.presence = presence;
        return this;
    }

    boolean desktopActive() {
        if (presence == null) {
            return false;
        }
        long now = System.nanoTime();
        if (presence.desk() == Desk.IN_USE) {
            lastVisibleNanos = now == 0L ? 1L : now;
            return true;
        }
        long last = lastVisibleNanos;
        return last != 0L && (now - last) < DESKTOP_GRACE_NANOS;
    }

    public void register(Router router, EventBus events) {
        router.register("push.createLink", (p, c) -> createLink(c));
        router.register("push.revokeLink", (p, c) -> revokeLink(c));
        router.register("push.status", (p, c) -> status(c));
        instance = this;
        events.listen(this::note);
        Thread.ofVirtual()
                .name("push-relay")
                .start(this::loop);
    }

    // ---- key and proofs -------------------------------------------------------------------------

    static String b64(byte[] bytes) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(bytes);
    }

    static String sha256B64(byte[] bytes) {
        try {
            return b64(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The daemon key, made once from a stored 32-byte seed. */
    private synchronized void loadKey() {
        if (key != null) {
            return;
        }
        byte[] seed = null;
        String stored = secrets.load(KEY_ACCOUNT);
        if (stored != null) {
            try {
                seed = Base64.getUrlDecoder().decode(stored.strip());
            } catch (IllegalArgumentException e) {
                seed = null;
            }
        }
        if (seed == null || seed.length != 32) {
            seed = new byte[32];
            new SecureRandom().nextBytes(seed);
            try {
                secrets.store(KEY_ACCOUNT, b64(seed));
            } catch (IOException e) {
                throw RpcException.internal("cannot store the push relay key: " + e.getMessage());
            }
        }
        byte[] fixed = seed;
        try {
            var gen = KeyPairGenerator.getInstance("Ed25519");
            gen.initialize(NamedParameterSpec.ED25519, new SecureRandom() {
                @Override
                public void nextBytes(byte[] bytes) {
                    System.arraycopy(fixed, 0, bytes, 0, Math.min(bytes.length, fixed.length));
                }
            });
            var pair = gen.generateKeyPair();
            key = pair.getPrivate();
            byte[] encoded = pair.getPublic().getEncoded();
            publicKey = Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length);
        } catch (GeneralSecurityException e) {
            throw RpcException.internal("the push relay key is invalid");
        }
    }

    String daemonId() {
        loadKey();
        return sha256B64(publicKey);
    }

    /**
     * {@code DaemonKey::proof}: a compact EdDSA token over the method, path and
     * body hash.
     */
    String proof(String method, String path, byte[] body) {
        loadKey();
        var claims = new LinkedHashMap<String, Object>();
        claims.put("sub", daemonId());
        claims.put("htm", method);
        claims.put("htu", path);
        claims.put("bsh", sha256B64(body));
        claims.put("iat", Instant.now().getEpochSecond());
        claims.put("jti",
                UUID.randomUUID()
                    .toString()
                    .replace("-", ""));
        String input = b64(HEADER.getBytes(StandardCharsets.UTF_8)) + "." + b64(Json.write(claims).getBytes(StandardCharsets.UTF_8));
        try {
            var sig = Signature.getInstance("Ed25519");
            sig.initSign(key);
            sig.update(input.getBytes(StandardCharsets.UTF_8));
            return input + "." + b64(sig.sign());
        } catch (GeneralSecurityException e) {
            throw RpcException.internal("push relay signing failed");
        }
    }

    /**
     * {@code relay_url}: the override when it is https or loopback http. Unlike
     * intentd, a loopback prefix followed by userinfo
     * ({@code http://127.0.0.1:80@relay.example}) is not loopback.
     */
    static String relayUrl() {
        String url = System.getenv(RELAY_URL_ENV);
        if (url != null) {
            url = url.strip().replaceAll("/+$", "");
            if (url.startsWith("https://")) {
                return url;
            }
            for (String origin : List.of("http://127.0.0.1", "http://localhost", "http://[::1]")) {
                if (url.startsWith(origin)
                        && (url.length() == origin.length() || url.charAt(origin.length()) == ':')
                        && !url.contains("@")) {
                    try {
                        String host = URI.create(url).getHost();
                        if (host != null && List.of("127.0.0.1", "localhost", "[::1]").contains(host)) {
                            return url;
                        }
                    } catch (IllegalArgumentException e) {
                        return DEFAULT_RELAY_URL;
                    }
                }
            }
        }
        return DEFAULT_RELAY_URL;
    }

    /** A relay failure: the status and body, or a network error (status -1). */
    static final class RelayError extends Exception {
        final int status;
        final String body;

        RelayError(int status, String body) {
            super(status < 0 ? "relay unreachable: " + body : "relay answered " + status + ": " + body);
            this.status = status;
            this.body = body;
        }

        boolean transientFailure() {
            return status < 0 || status == 429 || status >= 500;
        }

        boolean unknownSigner() {
            if (status != 401) {
                return false;
            }
            try {
                return Json.parse(body) instanceof Map<?, ?> m && "unknown_signer".equals(m.get("code"));
            } catch (RuntimeException e) {
                return false;
            }
        }
    }

    private Object send(String base, String method, String path,
                        Object body)
            throws RelayError {
        byte[] bytes = body == null ? new byte[0] : Json.write(body).getBytes(StandardCharsets.UTF_8);
        var req = HttpRequest.newBuilder(URI.create(base + path))
                .timeout(Duration.ofSeconds(15))
                .header("authorization", "IntentProof " + proof(method, path, bytes));
        if (body != null) {
            req.header("content-type", "application/json").method(method, BodyPublishers.ofByteArray(bytes));
        } else {
            req.method(method, BodyPublishers.noBody());
        }
        HttpResponse<String> resp;
        try {
            resp = http.send(req.build(), BodyHandlers.ofString());
        } catch (IOException e) {
            throw new RelayError(-1, String.valueOf(e.getMessage()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RelayError(-1, "interrupted");
        }
        if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
            String text = resp.body();
            throw new RelayError(resp.statusCode(),
                    text.length() > 200 ? text.substring(0, 200) : text);
        }
        try {
            return Json.parse(resp.body());
        } catch (RuntimeException e) {
            return null;
        }
    }

    private interface Op {
        Object run() throws RelayError;
    }

    /**
     * {@code push_call}: register once per relay origin, and again on {@code
     * unknown_signer}.
     */
    private Object call(String base, Op op) throws RelayError {
        ensureRegistered(base, false);
        try {
            return op.run();
        } catch (RelayError e) {
            if (!e.unknownSigner()) {
                throw e;
            }
            ensureRegistered(base, true);
            return op.run();
        }
    }

    private void ensureRegistered(String base, boolean force) throws RelayError {
        if (!force && base.equals(persisted().get("registeredRelay"))) {
            return;
        }
        loadKey();
        send(base, "POST", "/v1/daemons", Map.of("publicKey", b64(publicKey)));
        persist(p -> p.put("registeredRelay", base));
    }

    // ---- persisted link state ---------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private synchronized Map<String, Object> persisted() {
        String raw = cachedState != null ? cachedState : secrets.load(STATE_ACCOUNT);
        cachedState = raw == null ? "{}" : raw;
        Map<String, Object> p = new LinkedHashMap<>();
        if (raw != null) {
            try {
                if (Json.parse(raw) instanceof Map<?, ?> m) {
                    p.putAll((Map<String, Object>) m);
                }
            } catch (RuntimeException ignored) {
                // Default state.
            }
        }
        p.putIfAbsent("registeredRelay", null);
        p.put("links", new ArrayList<>(p.get("links") instanceof List<?> l ? l : List.of()));
        p.put("principals", new LinkedHashMap<>(p.get("principals") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of()));
        p.put("pendingRevocations", new ArrayList<>(p.get("pendingRevocations") instanceof List<?> l ? l : List.of()));
        return p;
    }

    private synchronized void persist(Consumer<Map<String, Object>> change) {
        var p = persisted();
        change.accept(p);
        for (String k : List.of("links", "pendingRevocations")) {
            @SuppressWarnings("unchecked")
            var list = (List<Object>) p.get(k);
            var sorted = new TreeSet<String>();
            for (Object o : list) {
                sorted.add((String) o);
            }
            p.put(k, new ArrayList<>(sorted));
        }
        @SuppressWarnings("unchecked")
        var principals = new TreeMap<String, Object>((Map<String, Object>) p.get("principals"));
        p.put("principals", principals);
        try {
            String raw = Json.write(p);
            secrets.store(STATE_ACCOUNT, raw);
            cachedState = raw;
        } catch (IOException e) {
            throw RpcException.internal("push relay state: " + e.getMessage());
        }
    }

    static String subjectFor(String principal) {
        return sha256B64(("intent-push-subject:" + principal).getBytes(StandardCharsets.UTF_8));
    }

    boolean enabled() {
        return Boolean.TRUE.equals(settings.effective("push.relayEnabled"));
    }

    /** {@code push_caller}: the owner or a host member (not guests or agents). */
    private String subject(Connection c, String what) {
        if (c == null) {
            throw RpcException.forbidden(what + " is for people, not agents");
        }
        String principal = c.principalId();
        if (principal == null) {
            return store.primaryPrincipalId();
        }
        if (store.tx(db -> store.rows(db, "SELECT 1 FROM principal p WHERE p.id = ? AND (p.is_primary = 1 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id))", principal)).isEmpty()) {
            throw RpcException.forbidden(what + " requires host membership");
        }
        return principal;
    }

    // ---- methods ---------------------------------------------------------------------------------

    private Object createLink(Connection c) {
        String principal = subject(c, "push.createLink");
        String subject = subjectFor(principal);
        if (!enabled()) {
            throw RpcException.invalidParams("invalid params: the push relay is off (setting push.relayEnabled)");
        }
        String base = relayUrl();
        Object reply;
        try {
            reply = call(base,
                    () -> send(base, "POST", "/v1/daemons/" + daemonId() + "/links", Map.of("subject", subject)));
        } catch (RelayError e) {
            throw RpcException.internal("push relay request failed: " + e.getMessage());
        }
        String token = reply instanceof Map<?, ?> m && m.get("linkToken") instanceof String t
                ? t
                : null;
        String expires = reply instanceof Map<?, ?> m ? expiresAt(m.get("expiresAt")) : null;
        if (token == null || expires == null) {
            throw RpcException.internal("push relay request failed: relay answered 200: link reply is missing fields");
        }
        persist(
                p -> {
                    ((List<Object>) p.get("pendingRevocations")).remove(subject);
                    @SuppressWarnings("unchecked")
                    var principals = (Map<String, Object>) p.get("principals");
                    principals.put(subject, principal);
                    @SuppressWarnings("unchecked")
                    var links = (List<Object>) p.get("links");
                    if (!links.contains(subject)) {
                        links.add(subject);
                    }
                });
        dormant = false;
        wake.offer(Map.of());
        var out = new LinkedHashMap<String, Object>();
        out.put("linkToken", token);
        out.put("expiresAt", expires);
        out.put("daemonId", daemonId());
        out.put("relayUrl", base);
        return out;
    }

    static String expiresAt(Object v) {
        if (v instanceof String s) {
            return s;
        }
        if (v instanceof Long n) {
            return Instant.ofEpochSecond(n).toString();
        }
        return null;
    }

    private Object revokeLink(Connection c) {
        String subject = subjectFor(subject(c, "push.revokeLink"));
        boolean revoked = queueRevocation(subject);
        if (!revoked) {
            wake.offer(Map.of());
        }
        return Map.of("revoked", revoked);
    }

    private Object status(Connection c) {
        String subject = subjectFor(subject(c, "push.status"));
        boolean on = enabled();
        boolean linked = ((List<?>) persisted().get("links"))
                .contains(subject);
        var out = new LinkedHashMap<String, Object>();
        out.put("enabled", on);
        out.put("relayUrl", relayUrl());
        out.put("daemonId", on || linked ? daemonId() : null);
        out.put("linked", linked);
        out.put("linkedDevices", linkedDevices);
        out.put("publishing", on && publishing);
        return out;
    }

    /**
     * {@code push_queue_revocation}: forget the link and revoke it at the relay
     * (retried later).
     */
    boolean queueRevocation(String subject) {
        boolean[] registered = new boolean[1];
        persist(
                p -> {
                    @SuppressWarnings("unchecked")
                    var principals = (Map<String, Object>) p.get("principals");
                    principals.remove(subject);
                    @SuppressWarnings("unchecked")
                    var links = (List<Object>) p.get("links");
                    @SuppressWarnings("unchecked")
                    var pending = (List<Object>) p.get("pendingRevocations");
                    boolean known = links.remove(subject) || pending.contains(subject);
                    if (known && p.get("registeredRelay") != null && !pending.contains(subject)) {
                        pending.add(subject);
                    }
                    registered[0] = p.get("registeredRelay") != null;
                });
        return !registered[0] || flushRevocations();
    }

    /**
     * A principal's credentials were revoked: revoke its subject (off the
     * caller's transaction).
     */
    static void principalRevoked(String principal) {
        var relay = instance;
        if (relay != null) {
            Thread.ofVirtual().start(() -> {
                try {
                    if (!relay.queueRevocation(subjectFor(principal))) {
                        relay.wake.offer(Map.of());
                    }
                } catch (RuntimeException ignored) {
                    // Retried by the reconcile on the next start.
                }
            });
        }
    }

    /**
     * {@code push_reconcile_links}: revoke links whose principal is no longer
     * the owner or a member.
     */
    private void reconcileLinks() {
        var p = persisted();
        @SuppressWarnings("unchecked")
        var principals = (Map<String, Object>) p.get("principals");
        var links = (List<?>) p.get("links");
        for (var e : principals.entrySet()) {
            if (links.contains(e.getKey()) && e.getValue() instanceof String principal && store.tx(db -> store.rows(db, "SELECT 1 FROM principal p WHERE p.id = ? AND (p.is_primary = 1 OR EXISTS(SELECT 1 FROM host_member h WHERE h.principal_id = p.id))", principal)).isEmpty()) {
                queueRevocation(e.getKey());
            }
        }
    }

    private boolean flushRevocations() {
        var p = persisted();
        @SuppressWarnings("unchecked")
        var pending = new ArrayList<Object>((List<Object>) p.get("pendingRevocations"));
        if (pending.isEmpty()) {
            return true;
        }
        if (!(p.get("registeredRelay") instanceof String base)) {
            persist(q -> ((List<Object>) q.get("pendingRevocations")).clear());
            return true;
        }
        boolean all = true;
        for (Object s : pending) {
            String subject = (String) s;
            try {
                call(base, () -> {
                    try {
                        return send(base, "DELETE", "/v1/daemons/" + daemonId() + "/links/" + subject, null);
                    } catch (RelayError e) {
                        if (e.status == 404) {
                            return null;
                        }
                        throw e;
                    }
                });
                persist(q -> ((List<Object>) q.get("pendingRevocations")).remove(subject));
            } catch (RelayError e) {
                all = false;
            }
        }
        return all;
    }

    // ---- publishing -------------------------------------------------------------------------------

    private void note(Map<String, Object> event) {
        Object type = event.get("type");
        if (List.of(
                "workspace:created",
                "workspace:updated",
                "workspace:deleted",
                "workspace:activity-changed",
                "workspace:attention-changed",
                "workspace:displayStatus-changed",
                "agent:attention-requested",
                "agent:idle",
                "agent:started",
                "agent:status-changed",
                "agent:renamed",
                "agent:deleted",
                "agent:updated")
                .contains(type)) {
            wake.offer(event);
        }
        if ("settings:changed".equals(type)) {
            // Unlike intentd (up to 30 s), a relayEnabled change takes effect at once.
            wake.offer(Map.of());
        }
    }

    record IdleAgent(String id, String name) {}

    sealed interface AttentionTrigger permits RequestTrigger, QuestionTrigger {}

    record RequestTrigger(String id, String name) implements AttentionTrigger {}

    record QuestionTrigger(String id, String messageId) implements AttentionTrigger {}

    record Pending(long due, List<IdleAgent> idle, List<AttentionTrigger> attention) {}

    record SentState(String json, boolean running) {}

    record ChosenNotice(String kind, IdleAgent agent) {}

    private static boolean nonEmptyList(Map<?, ?> data, String key) {
        return data.get(key) instanceof List<?> list && !list.isEmpty();
    }

    private static boolean skipIdleEventFastPath(Map<?, ?> data) {
        return Boolean.TRUE.equals(data.get("workspaceArchived"))
                || Boolean.TRUE.equals(data.get("isBackground"))
                || Boolean.TRUE.equals(data.get("notificationsMuted"))
                || (data.get("parentAgentId") instanceof String p && !p.isEmpty())
                || Boolean.TRUE.equals(data.get("isWaitingForOtherAgents"))
                || nonEmptyList(data, "waitingForAgentIds")
                || nonEmptyList(data, "waitingOnHooks")
                || nonEmptyList(data, "waitingOnPrMonitors")
                || nonEmptyList(data, "waitingOnScriptMonitors");
    }

    private static Pending ensurePending(Map<String, Pending> pending, String ws) {
        return pending.computeIfAbsent(
                ws,
                k -> new Pending(System.currentTimeMillis() + DEBOUNCE.toMillis(), new ArrayList<>(), new ArrayList<>()));
    }

    private static void noteEvent(Map<String, Pending> pending, Map<String, Object> event) {
        if (!(event.get("workspaceId") instanceof String ws) || ws.isEmpty()) {
            return;
        }
        Object type = event.get("type");
        Map<?, ?> data = event.get("data") instanceof Map<?, ?> d ? d : Map.of();
        if ("agent:updated".equals(type)) {
            if (data.get("dismissedQuestionsMessageId") == null
                    && data.get("agentId") instanceof String id
                    && data.get("pendingQuestionsMessageId") instanceof String msgId
                    && !msgId.isEmpty()) {
                ensurePending(pending, ws)
                        .attention()
                        .add(new QuestionTrigger(id, msgId));
                return;
            }
            if (data.get("notificationsMuted") instanceof Boolean) {
                ensurePending(pending, ws);
            }
            return;
        }
        if ("agent:attention-requested".equals(type)) {
            Object kind = data.get("kind");
            if (!"blocker".equals(kind) && !"discussion".equals(kind)) {
                return;
            }
            if (Boolean.TRUE.equals(data.get("notificationsMuted"))
                    || Boolean.TRUE.equals(data.get("isBackground"))
                    || (data.get("parentAgentId") instanceof String p && !p.isEmpty())) {
                return;
            }
            if (data.get("agentId") instanceof String id) {
                String name = data.get("agentName") instanceof String n ? n : null;
                ensurePending(pending, ws)
                        .attention()
                        .add(new RequestTrigger(id, name));
            }
            return;
        }
        var entry = ensurePending(pending, ws);
        if ("agent:idle".equals(type) && !skipIdleEventFastPath(data) && data.get("agentId") instanceof String agent) {
            entry.idle().removeIf(a -> a.id().equals(agent));
            entry.idle().add(new IdleAgent(agent, data.get("agentName") instanceof String n ? n : null));
        }
    }

    private void loop() {
        var pending = new HashMap<String, Pending>();
        var sent = new HashMap<String, SentState>();
        var recentAttention = new HashMap<String, Long>();
        var settled = new HashSet<String>();
        boolean online = false;
        long nextSync = 0;
        long backoff = 0;
        try {
            reconcileLinks();
        } catch (RuntimeException ignored) {
            // Best effort.
        }
        long revocationRetry = flushRevocations() ? 0 : System.currentTimeMillis() + 1000;
        long revocationBackoff = 1000;
        while (true) {
            boolean hasLinks = !((List<?>) persisted().get("links"))
                    .isEmpty();
            boolean on = enabled();
            boolean active = on && !dormant && hasLinks;
            publishing = active && online;
            long now = System.currentTimeMillis();
            long waitUntil = now + 30_000;
            if (active) {
                if (online) {
                    for (var p : pending.values()) {
                        waitUntil = Math.min(waitUntil, p.due());
                    }
                } else {
                    waitUntil = Math.min(waitUntil, Math.max(now, nextSync));
                }
            }
            if (revocationRetry > 0) {
                waitUntil = Math.min(waitUntil, revocationRetry);
            }
            Map<String, Object> event;
            try {
                event = wake.poll(Math.max(0, waitUntil - now), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                return;
            }
            while (event != null) {
                if (active && online) {
                    noteEvent(pending, event);
                }
                event = wake.poll();
            }
            if (revocationRetry > 0 && System.currentTimeMillis() >= revocationRetry) {
                if (flushRevocations()) {
                    revocationRetry = 0;
                    revocationBackoff = 1000;
                } else {
                    revocationBackoff = Math.min(revocationBackoff * 2, MAX_BACKOFF.toMillis());
                    revocationRetry = System.currentTimeMillis() + revocationBackoff;
                }
            } else if (revocationRetry == 0 && !((List<?>) persisted().get("pendingRevocations"))
                    .isEmpty()) {
                revocationRetry = System.currentTimeMillis() + 1000;
            }
            // Unlike intentd, which acts on the state read before the wait, read it again.
            on = enabled();
            active = on && !dormant && !((List<?>) persisted().get("links"))
                    .isEmpty();
            if (!active) {
                if (online && !on) {
                    try {
                        String base = relayUrl();
                        call(base,
                                () -> send(base, "PUT", "/v1/daemons/" + daemonId() + "/workspaces", Map.of("workspaces", Map.of())));
                    } catch (RelayError | RuntimeException ignored) {
                        // Best effort.
                    }
                }
                online = false;
                nextSync = 0;
                pending.clear();
                continue;
            }
            if (!online) {
                if (System.currentTimeMillis() >= nextSync) {
                    try {
                        syncAll(sent, settled);
                        online = true;
                        backoff = 0;
                    } catch (RelayError | RuntimeException e) {
                        backoff = Math.min(Math.max(1000, backoff * 2), MAX_BACKOFF.toMillis());
                        nextSync = System.currentTimeMillis() + backoff;
                    }
                }
                continue;
            }
            long t = System.currentTimeMillis();
            for (String ws : new ArrayList<>(pending.keySet())) {
                var p = pending.get(ws);
                if (p.due() > t) {
                    continue;
                }
                pending.remove(ws);
                try {
                    publishOne(ws, p, sent, recentAttention, settled);
                } catch (RelayError e) {
                    if (e.transientFailure()) {
                        online = false;
                        backoff = Math.min(Math.max(1000, backoff * 2), MAX_BACKOFF.toMillis());
                        nextSync = System.currentTimeMillis() + backoff;
                        pending.clear();
                        break;
                    }
                } catch (RuntimeException ignored) {
                    // A single workspace failed; keep publishing others.
                }
            }
        }
    }

    private void noteCounts(Object reply) {
        if (reply instanceof Map<?, ?> m && m.get("linkedDevices") instanceof Long devices && m.get("pendingLinks") instanceof Long links) {
            linkedDevices = devices;
            if (devices == 0 && links == 0) {
                dormant = true;
            }
        }
    }

    static boolean published(Map<String, Object> row) {
        return row != null
                && !WorkspaceService.CHIEF_ID.equals(row.get("id"))
                && !Boolean.TRUE.equals(row.get("archived"))
                && !"Retired".equals(row.get("status"));
    }

    private List<Map<String, Object>> agentRowsOrNull(String ws) {
        try {
            @SuppressWarnings("unchecked")
            var rows = (List<Map<String, Object>>) agents.list(Map.of("workspaceId", ws)).get("agents");
            return rows == null ? List.of() : rows;
        } catch (RuntimeException e) {
            return null;
        }
    }

    private List<Map<String, Object>> agentRows(String ws) {
        var rows = agentRowsOrNull(ws);
        return rows == null ? List.of() : rows;
    }

    static boolean agentActive(Map<String, Object> a) {
        return Boolean.TRUE.equals(a.get("isStreaming"))
                || Boolean.TRUE.equals(a.get("isProcessing"))
                || Boolean.TRUE.equals(a.get("isResponding"))
                || Boolean.TRUE.equals(a.get("turnInFlight"));
    }

    static boolean background(Map<String, Object> a) {
        return a.get("metadata") instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("isBackground")) || Boolean.TRUE.equals(a.get("isBackground"));
    }

    static boolean isTopLevelNotifiable(Map<String, Object> a) {
        if (a.get("parentAgentId") instanceof String p && !p.isEmpty()) {
            return false;
        }
        if (a.get("metadata") instanceof Map<?, ?> m && m.get("createdByAgentId") instanceof String c && !c.isEmpty()) {
            return false;
        }
        return !background(a)
                && a.get("retiredAt") == null
                && !"deleted".equals(a.get("status"))
                && !Boolean.TRUE.equals(a.get("notificationsMuted"));
    }

    static boolean agentHasPendingQuestion(Map<String, Object> a) {
        if (!(a.get("metadata") instanceof Map<?, ?> m) || !(m.get("pendingQuestionsMessageId") instanceof String pending) || pending.isEmpty()) {
            return false;
        }
        return !pending.equals(m.get("dismissedQuestionsMessageId"));
    }

    static boolean agentIsWaitingExternally(Map<String, Object> a) {
        return Boolean.TRUE.equals(a.get("isWaitingForOtherAgents"))
                || nonEmptyList(a, "waitingForAgentIds")
                || nonEmptyList(a, "waitingOnHooks")
                || nonEmptyList(a, "waitingOnPrMonitors")
                || nonEmptyList(a, "waitingOnScriptMonitors");
    }

    static String truncate(String s, int max) {
        return s.codePointCount(0, s.length()) <= max ? s : s.substring(0, s.offsetByCodePoints(0, max));
    }

    /** {@code build_state}. */
    static Map<String, Object> buildState(Map<String, Object> ws, List<Map<String, Object>> agentRows, String now) {
        return buildState(ws, agentRows, now, false);
    }

    static Map<String, Object> buildState(Map<String, Object> ws, List<Map<String, Object>> agentRows, String now,
            boolean desktopActive) {
        String title = ws.get("title") instanceof String t ? t.strip() : "";
        if (title.isEmpty()) {
            title = ws.get("branch") instanceof String b ? b.strip() : "";
        }
        Map<String, Object> agent = null;
        boolean anyActive = false;
        for (var a : agentRows) {
            if (!agentActive(a)) {
                continue;
            }
            anyActive = true;
            if (Boolean.TRUE.equals(a.get("notificationsMuted"))) {
                continue;
            }
            if (agent == null) {
                agent = a;
                continue;
            }
            int c = Boolean.compare(isTopLevelNotifiable(a), isTopLevelNotifiable(agent));
            if (c == 0) {
                c = Boolean.compare(!background(a), !background(agent));
            }
            if (c == 0) {
                c = String.valueOf(a.getOrDefault("lastActivity", "")).compareTo(String.valueOf(agent.getOrDefault("lastActivity", "")));
            }
            if (c > 0) {
                agent = a;
            }
        }
        boolean onlyMutedActive = anyActive && agent == null;
        String last = ws.get("lastActivity") instanceof String l && !l.isEmpty()
                ? l
                : ws.get("updatedAt") instanceof String u && !u.isEmpty()
                        ? u
                        : now;
        var state = new LinkedHashMap<String, Object>();
        state.put("title", truncate(title.isEmpty() ? "Workspace" : title, 300));
        state.put("statusMessage",
                ws.get("statusMessage") instanceof String m && !m.strip().isEmpty()
                        ? truncate(m.strip(), 1000)
                        : null);
        state.put("running", "agent_running".equals(ws.get("activity")) && !onlyMutedActive);
        state.put("displayStatus", ws.get("displayStatus"));
        state.put("attention",
                ws.get("attention") == null || "none".equals(ws.get("attention"))
                        ? null
                        : ws.get("attention"));
        state.put("agentId", agent == null ? null : agent.get("id"));
        state.put("agentName",
                agent == null
                        ? null
                        : agent.get("name") instanceof String n ? truncate(n, 300) : null);
        state.put("lastActivity", last);
        state.put("desktopActive", desktopActive);
        state.put("notice", null);
        return state;
    }

    private boolean running(Set<String> settled, String ws, boolean activityRunning,
                            boolean inFlight, boolean wasRunning, boolean noticed) {
        if (inFlight) {
            settled.remove(ws);
            return true;
        }
        if (!activityRunning) {
            settled.remove(ws);
            return false;
        }
        if (noticed || !wasRunning) {
            settled.add(ws);
        }
        return !settled.contains(ws);
    }

    private static boolean inFlight(List<Map<String, Object>> rows) {
        return rows.stream().anyMatch(a -> Boolean.TRUE.equals(a.get("turnInFlight")));
    }

    private void syncAll(Map<String, SentState> sent, Set<String> settled) throws RelayError {
        String base = relayUrl();
        @SuppressWarnings("unchecked")
        var rows = new ArrayList<Map<String, Object>>((List<Map<String, Object>>) workspaces.listPage(false, false, 100_000, null, false).get("workspaces"));
        rows.removeIf(r -> !published(r));
        rows.sort((a, b) -> String.valueOf(b.getOrDefault("lastActivity", "")).compareTo(String.valueOf(a.getOrDefault("lastActivity", ""))));
        if (rows.size() > MAX_WORKSPACES) {
            rows.subList(MAX_WORKSPACES, rows.size()).clear();
        }
        String now = Ids.now();
        boolean active = desktopActive();
        var states = new TreeMap<String, Map<String, Object>>();
        for (var ws : rows) {
            String id = (String) ws.get("id");
            var agentRows = "agent_running".equals(ws.get("activity")) ? agentRows(id) : List.<Map<String, Object>>of();
            var state = buildState(ws, agentRows, now, active);
            boolean activityRunning = Boolean.TRUE.equals(state.get("running"));
            boolean turnInFlight = activityRunning && inFlight(agentRows);
            boolean wasRunning = sent.containsKey(id) && sent.get(id).running();
            state.put("running", running(settled, id, activityRunning, turnInFlight, wasRunning, false));
            states.put(id, state);
        }
        Object reply = call(base,
                () -> send(base, "PUT", "/v1/daemons/" + daemonId() + "/workspaces", Map.of("workspaces", states)));
        noteCounts(reply);
        sent.clear();
        for (var e : states.entrySet()) {
            sent.put(
                    e.getKey(),
                    new SentState(Json.write(e.getValue()),
                            Boolean.TRUE.equals(e.getValue().get("running"))));
        }
    }

    private void publishOne(String ws, Pending events, Map<String, SentState> sent,
                            Map<String, Long> recentAttention, Set<String> settled)
            throws RelayError {
        String base = relayUrl();
        String path = "/v1/daemons/" + daemonId() + "/workspaces/" + ws;
        Map<String, Object> row;
        try {
            row = workspaces.listRow(ws);
        } catch (RuntimeException e) {
            row = null;
        }
        if (!published(row)) {
            if (sent.remove(ws) != null) {
                var state = new LinkedHashMap<String, Object>();
                state.put("state", null);
                noteCounts(call(base, () -> send(base, "PUT", path, state)));
            }
            return;
        }
        var agentRows = agentRowsOrNull(ws);
        var rowsForState = agentRows != null ? agentRows : List.<Map<String, Object>>of();
        String now = Ids.now();
        var next = buildState(row, rowsForState, now, desktopActive());
        long nowMs = System.currentTimeMillis();
        recentAttention.entrySet().removeIf(e -> e.getValue() <= nowMs);
        ChosenNotice chosen = agentRows == null ? null : chooseNotice(events, agentRows, recentAttention.keySet());
        if (chosen != null && "needs_attention".equals(chosen.kind())) {
            recentAttention.put(chosen.agent().id(),
                    nowMs + ATTENTION_IDLE_SUPPRESS_MS);
        }
        boolean activityRunning = Boolean.TRUE.equals(next.get("running"));
        boolean turnInFlight = activityRunning && inFlight(rowsForState);
        boolean wasRunning = sent.containsKey(ws) && sent.get(ws).running();
        boolean nextRunning = running(settled, ws, activityRunning, turnInFlight, wasRunning,
                chosen != null);
        next.put("running", nextRunning);
        String plain = Json.write(next);
        SentState prevSent = sent.get(ws);
        if (chosen == null && prevSent != null && plain.equals(prevSent.json())) {
            return;
        }
        if (chosen != null) {
            var notice = new LinkedHashMap<String, Object>();
            notice.put("id", UUID.randomUUID().toString());
            notice.put("kind", chosen.kind());
            notice.put("agentId", chosen.agent().id());
            notice.put("agentName", chosen.agent().name());
            notice.put("at", now);
            next.put("notice", notice);
        }
        noteCounts(call(base, () -> send(base, "PUT", path, Map.of("state", next))));
        sent.put(ws, new SentState(plain, nextRunning));
    }

    static IdleAgent attentionTriggerAllowed(AttentionTrigger trigger, List<Map<String, Object>> rows) {
        String id;
        String fallbackName;
        if (trigger instanceof RequestTrigger r) {
            id = r.id();
            fallbackName = r.name();
        } else {
            id = ((QuestionTrigger) trigger).id();
            fallbackName = null;
        }
        Map<String, Object> agent = null;
        for (var a : rows) {
            if (id.equals(a.get("id"))) {
                agent = a;
                break;
            }
        }
        if (agent == null || !isTopLevelNotifiable(agent)) {
            return null;
        }
        boolean active;
        if (trigger instanceof RequestTrigger) {
            Object kind = agent.get("metadata") instanceof Map<?, ?> m ? m.get("attentionRequestKind") : null;
            active = "blocker".equals(kind) || "discussion".equals(kind);
        } else {
            String msgId = ((QuestionTrigger) trigger).messageId();
            active = agentHasPendingQuestion(agent) && agent.get("metadata") instanceof Map<?, ?> m && msgId.equals(m.get("pendingQuestionsMessageId"));
        }
        if (!active) {
            return null;
        }
        String name = fallbackName != null
                ? fallbackName
                : agent.get("name") instanceof String n ? n : null;
        return new IdleAgent(id, name);
    }

    static ChosenNotice chooseNotice(Pending events, List<Map<String, Object>> rows, Set<String> suppressedIdle) {
        var attention = events.attention();
        for (int i = attention.size() - 1; i >= 0; i--) {
            IdleAgent who = attentionTriggerAllowed(attention.get(i), rows);
            if (who != null) {
                return new ChosenNotice("needs_attention", who);
            }
        }
        var idle = events.idle();
        for (int i = idle.size() - 1; i >= 0; i--) {
            IdleAgent a = idle.get(i);
            if (!suppressedIdle.contains(a.id()) && idleAllowed(a.id(), rows)) {
                String name = a.name();
                if (name == null) {
                    for (var r : rows) {
                        if (a.id().equals(r.get("id")) && r.get("name") instanceof String n) {
                            name = n;
                            break;
                        }
                    }
                }
                return new ChosenNotice("done", new IdleAgent(a.id(), name));
            }
        }
        return null;
    }

    static boolean idleAllowed(String idle, List<Map<String, Object>> rows) {
        Map<String, Object> agent = null;
        for (var a : rows) {
            if (idle.equals(a.get("id"))) {
                agent = a;
                break;
            }
        }
        if (agent == null || !isTopLevelNotifiable(agent) || agentIsWaitingExternally(agent)) {
            return false;
        }
        return rows.stream().noneMatch(a ->
                !idle.equals(a.get("id")) && agentActive(a) && isTopLevelNotifiable(a));
    }
}
