package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.Clients.DesktopConn;
import dev.intentapp.intentd.service.Clients.Target;
import dev.intentapp.intentd.service.Desktop.Failure;
import dev.intentapp.intentd.store.Store;

/**
 * Desktop control (§5.51; {@code intent-services/src/desktop.rs}, {@code
 * intent-store/src/desktop_repo.rs}). Authority is volatile and bound to one
 * hello'd execution connection (its desktop epoch); remembered consent, the
 * consent requests, the terminal Stop credentials and the wake outbox are
 * durable rows of intentd's {@code settings} table, under its {@code
 * desktop.v1/} keys. Agents use {@code
 * ws.desktop.*}; the client uses {@code desktop.getState / setPermission /
 * respondPermission / revoke}; the executor serves the {@code
 * desktop.control} reverse request.
 */
public final class DesktopControl {
    static final String RELEASE_HINT = "You are controlling the workspace primary desktop. Call ws.desktop.endControl() as soon as your desktop work is finished.";
    static final String PENDING_HINT = "End this turn and wait for the desktop control permission outcome.";
    static final String STOP_HINT = "Desktop control permission was rescinded by the user. Respect the interruption; do not automatically restart or retry desktop control.";
    private static final int MAX_PUSHED_FRAME_DATA_BYTES = 524_288;
    private static final int MAX_PUSHED_FRAME_JSON_BYTES = 700_000;
    private static final long DEFAULT_STREAM_MAX_AGE_MS = 500L;
    private static final List<String> REASONS = List.of(
            "user_stop",
            "screen_locked",
            "os_permission_lost",
            "lease_expired",
            "executor_failed",
            "outcome_unknown",
            "unsupported_environment",
            "owner_changed",
            "agent_terminated",
            "disconnected",
            "primary_changed",
            "agent_end",
            "expired");

    private final Store store;
    private final EventBus events;
    private final Clients clients;
    private volatile BrowserTabs browserTabs;
    private volatile AgentService agents;

    /** A prepared consent / session binding ({@code Binding}). */
    static final class Binding {
        String workspaceId;
        String agentId;
        String agentName;
        DesktopConn conn;
        String computerId = "";
        String computerName = "";
        boolean frameDiff;
        boolean frameStream;

        Binding copy() {
            var b = new Binding();
            b.workspaceId = workspaceId;
            b.agentId = agentId;
            b.agentName = agentName;
            b.conn = conn;
            b.computerId = computerId;
            b.computerName = computerName;
            b.frameDiff = frameDiff;
            b.frameStream = frameStream;
            return b;
        }

        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", workspaceId);
            m.put("agentId", agentId);
            m.put("agentName", agentName);
            m.putAll(conn.json());
            m.put("computerId", computerId);
            m.put("computerName", computerName);
            return m;
        }

        static Binding of(Map<?, ?> m) {
            var b = new Binding();
            b.workspaceId = (String) m.get("workspaceId");
            b.agentId = (String) m.get("agentId");
            b.agentName = (String) m.get("agentName");
            b.conn = new DesktopConn((String) m.get("clientId"), (String) m.get("principalId"),
                    (String) m.get("connectionEpoch"));
            b.computerId = (String) m.get("computerId");
            b.computerName = (String) m.get("computerName");
            if (b.workspaceId == null
                    || b.agentId == null
                    || b.agentName == null
                    || b.conn.clientId() == null
                    || b.conn.principalId() == null
                    || b.conn.epoch() == null
                    || b.computerId == null
                    || b.computerName == null) {
                return null;
            }
            return b;
        }

        Map<String, Object> params(String operation) {
            var m = new LinkedHashMap<String, Object>();
            m.put("operation", operation);
            m.put("workspaceId", workspaceId);
            m.put("agentId", agentId);
            m.put("principalId", conn.principalId());
            m.put("connectionEpoch", conn.epoch());
            m.put("computerId", computerId);
            return m;
        }
    }

    /** The agent's pending request or active session ({@code Live}). */
    static final class Live {
        Binding binding;
        // Pending
        String requestId;
        long expiresNanos;
        String expiresAt;
        boolean accepted;
        String claimGeneration;
        // Active
        String sessionId;
        long sequence;
        long lastMutatingSequence;

        boolean pending() {
            return requestId != null;
        }

        String key() {
            return pending() ? requestId : sessionId;
        }

        Live copy() {
            var l = new Live();
            l.binding = binding.copy();
            l.requestId = requestId;
            l.expiresNanos = expiresNanos;
            l.expiresAt = expiresAt;
            l.accepted = accepted;
            l.claimGeneration = claimGeneration;
            l.sessionId = sessionId;
            l.sequence = sequence;
            l.lastMutatingSequence = lastMutatingSequence;
            return l;
        }

        boolean expired() {
            return pending() && System.nanoTime() - expiresNanos >= 0;
        }

        Map<String, Object> state() {
            var m = new LinkedHashMap<String, Object>();
            if (pending()) {
                m.put("status", "pending_permission");
                m.put("requestId", requestId);
                if (claimGeneration == null) {
                    m.put("computerName", binding.computerName);
                }
            } else {
                m.put("status", "active");
                m.put("sessionId", sessionId);
                m.put("computerName", binding.computerName);
                m.put("hint", RELEASE_HINT);
            }
            return m;
        }

        Map<String, Object> pendingJson() {
            var m = new LinkedHashMap<String, Object>();
            m.put("requestId", requestId);
            m.put("workspaceId", binding.workspaceId);
            m.put("agentId", binding.agentId);
            m.put("agentName", binding.agentName);
            m.put("computerId", binding.computerId);
            m.put("computerName", binding.computerName);
            m.put("expiresAt", expiresAt);
            m.put("claimsPrimary", claimGeneration != null);
            m.put(
                    "options",
                    List.of(option("allow_once", "Allow once"), option("allow_future", "Allow future sessions for this agent"), option("deny", "Deny")));
            return m;
        }
    }

    private static Map<String, Object> option(String id, String label) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("label", label);
        return m;
    }

    private static Map<String, Object> inactive() {
        var m = new LinkedHashMap<String, Object>();
        m.put("status", "inactive");
        return m;
    }

    private record CachedStreamFrame(
            String sessionId,
            long afterSequence,
            String layoutId,
            String displayId,
            String frameId,
            long receivedNanos,
            Map<String, Object> result) {}

    private final Map<String, Live> live = new HashMap<>();
    private final Map<String, CachedStreamFrame> frameCache = new HashMap<>();
    private final Map<String, String> lastObservedFrame = new HashMap<>();
    private final Map<String, String> singleDisplayLayout = new HashMap<>();
    private final Map<String, List<Binding>> candidates = new HashMap<>();
    private final Map<String, List<Binding>> originalCandidates = new HashMap<>();
    private final Map<String, String> generations = new HashMap<>();
    private final Set<String> revoked = new HashSet<>();
    private final Map<String, String> watchers = new ConcurrentHashMap<>();
    private final Map<String, ReentrantLock> gates = new ConcurrentHashMap<>();
    private final ReentrantLock outboxGate = new ReentrantLock();
    private final Object changed = new Object();
    private long changeCount;

    public DesktopControl(Store store, EventBus events, Clients clients) {
        this.store = store;
        this.events = events;
        this.clients = clients;
        clients.onDesktopChange(this::signal);
        events.useVisibility((c, event) -> visible(c, event));
    }

    public void useBrowserTabs(BrowserTabs browserTabs) {
        this.browserTabs = browserTabs;
        browserTabs.useDesktop(this);
    }

    public void useAgents(AgentService agents) {
        this.agents = agents;
        agents.useDesktop(this);
    }

    private void signal() {
        synchronized (changed) {
            changeCount++;
            changed.notifyAll();
        }
    }

    /**
     * Waits up to {@code ms} for a change ({@code changed.notified()} or the
     * timer).
     */
    private void await(long ms, long seen) {
        synchronized (changed) {
            long end = System.currentTimeMillis() + ms;
            while (changeCount == seen) {
                long left = end - System.currentTimeMillis();
                if (left <= 0) {
                    return;
                }
                try {
                    changed.wait(left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private long changeCount() {
        synchronized (changed) {
            return changeCount;
        }
    }

    static Failure error(String code, String detail) {
        return new Failure(code, detail);
    }

    private static String id() {
        return UUID.randomUUID().toString();
    }

    private static String hash(String token) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(token.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String string(Object args, String key) {
        if (args instanceof Map<?, ?> m && m.get(key) instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw error("invalid-params", "Missing desktop string argument");
    }

    // ---- runtime state ----

    String generation(String workspace) {
        synchronized (live) {
            return generations.computeIfAbsent(workspace, k -> id());
        }
    }

    /** {@code assignment_changed}: a new primary-assignment generation. */
    void assignmentChanged(String workspace) {
        synchronized (live) {
            generations.put(workspace, id());
        }
        signal();
    }

    /**
     * {@code active_client}: the client of the workspace's active session, or
     * null.
     */
    String activeClient(String workspace) {
        synchronized (live) {
            for (Live l : live.values()) {
                if (l.binding.workspaceId.equals(workspace) && !l.pending()) {
                    return l.binding.conn.clientId();
                }
            }
            return null;
        }
    }

    private Live get(String agent) {
        synchronized (live) {
            Live l = live.get(agent);
            return l == null ? null : l.copy();
        }
    }

    private void clearFrameCacheLocked(String agent) {
        frameCache.remove(agent);
        lastObservedFrame.remove(agent);
        singleDisplayLayout.remove(agent);
    }

    private void put(Live l) {
        if (!l.pending()) {
            assignmentChanged(l.binding.workspaceId);
        }
        synchronized (live) {
            live.put(l.binding.agentId, l.copy());
            clearFrameCacheLocked(l.binding.agentId);
        }
    }

    private Live remove(String agent) {
        Live l;
        synchronized (live) {
            l = live.remove(agent);
            clearFrameCacheLocked(agent);
        }
        if (l != null && !l.pending()) {
            assignmentChanged(l.binding.workspaceId);
        }
        return l;
    }

    private List<Binding> candidates(String request) {
        synchronized (live) {
            var c = candidates.get(request);
            return c == null ? List.of() : c.stream()
                    .map(Binding::copy)
                    .toList();
        }
    }

    private ReentrantLock gate(String agent) {
        return gates.computeIfAbsent(agent, k -> new ReentrantLock());
    }

    /** The calling agent's state ({@code DesktopState}). */
    Map<String, Object> state(String agent) {
        Live l = get(agent);
        return l == null ? inactive() : l.state();
    }

    // ---- authority ----

    private Session session(String agent) {
        Session s = agents.load(agent);
        if (s == null) {
            throw error("not-found", "not found: agent " + agent);
        }
        return s;
    }

    private static boolean terminated(Session s) {
        return s.retiredAt != null || List.of("completed", "deleted", "error").contains(s.status);
    }

    /**
     * {@code desktop_owner}: the workspace's owning principal and the agent's
     * name.
     */
    private String[] owner(String workspace, String agent) {
        Session s = session(agent);
        if (!workspace.equals(s.workspaceId)) {
            throw error("not-found", "Desktop agent not found");
        }
        var rows = store.tx(db -> store.rows(db, "SELECT owner_principal_id FROM workspace WHERE id = ?", workspace));
        if (rows.isEmpty()) {
            throw error("not-found", "not found: workspace " + workspace);
        }
        Object owner = rows.getFirst().get("owner_principal_id");
        if (!(owner instanceof String o)) {
            throw error("forbidden", "Workspace has no owning principal");
        }
        return new String[] {o, s.name};
    }

    private boolean workspaceClosed(String workspace) {
        var rows = store.tx(db -> store.rows(db, "SELECT archived, retired_at FROM workspace WHERE id = ?", workspace));
        return !rows.isEmpty() && (Long.valueOf(1).equals(rows.getFirst().get("archived")) || rows.getFirst().get("retired_at") != null);
    }

    private Target driving(String workspace) {
        return (Target) browserTabs.drivingRoute(workspace)[0];
    }

    private DesktopConn connection(String workspace, String principal) {
        return clients.desktopResolve(driving(workspace), principal);
    }

    private Object reverse(Binding b, Map<String, Object> params) {
        return clients.desktopDispatch(b.conn, params);
    }

    /**
     * {@code desktop_validate}: the binding still names the workspace primary
     * and a live agent.
     */
    private void validate(Binding b) {
        String principal = owner(b.workspaceId, b.agentId)[0];
        Target target = driving(b.workspaceId);
        if (target.kind().equals("Default")) {
            target = Target.client(b.conn.clientId());
        }
        DesktopConn resolved = clients.desktopResolve(target, principal);
        if (!principal.equals(b.conn.principalId()) || !resolved.equals(b.conn)) {
            throw error("desktop-not-active", "Workspace primary desktop changed");
        }
        if (terminated(session(b.agentId))) {
            throw error("desktop-not-active", "Agent has terminated");
        }
        if (workspaceClosed(b.workspaceId)) {
            throw error("desktop-not-active", "Workspace is archived");
        }
    }

    /**
     * {@code desktop_validate_live}: a pending cohort keeps its eligible
     * candidates.
     */
    private void validateLive(Live l) {
        if (l.pending() && !l.accepted) {
            if (l.claimGeneration != null && !l.claimGeneration.equals(generation(l.binding.workspaceId))) {
                throw error("desktop-stale-request", "Workspace primary assignment changed");
            }
            var invalid = new ArrayList<DesktopConn>();
            for (Binding c : candidates(l.requestId)) {
                try {
                    validate(c);
                } catch (Failure e) {
                    invalid.add(c.conn);
                }
            }
            boolean viable;
            synchronized (live) {
                var cohort = candidates.get(l.requestId);
                viable = cohort != null;
                if (cohort != null) {
                    cohort.removeIf(c -> invalid.contains(c.conn));
                    viable = !cohort.isEmpty();
                }
            }
            if (viable) {
                return;
            }
            throw error("desktop-not-active", "No consent candidate remains eligible");
        }
        validate(l.binding);
    }

    private Binding prepareConnection(String workspace, String agent, String agentName,
            DesktopConn conn) {
        var b = new Binding();
        b.workspaceId = workspace;
        b.agentId = agent;
        b.agentName = agentName;
        b.conn = conn;
        var params = b.params("prepare");
        params.remove("computerId");
        Object prepared = reverse(b, params);
        if (!(prepared instanceof Map<?, ?> p) || !("macos".equals(p.get("platform")) || "windows".equals(p.get("platform")))) {
            throw error("desktop-unsupported", "Primary desktop platform is unsupported");
        }
        b.computerId = string(prepared, "computerId");
        b.computerName = string(prepared, "computerName");
        if (p.get("capabilities") instanceof Map<?, ?> caps) {
            b.frameDiff = Boolean.TRUE.equals(caps.get("frameDiff"));
            b.frameStream = Boolean.TRUE.equals(caps.get("frameStream"));
        }
        validate(b);
        return b;
    }

    private Binding prepare(String workspace, String agent) {
        String[] o = owner(workspace, agent);
        return prepareConnection(workspace, agent, o[1], connection(workspace, o[0]));
    }

    // ---- agent operations ----

    /**
     * {@code validate_action}: the complete model action, before any reverse
     * request.
     */
    static Map<String, Object> validateAction(String kind, Object args) {
        return validateActionInner(kind, args, false, null);
    }

    private static void validateCoordScaling(Map<?, ?> object, Failure invalid) {
        Predicate<Object> posFinite = v ->
                v instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() > 0;
        Predicate<Object> nonnegFinite = v ->
                v instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() >= 0;
        boolean hasImgW = object.containsKey("imageWidth");
        boolean hasImgH = object.containsKey("imageHeight");
        if (hasImgW != hasImgH
                || (hasImgW && (!posFinite.test(object.get("imageWidth")) || !posFinite.test(object.get("imageHeight"))))) {
            throw invalid;
        }
        boolean hasCropW = object.containsKey("cropWidth");
        boolean hasCropH = object.containsKey("cropHeight");
        if (hasCropW != hasCropH
                || (hasCropW && (!posFinite.test(object.get("cropWidth")) || !posFinite.test(object.get("cropHeight"))))) {
            throw invalid;
        }
        boolean hasOffset = object.containsKey("cropOffset");
        if ((hasCropW && !hasOffset)
                || (hasOffset && hasImgW && !hasCropW)) {
            throw invalid;
        }
        if (hasOffset) {
            if (!(object.get("cropOffset") instanceof Map<?, ?> map)
                    || map.size() != 2
                    || !nonnegFinite.test(map.get("x"))
                    || !nonnegFinite.test(map.get("y"))) {
                throw invalid;
            }
        }
    }

    private static Map<String, Object> validateActionInner(String kind, Object args, boolean inBatch,
            String inheritedLayoutId) {
        Failure invalid = error("invalid-params", "Invalid desktop action arguments");
        if (!(args instanceof Map<?, ?> object)) {
            throw invalid;
        }
        List<String> allowed = switch (kind) {
            case "startControl", "endControl", "listDisplay" -> {
                if (inBatch) {
                    throw invalid;
                }
                yield List.of();
            }
            case "screenshot" -> List.of(
                    "displayId",
                    "layoutId",
                    "maxEdge",
                    "format",
                    "quality",
                    "inline",
                    "saveAsset",
                    "cropWindowId",
                    "region",
                    "diffFrom",
                    "diffMode",
                    "maxAgeMs");
            case "move" -> List.of("displayId", "layoutId", "x", "y", "windowId", "imageWidth",
                    "imageHeight", "cropOffset", "cropWidth", "cropHeight");
            case "click" -> List.of(
                    "displayId",
                    "layoutId",
                    "x",
                    "y",
                    "button",
                    "clickCount",
                    "windowId",
                    "imageWidth",
                    "imageHeight",
                    "cropOffset",
                    "cropWidth",
                    "cropHeight");
            case "type" -> List.of("text", "windowId");
            case "keypress" -> List.of("key", "modifiers", "windowId");
            case "scroll" -> List.of(
                    "displayId",
                    "layoutId",
                    "x",
                    "y",
                    "deltaX",
                    "deltaY",
                    "windowId",
                    "imageWidth",
                    "imageHeight",
                    "cropOffset",
                    "cropWidth",
                    "cropHeight");
            case "drag" -> List.of("displayId", "layoutId", "from", "to", "windowId", "imageWidth",
                    "imageHeight", "cropOffset", "cropWidth", "cropHeight");
            case "focusWindow" -> List.of("windowId");
            case "batch" -> {
                if (inBatch) {
                    throw invalid;
                }
                yield List.of("steps", "layoutId", "displayId", "windowId", "captureAfter", "settleMs",
                        "captureOptions");
            }
            case "wait" -> {
                if (!inBatch) {
                    throw invalid;
                }
                yield List.of("ms");
            }
            case "waitForChange" -> {
                if (!inBatch) {
                    throw invalid;
                }
                yield List.of("timeoutMs", "settleMs", "displayId", "layoutId", "windowId");
            }
            case "uiTree" -> {
                if (inBatch) {
                    throw invalid;
                }
                yield List.of("windowId", "maxDepth", "maxNodes", "interactiveOnly", "query");
            }
            case "clickElement" -> List.of("elementId", "windowId");
            case "setValue" -> List.of("elementId", "value", "windowId");
            case "pressMenu" -> List.of("path", "windowId");
            default -> throw invalid;
        };
        for (Object k : object.keySet()) {
            if (!allowed.contains(k)) {
                throw invalid;
            }
        }
        Predicate<String> nonempty = k -> object.get(k) instanceof String s && !s.isEmpty();
        Predicate<Object> coordinate = v ->
                v instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() >= 0;
        String effectiveLayout = object.get("layoutId") instanceof String ls ? ls : inheritedLayoutId;
        if (object.containsKey("displayId") && !nonempty.test("displayId")
                || object.containsKey("layoutId") && !nonempty.test("layoutId")
                || object.containsKey("cropWindowId") && !nonempty.test("cropWindowId")
                || (object.containsKey("windowId") || kind.equals("focusWindow")) && !nonempty.test("windowId")
                || List.of("move", "click", "scroll", "drag").contains(kind) && (effectiveLayout == null || effectiveLayout.isEmpty())
                || List.of("move", "click", "scroll").contains(kind) && (!coordinate.test(object.get("x")) || !coordinate.test(object.get("y")))) {
            throw invalid;
        }
        if (List.of("move", "click", "scroll", "drag").contains(kind)) {
            validateCoordScaling(object, invalid);
        }
        switch (kind) {
            case "screenshot" -> {
                if (object.containsKey("maxEdge") && !(object.get("maxEdge") instanceof Long l && l >= 0 && l <= 8192)) {
                    throw invalid;
                }
                if (object.containsKey("format") && !("jpeg".equals(object.get("format")) || "png".equals(object.get("format")))) {
                    throw invalid;
                }
                if (object.containsKey("quality") && !(object.get("quality") instanceof Long l && l >= 1 && l <= 100)) {
                    throw invalid;
                }
                if (object.containsKey("inline") && !(object.get("inline") instanceof Boolean)) {
                    throw invalid;
                }
                if (object.containsKey("saveAsset") && !(object.get("saveAsset") instanceof Boolean)) {
                    throw invalid;
                }
                if (object.containsKey("region")) {
                    Predicate<Object> pos = v ->
                            v instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() > 0;
                    if (!(object.get("region") instanceof Map<?, ?> map)
                            || map.size() != 4
                            || !coordinate.test(map.get("x"))
                            || !coordinate.test(map.get("y"))
                            || !pos.test(map.get("width"))
                            || !pos.test(map.get("height"))) {
                        throw invalid;
                    }
                }
                if (object.containsKey("diffFrom") && !(object.get("diffFrom") instanceof String s && !s.isEmpty() && s.length() <= 128)) {
                    throw invalid;
                }
                if (object.containsKey("diffMode") && !("auto".equals(object.get("diffMode")) || "crop".equals(object.get("diffMode")) || "skip".equals(object.get("diffMode")))) {
                    throw invalid;
                }
                if (object.containsKey("maxAgeMs") && !(object.get("maxAgeMs") instanceof Long l && l >= 0 && l <= 10_000)) {
                    throw invalid;
                }
            }
            case "click" -> {
                if (object.containsKey("button") && !("left".equals(object.get("button")) || "right".equals(object.get("button")))
                        || object.containsKey("clickCount") && !(object.get("clickCount") instanceof Long c && (c == 1 || c == 2))) {
                    throw invalid;
                }
            }
            case "type" -> {
                if (!(object.get("text") instanceof String t) || t.getBytes(StandardCharsets.UTF_8).length > 16_384) {
                    throw invalid;
                }
            }
            case "keypress" -> {
                if (!(object.get("key") instanceof String key)) {
                    throw invalid;
                }
                var named = List.of(
                        "Enter",
                        "Tab",
                        "Escape",
                        "Backspace",
                        "Delete",
                        "Insert",
                        "Home",
                        "End",
                        "PageUp",
                        "PageDown",
                        "ArrowUp",
                        "ArrowDown",
                        "ArrowLeft",
                        "ArrowRight",
                        "Space");
                boolean function = key.matches("F([1-9]|1[0-9]|2[0-4])");
                boolean scalar = key.codePointCount(0, key.length()) == 1 && !Character.isISOControl(key.codePointAt(0));
                if (!(named.contains(key) || function || scalar)) {
                    throw invalid;
                }
                if (object.containsKey("modifiers")) {
                    if (!(object.get("modifiers") instanceof List<?> mods)) {
                        throw invalid;
                    }
                    var seen = new HashSet<Object>();
                    for (Object m : mods) {
                        if (!(m instanceof String s) || !List.of("Shift", "Control", "Alt", "Meta").contains(s) || !seen.add(s)) {
                            throw invalid;
                        }
                    }
                }
            }
            case "scroll" -> {
                for (String k : List.of("deltaX", "deltaY")) {
                    if (!(object.get(k) instanceof Number n) || !Double.isFinite(n.doubleValue())) {
                        throw invalid;
                    }
                }
            }
            case "drag" -> {
                for (String k : List.of("from", "to")) {
                    if (!(object.get(k) instanceof Map<?, ?> point)
                            || point.size() != 2
                            || !coordinate.test(point.get("x"))
                            || !coordinate.test(point.get("y"))) {
                        throw invalid;
                    }
                }
            }
            case "wait" -> {
                if (!(object.get("ms") instanceof Long ms) || ms < 10 || ms > 5_000) {
                    throw invalid;
                }
            }
            case "waitForChange" -> {
                if (object.containsKey("timeoutMs") && !(object.get("timeoutMs") instanceof Long ms && ms >= 50 && ms <= 5_000)) {
                    throw invalid;
                }
                if (object.containsKey("settleMs") && !(object.get("settleMs") instanceof Long ms && ms >= 0 && ms <= 2_000)) {
                    throw invalid;
                }
            }
            case "batch" -> {
                if (!(object.get("steps") instanceof List<?> steps) || steps.isEmpty() || steps.size() > 32) {
                    throw invalid;
                }
                if (object.containsKey("captureAfter") && !(object.get("captureAfter") instanceof Boolean)) {
                    throw invalid;
                }
                if (object.containsKey("settleMs") && !(object.get("settleMs") instanceof Long ms && ms >= 0 && ms <= 2_000)) {
                    throw invalid;
                }
                if (object.containsKey("captureOptions")) {
                    validateActionInner("screenshot", object.get("captureOptions"), true, effectiveLayout);
                }
                for (Object stepObj : steps) {
                    if (!(stepObj instanceof Map<?, ?> step) || !(step.get("kind") instanceof String stepKind)) {
                        throw invalid;
                    }
                    var stepArgs = new LinkedHashMap<String, Object>();
                    for (var e : step.entrySet()) {
                        if (!"kind".equals(e.getKey()) && e.getKey() instanceof String sk) {
                            stepArgs.put(sk, e.getValue());
                        }
                    }
                    validateActionInner(stepKind, stepArgs, true, effectiveLayout);
                }
            }
            case "uiTree" -> {
                if (object.containsKey("maxDepth") && !(object.get("maxDepth") instanceof Long l && l >= 1 && l <= 20)) {
                    throw invalid;
                }
                if (object.containsKey("maxNodes") && !(object.get("maxNodes") instanceof Long l && l >= 1 && l <= 1000)) {
                    throw invalid;
                }
                if (object.containsKey("interactiveOnly") && !(object.get("interactiveOnly") instanceof Boolean)) {
                    throw invalid;
                }
                if (object.containsKey("query") && !(object.get("query") instanceof String)) {
                    throw invalid;
                }
            }
            case "clickElement" -> {
                if (!nonempty.test("elementId")) {
                    throw invalid;
                }
            }
            case "setValue" -> {
                if (!nonempty.test("elementId") || !(object.get("value") instanceof String)) {
                    throw invalid;
                }
            }
            case "pressMenu" -> {
                if (!(object.get("path") instanceof List<?> path) || path.isEmpty() || path.size() > 8) {
                    throw invalid;
                }
                for (Object seg : path) {
                    if (!(seg instanceof String s) || s.isEmpty()) {
                        throw invalid;
                    }
                }
            }
            default -> {
                // No further checks.
            }
        }
        var action = new LinkedHashMap<String, Object>();
        object.forEach((k, v) -> action.put((String) k, v));
        action.put("kind", kind);
        return action;
    }

    /** {@code desktop_agent_op}: one {@code ws.desktop.*} call by {@code agent}. */
    Object agentOp(String workspace, String agent, String method,
                   Object args, boolean featureOn) {
        Map<String, Object> action = validateAction(method, args);
        Session s = session(agent);
        if (!workspace.equals(s.workspaceId)) {
            throw error("not-found", "Desktop agent not found");
        }
        if (!method.equals("endControl") && !featureOn) {
            throw error("forbidden", "Desktop method is disabled in settings (agentFeatures.desktopControl = false)");
        }
        ReentrantLock g = gate(agent);
        g.lock();
        try {
            return switch (method) {
                case "startControl" -> start(workspace, agent);
                case "endControl" -> end(agent, "agent_end", false);
                default -> {
                    try {
                        yield action(agent, action);
                    } catch (Failure e) {
                        if (e.execution == null) {
                            e.execution = "not_started";
                        }
                        throw e;
                    }
                }
            };
        } finally {
            g.unlock();
        }
    }

    private Map<String, Object> start(String workspace, String agent) {
        Live current = get(agent);
        if (current != null) {
            boolean ok;
            try {
                validateLive(current);
                ok = true;
            } catch (Failure e) {
                ok = false;
            }
            if (ok) {
                if (!current.pending()) {
                    var out = new LinkedHashMap<String, Object>();
                    out.put("status", "active");
                    out.put("sessionId", current.sessionId);
                    out.put("alreadyGranted", true);
                    out.put("computerName", current.binding.computerName);
                    out.put("message", "Control is already granted");
                    out.put("hint", RELEASE_HINT);
                    return out;
                }
                if (!current.expired()) {
                    return pendingResult(current.requestId);
                }
            }
            end(agent, "primary_changed", true);
        }
        String generation = generation(workspace);
        boolean unassigned = driving(workspace)
                .kind()
                .equals("Default");
        var cohort = new ArrayList<Binding>();
        if (unassigned) {
            String[] o = owner(workspace, agent);
            var conns = clients.desktopCandidates(o[0]);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var futures = new ArrayList<Future<Binding>>();
                for (DesktopConn c : conns) {
                    futures.add(pool.submit(() -> prepareConnection(workspace, agent, o[1], c)));
                }
                for (var f : futures) {
                    try {
                        cohort.add(f.get());
                    } catch (Exception ignored) {
                        // A failed preparation excludes that candidate.
                    }
                }
            }
        } else {
            cohort.add(prepare(workspace, agent));
        }
        if (cohort.isEmpty()) {
            throw error("desktop-offline", "No eligible desktop connected");
        }
        Binding first = cohort.getFirst();
        if (!unassigned && permission(first.conn.principalId(), workspace, agent, first.computerId)) {
            return activate(first, null);
        }
        String requestId = id();
        if (!generation.equals(generation(workspace))) {
            throw error("desktop-stale-request", "Workspace primary changed during preparation");
        }
        var viable = new ArrayList<Binding>();
        for (Binding c : cohort) {
            try {
                validate(c);
                viable.add(c);
            } catch (Failure ignored) {
                // Disconnected during preparation.
            }
        }
        if (viable.isEmpty()) {
            throw error("desktop-offline", "Consent candidates disconnected during preparation");
        }
        Binding binding = viable.getFirst();
        String expiresAt = Instant.now()
                .plus(5, ChronoUnit.MINUTES)
                .truncatedTo(ChronoUnit.MILLIS)
                .toString();
        var record = binding.json();
        record.put("expiresAt", expiresAt);
        record.put("assignmentGeneration", generation);
        insertRequest(requestId, workspace, agent, record);
        var l = new Live();
        l.binding = binding;
        l.requestId = requestId;
        l.expiresNanos = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
        l.expiresAt = expiresAt;
        l.claimGeneration = unassigned ? generation : null;
        put(l);
        synchronized (live) {
            candidates.put(requestId, new ArrayList<>(viable));
            originalCandidates.put(requestId, new ArrayList<>(viable));
        }
        for (Binding c : viable) {
            Live candidate = l.copy();
            candidate.binding = c;
            event(c, "desktop:permission-requested", candidate.pendingJson());
        }
        watch(agent);
        return pendingResult(requestId);
    }

    private static Map<String, Object> pendingResult(String requestId) {
        var out = new LinkedHashMap<String, Object>();
        out.put("status", "pending_permission");
        out.put("requestId", requestId);
        out.put("message", PENDING_HINT);
        return out;
    }

    private boolean stillPending(String agent, String request) {
        Live l = get(agent);
        return l != null
                && l.pending()
                && l.requestId.equals(request)
                && !l.expired();
    }

    private Map<String, Object> activate(Binding b, String request) {
        validate(b);
        if (request != null && !stillPending(b.agentId, request)) {
            throw error("desktop-stale-request", "Desktop request was withdrawn or expired");
        }
        String sessionId = id();
        byte[] entropy = new byte[32];
        new SecureRandom().nextBytes(entropy);
        String token = Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(sha256(entropy));
        var journal = b.json();
        if (request != null) {
            journal.put("requestId", request);
        }
        insertTerminal(sessionId, b.workspaceId, b.agentId, journal, hash(token));
        var params = b.params("startControl");
        params.put("sessionId", sessionId);
        params.put("agentName", b.agentName);
        params.put("leaseMs", 15000L);
        params.put("stopReportToken", token);
        if (b.frameStream) {
            params.put("frameStream", true);
        }
        Failure failure = null;
        try {
            Object ready = reverse(b, params);
            if (ready instanceof Map<?, ?> r
                    && Boolean.TRUE.equals(r.get("ready"))
                    && sessionId.equals(r.get("sessionId"))
                    && b.computerId.equals(r.get("computerId"))) {
                validate(b);
                if (request != null && !stillPending(b.agentId, request)) {
                    failure = error("desktop-stale-request", "Desktop request was withdrawn or expired");
                }
            } else {
                failure = error("desktop-execution-failed", "Invalid desktop readiness acknowledgement");
            }
        } catch (Failure e) {
            failure = e;
        }
        if (failure != null) {
            var end = b.params("endControl");
            end.put("sessionId", sessionId);
            try {
                reverse(b, end);
            } catch (Failure ignored) {
                // Best effort.
            }
            recordEnd(sessionId, "executor_failed", null, null);
            throw failure;
        }
        var l = new Live();
        l.binding = b;
        l.sessionId = sessionId;
        synchronized (live) {
            if (revoked.contains(sessionId)) {
                throw error("desktop-not-active", "Desktop session stopped during activation");
            }
        }
        put(l);
        event(b, "desktop:session-changed", sessionEvent(b, sessionId, "active", null));
        if (request != null) {
            outcome(l, request, "granted", null, null);
        } else {
            watch(b.agentId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("status", "active");
        out.put("sessionId", sessionId);
        out.put("alreadyGranted", false);
        out.put("computerName", b.computerName);
        out.put("message", "Desktop control is active");
        out.put("hint", RELEASE_HINT);
        return out;
    }

    private static byte[] sha256(byte[] in) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(in);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Map<String, Object> sessionEvent(Binding b, String sessionId, String status,
            String reason) {
        var m = new LinkedHashMap<String, Object>();
        m.put("workspaceId", b.workspaceId);
        m.put("agentId", b.agentId);
        m.put("sessionId", sessionId);
        m.put("computerId", b.computerId);
        m.put("computerName", b.computerName);
        m.put("status", status);
        if (reason != null) {
            m.put("reason", reason);
        }
        return m;
    }

    /** {@code reserve_command}: the next sequence of the current session. */
    private long reserve(Live observed, boolean mutating) {
        Failure inactive = error("desktop-not-active", "Desktop control is not active");
        if (observed.pending()) {
            throw inactive;
        }
        synchronized (live) {
            if (revoked.contains(observed.sessionId)) {
                throw inactive;
            }
            Live current = live.get(observed.binding.agentId);
            if (current == null
                    || !current.binding.conn.equals(observed.binding.conn)
                    || current.pending()
                    || !current.sessionId.equals(observed.sessionId)) {
                throw inactive;
            }
            if (current.sequence >= 9_007_199_254_740_991L) {
                throw error("desktop-stale-command", "Desktop sequence exhausted; end control");
            }
            current.sequence++;
            if (mutating) {
                current.lastMutatingSequence = current.sequence;
            }
            return current.sequence;
        }
    }

    private long activeLastMutatingSequence(Live observed) {
        Failure inactive = error("desktop-not-active", "Desktop control is not active");
        if (observed.pending()) {
            throw inactive;
        }
        synchronized (live) {
            if (revoked.contains(observed.sessionId)) {
                throw inactive;
            }
            Live current = live.get(observed.binding.agentId);
            if (current == null
                    || !current.binding.conn.equals(observed.binding.conn)
                    || current.pending()
                    || !current.sessionId.equals(observed.sessionId)) {
                throw inactive;
            }
            return current.lastMutatingSequence;
        }
    }

    private static boolean usesFrameDiff(Map<?, ?> obj) {
        return obj.containsKey("diffFrom") || obj.containsKey("diffMode");
    }

    private static boolean actionUsesFrameDiff(Map<String, Object> action) {
        Object kind = action.get("kind");
        if ("screenshot".equals(kind)) {
            return usesFrameDiff(action);
        }
        if ("batch".equals(kind)) {
            if (action.get("captureOptions") instanceof Map<?, ?> opts && usesFrameDiff(opts)) {
                return true;
            }
            if (action.get("steps") instanceof List<?> steps) {
                for (Object step : steps) {
                    if (step instanceof Map<?, ?> sm && "screenshot".equals(sm.get("kind")) && usesFrameDiff(sm)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    private static void rewriteShotOpts(Map<String, Object> obj, String observedFrame) {
        obj.remove("maxAgeMs");
        if (observedFrame != null && "latest".equals(obj.get("diffFrom"))) {
            obj.put("diffFrom", observedFrame);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> tryServeCachedScreenshot(Live l, String agent, Map<String, Object> action) {
        long lastMutating = activeLastMutatingSequence(l);
        long maxAgeMs = action.get("maxAgeMs") instanceof Long m ? m : DEFAULT_STREAM_MAX_AGE_MS;
        if (maxAgeMs == 0) {
            return null;
        }
        boolean defaultProfile = !Boolean.TRUE.equals(action.get("saveAsset"))
                && !Boolean.FALSE.equals(action.get("inline"))
                && (!action.containsKey("format") || "jpeg".equals(action.get("format")))
                && !action.containsKey("cropWindowId")
                && !action.containsKey("region")
                && (!action.containsKey("maxEdge") || Long.valueOf(1280L).equals(action.get("maxEdge")))
                && (!action.containsKey("quality") || Long.valueOf(78L).equals(action.get("quality")));
        if (!defaultProfile) {
            return null;
        }
        CachedStreamFrame cached;
        String singleLayout;
        String observed;
        synchronized (live) {
            cached = frameCache.get(agent);
            singleLayout = singleDisplayLayout.get(agent);
            observed = lastObservedFrame.get(agent);
        }
        if (cached == null
                || !cached.sessionId().equals(l.sessionId)
                || cached.afterSequence() < lastMutating
                || System.nanoTime() - cached.receivedNanos() > TimeUnit.MILLISECONDS.toNanos(maxAgeMs)) {
            return null;
        }
        if (action.get("layoutId") instanceof String reqLayout && !reqLayout.equals(cached.layoutId())) {
            return null;
        }
        if (action.get("displayId") instanceof String reqDisplay) {
            if (!reqDisplay.equals(cached.displayId())) {
                return null;
            }
        } else if (!cached.layoutId().equals(singleLayout)) {
            return null;
        }
        if (action.get("diffFrom") instanceof String reqBase) {
            String effectiveBase = "latest".equals(reqBase) ? observed : reqBase;
            if (effectiveBase != null && effectiveBase.equals(cached.frameId())) {
                var out = (Map<String, Object>) Json.parse(Json.write(cached.result()));
                if (out.get("displays") instanceof List<?> dl && !dl.isEmpty() && dl.getFirst() instanceof Map<?, ?> rawD) {
                    var dobj = (Map<String, Object>) rawD;
                    for (String k : List.of(
                            "data",
                            "mimeType",
                            "assetId",
                            "url",
                            "imageWidth",
                            "imageHeight",
                            "cropOffset",
                            "cropWidth",
                            "cropHeight",
                            "changedRect",
                            "changedRatio",
                            "diffFallback")) {
                        dobj.remove(k);
                    }
                    dobj.put("unchanged", true);
                    dobj.put("diffOf", effectiveBase);
                    dobj.put("changedRatio", 0.0);
                }
                out.put("telemetry", Map.of("totalMs", 0L, "validateMs", 0L, "rpcMs", 0L));
                return out;
            }
            return null;
        }
        boolean isFullImage = cached.result().get("displays") instanceof List<?> dl
                && !dl.isEmpty()
                && dl.getFirst() instanceof Map<?, ?> d0
                && d0.containsKey("data")
                && !d0.containsKey("cropOffset");
        if (!isFullImage) {
            return null;
        }
        if (cached.frameId() != null && !cached.frameId().isEmpty()) {
            synchronized (live) {
                lastObservedFrame.put(agent, cached.frameId());
            }
        }
        var out = (Map<String, Object>) Json.parse(Json.write(cached.result()));
        if (out.get("displays") instanceof List<?> dl && !dl.isEmpty() && dl.getFirst() instanceof Map<?, ?> rawD) {
            var dobj = (Map<String, Object>) rawD;
            dobj.remove("changedRect");
            dobj.remove("changedRatio");
        }
        out.put("telemetry", Map.of("totalMs", 0L, "validateMs", 0L, "rpcMs", 0L));
        return out;
    }

    private boolean activeSession(String agent, String sessionId) {
        Live l = get(agent);
        return l != null && !l.pending() && l.sessionId.equals(sessionId);
    }

    @SuppressWarnings("unchecked")
    private Object action(String agent, Map<String, Object> action) {
        Live l = get(agent);
        if (l == null) {
            throw error("desktop-not-active", "Desktop control is not active");
        }
        validate(l.binding);
        if (!l.binding.frameDiff && actionUsesFrameDiff(action)) {
            throw error("desktop-unsupported", "Diff-only screenshots are unavailable on this client");
        }
        if ("screenshot".equals(action.get("kind")) && l.binding.frameStream) {
            var cached = tryServeCachedScreenshot(l, agent, action);
            if (cached != null) {
                return cached;
            }
        }
        String observedForDiff;
        synchronized (live) {
            observedForDiff = lastObservedFrame.get(agent);
        }
        if ("screenshot".equals(action.get("kind"))) {
            rewriteShotOpts(action, observedForDiff);
        } else if ("batch".equals(action.get("kind"))) {
            if (action.get("captureOptions") instanceof Map<?, ?> opts) {
                rewriteShotOpts((Map<String, Object>) opts, observedForDiff);
            }
            if (action.get("steps") instanceof List<?> steps) {
                for (Object step : steps) {
                    if (step instanceof Map<?, ?> sm && "screenshot".equals(sm.get("kind"))) {
                        rewriteShotOpts((Map<String, Object>) sm, observedForDiff);
                    }
                }
            }
        }
        boolean isBatch = "batch".equals(action.get("kind"));
        boolean isMutating = !List.of("listDisplay", "screenshot", "uiTree").contains(String.valueOf(action.get("kind")));
        long sequence = reserve(l, isMutating);
        String sessionId = l.sessionId;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        String commandId = id();
        var prepare = l.binding.params("prepareCommand");
        prepare.put("sessionId", sessionId);
        prepare.put("commandId", commandId);
        prepare.put("sequence", sequence);
        prepare.put("action", action);
        Object ticket = reverse(l.binding, prepare);
        if (System.nanoTime() - deadline >= 0) {
            Failure e = error("desktop-command-expired", "Desktop command preparation timed out");
            e.execution = "not_started";
            throw e;
        }
        if (!(ticket instanceof Map<?, ?> t)
                || !commandId.equals(t.get("commandId"))
                || !Long.valueOf(sequence).equals(t.get("sequence"))
                || !Long.valueOf(10000).equals(t.get("expiresInMs"))) {
            throw error("desktop-execution-failed", "Invalid command ticket");
        }
        validate(l.binding);
        if (!activeSession(agent, sessionId)) {
            throw error("desktop-not-active", "Desktop session ended");
        }
        var execute = l.binding.params("execute");
        execute.put("sessionId", sessionId);
        execute.put("commandId", commandId);
        execute.put("sequence", sequence);
        execute.put("deadlineId", string(ticket, "deadlineId"));
        if (System.nanoTime() - deadline >= 0) {
            throw error("desktop-command-expired", "Desktop action budget expired before execution");
        }
        Object result;
        Failure failure = null;
        try {
            Object response = reverse(l.binding, execute);
            if (System.nanoTime() - deadline >= 0
                    || !(response instanceof Map<?, ?> r)
                    || !commandId.equals(r.get("commandId"))
                    || !Long.valueOf(sequence).equals(r.get("sequence"))) {
                failure = error("desktop-outcome-unknown", "Desktop execution could not be confirmed; do not retry");
                failure.execution = "unknown";
                result = null;
            } else {
                result = r.get("result");
                validateResult(result, action, l.binding.workspaceId);
            }
        } catch (Failure e) {
            failure = e;
            result = null;
        }
        if (failure != null) {
            boolean knownMismatch = Desktop.TARGET_MISMATCH.equals(failure.code) && !"unknown".equals(failure.execution);
            if ("desktop-outcome-unknown".equals(failure.code)
                    || "unknown".equals(failure.execution)
                    || "partial".equals(failure.execution) && !knownMismatch) {
                remove(agent);
                Live ended = l;
                Thread.ofVirtual().start(() -> {
                    try {
                        finishEnd(ended, "outcome_unknown", true);
                    } catch (RuntimeException ignored) {
                        // Best effort.
                    }
                    flushOutbox();
                });
            }
            throw failure;
        }
        try {
            validate(l.binding);
        } catch (Failure e) {
            e.execution = "unknown";
            throw e;
        }
        if (!activeSession(agent, sessionId)) {
            Failure e = error("desktop-not-active", "Desktop session ended before result delivery");
            e.execution = "unknown";
            throw e;
        }
        if (result instanceof Map<?, ?> resMap) {
            if ("listDisplay".equals(action.get("kind"))) {
                String singleLayout = resMap.get("displays") instanceof List<?> dl && dl.size() == 1 && resMap.get("layoutId") instanceof String lid
                        ? lid
                        : null;
                synchronized (live) {
                    if (singleLayout != null) {
                        singleDisplayLayout.put(agent, singleLayout);
                    } else {
                        singleDisplayLayout.remove(agent);
                    }
                }
            } else if ("screenshot".equals(action.get("kind")) && !action.containsKey("displayId") && resMap.get("layoutId") instanceof String lid) {
                synchronized (live) {
                    singleDisplayLayout.put(agent, lid);
                }
            }
            Object shotObj = isBatch
                    ? resMap.get("screenshot")
                    : ("screenshot".equals(action.get("kind")) ? resMap : null);
            if (shotObj instanceof Map<?, ?> shotMap
                    && shotMap.get("displays") instanceof List<?> dl
                    && !dl.isEmpty()
                    && dl.getFirst() instanceof Map<?, ?> d0
                    && d0.get("frameId") instanceof String fid
                    && !fid.isEmpty()) {
                synchronized (live) {
                    lastObservedFrame.put(agent, fid);
                }
            }
        }
        return result;
    }

    private void outcome(Live l, String request, String outcome,
                         Failure failure, String reason) {
        Map<String, Object> state = outcome.equals("granted") ? l.state() : inactive();
        String message = outcome.equals("granted")
                ? RELEASE_HINT
                : outcome.equals("failed") && failure != null
                        ? "Desktop permission failed; control is not active. Request " + request + ": " + failure.text()
                        : "Desktop permission " + outcome + "; control is not active.";
        var payload = new LinkedHashMap<String, Object>();
        payload.put("type", "desktop_control");
        payload.put("requestId", request);
        payload.put("outcome", outcome);
        payload.put("state", state);
        payload.put("message", message);
        if (reason != null) {
            annotate(payload, reason);
        }
        if (!l.pending()) {
            payload.put("sessionId", l.sessionId);
        }
        if (failure != null) {
            payload.put("error", failure.json());
        }
        if (resolveRequest(request, l.binding.workspaceId, l.binding.agentId, outcome, payload)) {
            var event = new LinkedHashMap<String, Object>();
            event.put("workspaceId", l.binding.workspaceId);
            event.put("agentId", l.binding.agentId);
            event.put("requestId", request);
            event.put("outcome", outcome);
            event.put("state", state);
            if (failure != null) {
                event.put("error", failure.json());
            }
            List<Binding> cohort;
            synchronized (live) {
                candidates.remove(request);
                cohort = originalCandidates.remove(request);
            }
            if (cohort == null) {
                cohort = List.of(l.binding);
            }
            for (Binding b : cohort) {
                event(b, "desktop:permission-resolved", event);
            }
        }
    }

    private Map<String, Object> end(String agent, String reason, boolean wake) {
        Live l = get(agent);
        if (l == null) {
            return endResult(false, false);
        }
        return endLive(l, reason, wake);
    }

    private static Map<String, Object> endResult(boolean ended, boolean withdrawn) {
        var m = new LinkedHashMap<String, Object>();
        m.put("ended", ended);
        m.put("withdrawn", withdrawn);
        return m;
    }

    private Map<String, Object> endLive(Live l, String reason, boolean wake) {
        synchronized (live) {
            Live current = live.get(l.binding.agentId);
            if (current == null || !current.key().equals(l.key())) {
                return endResult(false, false);
            }
            live.remove(l.binding.agentId);
            clearFrameCacheLocked(l.binding.agentId);
        }
        if (!l.pending()) {
            assignmentChanged(l.binding.workspaceId);
        }
        return finishEnd(l, reason, wake);
    }

    private Map<String, Object> finishEnd(Live l, String reason, boolean wake) {
        if (l.pending()) {
            String outcome = reason.equals("agent_end")
                    ? "withdrawn"
                    : reason.equals("expired") ? "expired" : "invalidated";
            outcome(l, l.requestId, outcome, null, reason);
            return endResult(false, true);
        }
        Map<String, Object> payload = null;
        if (wake) {
            payload = new LinkedHashMap<>();
            payload.put("type", "desktop_control");
            payload.put("sessionId", l.sessionId);
            payload.put("outcome", "revoked");
            payload.put("state", inactive());
            payload.put("message", "Desktop control ended; control is not active. Do not automatically restart.");
            annotate(payload, reason);
            var record = terminal(l.sessionId);
            if (record != null && record.get("requestId") instanceof String request) {
                payload.put("requestId", request);
            }
        }
        recordEnd(l.sessionId, reason, null, payload);
        event(l.binding, "desktop:session-changed", sessionEvent(l.binding, l.sessionId, "ended", reason));
        var params = l.binding.params("endControl");
        params.put("sessionId", l.sessionId);
        Object result = reverse(l.binding, params);
        if (!(result instanceof Map<?, ?> r) || !l.sessionId.equals(r.get("sessionId")) || !(r.get("ended") instanceof Boolean)) {
            throw error("desktop-execution-failed", "Desktop teardown was not confirmed");
        }
        return endResult(true, false);
    }

    // ---- client operations ----

    /**
     * Registers {@code desktop.getState / setPermission / respondPermission /
     * revoke / pushFrame}.
     */
    public void register(Router router) {
        for (String m : List.of("getState", "setPermission", "respondPermission", "revoke", "pushFrame")) {
            router.register("desktop." + m, (p, c) -> clientCall(m, p, c));
        }
    }

    private Object clientCall(String method, Params p, Connection c) {
        DesktopConn conn = c == null ? null : clients.desktopConnection(c);
        if (conn == null) {
            throw RpcException.forbidden("Desktop client.hello is required");
        }
        try {
            return clientOp(method, p.raw(), conn);
        } catch (Failure e) {
            throw new RpcException(e.numericCode(), e.detail, e.json());
        }
    }

    private Object clientOp(String method, Map<String, Object> args, DesktopConn conn) {
        String principal = store.primaryPrincipalId();
        if (!principal.equals(conn.principalId())) {
            throw error("forbidden", "Desktop caller mismatch");
        }
        String workspace = string(args, "workspaceId");
        List<String> allowed = switch (method) {
            case "getState" -> List.of("workspaceId", "agentId");
            case "setPermission" -> List.of("workspaceId", "agentId", "computerId", "allowed");
            case "respondPermission" -> List.of("workspaceId", "requestId", "decision");
            case "revoke" -> List.of("workspaceId", "sessionId", "reason", "stopReport");
            case "pushFrame" -> List.of("workspaceId", "sessionId", "frame");
            default -> throw error("invalid-params", "Unknown desktop control method");
        };
        if (!allowed.containsAll(args.keySet())) {
            throw error("invalid-params", "Unknown desktop argument");
        }
        if (method.equals("revoke")) {
            return revoke(workspace, args, conn);
        }
        if (method.equals("pushFrame")) {
            return pushFrame(workspace, args, conn);
        }
        Target target = driving(workspace);
        boolean unassigned = target.kind().equals("Default");
        Target candidateTarget = unassigned ? Target.client(conn.clientId()) : target;
        DesktopConn selected = clients.desktopResolve(candidateTarget, principal);
        if (!selected.equals(conn)) {
            throw error(method.equals("respondPermission") ? "desktop-stale-request" : "forbidden", "Only the selected primary can grant desktop control");
        }
        if (method.equals("respondPermission")) {
            return respond(workspace, args, conn, principal);
        }
        String agent = string(args, "agentId");
        String[] o = owner(workspace, agent);
        if (!o[0].equals(principal)) {
            throw error("forbidden", "Only the owning principal can grant consent");
        }
        Binding binding = prepareConnection(workspace, agent, session(agent).name, conn);
        if (!binding.conn.equals(conn)) {
            throw error("forbidden", "Primary connection changed during preparation");
        }
        ReentrantLock g = gate(agent);
        g.lock();
        try {
            if (method.equals("setPermission")) {
                if (!string(args, "computerId").equals(binding.computerId)) {
                    throw error("desktop-stale-request", "Permission menu refers to another computer");
                }
                if (!(args.get("allowed") instanceof Boolean allow)) {
                    throw error("invalid-params", "allowed must be a boolean");
                }
                setPermission(principal, workspace, agent, binding.computerId, allow);
            }
            boolean isAllowed = permission(principal, workspace, agent, binding.computerId);
            var permission = new LinkedHashMap<String, Object>();
            permission.put("computerId", binding.computerId);
            permission.put("computerName", binding.computerName);
            permission.put("allowed", isAllowed);
            if (method.equals("setPermission")) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", workspace);
                data.put("agentId", agent);
                data.put("permission", permission);
                event(binding, "desktop:permission-changed", data);
                return Map.of("permission", permission);
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("state", currentState(agent));
            result.put("permission", permission);
            Live l = get(agent);
            if (l != null && l.pending()) {
                for (Binding cand : candidates(l.requestId)) {
                    if (cand.conn.equals(conn)) {
                        l.binding = cand;
                        result.put("pending", l.pendingJson());
                        break;
                    }
                }
            }
            return result;
        } finally {
            g.unlock();
        }
    }

    private Object respond(String workspace, Map<String, Object> args, DesktopConn conn,
                           String principal) {
        String request = string(args, "requestId");
        String decision = string(args, "decision");
        if (!List.of("allow_once", "allow_future", "deny").contains(decision)) {
            throw error("invalid-params", "Unknown desktop permission decision");
        }
        Live found = null;
        synchronized (live) {
            for (Live l : live.values()) {
                if (l.binding.workspaceId.equals(workspace) && l.pending() && l.requestId.equals(request)) {
                    found = l.copy();
                }
            }
        }
        if (found == null) {
            throw error("desktop-stale-request", "Desktop request is no longer pending");
        }
        String agent = found.binding.agentId;
        ReentrantLock g = gate(agent);
        g.lock();
        try {
            Live l = get(agent);
            if (l == null) {
                throw error("desktop-stale-request", "Desktop request was withdrawn");
            }
            validateLive(l);
            Binding binding = null;
            for (Binding cand : candidates(request)) {
                if (cand.conn.equals(conn)) {
                    binding = cand;
                }
            }
            if (binding == null) {
                throw error("desktop-stale-request", "Desktop request belongs to another connection or was dismissed");
            }
            validate(binding);
            if (!agents.desktopFeature(session(agent))) {
                throw error("forbidden", "Desktop method is disabled in settings (agentFeatures.desktopControl = false)");
            }
            l.binding = binding;
            String claimGeneration = l.claimGeneration;
            boolean claimsPrimary = claimGeneration != null;
            if (!commitDecision(l, request, decision)) {
                return accepted(request);
            }
            if (!decision.equals("deny") && claimsPrimary) {
                try {
                    validate(l.binding);
                    if (!claimGeneration.equals(generation(workspace)) || !driving(workspace)
                            .kind()
                            .equals("Default")
                            || !claimPrimary(request, l.binding.json(), claimGeneration, decision.equals("allow_future"))) {
                        throw error("desktop-stale-request", "Workspace primary was assigned before this approval");
                    }
                } catch (Failure e) {
                    cancelDecision(agent, request);
                    throw e;
                }
                assignmentChanged(workspace);
                var changes = new LinkedHashMap<String, Object>();
                changes.put("browserClientId", conn.clientId());
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", workspace);
                data.put("changes", changes);
                events.publish("workspace:updated", workspace, data);
            }
            Live decided = l;
            Thread.ofVirtual().start(() -> {
                g.lock();
                try {
                    Live current = get(agent);
                    if (!decision.equals("deny")
                            && (current == null || !current.pending() || !current.requestId.equals(request))) {
                        return;
                    }
                    try {
                        if (decision.equals("deny")) {
                            outcome(decided, request, "denied", null, null);
                        } else {
                            if (decision.equals("allow_future") && !claimsPrimary) {
                                setPermission(principal, workspace, agent, decided.binding.computerId, true);
                            }
                            activate(decided.binding, request);
                        }
                    } catch (Failure e) {
                        if (!decision.equals("deny")) {
                            remove(agent);
                        }
                        try {
                            outcome(decided, request, "failed", e, null);
                        } catch (RuntimeException ignored) {
                            // Best effort.
                        }
                    } catch (RuntimeException e) {
                        if (!decision.equals("deny")) {
                            remove(agent);
                        }
                    }
                } finally {
                    g.unlock();
                }
                flushOutbox();
            });
            return accepted(request);
        } finally {
            g.unlock();
        }
    }

    private static Map<String, Object> accepted(String request) {
        var m = new LinkedHashMap<String, Object>();
        m.put("accepted", true);
        m.put("requestId", request);
        return m;
    }

    /** {@code commit_decision}: false is a nonterminal candidate denial. */
    private boolean commitDecision(Live l, String request, String decision) {
        Failure stale = error("desktop-stale-request", "Desktop request is stale or already answered");
        synchronized (live) {
            Live current = live.get(l.binding.agentId);
            if (current == null
                    || !current.pending()
                    || !current.requestId.equals(request)
                    || current.accepted
                    || current.expired()
                    || current.claimGeneration != null && !current.claimGeneration.equals(generations.computeIfAbsent(l.binding.workspaceId, k -> id()))) {
                throw stale;
            }
            var cohort = candidates.get(request);
            if (cohort == null || cohort.stream().noneMatch(c -> c.conn.equals(l.binding.conn))) {
                throw stale;
            }
            if (decision.equals("deny") && cohort.size() > 1) {
                cohort.removeIf(c -> c.conn.equals(l.binding.conn));
                current.binding = cohort.getFirst().copy();
                return false;
            }
            current.binding = l.binding.copy();
            current.accepted = true;
            if (decision.equals("deny")) {
                live.remove(l.binding.agentId);
            }
            return true;
        }
    }

    private void cancelDecision(String agent, String request) {
        synchronized (live) {
            Live current = live.get(agent);
            if (current != null && current.pending() && current.requestId.equals(request)) {
                current.accepted = false;
            }
        }
    }

    private Object revoke(String workspace, Map<String, Object> args, DesktopConn conn) {
        String session = string(args, "sessionId");
        String reason = string(args, "reason");
        if (!List.of("user_stop", "screen_locked", "os_permission_lost",
                "lease_expired", "executor_failed", "unsupported_environment")
                .contains(reason)) {
            throw error("invalid-params", "Unknown desktop revocation reason");
        }
        Map<String, Object> record = terminal(session);
        if (record == null) {
            throw error("not-found", "Desktop session not found");
        }
        Binding binding = Binding.of(record);
        if (binding == null) {
            throw error("desktop-execution-failed", "Invalid terminal desktop record");
        }
        if (!binding.workspaceId.equals(workspace)) {
            throw error("not-found", "Desktop session not found");
        }
        if (!binding.conn.principalId().equals(conn.principalId())) {
            throw error("forbidden", "Desktop session belongs to another principal");
        }
        String report = null;
        if (reason.equals("user_stop")) {
            Object r = args.get("stopReport");
            if (!(r instanceof Map<?, ?> rm)
                    || rm.size() != 4
                    || !string(r, "computerId").equals(binding.computerId)
                    || !string(r, "connectionEpoch").equals(binding.conn.epoch())
                    || !hash(string(r, "stopReportToken")).equals(string(record, "tokenHash"))) {
                throw error("forbidden", "Invalid desktop Stop credential");
            }
            report = string(r, "reportId");
            if (!isUuid(report)) {
                throw error("invalid-params", "Stop report ID must be a UUID");
            }
        } else {
            if (args.containsKey("stopReport")) {
                throw error("invalid-params", "Only user Stop carries a report credential");
            }
            if (!binding.conn.equals(conn)) {
                throw error("forbidden", "Revocation requires the bound executor connection");
            }
        }
        boolean active;
        synchronized (live) {
            revoked.add(session);
            Live l = live.get(binding.agentId);
            active = l != null && !l.pending() && l.sessionId.equals(session);
            if (active) {
                live.remove(binding.agentId);
                clearFrameCacheLocked(binding.agentId);
            }
        }
        Live now = get(binding.agentId);
        boolean successor = now != null && !now.pending() && !now.sessionId.equals(session);
        String message = report != null
                ? successor ? STOP_HINT + " Stopped session " + session + "; the newer explicit session is unchanged." : STOP_HINT
                : "Desktop control ended; control is not active. Do not automatically restart.";
        var payload = new LinkedHashMap<String, Object>();
        payload.put("type", "desktop_control");
        payload.put("sessionId", session);
        payload.put("outcome", "revoked");
        payload.put("state", inactive());
        payload.put("message", message);
        annotate(payload, reason);
        if (record.get("requestId") instanceof String request) {
            payload.put("requestId", request);
        }
        if (report != null) {
            payload.put("reportId", report);
        }
        boolean changedRecord = recordEnd(session, reason, report, payload);
        if (changedRecord) {
            if (record.get("requestId") instanceof String request) {
                Live pending = get(binding.agentId);
                if (pending != null && pending.pending() && pending.requestId.equals(request)) {
                    remove(binding.agentId);
                    var data = new LinkedHashMap<String, Object>();
                    data.put("workspaceId", workspace);
                    data.put("agentId", binding.agentId);
                    data.put("requestId", request);
                    data.put("outcome", "invalidated");
                    data.put("state", inactive());
                    event(pending.binding, "desktop:permission-resolved", data);
                }
            }
            var data = sessionEvent(binding, session, "ended", reason);
            if (report != null) {
                data.put("reportId", report);
            }
            event(binding, "desktop:session-changed", data);
        }
        if (active) {
            assignmentChanged(binding.workspaceId);
        }
        flushOutbox();
        var out = new LinkedHashMap<String, Object>();
        out.put("revoked", active && changedRecord);
        out.put("reported", report != null && changedRecord);
        return out;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> pushFrame(String workspace, Map<String, Object> args, DesktopConn conn) {
        String session = string(args, "sessionId");
        if (!(args.get("frame") instanceof Map<?, ?> rawFrame)) {
            throw error("invalid-params", "Invalid desktop frame");
        }
        var frameObj = new LinkedHashMap<String, Object>();
        rawFrame.forEach((k, v) -> frameObj.put(String.valueOf(k), v));
        Object seqObj = frameObj.remove("afterSequence");
        if (!(seqObj instanceof Long afterSequence) || afterSequence < 0) {
            throw error("invalid-params", "Missing afterSequence");
        }
        Live observed = null;
        synchronized (live) {
            for (Live l : live.values()) {
                if (workspace.equals(l.binding.workspaceId) && !l.pending() && session.equals(l.sessionId)) {
                    observed = l.copy();
                    break;
                }
            }
        }
        if (observed == null || !observed.binding.conn.equals(conn) || !observed.binding.frameStream) {
            return Map.of("accepted", false);
        }
        try {
            validate(observed.binding);
        } catch (Failure e) {
            return Map.of("accepted", false);
        }
        if (Json.write(frameObj).getBytes(StandardCharsets.UTF_8).length > MAX_PUSHED_FRAME_JSON_BYTES) {
            throw error("invalid-params", "Desktop frame exceeds size limit");
        }
        if (!(frameObj.get("displays") instanceof List<?> displays) || displays.isEmpty() || !(displays.getFirst() instanceof Map<?, ?> firstDisplay)) {
            throw error("invalid-params", "Invalid desktop frame");
        }
        if (Boolean.TRUE.equals(firstDisplay.get("unchanged")) || firstDisplay.containsKey("cropOffset") || !"image/jpeg".equals(firstDisplay.get("mimeType"))) {
            throw error("invalid-params", "Streamed desktop frames must be full uncropped JPEG images");
        }
        if (!(firstDisplay.get("data") instanceof String dataStr)) {
            throw error("invalid-params", "Desktop frame missing image data");
        }
        if (dataStr.isEmpty() || dataStr.length() > MAX_PUSHED_FRAME_DATA_BYTES) {
            throw error("invalid-params", "Desktop frame image exceeds 512 KiB limit");
        }
        var dummyAction = new LinkedHashMap<String, Object>();
        dummyAction.put("kind", "screenshot");
        dummyAction.put("inline", true);
        dummyAction.put("saveAsset", false);
        try {
            validateResult(frameObj, dummyAction, workspace);
        } catch (Failure e) {
            throw error("invalid-params", "Invalid desktop frame");
        }
        String layoutId = frameObj.get("layoutId") instanceof String s ? s : "";
        String displayId = firstDisplay.get("displayId") instanceof String s ? s : "";
        String frameId = firstDisplay.get("frameId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        var cached = new CachedStreamFrame(session, afterSequence, layoutId, displayId, frameId,
                System.nanoTime(), frameObj);
        boolean accepted;
        synchronized (live) {
            Live current = live.get(observed.binding.agentId);
            accepted = !revoked.contains(session)
                       && current != null
                       && !current.pending()
                       && session.equals(current.sessionId)
                       && current.binding.conn.equals(observed.binding.conn);
            if (accepted) {
                frameCache.put(observed.binding.agentId, cached);
            }
        }
        return Map.of("accepted", accepted);
    }

    /** {@code uuid::Uuid::parse_str}: hyphenated, simple, braced or urn forms. */
    private static boolean isUuid(String s) {
        String t = s;
        if (t.startsWith("urn:uuid:")) {
            t = t.substring(9);
        } else if (t.startsWith("{") && t.endsWith("}")) {
            t = t.substring(1, t.length() - 1);
        }
        return t.matches("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}") || t.matches("[0-9a-fA-F]{32}");
    }

    private void event(Binding b, String type, Map<String, Object> data) {
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("desktopPrincipalId", b.conn.principalId());
        metadata.put("desktopConnectionEpoch", type.equals("desktop:session-changed") ? null : b.conn.epoch());
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "system");
        events.publishWithMetadata(type, b.workspaceId, actor, metadata, data);
    }

    /**
     * {@code event_visible}: a desktop event reaches the principal's (bound)
     * connection only.
     */
    private boolean visible(Connection c, Map<String, Object> event) {
        if (c == null) {
            return false;
        }
        if (!(event.get("metadata") instanceof Map<?, ?> md) || !Objects.equals(md.get("desktopPrincipalId"), store.primaryPrincipalId())) {
            return false;
        }
        if (!(md.get("desktopConnectionEpoch") instanceof String epoch)) {
            return true;
        }
        DesktopConn conn = clients.desktopConnection(c);
        return conn != null && conn.epoch().equals(epoch);
    }

    // ---- the watcher, outbox and lifecycle hooks ----

    private void watch(String agent) {
        String token = id();
        watchers.put(agent, token);
        Thread.ofVirtual()
                .name("desktop-watch")
                .start(() -> {
                    while (token.equals(watchers.get(agent))) {
                        await(5000, changeCount());
                        flushOutbox();
                        Live l = get(agent);
                        if (l == null) {
                            break;
                        }
                        try {
                            validateLive(l);
                        } catch (Failure e) {
                            try {
                                endLive(l, invalidReason(l.binding), true);
                            } catch (RuntimeException ignored) {
                                // Best effort.
                            }
                            continue;
                        } catch (RuntimeException e) {
                            continue;
                        }
                        if (l.pending() && l.expired()) {
                            ReentrantLock g = gate(agent);
                            g.lock();
                            try {
                                Live current = get(agent);
                                if (current != null && current.pending() && current.requestId.equals(l.requestId)) {
                                    remove(agent);
                                    try {
                                        outcome(l, l.requestId, "expired", null, "expired");
                                    } catch (RuntimeException ignored) {
                                        // Best effort.
                                    }
                                }
                            } finally {
                                g.unlock();
                            }
                        } else if (!l.pending()) {
                            var params = l.binding.params("renew");
                            params.put("sessionId", l.sessionId);
                            params.put("leaseMs", 15000L);
                            boolean renewed;
                            try {
                                Object r = reverse(l.binding, params);
                                renewed = r instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("renewed")) && l.sessionId.equals(m.get("sessionId"));
                            } catch (Failure e) {
                                renewed = false;
                            }
                            if (!renewed) {
                                try {
                                    endLive(l, "disconnected", true);
                                } catch (RuntimeException ignored) {
                                    // Best effort.
                                }
                            }
                        }
                    }
                    flushOutbox();
                });
    }

    private String invalidReason(Binding b) {
        var rows = store.tx(db -> store.rows(db, "SELECT owner_principal_id FROM workspace WHERE id = ?", b.workspaceId));
        if (!rows.isEmpty() && !Objects.equals(rows.getFirst().get("owner_principal_id"),
                b.conn.principalId())) {
            return "owner_changed";
        }
        if (workspaceClosed(b.workspaceId)) {
            return "agent_terminated";
        }
        Session s = agents.load(b.agentId);
        if (s != null && terminated(s)) {
            return "agent_terminated";
        }
        try {
            connection(b.workspaceId, b.conn.principalId());
        } catch (Failure e) {
            if (e.code.equals("desktop-offline")) {
                return "disconnected";
            }
        } catch (RuntimeException ignored) {
            // Fall through.
        }
        return "primary_changed";
    }

    /** {@code desktop_current_state}: expire or invalidate before reporting. */
    Map<String, Object> currentState(String agent) {
        Live l = get(agent);
        if (l != null) {
            try {
                if (l.pending() && l.expired()) {
                    endLive(l, "expired", true);
                } else {
                    try {
                        validateLive(l);
                    } catch (Failure e) {
                        endLive(l, invalidReason(l.binding), true);
                    }
                }
            } catch (RuntimeException ignored) {
                // The state below is still authoritative.
            }
        }
        return state(agent);
    }

    /** {@code desktop_terminate_agent}. */
    void terminateAgent(String agent) {
        try {
            end(agent, "agent_terminated", false);
        } catch (RuntimeException ignored) {
            // Teardown is best effort.
        }
    }

    /** {@code desktop_terminate_workspace}. */
    public void terminateWorkspace(String workspace) {
        List<String> agentsOf;
        synchronized (live) {
            agentsOf = live.values()
                           .stream()
                           .filter(l -> l.binding.workspaceId.equals(workspace))
                           .map(l -> l.binding.agentId)
                           .toList();
        }
        agentsOf.forEach(this::terminateAgent);
    }

    /** {@code delete_desktop_scope}: a deleted workspace or agent takes its rows. */
    public void forget(String workspace, String agent) {
        store.tx(db -> store.exec(db, "DELETE FROM settings WHERE key GLOB 'desktop.v1/*' AND json_extract(value,'$.workspaceId') = ? AND (? IS NULL OR json_extract(value,'$.agentId') = ?)",
                workspace, agent, agent));
    }

    /**
     * {@code desktop_recover}: restart reconciliation, then a five-second
     * outbox loop.
     */
    public void recover() {
        invalidateRestart();
        flushOutbox();
        Thread.ofVirtual()
                .name("desktop-outbox")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(5000);
                        } catch (InterruptedException e) {
                            return;
                        }
                        flushOutbox();
                    }
                });
    }

    /** {@code desktop_refresh_wake}: a queued wake re-read at dequeue time. */
    String refreshWake(String agent, Map<String, Object> payload, String content) {
        if (payload == null || !"desktop_control".equals(payload.get("type")) || !(payload.get("sessionId") instanceof String session)) {
            return content;
        }
        if ("granted".equals(payload.get("outcome")) && !activeSession(agent, session)) {
            payload.put("outcome", "invalidated");
            payload.put("state", inactive());
            payload.put("message", "Desktop control is no longer active. Do not automatically restart.");
        }
        var record = terminal(session);
        if (record != null) {
            if (("invalidated".equals(payload.get("outcome")) || "revoked".equals(payload.get("outcome"))) && record.get("reason") instanceof String r) {
                annotate(payload, r);
            }
            if ("user_stop".equals(record.get("reason"))) {
                payload.put("reason", "user_stop");
                payload.put("outcome", "revoked");
                payload.put("state", inactive());
                payload.put("reportId", record.get("reportId"));
                Live now = get(agent);
                boolean successor = now != null && !now.pending() && !now.sessionId.equals(session);
                payload.put("message", successor ? STOP_HINT + " Stopped session " + session + "; the newer explicit session is unchanged." : STOP_HINT);
            }
        }
        return payload.get("message") instanceof String m ? m : "Desktop control is not active.";
    }

    void flushOutbox() {
        if (agents == null || !outboxGate.tryLock()) {
            return;
        }
        try {
            for (var row : store.tx(db -> store.rows(db, "SELECT key, value FROM settings WHERE key GLOB 'desktop.v1/outbox/*' " + "AND json_extract(value,'$.delivered') = 0 ORDER BY rowid LIMIT 64"))) {
                String key = (String) row.get("key");
                @SuppressWarnings("unchecked")
                var record = (Map<String, Object>) Json.parse((String) row.get("value"));
                String workspace = (String) record.get("workspaceId");
                String agent = (String) record.get("agentId");
                @SuppressWarnings("unchecked")
                var payload = (Map<String, Object>) record.get("payload");
                if (workspace == null || agent == null || payload == null) {
                    continue;
                }
                if (wakeExists(agent, key)) {
                    delivered(key);
                    continue;
                }
                if ("granted".equals(payload.get("outcome")) && !(payload.get("sessionId") instanceof String sid && activeSession(agent, sid))) {
                    payload.put("outcome", "invalidated");
                    payload.put("state", inactive());
                    payload.put("message", "Desktop control is no longer active. Do not automatically restart.");
                    if (payload.get("sessionId") instanceof String sid) {
                        var t = terminal(sid);
                        if (t != null && t.get("reason") instanceof String r) {
                            annotate(payload, r);
                        }
                    }
                }
                String message = payload.get("message") instanceof String m ? m : "Desktop control is not active.";
                payload.put("desktopWakeId", key);
                Session s = agents.load(agent);
                if (s == null) {
                    continue;
                }
                try {
                    if (terminated(s)) {
                        agents.appendSystemMessage(agent, message, payload);
                    } else {
                        agents.deliverWake(workspace, agent, message, payload, null);
                    }
                    delivered(key);
                } catch (RuntimeException ignored) {
                    // Retried on the next pass.
                }
            }
        } catch (RuntimeException ignored) {
            // The next pass retries.
        } finally {
            outboxGate.unlock();
        }
    }

    private static void annotate(Map<String, Object> payload, String reason) {
        if (!REASONS.contains(reason)) {
            return;
        }
        payload.put("reason", reason);
        if (!reason.equals("user_stop")) {
            String suffix = " Reason: " + reason + ".";
            String message = payload.get("message") instanceof String m ? m : "Desktop control is not active.";
            if (!message.endsWith(suffix)) {
                payload.put("message", message + suffix);
            }
        }
    }

    // ---- result validation ----

    private static Failure invalidResult() {
        Failure e = error("desktop-execution-failed", "Invalid native desktop result");
        e.execution = "unknown";
        return e;
    }

    private static boolean nonEmpty(Object m, String key) {
        return m instanceof Map<?, ?> map && map.get(key) instanceof String s && !s.isEmpty();
    }

    private static Long integer(Object v) {
        return v instanceof Long l ? l : null;
    }

    /** {@code validate_result}. */
    static void validateResult(Object result, Map<String, Object> action, String workspace) {
        boolean screenshot = "screenshot".equals(action.get("kind"));
        boolean enumerate = "listDisplay".equals(action.get("kind"));
        if (!screenshot && !enumerate) {
            if (!(result instanceof Map<?, ?> m) || m.size() != 1 || !Boolean.TRUE.equals(m.get("ok"))) {
                throw invalidResult();
            }
            return;
        }
        if (!(result instanceof Map<?, ?> r)) {
            throw invalidResult();
        }
        int expected = screenshot ? 3
                + (r.containsKey("windows") ? 1 : 0)
                + (r.containsKey("frontmost") ? 1 : 0)
                : 2;
        if (r.size() != expected
                || r.containsKey("frontmost") && !r.containsKey("windows")
                || !nonEmpty(r, "layoutId")) {
            throw invalidResult();
        }
        if (screenshot) {
            if (!(r.get("capturedAt") instanceof String at) || !utcRfc3339(at)) {
                throw invalidResult();
            }
        }
        if (!(r.get("displays") instanceof List<?> displays)) {
            throw invalidResult();
        }
        if (screenshot
                && (displays.size() != 1
                        || action.containsKey("layoutId") && !action.get("layoutId").equals(r.get("layoutId"))
                        || action.containsKey("displayId") && !(displays.getFirst() instanceof Map<?, ?> d0 && action.get("displayId").equals(d0.get("displayId"))))) {
            throw invalidResult();
        }
        var ids = new HashSet<Object>();
        var allowedDisplay = screenshot ? Set.of(
                "displayId",
                "width",
                "height",
                "originX",
                "originY",
                "scaleFactor",
                "mimeType",
                "assetId",
                "url",
                "data",
                "imageWidth",
                "imageHeight",
                "cropOffset",
                "cropWidth",
                "cropHeight",
                "frameId",
                "unchanged",
                "diffOf",
                "changedRect",
                "changedRatio",
                "diffFallback")
                : Set.of("displayId", "width", "height", "originX", "originY", "scaleFactor");
        for (Object d : displays) {
            if (!(d instanceof Map<?, ?> m)
                    || !allowedDisplay.containsAll(m.keySet())
                    || !nonEmpty(m, "displayId")
                    || !ids.add(m.get("displayId"))) {
                throw invalidResult();
            }
            for (String k : List.of("width", "height")) {
                Long n = integer(m.get(k));
                if (n == null || n <= 0) {
                    throw invalidResult();
                }
            }
            for (String k : List.of("originX", "originY")) {
                if (integer(m.get(k)) == null) {
                    throw invalidResult();
                }
            }
            if (!(m.get("scaleFactor") instanceof Number sf) || !Double.isFinite(sf.doubleValue()) || sf.doubleValue() <= 0) {
                throw invalidResult();
            }
            if (screenshot) {
                boolean unchanged = false;
                if (m.containsKey("unchanged")) {
                    if (!(m.get("unchanged") instanceof Boolean u)) {
                        throw invalidResult();
                    }
                    unchanged = u;
                }
                if (m.containsKey("frameId") && !nonEmpty(m, "frameId")
                        || m.containsKey("diffOf") && !nonEmpty(m, "diffOf")) {
                    throw invalidResult();
                }
                if (m.containsKey("changedRatio") && !(m.get("changedRatio") instanceof Number cr
                        && Double.isFinite(cr.doubleValue())
                        && cr.doubleValue() >= 0.0
                        && cr.doubleValue() <= 1.0)) {
                    throw invalidResult();
                }
                if (m.containsKey("diffFallback") && !("full".equals(m.get("diffFallback")) || "stale_base".equals(m.get("diffFallback")) || "area_threshold".equals(m.get("diffFallback")))) {
                    throw invalidResult();
                }
                boolean hasAsset = m.containsKey("assetId") || m.containsKey("url");
                boolean hasData = m.containsKey("data");
                if (unchanged) {
                    if (hasAsset || hasData || m.containsKey("mimeType")) {
                        throw invalidResult();
                    }
                } else {
                    if (!("image/png".equals(m.get("mimeType")) || "image/jpeg".equals(m.get("mimeType"))) || (!hasAsset && !hasData)) {
                        throw invalidResult();
                    }
                }
                if (m.containsKey("changedRect")) {
                    if (!(m.get("changedRect") instanceof Map<?, ?> rmap) || rmap.size() != 4) {
                        throw invalidResult();
                    }
                    Long dw = integer(m.get("width"));
                    Long dh = integer(m.get("height"));
                    Long rx = integer(rmap.get("x"));
                    Long ry = integer(rmap.get("y"));
                    Long rw = integer(rmap.get("width"));
                    Long rh = integer(rmap.get("height"));
                    if (dw == null
                            || dh == null
                            || rx == null
                            || ry == null
                            || rw == null
                            || rh == null
                            || rx < 0
                            || ry < 0
                            || rw <= 0
                            || rh <= 0
                            || saturatingAdd(rx, rw) > dw
                            || saturatingAdd(ry, rh) > dh) {
                        throw invalidResult();
                    }
                }
                if (hasAsset) {
                    if (!nonEmpty(m, "assetId") || !("workspace-asset://" + workspace + "/" + m.get("assetId")).equals(m.get("url"))) {
                        throw invalidResult();
                    }
                }
                if (hasData && !nonEmpty(m, "data")) {
                    throw invalidResult();
                }
            }
        }
        if (screenshot && r.containsKey("windows") && !validWindows(r, (Map<?, ?>) displays.getFirst())) {
            throw invalidResult();
        }
    }

    private static boolean utcRfc3339(String s) {
        try {
            var t = OffsetDateTime.parse(s);
            return t.getOffset().getTotalSeconds() == 0;
        } catch (DateTimeParseException e) {
            return false;
        }
    }

    /** {@code validate_windows}. */
    private static boolean validWindows(Map<?, ?> result,
            Map<?, ?> display) {
        BiPredicate<Map<?, ?>, String> optionalText = (v, k) -> !v.containsKey(k) || nonEmpty(v, k);
        Predicate<Map<?, ?>> pid = v ->
                integer(v.get("pid")) instanceof Long n && n > 0 && n <= 0xFFFF_FFFFL;
        Object frontmost = result.get("frontmost");
        if (frontmost != null) {
            if (!(frontmost instanceof Map<?, ?> app)
                    || !Set.of("appName", "bundleId", "pid", "windowId").containsAll(app.keySet())
                    || !nonEmpty(app, "appName")
                    || !optionalText.test(app, "bundleId")
                    || !optionalText.test(app, "windowId")
                    || !pid.test(app)) {
                return false;
            }
        }
        if (!(result.get("windows") instanceof List<?> windows)) {
            return false;
        }
        Long imageWidth = integer(display.get("width"));
        Long imageHeight = integer(display.get("height"));
        if (imageWidth == null || imageHeight == null) {
            return false;
        }
        var ids = new HashSet<Object>();
        Map<?, ?> focused = null;
        var allowed = Set.of("windowId", "appName", "bundleId", "pid", "title", "x",
                "y", "width", "height", "focused");
        for (Object w : windows) {
            if (!(w instanceof Map<?, ?> win)
                    || !allowed.containsAll(win.keySet())
                    || !nonEmpty(win, "windowId")
                    || !ids.add(win.get("windowId"))
                    || !nonEmpty(win, "appName")
                    || !optionalText.test(win, "bundleId")
                    || !optionalText.test(win, "title")
                    || !pid.test(win)) {
                return false;
            }
            Long x = integer(win.get("x"));
            Long y = integer(win.get("y"));
            Long width = integer(win.get("width"));
            Long height = integer(win.get("height"));
            if (x == null
                    || y == null
                    || width == null
                    || width <= 0
                    || height == null
                    || height <= 0) {
                return false;
            }
            if (x >= imageWidth
                    || y >= imageHeight
                    || saturatingAdd(x, width) <= 0
                    || saturatingAdd(y, height) <= 0) {
                return false;
            }
            Object f = win.get("focused");
            if (Boolean.TRUE.equals(f) && focused == null) {
                focused = win;
            } else if (!Boolean.FALSE.equals(f)) {
                return false;
            }
        }
        if (focused != null) {
            if (!(frontmost instanceof Map<?, ?> app)
                    || !app.containsKey("windowId")
                    || !Objects.equals(app.get("windowId"), focused.get("windowId"))
                    || !Objects.equals(app.get("pid"), focused.get("pid"))) {
                return false;
            }
        } else if (frontmost instanceof Map<?, ?> app && app.get("windowId") instanceof String wid && ids.contains(wid)) {
            return false;
        }
        return true;
    }

    private static long saturatingAdd(long a, long b) {
        long r = a + b;
        if (((a ^ r) & (b ^ r)) < 0) {
            return a > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
        return r;
    }

    // ---- durable state (desktop_repo.rs) ----

    private static String key(String kind, String id) {
        return "desktop.v1/" + kind + "/" + id;
    }

    private static String consentKey(String principal, String workspace, String agent,
            String computer) {
        return key("permission", Json.write(List.of(principal, workspace, agent, computer)));
    }

    /**
     * {@code insert}: only for a live agent of the workspace and a known
     * principal.
     */
    private void insert(java.sql.Connection db, String key, Map<String, Object> record) throws SQLException {
        Object principal = record.get("principalId");
        int n = store.exec(
                db,
                "INSERT INTO settings(key, value) SELECT ?, ? WHERE EXISTS(SELECT 1 FROM agent_session a JOIN workspace w ON w.id = a.workspace_id " + "WHERE a.id = ? AND w.id = ?) AND (? IS NULL OR EXISTS(SELECT 1 FROM principal WHERE id = ?))",
                key,
                Json.write(record),
                record.get("agentId"),
                record.get("workspaceId"),
                principal,
                principal);
        if (n == 0) {
            throw error("not-found", "not found: desktop target");
        }
    }

    private void outbox(java.sql.Connection db, String id, String workspace,
                        String agent, Map<String, Object> payload)
            throws SQLException {
        var record = new LinkedHashMap<String, Object>();
        record.put("workspaceId", workspace);
        record.put("agentId", agent);
        record.put("payload", payload);
        record.put("delivered", false);
        insert(db, key("outbox", id), record);
    }

    private boolean permission(String principal, String workspace, String agent,
            String computer) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM settings WHERE key = ?", consentKey(principal, workspace, agent, computer))).isEmpty();
    }

    private void setPermission(String principal, String workspace, String agent,
            String computer, boolean allowed) {
        String k = consentKey(principal, workspace, agent, computer);
        store.tx(db -> {
            store.exec(db, "DELETE FROM settings WHERE key = ?", k);
            if (allowed) {
                var record = new LinkedHashMap<String, Object>();
                record.put("principalId", principal);
                record.put("workspaceId", workspace);
                record.put("agentId", agent);
                record.put("computerId", computer);
                insert(db, k, record);
            }
            return null;
        });
    }

    private void insertRequest(String id, String workspace, String agent,
            Map<String, Object> binding) {
        var record = new LinkedHashMap<>(binding);
        record.put("workspaceId", workspace);
        record.put("agentId", agent);
        record.put("outcome", null);
        store.tx(db -> {
            insert(db, key("request", id), record);
            return null;
        });
    }

    private void insertTerminal(String id, String workspace, String agent,
            Map<String, Object> binding, String tokenHash) {
        var record = new LinkedHashMap<>(binding);
        record.put("workspaceId", workspace);
        record.put("agentId", agent);
        record.put("tokenHash", tokenHash);
        record.put("reason", null);
        record.put("reportId", null);
        store.tx(db -> {
            insert(db, key("terminal", id), record);
            return null;
        });
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> terminal(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT value FROM settings WHERE key = ? AND EXISTS(SELECT 1 FROM agent_session a JOIN workspace w " + "ON w.id = a.workspace_id WHERE a.id = json_extract(value,'$.agentId') AND w.id = json_extract(value,'$.workspaceId')) " + "AND EXISTS(SELECT 1 FROM principal WHERE id = json_extract(value,'$.principalId'))",
                key("terminal", id)));
        return rows.isEmpty() ? null : (Map<String, Object>) Json.parse((String) rows.getFirst().get("value"));
    }

    private boolean resolveRequest(String request, String workspace, String agent,
            String outcome, Map<String, Object> payload) {
        return store.tx(db -> {
            int n = store.exec(db, "UPDATE settings SET value = json_set(value,'$.outcome',?) WHERE key = ? AND json_extract(value,'$.outcome') IS NULL " + "AND json_extract(value,'$.workspaceId') = ? AND json_extract(value,'$.agentId') = ?",
                    outcome, key("request", request), workspace, agent);
            if (n == 1) {
                outbox(db, "request:" + request, workspace, agent, payload);
            }
            return n == 1;
        });
    }

    /**
     * {@code desktop_record_end}: the first terminal reason (a user Stop report
     * may follow).
     */
    @SuppressWarnings("unchecked")
    private boolean recordEnd(String session, String reason, String report,
            Map<String, Object> payload) {
        if (terminal(session) == null) {
            throw error("not-found", "not found: desktop session");
        }
        return store.tx(
                db -> {
                    String terminalKey = key("terminal", session);
                    var rows = store.rows(db, "SELECT value FROM settings WHERE key = ?", terminalKey);
                    if (rows.isEmpty()) {
                        throw error("not-found", "not found: desktop session");
                    }
                    var record = (Map<String, Object>) Json.parse((String) rows.getFirst().get("value"));
                    if (record.get("reportId") != null || report == null && record.get("reason") != null) {
                        return false;
                    }
                    if (report != null && !store.rows(db, "SELECT 1 FROM settings WHERE key GLOB 'desktop.v1/terminal/*' AND json_extract(value,'$.reportId') = ?", report).isEmpty()) {
                        throw error("desktop-execution-failed", "invalid params: Stop report ID already belongs to a different session");
                    }
                    store.exec(db, "UPDATE settings SET value = json_set(value,'$.reason',?,'$.reportId',?) WHERE key = ?", reason, report, terminalKey);
                    if (payload != null) {
                        if (record.get("requestId") instanceof String request) {
                            store.exec(db, "UPDATE settings SET value = json_set(value,'$.outcome','invalidated') WHERE key = ? AND json_extract(value,'$.outcome') IS NULL", key("request", request));
                            store.exec(db, "DELETE FROM settings WHERE key = ? AND json_extract(value,'$.delivered') = 0", key("outbox", "request:" + request));
                        }
                        store.exec(db, "DELETE FROM settings WHERE key GLOB 'desktop.v1/outbox/*' AND json_extract(value,'$.delivered') = 0 " + "AND json_extract(value,'$.payload.sessionId') = ?", session);
                        outbox(db, "session:" + session + ":" + reason, (String) record.get("workspaceId"),
                                (String) record.get("agentId"), payload);
                    }
                    return true;
                });
    }

    private void delivered(String key) {
        store.tx(db -> store.exec(db, "UPDATE settings SET value = json_set(value,'$.delivered',json('true')) WHERE key = ? AND key GLOB 'desktop.v1/outbox/*'", key));
    }

    private boolean wakeExists(String agent, String id) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM agent_message WHERE agent_id = ? AND json_extract(metadata,'$.desktopWakeId') = ? UNION ALL " + "SELECT 1 FROM agent_queue WHERE agent_id = ? AND json_extract(payload,'$.messageMetadata.desktopWakeId') = ?",
                agent, id, agent, id))
                     .isEmpty();
    }

    /**
     * {@code desktop_claim_primary}: claim an unassigned primary for a live
     * request, atomically.
     */
    private boolean claimPrimary(String request, Map<String, Object> binding, String generation,
            boolean remember) {
        String workspace = (String) binding.get("workspaceId");
        String agent = (String) binding.get("agentId");
        String principal = (String) binding.get("principalId");
        String client = (String) binding.get("clientId");
        String computer = (String) binding.get("computerId");
        return store.tx(db -> {
            int n = store.exec(
                    db,
                    "UPDATE workspace SET browser_client_id = ? WHERE id = ? AND owner_principal_id = ? AND browser_client_id IS NULL " + "AND NOT EXISTS(SELECT 1 FROM browser_tab WHERE workspace_id = ? AND closed_at IS NULL AND owner_agent_id IS NOT NULL) " + "AND EXISTS(SELECT 1 FROM settings WHERE key = ? AND json_extract(value,'$.outcome') IS NULL AND json_extract(value,'$.claimed') IS NULL " + "AND json_extract(value,'$.assignmentGeneration') = ? AND julianday(json_extract(value,'$.expiresAt')) > julianday('now') " + "AND json_extract(value,'$.agentId') = ? AND json_extract(value,'$.workspaceId') = ? AND json_extract(value,'$.principalId') = ?)",
                    client,
                    workspace,
                    principal,
                    workspace,
                    key("request", request),
                    generation,
                    agent,
                    workspace,
                    principal);
            if (n == 0) {
                return false;
            }
            store.exec(db, "UPDATE settings SET value = json_set(value,'$.claimed',json(?)) WHERE key = ?",
                    Json.write(binding), key("request", request));
            if (remember) {
                String consent = consentKey(principal, workspace, agent, computer);
                store.exec(db, "DELETE FROM settings WHERE key = ?", consent);
                var record = new LinkedHashMap<String, Object>();
                record.put("workspaceId", workspace);
                record.put("agentId", agent);
                record.put("principalId", principal);
                record.put("computerId", computer);
                insert(db, consent, record);
            }
            return true;
        });
    }

    /** {@code desktop_invalidate_restart}: no authority survives a restart. */
    @SuppressWarnings("unchecked")
    private void invalidateRestart() {
        store.tx(db -> {
            store.exec(db, "DELETE FROM settings WHERE key GLOB 'desktop.v1/*' AND (NOT EXISTS(SELECT 1 FROM agent_session a JOIN workspace w ON w.id = a.workspace_id " + "WHERE a.id = json_extract(value,'$.agentId') AND w.id = json_extract(value,'$.workspaceId')) OR (json_extract(value,'$.principalId') IS NOT NULL " + "AND NOT EXISTS(SELECT 1 FROM principal WHERE id = json_extract(value,'$.principalId'))))");
            for (var row : store.rows(db, "SELECT key, value FROM settings WHERE key GLOB 'desktop.v1/request/*' AND json_extract(value,'$.outcome') IS NULL")) {
                String k = (String) row.get("key");
                String request = k.substring("desktop.v1/request/".length());
                var record = (Map<String, Object>) Json.parse((String) row.get("value"));
                var payload = new LinkedHashMap<String, Object>();
                payload.put("type", "desktop_control");
                payload.put("requestId", request);
                payload.put("outcome", "invalidated");
                payload.put("state", inactive());
                payload.put("message", "Daemon restarted; desktop control is not active. Do not automatically restart.");
                outbox(db, "request:" + request, String.valueOf(record.getOrDefault("workspaceId", "")),
                        String.valueOf(record.getOrDefault("agentId", "")), payload);
                store.exec(db, "UPDATE settings SET value = json_set(value,'$.outcome','invalidated') WHERE key = ?", k);
            }
            for (var row : store.rows(db, "SELECT key, value FROM settings WHERE key GLOB 'desktop.v1/terminal/*' AND json_extract(value,'$.reason') IS NULL")) {
                String k = (String) row.get("key");
                String session = k.substring("desktop.v1/terminal/".length());
                var record = (Map<String, Object>) Json.parse((String) row.get("value"));
                store.exec(db, "DELETE FROM settings WHERE key GLOB 'desktop.v1/outbox/*' AND json_extract(value,'$.delivered') = 0 AND " + "(json_extract(value,'$.payload.sessionId') = ? OR key = ?)",
                        session, key("outbox", "request:" + (record.get("requestId") instanceof String r ? r : "")));
                var payload = new LinkedHashMap<String, Object>();
                payload.put("type", "desktop_control");
                payload.put("sessionId", session);
                payload.put("outcome", "revoked");
                payload.put("state", inactive());
                payload.put("message", "Daemon restarted; desktop control is not active. Do not automatically restart.");
                if (record.get("requestId") instanceof String r) {
                    payload.put("requestId", r);
                }
                outbox(db, "session:" + session + ":disconnected", String.valueOf(record.getOrDefault("workspaceId", "")),
                        String.valueOf(record.getOrDefault("agentId", "")), payload);
                store.exec(db, "UPDATE settings SET value = json_set(value,'$.reason','disconnected') WHERE key = ?", k);
            }
            return null;
        });
    }
}
