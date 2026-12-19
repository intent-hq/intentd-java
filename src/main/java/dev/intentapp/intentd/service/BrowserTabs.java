package dev.intentapp.intentd.service;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Clients.DispatchError;
import dev.intentapp.intentd.service.Clients.ReverseError;
import dev.intentapp.intentd.service.Clients.Target;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.Work;

/**
 * The {@code browser.*} methods (§5.9, §5.45; {@code browser.rs}, {@code
 * browser_ops.rs}, {@code browser_tabs.rs}, {@code browser_tab_repo.rs}) and
 * the per-workspace browser-client pin ({@code workspace.getBrowserClient} /
 * {@code workspace.setBrowserClient}, §5.1).
 *
 * <p>{@code browser.exec} from a client goes back to that same connection as
 * a reverse request. The daemon owns the tab registry: hosts report their
 * tabs ({@code upsertTab} / {@code removeTab} / {@code syncTabs}, keyed by
 * the connection's hello'd {@code clientId}); any client reads it ({@code
 * listTabs}) or asks the tab's host to act ({@code navigateTab} / {@code
 * closeTab}). {@code displayed} is a process-local overlay, as in intentd.
 *
 * <p>The driving client of a workspace follows intentd's REV-2 order: the
 * pin, the active desktop session, the claimed-tab host, the most recent
 * focus, then the first-connected eligible client.
 */
public final class BrowserTabs {
    static final int INVALID_PARAMS = -32602;
    static final int INTERNAL_ERROR = -32603;

    private static final String COLUMNS = "tab_id, workspace_id, host_client_id, url, requested_url, title, owner_agent_id, " + "owner_agent_name, visibility, emulated_width, emulated_height, created_at, updated_at, closed_at, navigation_only";

    private final Store store;
    private final EventBus events;
    private final Clients clients;
    private final Map<String, Boolean> displayed = new ConcurrentHashMap<>();
    private final ReentrantLock gate = new ReentrantLock();
    private final ReentrantLock pinGate = new ReentrantLock();

    public BrowserTabs(Store store, EventBus events, Clients clients) {
        this.store = store;
        this.events = events;
        this.clients = clients;
    }

    Clients clients() {
        return clients;
    }

    public void register(Router router) {
        router.register("browser.exec", (p, c) -> exec(p, c));
        router.register("browser.listTabs", (p, c) -> listTabs(p.raw(), c));
        router.register("browser.upsertTab", (p, c) -> upsertTab(p.raw(), c));
        router.register("browser.removeTab", (p, c) -> removeTab(p.raw(), c));
        router.register("browser.syncTabs", (p, c) -> syncTabs(p.raw(), c));
        router.register("browser.navigateTab", (p, c) -> navigateTab(p.raw()));
        router.register("browser.closeTab", (p, c) -> closeTab(p.raw()));
        router.register("workspace.getPrimaryClient",
                (p, c) -> Map.of("primaryClient", getBrowserClient(WorkspaceService.workspaceIdParam(p))));
        router.register("workspace.setPrimaryClient", (p, c) -> Map.of("primaryClient", setBrowserClient(p)));
        router.register("workspace.getBrowserClient",
                (p, c) -> Map.of("browserClient", getBrowserClient(WorkspaceService.workspaceIdParam(p))));
        router.register("workspace.setBrowserClient", (p, c) -> Map.of("browserClient", setBrowserClient(p)));
    }

    // ---- errors ----

    private static RpcException invalid(String message) {
        return new RpcException(INVALID_PARAMS, message, Map.of("code", "invalid-params"));
    }

    /** {@code domain_err} for {@code Error::InvalidParams}. */
    private static RpcException domainInvalid(String detail) {
        return new RpcException(INVALID_PARAMS, "invalid params: " + detail, Map.of("code", "invalid-params"));
    }

    /** {@code domain_err} for {@code Error::Internal}. */
    private static RpcException domainInternal(String detail) {
        return new RpcException(INTERNAL_ERROR, "internal error: " + detail, null);
    }

    private static String requiredStr(Map<String, Object> params, String name) {
        if (params.get(name) instanceof String s && !s.isEmpty()) {
            return s;
        }
        throw invalid("Invalid parameter: " + name + " is required");
    }

    private String requireHost(String method, Connection c) {
        String host = c == null ? null : clients.boundClientId(c);
        if (host == null) {
            throw invalid(method + ": client.hello is required before hosting tabs");
        }
        return host;
    }

    // ---- browser.exec (browser_ops.rs) ----

    private static String optionalString(Map<String, Object> params, String key) {
        Object v = params.get(key);
        if (v == null) {
            return null;
        }
        if (v instanceof String s) {
            String t = s.strip();
            return t.isEmpty() ? null : t;
        }
        throw invalid("Invalid parameter: " + key + " must be a string");
    }

    /** {@code parse_args} + {@code build_forward_params}. */
    static Map<String, Object> forwardParams(Map<String, Object> params) {
        Object actions = params.get("actions");
        if (actions == null) {
            throw invalid("Missing required parameter: actions");
        }
        if (!(actions instanceof List<?> list)) {
            throw invalid("Invalid parameter: actions must be an array");
        }
        if (list.isEmpty()) {
            throw invalid("Invalid parameter: actions must not be empty");
        }
        String tabId = optionalString(params, "tabId");
        String agentId = optionalString(params, "agentId");
        String workspaceId = optionalString(params, "workspaceId");
        var out = new LinkedHashMap<String, Object>();
        out.put("actions", list);
        if (tabId != null) {
            out.put("tabId", tabId);
        }
        if (agentId != null) {
            out.put("agentId", agentId);
        }
        if (workspaceId != null) {
            out.put("workspaceId", workspaceId);
        }
        return out;
    }

    /** {@code shape_result}; failures carry the detail for {@code -32603}. */
    static Object shapeResult(Object response) {
        if (!(response instanceof Map<?, ?> obj)) {
            throw new ShapeError("browser.exec: frontend returned a non-object response");
        }
        if (Boolean.FALSE.equals(obj.get("success"))) {
            String message = obj.get("error") instanceof String s ? s : "browser.exec: frontend reported failure";
            throw new ShapeError("browser.exec failed: " + message);
        }
        if (!(obj.get("results") instanceof List<?> results)) {
            throw new ShapeError("browser.exec: frontend response missing results array");
        }
        return switch (results.size()) {
            case 0 -> throw new ShapeError("browser.exec: frontend returned an empty results array");
            case 1 -> results.getFirst();
            default -> Map.of("results", results);
        };
    }

    static final class ShapeError extends RuntimeException {
        ShapeError(String message) {
            super(message, null, false, false);
        }
    }

    private Object exec(Params p, Connection c) {
        Map<String, Object> forwarded = forwardParams(p.raw());
        if (c == null) {
            throw new RpcException(INTERNAL_ERROR, "browser.exec: client connection closed", null);
        }
        Object response;
        try {
            response = clients.channel(c).request("browser.exec", forwarded, Clients.timeout("browser.exec", forwarded));
        } catch (ReverseError e) {
            throw new RpcException(INTERNAL_ERROR, "browser.exec: " + e.getMessage(), null);
        }
        try {
            return shapeResult(response);
        } catch (ShapeError e) {
            throw new RpcException(INTERNAL_ERROR, e.getMessage(), null);
        }
    }

    // ---- the registry rows ----

    /** {@code BrowserTabInput} after the serde-style parse. */
    record Input(
            boolean navigationOnly,
            String tabId,
            String workspaceId,
            String url,
            String requestedUrl,
            String title,
            String ownerAgentId,
            String ownerAgentName,
            String visibility,
            Long width,
            Long height,
            Boolean displayed) {}

    /** A stored row ({@code StoredTab}). */
    static final class Tab {
        boolean navigationOnly;
        String tabId;
        String workspaceId;
        String hostClientId;
        String url;
        String requestedUrl;
        String title;
        String ownerAgentId;
        String ownerAgentName;
        String visibility = "visible";
        Long width;
        Long height;
        Boolean displayed;
        String createdAt;
        String updatedAt;
        boolean closed;

        Map<String, Object> json() {
            var m = new LinkedHashMap<String, Object>();
            if (navigationOnly) {
                m.put("navigationOnly", true);
            }
            m.put("tabId", tabId);
            m.put("workspaceId", workspaceId);
            m.put("hostClientId", hostClientId);
            m.put("url", url);
            if (requestedUrl != null) {
                m.put("requestedUrl", requestedUrl);
            }
            if (title != null) {
                m.put("title", title);
            }
            if (ownerAgentId != null) {
                m.put("ownerAgentId", ownerAgentId);
            }
            if (ownerAgentName != null) {
                m.put("ownerAgentName", ownerAgentName);
            }
            m.put("visibility", visibility);
            if (width != null && height != null) {
                m.put("emulatedSize", size(width, height));
            }
            if (displayed != null) {
                m.put("displayed", displayed);
            }
            m.put("createdAt", createdAt);
            m.put("updatedAt", updatedAt);
            return m;
        }

        /** {@code changes_from}: the wire fields a report changes. */
        Map<String, Object> changesFrom(Input in) {
            var c = new LinkedHashMap<String, Object>();
            if (in.navigationOnly() && !navigationOnly) {
                c.put("navigationOnly", true);
            }
            if (!workspaceId.equals(in.workspaceId())) {
                c.put("workspaceId", in.workspaceId());
            }
            if (!url.equals(in.url())) {
                c.put("url", in.url());
            }
            if (!Objects.equals(requestedUrl, in.requestedUrl())) {
                c.put("requestedUrl", in.requestedUrl());
            }
            if (!Objects.equals(title, in.title())) {
                c.put("title", in.title());
            }
            if (!Objects.equals(ownerAgentId, in.ownerAgentId())) {
                c.put("ownerAgentId", in.ownerAgentId());
            }
            if (!Objects.equals(ownerAgentName, in.ownerAgentName())) {
                c.put("ownerAgentName", in.ownerAgentName());
            }
            if (!visibility.equals(in.visibility())) {
                c.put("visibility", in.visibility());
            }
            boolean sizeNow = width != null && height != null;
            boolean sizeIn = in.width() != null;
            if (sizeNow != sizeIn
                    || sizeNow && (!width.equals(in.width()) || !height.equals(in.height()))) {
                c.put("emulatedSize", sizeIn ? size(in.width(), in.height()) : null);
            }
            if (!Objects.equals(displayed, in.displayed())) {
                c.put("displayed", in.displayed());
            }
            return c;
        }

        void apply(Input in) {
            navigationOnly |= in.navigationOnly();
            workspaceId = in.workspaceId();
            url = in.url();
            requestedUrl = in.requestedUrl();
            title = in.title();
            ownerAgentId = in.ownerAgentId();
            ownerAgentName = in.ownerAgentName();
            visibility = in.visibility();
            width = in.width();
            height = in.height();
            displayed = in.displayed();
        }

        static Tab fresh(String host, Input in) {
            var t = new Tab();
            t.tabId = in.tabId();
            t.workspaceId = in.workspaceId();
            t.hostClientId = host;
            t.apply(in);
            t.createdAt = Ids.now();
            t.updatedAt = t.createdAt;
            return t;
        }
    }

    private static Map<String, Object> size(long width, long height) {
        var m = new LinkedHashMap<String, Object>();
        m.put("width", width);
        m.put("height", height);
        return m;
    }

    private Tab map(Map<String, Object> r) {
        var t = new Tab();
        t.tabId = (String) r.get("tab_id");
        t.workspaceId = (String) r.get("workspace_id");
        t.hostClientId = (String) r.get("host_client_id");
        t.url = (String) r.get("url");
        t.requestedUrl = (String) r.get("requested_url");
        t.title = (String) r.get("title");
        t.ownerAgentId = (String) r.get("owner_agent_id");
        t.ownerAgentName = (String) r.get("owner_agent_name");
        t.visibility = "hidden".equals(r.get("visibility")) ? "hidden" : "visible";
        if (r.get("emulated_width") instanceof Long w && r.get("emulated_height") instanceof Long h) {
            t.width = w;
            t.height = h;
        }
        t.createdAt = (String) r.get("created_at");
        t.updatedAt = (String) r.get("updated_at");
        t.closed = r.get("closed_at") != null;
        t.navigationOnly = r.get("navigation_only") instanceof Long n && n != 0;
        t.displayed = displayed.get(t.tabId);
        return t;
    }

    private Tab fetch(java.sql.Connection db, String tabId) throws SQLException {
        var rows = store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE tab_id = ?", tabId);
        return rows.isEmpty() ? null : map(rows.getFirst());
    }

    /** {@code get_browser_tab}: the open row, or null. */
    Tab get(String tabId) {
        Tab t = store.tx(db -> fetch(db, tabId));
        return t == null || t.closed ? null : t;
    }

    List<Tab> listOpen(String workspaceId) {
        return store.tx(db -> store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE workspace_id = ? AND closed_at IS NULL ORDER BY created_at, tab_id", workspaceId))
                    .stream()
                    .map(this::map)
                    .toList();
    }

    private List<Tab> listByHost(String host) {
        return store.tx(db -> store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE host_client_id = ? AND closed_at IS NULL ORDER BY created_at, tab_id", host))
                    .stream()
                    .map(this::map)
                    .toList();
    }

    /**
     * {@code write_tab}: insert, or refresh the host-reported fields of an open
     * row.
     */
    private void write(java.sql.Connection db, Tab t) throws SQLException {
        try {
            store.exec(
                    db,
                    "INSERT INTO browser_tab (tab_id, workspace_id, host_client_id, url, requested_url, title, owner_agent_id, owner_agent_name, " + "visibility, emulated_width, emulated_height, created_at, updated_at, navigation_only, closed_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL) " + "ON CONFLICT(tab_id) DO UPDATE SET workspace_id = excluded.workspace_id, url = excluded.url, requested_url = excluded.requested_url, " + "title = excluded.title, owner_agent_id = excluded.owner_agent_id, owner_agent_name = excluded.owner_agent_name, " + "visibility = excluded.visibility, emulated_width = excluded.emulated_width, emulated_height = excluded.emulated_height, " + "updated_at = excluded.updated_at, navigation_only = MAX(browser_tab.navigation_only, excluded.navigation_only)",
                    t.tabId,
                    t.workspaceId,
                    t.hostClientId,
                    t.url,
                    t.requestedUrl,
                    t.title,
                    t.ownerAgentId,
                    t.ownerAgentName,
                    t.visibility,
                    t.width,
                    t.height,
                    t.createdAt,
                    t.updatedAt,
                    t.navigationOnly ? 1L : 0L);
        } catch (SQLException e) {
            throw new StoreError("write browser tab failed: " + sqlText(e));
        }
    }

    /** sqlx's wording of a failed statement. */
    private static String sqlText(SQLException e) {
        String m = e.getMessage() == null ? "" : e.getMessage();
        if (m.contains("FOREIGN KEY constraint failed")) {
            return "error returned from database: (code: 787) FOREIGN KEY constraint failed";
        }
        return "error returned from database: " + m;
    }

    /** An {@code Error::Internal} from the repository; rolls the transaction back. */
    static final class StoreError extends RuntimeException {
        StoreError(String message) {
            super(message, null, false, false);
        }
    }

    /**
     * {@code Error::InvalidParams} from the repository; rolls the transaction
     * back.
     */
    static final class InvalidError extends RuntimeException {
        InvalidError(String message) {
            super(message, null, false, false);
        }
    }

    private static void rejectForeignHost(Tab t, String host) {
        if (!t.hostClientId.equals(host)) {
            throw new InvalidError("browser tab " + t.tabId + " is hosted by client " + t.hostClientId);
        }
    }

    private static void rejectWorkspaceMove(Tab t, Input in) {
        if (!t.workspaceId.equals(in.workspaceId())) {
            throw new InvalidError("browser tab " + t.tabId + " belongs to workspace " + t.workspaceId + "; tabs do not move between workspaces");
        }
    }

    /**
     * Runs a repository body, mapping its typed errors to the wire's {@code
     * domain_err}.
     */
    private <T> T repo(Work<T> body) {
        try {
            return store.tx(body);
        } catch (InvalidError e) {
            throw domainInvalid(e.getMessage());
        } catch (StoreError e) {
            throw domainInternal(e.getMessage());
        }
    }

    // ---- serde-style parse of a host-reported tab ----

    /** serde's {@code Unexpected} for a JSON value. */
    static String unexpected(Object v) {
        if (v == null) {
            return "null";
        }
        if (v instanceof Boolean b) {
            return "boolean `" + b + "`";
        }
        if (v instanceof Double d) {
            String s = d == Math.rint(d) && !Double.isInfinite(d) && Math.abs(d) < 1e16
                    ? String.format("%.1f", d)
                    : d.toString();
            return "floating point `" + s + "`";
        }
        if (v instanceof Number n) {
            return "integer `" + n + "`";
        }
        if (v instanceof String s) {
            return "string " + Clients.debugString(s);
        }
        if (v instanceof List<?>) {
            return "sequence";
        }
        return "map";
    }

    private static String string(Object v) {
        if (v instanceof String s) {
            return s;
        }
        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected a string");
    }

    private static Long u32(Object v) {
        if (v instanceof Long n) {
            if (n < 0 || n > 0xFFFF_FFFFL) {
                throw new IllegalArgumentException("invalid value: integer `" + n + "`, expected u32");
            }
            return n;
        }
        if (v instanceof Number n && !(v instanceof Double)) {
            throw new IllegalArgumentException("invalid value: integer `" + n + "`, expected u32");
        }
        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected u32");
    }

    /** {@code serde_json::from_value::<BrowserTabInput>} with serde's messages. */
    static Input parseInput(Map<?, ?> obj) {
        boolean navigationOnly = false;
        String tabId = null;
        String workspaceId = null;
        String url = null;
        String requestedUrl = null;
        String title = null;
        String ownerAgentId = null;
        String ownerAgentName = null;
        String visibility = "visible";
        Long width = null;
        Long height = null;
        Boolean shown = null;
        for (var e : obj.entrySet()) {
            Object v = e.getValue();
            switch ((String) e.getKey()) {
                case "navigationOnly" -> {
                    if (!(v instanceof Boolean b)) {
                        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected a boolean");
                    }
                    navigationOnly = b;
                }
                case "tabId" -> tabId = string(v);
                case "workspaceId" -> workspaceId = string(v);
                case "url" -> url = string(v);
                case "requestedUrl" -> requestedUrl = v == null ? null : string(v);
                case "title" -> title = v == null ? null : string(v);
                case "ownerAgentId" -> ownerAgentId = v == null ? null : string(v);
                case "ownerAgentName" -> ownerAgentName = v == null ? null : string(v);
                case "visibility" -> {
                    if (!(v instanceof String s)) {
                        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected string or map");
                    }
                    if (!s.equals("visible") && !s.equals("hidden")) {
                        throw new IllegalArgumentException("unknown variant `" + s + "`, expected `visible` or `hidden`");
                    }
                    visibility = s;
                }
                case "emulatedSize" -> {
                    if (v == null) {
                        width = null;
                        height = null;
                    } else if (v instanceof Map<?, ?> m) {
                        Long w = null;
                        Long h = null;
                        for (var f : m.entrySet()) {
                            if ("width".equals(f.getKey())) {
                                w = u32(f.getValue());
                            } else if ("height".equals(f.getKey())) {
                                h = u32(f.getValue());
                            }
                        }
                        if (w == null) {
                            throw new IllegalArgumentException("missing field `width`");
                        }
                        if (h == null) {
                            throw new IllegalArgumentException("missing field `height`");
                        }
                        width = w;
                        height = h;
                    } else if (v instanceof List<?> l) {
                        if (l.isEmpty()) {
                            throw new IllegalArgumentException("invalid length 0, expected struct BrowserTabSize with 2 elements");
                        }
                        Long w = u32(l.get(0));
                        if (l.size() < 2) {
                            throw new IllegalArgumentException("invalid length 1, expected struct BrowserTabSize with 2 elements");
                        }
                        Long h = u32(l.get(1));
                        if (l.size() > 2) {
                            throw new IllegalArgumentException("invalid length " + l.size() + ", expected struct BrowserTabSize with 2 elements");
                        }
                        width = w;
                        height = h;
                    } else {
                        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected struct BrowserTabSize");
                    }
                }
                case "displayed" -> {
                    if (v != null && !(v instanceof Boolean)) {
                        throw new IllegalArgumentException("invalid type: " + unexpected(v) + ", expected a boolean");
                    }
                    shown = (Boolean) v;
                }
                default -> {
                    // Unknown fields are ignored (no deny_unknown_fields).
                }
            }
        }
        if (tabId == null) {
            throw new IllegalArgumentException("missing field `tabId`");
        }
        if (workspaceId == null) {
            throw new IllegalArgumentException("missing field `workspaceId`");
        }
        if (url == null) {
            throw new IllegalArgumentException("missing field `url`");
        }
        return new Input(
                navigationOnly,
                tabId,
                workspaceId,
                url,
                requestedUrl,
                title,
                ownerAgentId,
                ownerAgentName,
                visibility,
                width,
                height,
                shown);
    }

    /** {@code parse_tab_input}. */
    private static Input parseTab(Object value, String workspaceId, String what) {
        if (!(value instanceof Map<?, ?> raw)) {
            throw invalid("Invalid parameter: " + what + " must be an object");
        }
        var obj = new LinkedHashMap<Object, Object>(raw);
        if (workspaceId != null) {
            obj.put("workspaceId", workspaceId);
        }
        Input in;
        try {
            in = parseInput(obj);
        } catch (IllegalArgumentException e) {
            throw invalid("Invalid parameter: " + what + ": " + e.getMessage());
        }
        if (in.tabId().isEmpty()) {
            throw invalid("Invalid parameter: " + what + ".tabId is required");
        }
        if (in.workspaceId().isEmpty()) {
            throw invalid("Invalid parameter: " + what + ".workspaceId is required");
        }
        return in;
    }

    // ---- events ----

    /** {@code tab_event}: workspace-scoped, attributed to the host client. */
    private void tabEvent(String type, String host, Tab tab,
                          Map<String, Object> changes) {
        var data = new LinkedHashMap<String, Object>();
        data.put("tab", tab.json());
        if (changes != null) {
            data.put("changes", changes);
        }
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "user");
        actor.put("id", host);
        events.publishAs(type, tab.workspaceId, actor, null, data);
        DesktopControl d = desktop;
        if (d != null
                && (tab.ownerAgentId != null
                        || changes != null && (changes.containsKey("ownerAgentId") || changes.containsKey("hostClientId")))) {
            d.assignmentChanged(tab.workspaceId);
        }
    }

    // ---- client-facing registry methods ----

    /** {@code browser_client_navigation_only}. */
    private boolean navigationOnlyClient(String client) {
        if (listByHost(client)
                .stream()
                .anyMatch(t -> t.navigationOnly)) {
            return true;
        }
        Map<String, Object> caps = clients.liveCapabilities(client);
        if (caps == null) {
            var rows = store.tx(db -> store.rows(db, "SELECT capabilities FROM client WHERE id = ?", client));
            Object parsed = rows.isEmpty() || rows.getFirst().get("capabilities") == null
                    ? null
                    : Json.parse((String) rows.getFirst().get("capabilities"));
            @SuppressWarnings("unchecked")
            var m = parsed instanceof Map<?, ?> pm ? (Map<String, Object>) pm : Map.<String, Object>of();
            caps = m;
        }
        return Boolean.TRUE.equals(caps.get("browserNavigation")) && !Boolean.TRUE.equals(caps.get("browserExec"));
    }

    private Map<String, Object> decorate(Tab t, Map<String, String> presence) {
        var m = t.json();
        boolean connected = presence.containsKey(t.hostClientId);
        m.put("hostConnected", connected);
        String name = presence.get(t.hostClientId);
        if (name != null) {
            m.put("hostName", name);
        }
        return m;
    }

    private Map<String, Object> listTabs(Map<String, Object> params, Connection c) {
        Object rawHosted = params.get("hosted");
        if (rawHosted != null && !(rawHosted instanceof Boolean)) {
            throw invalid("Invalid parameter: hosted must be a boolean");
        }
        boolean hosted = Boolean.TRUE.equals(rawHosted);
        List<Tab> rows;
        if (hosted) {
            if (params.containsKey("workspaceId")) {
                throw invalid("Invalid parameter: workspaceId and hosted are exclusive");
            }
            rows = listByHost(requireHost("browser.listTabs", c));
        } else {
            rows = listOpen(requiredStr(params, "workspaceId"));
        }
        var presence = clients.presence();
        var out = new ArrayList<Object>();
        for (Tab t : rows) {
            out.add(decorate(t, presence));
        }
        return Map.of("tabs", out);
    }

    private Map<String, Object> upsertTab(Map<String, Object> params, Connection c) {
        String host = requireHost("browser.upsertTab", c);
        String workspaceId = requiredStr(params, "workspaceId");
        if (!params.containsKey("tab")) {
            throw invalid("Invalid parameter: tab is required");
        }
        Input in = parseTab(params.get("tab"), workspaceId, "tab");
        if (navigationOnlyClient(host) && !in.navigationOnly()) {
            in = new Input(
                    true,
                    in.tabId(),
                    in.workspaceId(),
                    in.url(),
                    in.requestedUrl(),
                    in.title(),
                    in.ownerAgentId(),
                    in.ownerAgentName(),
                    in.visibility(),
                    in.width(),
                    in.height(),
                    in.displayed());
        }
        Input input = in;
        gate.lock();
        try {
            Object[] outcome = repo(
                    db -> {
                        Tab stored = fetch(db, input.tabId());
                        if (stored == null) {
                            Tab tab = Tab.fresh(host, input);
                            write(db, tab);
                            return new Object[] {"opened", tab, null};
                        }
                        rejectForeignHost(stored, host);
                        if (stored.closed) {
                            throw new InvalidError("browser tab " + stored.tabId + " was closed by the daemon; drop it (browser.syncTabs reports it in drop)");
                        }
                        rejectWorkspaceMove(stored, input);
                        var changes = stored.changesFrom(input);
                        if (changes.isEmpty()) {
                            return new Object[] {"unchanged", stored, null};
                        }
                        stored.apply(input);
                        stored.updatedAt = Ids.now();
                        write(db, stored);
                        return new Object[] {"updated", stored, changes};
                    });
            Tab tab = (Tab) outcome[1];
            record(tab);
            @SuppressWarnings("unchecked")
            var changes = (Map<String, Object>) outcome[2];
            switch ((String) outcome[0]) {
                case "opened" -> tabEvent("browser:tab-opened", host, tab, null);
                case "updated" -> tabEvent("browser:tab-updated", host, tab, changes);
                default -> {
                    // Nothing changed: no event.
                }
            }
            return Map.of("tab", tab.json());
        } finally {
            gate.unlock();
        }
    }

    /** {@code DisplayedOverlay::record}. */
    private void record(Tab t) {
        if (t.displayed == null) {
            displayed.remove(t.tabId);
        } else {
            displayed.put(t.tabId, t.displayed);
        }
    }

    private Map<String, Object> removeTab(Map<String, Object> params, Connection c) {
        String host = requireHost("browser.removeTab", c);
        String tabId = requiredStr(params, "tabId");
        gate.lock();
        try {
            Tab removed = repo(db -> {
                Tab stored = fetch(db, tabId);
                if (stored == null) {
                    return null;
                }
                rejectForeignHost(stored, host);
                store.exec(db, "DELETE FROM browser_tab WHERE tab_id = ?", tabId);
                return stored.closed ? null : stored;
            });
            displayed.remove(tabId);
            if (removed != null) {
                tabEvent("browser:tab-closed", host, removed, null);
            }
            return Map.of("ok", true);
        } finally {
            gate.unlock();
        }
    }

    private Map<String, Object> syncTabs(Map<String, Object> params, Connection c) {
        String host = requireHost("browser.syncTabs", c);
        if (!(params.get("tabs") instanceof List<?> snapshot)) {
            throw invalid("Invalid parameter: tabs must be an array");
        }
        var inputs = new ArrayList<Input>();
        for (int i = 0; i < snapshot.size(); i++) {
            inputs.add(parseTab(snapshot.get(i), null, "tabs[" + i + "]"));
        }
        if (navigationOnlyClient(host)) {
            inputs.replaceAll(
                    in -> new Input(
                            true,
                            in.tabId(),
                            in.workspaceId(),
                            in.url(),
                            in.requestedUrl(),
                            in.title(),
                            in.ownerAgentId(),
                            in.ownerAgentName(),
                            in.visibility(),
                            in.width(),
                            in.height(),
                            in.displayed()));
        }
        gate.lock();
        try {
            var opened = new ArrayList<Tab>();
            var updated = new ArrayList<Object[]>();
            var closed = new ArrayList<Tab>();
            var drop = new ArrayList<String>();
            var purged = new ArrayList<String>();
            repo(db -> {
                Set<String> seen = new HashSet<>();
                for (Input in : inputs) {
                    if (!seen.add(in.tabId())) {
                        continue;
                    }
                    Tab stored = fetch(db, in.tabId());
                    if (stored == null) {
                        Tab tab = Tab.fresh(host, in);
                        write(db, tab);
                        opened.add(tab);
                    } else if (!stored.closed && stored.hostClientId.equals(host)) {
                        rejectWorkspaceMove(stored, in);
                        var changes = stored.changesFrom(in);
                        if (changes.isEmpty()) {
                            continue;
                        }
                        stored.apply(in);
                        stored.updatedAt = Ids.now();
                        write(db, stored);
                        updated.add(new Object[] {stored, changes});
                    } else {
                        drop.add(stored.tabId);
                    }
                }
                for (var row : store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE host_client_id = ? ORDER BY created_at, tab_id", host)) {
                    Tab t = map(row);
                    if (seen.contains(t.tabId)) {
                        continue;
                    }
                    store.exec(db, "DELETE FROM browser_tab WHERE tab_id = ?", t.tabId);
                    purged.add(t.tabId);
                    if (!t.closed) {
                        closed.add(t);
                    }
                }
                return null;
            });
            opened.forEach(this::record);
            updated.forEach(u -> record((Tab) u[0]));
            purged.forEach(displayed::remove);
            for (Tab t : opened) {
                tabEvent("browser:tab-opened", host, t, null);
            }
            for (Object[] u : updated) {
                @SuppressWarnings("unchecked")
                var changes = (Map<String, Object>) u[1];
                tabEvent("browser:tab-updated", host, (Tab) u[0], changes);
            }
            for (Tab t : closed) {
                tabEvent("browser:tab-closed", host, t, null);
            }
            return Map.of("drop", drop);
        } finally {
            gate.unlock();
        }
    }

    // ---- routing ----

    /**
     * {@code workspace_browser_client}: the pin, or null; throws when the
     * workspace is unknown.
     */
    private String pin(String workspaceId) {
        var rows = store.tx(db -> store.rows(db, "SELECT browser_client_id FROM workspace WHERE id = ?", workspaceId));
        if (rows.isEmpty()) {
            throw new NotFound();
        }
        return (String) rows.getFirst().get("browser_client_id");
    }

    static final class NotFound extends RuntimeException {
        NotFound() {
            super(null, null, false, false);
        }
    }

    /** {@code driving_client_route}: the target and the rule that chose it. */
    private volatile DesktopControl desktop;

    void useDesktop(DesktopControl desktop) {
        this.desktop = desktop;
    }

    /**
     * {@code driving_client_route}: the driving client and the rule that chose
     * it.
     */
    Object[] drivingRoute(String workspaceId) {
        return route(workspaceId);
    }

    /**
     * {@code preferred_browser_sender}: the client of the latest accepted human
     * message to the agent, else to its nearest ancestor that has one.
     */
    String preferredSender(String agentId, String workspaceId) {
        String current = agentId;
        var visited = new HashSet<String>();
        for (int i = 0;
             i < 16 && current != null && visited.add(current);
             i++) {
            String id = current;
            var rows = store.tx(db -> store.rows(db, "SELECT a.parent_agent_id, r.submission_id, r.client_id FROM agent_session a " + "LEFT JOIN agent_browser_sender r ON r.agent_id = a.id AND r.submission_id = " + "(SELECT submission_id FROM agent_browser_sender WHERE agent_id = a.id ORDER BY received_order DESC LIMIT 1) " + "WHERE a.id = ? AND a.workspace_id = ?",
                    id, workspaceId));
            if (rows.isEmpty()) {
                return null;
            }
            if (rows.getFirst().get("submission_id") != null) {
                return (String) rows.getFirst().get("client_id");
            }
            current = (String) rows.getFirst().get("parent_agent_id");
        }
        return null;
    }

    private volatile Presence presence;

    public void usePresence(Presence presence) {
        this.presence = presence;
    }

    /**
     * {@code browser_client_route}: the driving client, except that an
     * unassigned non-Chief workspace first prefers the clients that most
     * recently focused it (REV-2 rule 5).
     */
    Object[] browserRoute(String workspaceId) {
        Object[] route = route(workspaceId);
        Presence p = presence;
        if (WorkspaceService.CHIEF_ID.equals(workspaceId) || !((Target) route[0]).kind().equals("Default") || p == null) {
            return route;
        }
        var recent = p.recentFocusClients(workspaceId);
        return recent.isEmpty() ? route : new Object[] {Target.preferred(recent), "focus"};
    }

    Object[] route(String workspaceId) {
        if (WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            return new Object[] {Target.DEFAULT, "default"};
        }
        try {
            String pinned = pin(workspaceId);
            if (pinned != null) {
                return new Object[] {Target.pinned(pinned), "workspace"};
            }
        } catch (NotFound ignored) {
            // An unknown workspace is unpinned.
        }
        DesktopControl d = desktop;
        String active = d == null ? null : d.activeClient(workspaceId);
        if (active != null) {
            return new Object[] {Target.client(active), "desktop"};
        }
        for (Tab t : listOpen(workspaceId)) {
            if (t.ownerAgentId != null && !t.navigationOnly) {
                return new Object[] {Target.client(t.hostClientId), "tabs"};
            }
        }
        return new Object[] {Target.DEFAULT, "default"};
    }

    /** {@code browser_tab_route_target}: existing-tab work stays on its host. */
    private Target tabTarget(Tab tab) {
        if (tab.ownerAgentId != null && !tab.navigationOnly) {
            Target target = (Target) route(tab.workspaceId)[0];
            if (!target.kind().equals("Default") && tab.hostClientId.equals(target.clientId())) {
                return target;
            }
        }
        return Target.client(tab.hostClientId);
    }

    /** {@code browser_dispatch_error_message}. */
    private String dispatchMessage(DispatchError e) {
        if (!e.kind.equals("ClientOffline")) {
            return e.getMessage();
        }
        String name = e.name;
        if (name == null) {
            var rows = store.tx(db -> store.rows(db, "SELECT name FROM client WHERE id = ?", e.clientId));
            name = rows.isEmpty() ? null : (String) rows.getFirst().get("name");
        }
        return name != null ? "browser client \"" + name + "\" (" + e.clientId + ") for this workspace is not connected" : "browser client " + e.clientId + " for this workspace is not connected";
    }

    /**
     * {@code browser_tab_dispatch}: one action about {@code tab}, to its
     * routing target.
     */
    private Object tabDispatch(String method, Tab tab, Map<String, Object> action) {
        Target target = tabTarget(tab);
        var params = new LinkedHashMap<String, Object>();
        params.put("workspaceId", tab.workspaceId);
        params.put("tabId", tab.tabId);
        params.put("actions", List.of(action));
        try {
            return clients.dispatch("browser.exec", params, target);
        } catch (DispatchError e) {
            if (e.kind.equals("NoClient")) {
                throw domainInternal(method + ": no client connected");
            }
            throw domainInternal(method + ": " + dispatchMessage(e));
        }
    }

    private Tab tabRequired(String method, String tabId) {
        Tab tab = get(tabId);
        if (tab == null) {
            throw domainInvalid(method + ": tab not found: " + tabId);
        }
        return tab;
    }

    private Object navigateTab(Map<String, Object> params) {
        String tabId = requiredStr(params, "tabId");
        String url = requiredStr(params, "url");
        Tab tab = tabRequired("browser.navigateTab", tabId);
        var action = new LinkedHashMap<String, Object>();
        action.put("action", "navigate");
        action.put("tabId", tabId);
        action.put("url", url);
        Object response = tabDispatch("browser.navigateTab", tab, action);
        try {
            return shapeResult(response);
        } catch (ShapeError e) {
            throw domainInternal(e.getMessage());
        }
    }

    private Object closeTab(Map<String, Object> params) {
        String tabId = requiredStr(params, "tabId");
        Object rawForce = params.get("force");
        if (rawForce != null && !(rawForce instanceof Boolean)) {
            throw invalid("Invalid parameter: force must be a boolean");
        }
        boolean force = Boolean.TRUE.equals(rawForce);
        Tab tab = tabRequired("browser.closeTab", tabId);
        var action = new LinkedHashMap<String, Object>();
        action.put("action", "closeTab");
        action.put("tabId", tabId);
        if (force) {
            if (clients.navigationReachable(tabTarget(tab))) {
                try {
                    tabDispatch("browser.closeTab", tab, action);
                } catch (RpcException ignored) {
                    // The tombstone below is reconciled by the host's next sync.
                }
            }
            forceClose(tabId);
            return Map.of("ok", true);
        }
        Object response = tabDispatch("browser.closeTab", tab, action);
        try {
            shapeResult(response);
        } catch (ShapeError e) {
            throw domainInternal(e.getMessage());
        }
        return Map.of("ok", true);
    }

    /**
     * {@code browser_tab_force_close}: tombstone the open row and publish the
     * close.
     */
    private void forceClose(String tabId) {
        gate.lock();
        try {
            Tab closed = repo(db -> {
                Tab stored = fetch(db, tabId);
                if (stored == null || stored.closed) {
                    return null;
                }
                store.exec(db, "UPDATE browser_tab SET closed_at = ? WHERE tab_id = ?",
                        Ids.now(), tabId);
                return stored;
            });
            if (closed != null) {
                displayed.remove(tabId);
                tabEvent("browser:tab-closed", closed.hostClientId, closed, null);
            }
        } finally {
            gate.unlock();
        }
    }

    // ---- the browser-client pin ----

    /** {@code browser_client_state}. */
    Map<String, Object> getBrowserClient(String workspaceId) {
        if (!WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            try {
                pin(workspaceId);
            } catch (NotFound e) {
                throw RpcException.notFound("Workspace not found");
            }
        }
        Object[] route = browserRoute(workspaceId);
        Target target = (Target) route[0];
        Map<String, Object> resolved;
        try {
            resolved = clients.resolve(target);
        } catch (DispatchError e) {
            resolved = null;
        }
        if (resolved != null
                && resolved.get("hostname") == null
                && resolved.get("prettyHostname") == null
                && resolved.get("deviceKind") == null
                && resolved.get("clientId") instanceof String resolvedId) {
            var persisted = persistedClientIdentity(resolvedId);
            if (persisted != null) {
                copyHostFields(persisted, resolved);
            }
        }
        String focused = target.kind().equals("Preferred") && resolved != null && target.preferred().contains(resolved.get("clientId"))
                ? (String) resolved.get("clientId")
                : null;
        var out = new LinkedHashMap<String, Object>();
        if (target.kind().equals("Pinned")) {
            out.put("clientId", target.clientId());
            out.put("source", "workspace");
            insertClientIdentity(out, resolved, target.clientId());
        } else {
            out.put("source", "default");
        }
        out.put("resolved", resolved);
        String routed = target.kind().equals("Client") ? target.clientId() : focused;
        if (routed != null) {
            var t = new LinkedHashMap<String, Object>();
            t.put("clientId", routed);
            t.put("via", route[1]);
            insertClientIdentity(t, resolved, routed);
            out.put("target", t);
        }
        return out;
    }

    private void insertClientIdentity(Map<String, Object> dst, Map<String, Object> resolved, String clientId) {
        if (resolved != null && clientId.equals(resolved.get("clientId"))) {
            copyIdentityFields(resolved, dst);
            return;
        }
        var persisted = persistedClientIdentity(clientId);
        if (persisted != null) {
            copyIdentityFields(persisted, dst);
        }
    }

    private Map<String, Object> persistedClientIdentity(String clientId) {
        var rows = store.tx(db -> store.rows(db, "SELECT name, hostname, pretty_hostname, device_kind FROM client WHERE id = ?", clientId));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var m = new LinkedHashMap<String, Object>();
        if (r.get("name") instanceof String s) {
            m.put("name", s);
        }
        if (r.get("hostname") instanceof String s) {
            m.put("hostname", s);
        }
        if (r.get("pretty_hostname") instanceof String s) {
            m.put("prettyHostname", s);
        }
        if (r.get("device_kind") instanceof String s) {
            m.put("deviceKind", s);
        }
        return m;
    }

    private static void copyIdentityFields(Map<String, Object> src, Map<String, Object> dst) {
        if (src.get("name") instanceof String s) {
            dst.put("name", s);
        }
        copyHostFields(src, dst);
    }

    private static void copyHostFields(Map<String, Object> src, Map<String, Object> dst) {
        if (src.get("hostname") instanceof String s) {
            dst.put("hostname", s);
        }
        if (src.get("prettyHostname") instanceof String s) {
            dst.put("prettyHostname", s);
        }
        if (src.get("deviceKind") instanceof String s) {
            dst.put("deviceKind", s);
        }
    }

    private Map<String, Object> setBrowserClient(Params p) {
        String workspaceId = WorkspaceService.workspaceIdParam(p);
        String clientId;
        Map<String, Object> params = p.raw();
        if (!params.containsKey("clientId")) {
            throw RpcException.invalidParams("Missing required parameter: clientId (string | null)");
        }
        Object raw = params.get("clientId");
        if (raw == null) {
            clientId = null;
        } else if (raw instanceof String s && !s.strip().isEmpty()) {
            clientId = s;
        } else {
            throw RpcException.invalidParams("Invalid parameter: clientId must be a non-empty string or null");
        }
        if (WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw RpcException.invalidParams("invalid params: cannot set primaryClient on chief workspace");
        }
        if (clientId != null) {
            var rows = store.tx(db -> store.rows(db, "SELECT last_hello_at FROM client WHERE id = ?", clientId));
            if (rows.isEmpty() || rows.getFirst().get("last_hello_at") == null) {
                throw RpcException.invalidParams("invalid params: unknown clientId " + clientId + ": the client has never connected");
            }
        }
        pinGate.lock();
        try {
            int n = store.tx(db -> store.exec(db, "UPDATE workspace SET browser_client_id = ? WHERE id = ?", clientId, workspaceId));
            if (n == 0) {
                throw RpcException.notFound("Workspace not found");
            }
            var changes = new LinkedHashMap<String, Object>();
            changes.put("browserClientId", clientId);
            var data = new LinkedHashMap<String, Object>();
            data.put("workspaceId", workspaceId);
            data.put("changes", changes);
            events.publish("workspace:updated", workspaceId, data);
            DesktopControl d = desktop;
            if (d != null) {
                d.assignmentChanged(workspaceId);
            }
            String committed = pin(workspaceId);
            if (committed != null) {
                migrateClaimed(workspaceId, committed);
            }
            return getBrowserClient(workspaceId);
        } finally {
            pinGate.unlock();
        }
    }

    /**
     * {@code browser_tabs_migrate_claimed}: every claimed tab follows the new
     * pin.
     */
    private void migrateClaimed(String workspaceId, String newHost) {
        if (navigationOnlyClient(newHost)) {
            return;
        }
        gate.lock();
        try {
            List<Object[]> moved = repo(db -> {
                var pinRows = store.rows(db, "SELECT browser_client_id FROM workspace WHERE id = ?", workspaceId);
                if (pinRows.isEmpty() || !newHost.equals(pinRows.getFirst().get("browser_client_id"))) {
                    return List.of();
                }
                var rows = store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE workspace_id = ? AND closed_at IS NULL " + "AND owner_agent_id IS NOT NULL AND navigation_only = 0 AND host_client_id <> ? ORDER BY created_at, tab_id",
                        workspaceId, newHost);
                return rehome(db, rows, newHost);
            });
            emitMoved(newHost, moved);
        } finally {
            gate.unlock();
        }
    }

    /**
     * {@code rehome_rows}: move each row to {@code newHost}; returns {@code
     * [tab, changes]} pairs.
     */
    private List<Object[]> rehome(java.sql.Connection db, List<Map<String, Object>> rows, String newHost) throws SQLException {
        var moved = new ArrayList<Object[]>();
        String now = Ids.now();
        for (var row : rows) {
            Tab t = map(row);
            var changes = new LinkedHashMap<String, Object>();
            changes.put("hostClientId", newHost);
            if (t.displayed != null) {
                changes.put("displayed", null);
                t.displayed = null;
            }
            t.hostClientId = newHost;
            t.updatedAt = now;
            store.exec(db, "UPDATE browser_tab SET host_client_id = ?, owner_agent_id = ?, updated_at = ? WHERE tab_id = ? AND closed_at IS NULL",
                    t.hostClientId, t.ownerAgentId, t.updatedAt, t.tabId);
            moved.add(new Object[] {t, changes});
        }
        return moved;
    }

    private void emitMoved(String host, List<Object[]> moved) {
        for (Object[] m : moved) {
            Tab t = (Tab) m[0];
            displayed.remove(t.tabId);
            @SuppressWarnings("unchecked")
            var changes = (Map<String, Object>) m[1];
            tabEvent("browser:tab-updated", host, t, changes);
        }
    }

    /**
     * {@code superseded_client_ids} + {@code browser_tabs_rehome_superseded}
     * (intent-hq/intent#8045): open tabs hosted by an earlier {@code :}-suffix
     * of the hello'd id move to it, when that suffix is offline and has the
     * same namespace owner.
     */
    void rehomeSuperseded(String clientId) {
        var candidates = new ArrayList<String>();
        for (int i = clientId.indexOf(':');
             i >= 0;
             i = clientId.indexOf(':', i + 1)) {
            String tail = clientId.substring(i + 1);
            if (!tail.isEmpty()) {
                candidates.add(tail);
            }
        }
        if (candidates.isEmpty()) {
            return;
        }
        Set<String> principals = new HashSet<>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM principal"))) {
            principals.add((String) r.get("id"));
        }
        String targetOwner = owner(clientId, principals);
        candidates.removeIf(id -> !Objects.equals(owner(id, principals), targetOwner));
        if (candidates.isEmpty()) {
            return;
        }
        gate.lock();
        try {
            candidates.removeIf(clients::active);
            if (candidates.isEmpty()) {
                return;
            }
            List<Object[]> moved = repo(
                    db -> {
                        var hosts = List.copyOf(candidates);
                        if (hosts.isEmpty()) {
                            return List.of();
                        }
                        String marks = String.join(", ",
                                hosts.stream()
                                     .map(h -> "?")
                                     .toList());
                        var rows = store.rows(db, "SELECT " + COLUMNS + " FROM browser_tab WHERE closed_at IS NULL AND navigation_only = 0 " + "AND host_client_id IN (" + marks + ") ORDER BY created_at, tab_id", hosts.toArray());
                        return rehome(db, rows, clientId);
                    });
            emitMoved(clientId, moved);
        } finally {
            gate.unlock();
        }
    }

    private static String owner(String id, Set<String> principals) {
        int i = id.indexOf(':');
        if (i < 0) {
            return null;
        }
        String head = id.substring(0, i);
        return principals.contains(head) ? head : null;
    }

    // ---- the agent surface (ws.browser.*) ----

    /** {@code navigation_failure}: refuse a whole batch before any client sees it. */
    private static Object navigationFailure(List<?> actions, String code, String message) {
        var failure = new LinkedHashMap<String, Object>();
        failure.put("action", actions.getFirst() instanceof Map<?, ?> m ? m.get("action") : null);
        failure.put("success", false);
        failure.put("errorCode", code);
        failure.put("error", message);
        if (actions.size() == 1) {
            return failure;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", false);
        out.put("results", List.of(failure));
        out.put("error", message);
        return out;
    }

    private static RpcException agentInvalid(String detail) {
        return RpcException.invalidParams("invalid params: " + detail);
    }

    /** {@code browser_tabs_list_for_agent}: the registry answers {@code listTabs}. */
    private Map<String, Object> listForAgent(String workspaceId, String scope, String agentId) {
        String s = scope == null ? "all" : scope;
        if (!List.of("mine", "unclaimed", "all").contains(s)) {
            throw agentInvalid("browser.exec: listTabs scope must be \"mine\", \"unclaimed\" or \"all\", got \"" + s + "\"");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("action", "listTabs");
        if (s.equals("mine") && agentId == null) {
            out.put("success", false);
            out.put("error", "listTabs scope \"mine\" requires an agent caller (agentId), but this call carries none — user calls have no owned tabs. Use scope \"all\" or \"unclaimed\" instead.");
            return out;
        }
        var presence = clients.presence();
        var result = new ArrayList<Object>();
        for (Tab t : listOpen(workspaceId)) {
            boolean keep = switch (s) {
                case "mine" -> Objects.equals(t.ownerAgentId, agentId);
                case "unclaimed" -> t.ownerAgentId == null;
                default -> true;
            };
            if (!keep) {
                continue;
            }
            var e = new LinkedHashMap<String, Object>();
            e.put("tabId", t.tabId);
            if (t.navigationOnly) {
                e.put("navigationOnly", true);
            }
            e.put("workspaceId", t.workspaceId);
            e.put("url", t.url);
            if (t.requestedUrl != null) {
                e.put("requestedUrl", t.requestedUrl);
            }
            if (t.title != null) {
                e.put("title", t.title);
            }
            e.put("ownerAgentId", t.ownerAgentId);
            if (t.ownerAgentName != null) {
                e.put("ownerAgentName", t.ownerAgentName);
            }
            if (t.width != null && t.height != null) {
                e.put("mode", "emulated");
                e.put("width", t.width);
                e.put("height", t.height);
            } else {
                e.put("mode", "native");
            }
            e.put("visibility", t.visibility);
            if (t.displayed != null) {
                e.put("displayed", t.displayed);
            }
            e.put("hostClientId", t.hostClientId);
            e.put("hostConnected", presence.containsKey(t.hostClientId));
            String name = presence.get(t.hostClientId);
            if (name != null) {
                e.put("hostName", name);
            }
            result.add(e);
        }
        out.put("success", true);
        out.put("result", result);
        return out;
    }

    /**
     * {@code browser_exec} for an agent ({@code runtime.rs}): validate the
     * named tabs, answer {@code listTabs} from the registry, choose the
     * target (the tabs' host, else the workspace's driving client), dispatch,
     * re-home confirmed claims and shape by request arity.
     */
    Object agentExec(String workspaceId, List<?> actions, String tabId,
                     String agentId) {
        if (actions.isEmpty()) {
            throw agentInvalid("browser.exec: actions must be a non-empty array");
        }
        var named = new TreeSet<String>();
        for (Object a : actions) {
            if (a instanceof Map<?, ?> m && m.get("tabId") instanceof String id && !id.isEmpty()) {
                named.add(id);
            }
        }
        if (tabId != null && !tabId.isEmpty()) {
            named.add(tabId);
        }
        var registry = new ArrayList<Tab>();
        for (String id : named) {
            Tab known = get(id);
            if (known == null || !known.workspaceId.equals(workspaceId)) {
                throw agentInvalid("browser.exec: tab not found: " + id);
            }
            registry.add(known);
        }
        long listing = actions.stream()
                              .filter(a -> a instanceof Map<?, ?> m && "listTabs".equals(m.get("action")))
                              .count();
        if (listing > 0) {
            if (listing != actions.size()) {
                throw agentInvalid("browser.exec: listTabs is answered by the daemon and cannot be batched with other actions");
            }
            var results = new ArrayList<Object>();
            for (Object a : actions) {
                Object scope = ((Map<?, ?>) a).get("scope");
                if (scope != null && !(scope instanceof String)) {
                    throw agentInvalid("browser.exec: listTabs scope must be \"mine\", \"unclaimed\" or \"all\", got " + Json.write(scope));
                }
                results.add(listForAgent(workspaceId, (String) scope, agentId));
            }
            return results.size() == 1 ? results.getFirst() : Map.of("results", results);
        }
        boolean navigation = Clients.navigationActions(actions);
        boolean claiming = actions.stream().anyMatch(a -> a instanceof Map<?, ?> m && "claimTab".equals(m.get("action")));
        var nativeTabs = registry.stream()
                .filter(t -> t.navigationOnly)
                .toList();
        Target target;
        if (!nativeTabs.isEmpty()) {
            Tab nat = nativeTabs.getFirst();
            if (!navigation) {
                return navigationFailure(actions, "browser-automation-unavailable", "This tab supports native navigation only; page automation requires a desktop tab.");
            }
            if (registry.stream().anyMatch(t -> !t.hostClientId.equals(nat.hostClientId) || !t.navigationOnly)) {
                return navigationFailure(actions, "browser-mixed-hosts", "Native browser batches must address tabs on one physical host.");
            }
            target = Target.client(nat.hostClientId);
        } else if (!claiming && !registry.isEmpty()) {
            String host = registry.getFirst().hostClientId;
            if (registry.stream().anyMatch(t -> !t.hostClientId.equals(host))) {
                return navigationFailure(actions, "browser-mixed-hosts", "Browser batches must address tabs on one physical host.");
            }
            target = Target.client(host);
        } else {
            target = (Target) browserRoute(workspaceId)[0];
            boolean newTabs = registry.isEmpty() && actions.stream().allMatch(a -> a instanceof Map<?, ?> m && "openTab".equals(m.get("action")));
            // A human's latest sending device is a preference for new opens (preferred_browser_sender), never
            // an ownership change: used when it can take the batch.
            boolean startsNewTab = registry.isEmpty()
                    && !actions.isEmpty()
                    && actions.getFirst() instanceof Map<?, ?> first
                    && "openTab".equals(first.get("action"));
            if (startsNewTab && !target.kind().equals("Pinned") && agentId != null) {
                String sender = preferredSender(agentId, workspaceId);
                if (sender != null) {
                    Target preferred = Target.client(sender);
                    if (navigation ? clients.navigationReachable(preferred) : resolves(preferred)) {
                        target = preferred;
                    }
                }
            }
            if (newTabs && !target.kind().equals("Pinned") && !clients.navigationReachable(target)) {
                target = Target.DEFAULT;
            }
            if (!target.kind().equals("Default")
                    && navigationOnlyClient(target.clientId())
                    && (!navigation || !registry.isEmpty())) {
                return navigationFailure(actions, "browser-automation-unavailable", "The selected client supports native navigation only; existing desktop tabs cannot move there.");
            }
        }
        if (!navigation && !resolves(target) && clients.navigationReachable(target)) {
            return navigationFailure(actions, "browser-automation-unavailable", "Only native navigation is available on this client; page automation requires a desktop.");
        }
        String executedOn = null;
        if (claiming) {
            Map<?, ?> route = (Map<?, ?>) ((List<?>) clients.snapshot(List.of(target)).get("routes"))
                    .getFirst();
            executedOn = route.get("error") == null ? (String) route.get("clientId") : null;
            if (executedOn != null) {
                var claimed = new HashSet<String>();
                for (Object a : actions) {
                    Map<?, ?> m = (Map<?, ?>) a;
                    String id = m.get("tabId") instanceof String s ? s : tabId;
                    if (id == null) {
                        continue;
                    }
                    if ("claimTab".equals(m.get("action"))) {
                        claimed.add(id);
                    } else if (!claimed.contains(id)) {
                        String dest = executedOn;
                        if (registry.stream().anyMatch(t -> t.tabId.equals(id) && !t.hostClientId.equals(dest))) {
                            return navigationFailure(actions, "browser-mixed-hosts", "Actions in a claim batch must address its destination host or follow a claim of that tab.");
                        }
                    }
                }
            }
        }
        var claims = new ArrayList<String>();
        for (Object a : actions) {
            if (a instanceof Map<?, ?> m && "claimTab".equals(m.get("action"))) {
                String id = m.get("tabId") instanceof String s ? s : tabId;
                if (id != null) {
                    claims.add(id);
                }
            }
        }
        var forwarded = new LinkedHashMap<String, Object>();
        forwarded.put("actions", actions);
        if (tabId != null) {
            forwarded.put("tabId", tabId);
        }
        if (agentId != null) {
            forwarded.put("agentId", agentId);
        }
        forwarded.put("workspaceId", workspaceId);
        Object response;
        try {
            response = clients.dispatch("browser.exec", forwarded, target);
        } catch (DispatchError e) {
            if (e.kind.equals("NoClient")) {
                throw RpcException.internal("browser.exec: no client connected");
            }
            throw RpcException.internal("browser.exec: " + dispatchMessage(e));
        }
        if (executedOn != null && response instanceof Map<?, ?> r && r.get("results") instanceof List<?> results) {
            for (Object x : results) {
                if (x instanceof Map<?, ?> m
                        && "claimTab".equals(m.get("action"))
                        && Boolean.TRUE.equals(m.get("success"))
                        && m.get("result") instanceof Map<?, ?> res
                        && res.get("tabId") instanceof String id
                        && claims.contains(id)) {
                    claimMigrate(id, executedOn, agentId);
                }
            }
        }
        try {
            return shapeAgentResult(response, actions.size());
        } catch (ShapeError e) {
            throw RpcException.internal(e.getMessage());
        }
    }

    private boolean resolves(Target target) {
        try {
            clients.resolve(target);
            return true;
        } catch (DispatchError e) {
            return false;
        }
    }

    /** {@code shape_agent_result}: structured per-action failures stay data. */
    static Object shapeAgentResult(Object response, int requested) {
        if (response instanceof Map<?, ?> obj
                && Boolean.FALSE.equals(obj.get("success"))
                && obj.get("results") instanceof List<?> results
                && !results.isEmpty()) {
            if (requested == 1) {
                return results.getFirst();
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("success", false);
            out.put("results", results);
            out.put("error", obj.get("error"));
            return out;
        }
        return shapeResult(response);
    }

    /**
     * {@code browser_tab_claim_migrate}: re-home a claimed tab to the
     * workspace's driving client as of now, owned by the agent.
     */
    private void claimMigrate(String tabId, String executedOn, String agentId) {
        gate.lock();
        try {
            Tab current = get(tabId);
            if (current == null) {
                return;
            }
            if (current.navigationOnly) {
                throw agentInvalid("native browser tabs cannot be claimed for automation");
            }
            for (int attempt = 1; ; attempt++) {
                String pinned;
                try {
                    pinned = pin(current.workspaceId);
                } catch (NotFound e) {
                    pinned = null;
                }
                Target target = pinned != null
                        ? Target.pinned(pinned)
                        : (Target) browserRoute(current.workspaceId)[0];
                String resolved;
                try {
                    resolved = (String) clients.resolve(target).get("clientId");
                } catch (DispatchError e) {
                    resolved = null;
                }
                String newHost = resolved != null
                        ? resolved
                        : target.kind().equals("Default") ? executedOn : target.clientId();
                if (navigationOnlyClient(newHost)) {
                    throw agentInvalid("native browser clients cannot host automation tabs");
                }
                String expected = pinned;
                Object[] moved;
                try {
                    moved = repo(
                            db -> {
                                Tab t = fetch(db, tabId);
                                if (t == null || t.closed) {
                                    return null;
                                }
                                var pinRows = store.rows(db, "SELECT browser_client_id FROM workspace WHERE id = ?", t.workspaceId);
                                String stored = pinRows.isEmpty() ? null : (String) pinRows.getFirst().get("browser_client_id");
                                if (!Objects.equals(stored, expected)) {
                                    throw new PinMoved();
                                }
                                var changes = new LinkedHashMap<String, Object>();
                                boolean hostChanges = !t.hostClientId.equals(newHost);
                                if (hostChanges) {
                                    changes.put("hostClientId", newHost);
                                    if (t.displayed != null) {
                                        changes.put("displayed", null);
                                    }
                                }
                                if (agentId != null && !agentId.equals(t.ownerAgentId)) {
                                    changes.put("ownerAgentId", agentId);
                                }
                                if (changes.isEmpty()) {
                                    return null;
                                }
                                t.hostClientId = newHost;
                                if (hostChanges) {
                                    t.displayed = null;
                                }
                                if (agentId != null) {
                                    t.ownerAgentId = agentId;
                                }
                                t.updatedAt = Ids.now();
                                store.exec(db, "UPDATE browser_tab SET host_client_id = ?, owner_agent_id = ?, updated_at = ? WHERE tab_id = ? AND closed_at IS NULL", t.hostClientId, t.ownerAgentId, t.updatedAt, t.tabId);
                                return new Object[] {t, changes};
                            });
                } catch (PinMoved e) {
                    if (attempt < 3) {
                        continue;
                    }
                    var current2 = new LinkedHashMap<String, Object>();
                    current2.put("browserClientId", pin(current.workspaceId));
                    throw RpcException.conflict(current2);
                }
                if (moved != null) {
                    if (((Map<?, ?>) moved[1]).containsKey("hostClientId")) {
                        displayed.remove(tabId);
                    }
                    @SuppressWarnings("unchecked")
                    var changes = (Map<String, Object>) moved[1];
                    tabEvent("browser:tab-updated", newHost, (Tab) moved[0], changes);
                }
                return;
            }
        } finally {
            gate.unlock();
        }
    }

    static final class PinMoved extends RuntimeException {
        PinMoved() {
            super(null, null, false, false);
        }
    }

    /** {@code browser_clients_state}: {@code ws.browser.clients()}. */
    Map<String, Object> clientsState(String workspaceId) {
        Object[] route = browserRoute(workspaceId);
        Target target = (Target) route[0];
        var snap = clients.snapshot(List.of(Target.DEFAULT, target));
        @SuppressWarnings("unchecked")
        var routes = (List<Map<String, Object>>) snap.get("routes");
        var shaped = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 2; i++) {
            Target t = i == 0 ? Target.DEFAULT : target;
            var r = new LinkedHashMap<>(routes.get(i));
            if (r.get("connectionId") == null && r.get("clientId") instanceof String id && !t.kind().equals("Default")) {
                var err = DispatchError.offline(id, (String) r.get("name"),
                        t.kind().equals("Pinned"));
                r.put("error", dispatchMessage(err));
            }
            shaped.add(r);
        }
        var workspace = shaped.get(1);
        workspace.put("source",
                target.kind().equals("Preferred") && !target.preferred().contains(workspace.get("clientId"))
                        ? "default"
                        : route[1]);
        var out = new LinkedHashMap<String, Object>();
        out.put("clients", snap.get("clients"));
        out.put("unpinned", shaped.get(0));
        out.put("workspace", workspace);
        return out;
    }
}
