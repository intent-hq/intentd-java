package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpRequest.Builder;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandler;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.McpConnection.Failure;
import dev.intentapp.intentd.service.Plugins.Loaded;
import dev.intentapp.intentd.service.Plugins.McpServer;
import dev.intentapp.intentd.service.SerdeJson.Error;
import dev.intentapp.intentd.store.Store;

/**
 * External MCP servers (intentd {@code mcp_servers.rs}, PROTOCOL §5.22): the
 * configs live in the sensitive {@code mcp.servers} secret (env / headers
 * redacted over the wire), plugin servers are derived on every read, and the
 * hub spawns stdio servers (MCP handshake over newline JSON-RPC), probes
 * remote http / sse endpoints, pings and re-probes them every 30 s and
 * publishes {@code mcp.servers:status-changed} on every transition. Also
 * {@code mcp.oauth.*} and {@code mcp.testConnection}.
 */
public final class McpService {
    static final String SETTING_KEY = "mcp.servers";
    static final String MCP_PROTOCOL_VERSION = "2024-11-05";
    static final String MCP_HTTP_PROTOCOL_VERSION = "2025-03-26";
    static final String MCP_MODERN_PROTOCOL_VERSION = "2026-07-28";
    private static final String META_PROTOCOL_VERSION = "io.modelcontextprotocol/protocolVersion";
    private static final String META_CLIENT_INFO = "io.modelcontextprotocol/clientInfo";
    private static final String META_CLIENT_CAPABILITIES = "io.modelcontextprotocol/clientCapabilities";
    private static final String MCP_EVENTS_EXTENSION_ID = "io.modelcontextprotocol/events";
    private static final long ERR_HEADER_MISMATCH = -32020L;
    private static final long ERR_MISSING_REQUIRED_CAPABILITY = -32021L;
    private static final long ERR_UNSUPPORTED_PROTOCOL_VERSION = -32022L;
    static final Duration HANDSHAKE_TIMEOUT = Duration.ofSeconds(10);
    static final Duration PROBE_TIMEOUT = Duration.ofSeconds(15);
    static final Duration PING_TIMEOUT = Duration.ofSeconds(5);
    static final Duration TOOL_TIMEOUT = Duration.ofSeconds(30);
    static final Duration TOOL_TIMEOUT_CAP = Duration.ofSeconds(55);
    static final String HTTP_ACCEPT = "application/json, text/event-stream";
    static final long HEALTH_INTERVAL_MS = envLong("INTENTD_MCP_HEALTH_INTERVAL_MS", 30_000);
    static final int MAX_FAILURES = 3;
    static final long TERM_GRACE_MS = 500;
    static final long REAP_POLL_MS = 25;
    static final String STATUS_CHANGED = "mcp.servers:status-changed";

    private static long envLong(String name, long fallback) {
        String v = System.getenv(name);
        try {
            return v == null || v.isBlank()
                    ? fallback
                    : Long.parseLong(v.strip());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    // ---- domain errors ---------------------------------------------------------------------

    /** intentd's {@code Error} kinds this module raises. */
    enum Kind {
        INVALID,
        NOT_FOUND,
        INTERNAL,
        UNSUPPORTED
    }

    static final class Fail extends RuntimeException {
        final Kind kind;

        Fail(Kind kind, String message) {
            super(message, null, false, false);
            this.kind = kind;
        }

        /** The error's {@code Display}. */
        String display() {
            return switch (kind) {
                case INVALID -> "invalid params: " + getMessage();
                case NOT_FOUND -> "not found: " + getMessage();
                case INTERNAL -> "internal error: " + getMessage();
                case UNSUPPORTED -> "unsupported: " + getMessage();
            };
        }
    }

    static Fail invalid(String m) {
        return new Fail(Kind.INVALID, m);
    }

    static Fail notFound(String m) {
        return new Fail(Kind.NOT_FOUND, m);
    }

    static Fail internal(String m) {
        return new Fail(Kind.INTERNAL, m);
    }

    /** {@code domain_to_rpc}. */
    static RpcException domain(Fail f) {
        return switch (f.kind) {
            case INVALID -> RpcException.invalidParams(f.display());
            case NOT_FOUND -> RpcException.notFound(f.display());
            case INTERNAL -> RpcException.internal(f.getMessage());
            case UNSUPPORTED -> RpcException.unsupported(f.getMessage());
        };
    }

    /** The router arms that pass InvalidParams / NotFound through raw. */
    static RpcException raw(Fail f, boolean invalidRaw) {
        if (f.kind == Kind.NOT_FOUND) {
            return RpcException.notFound(f.getMessage());
        }
        if (f.kind == Kind.INVALID && invalidRaw) {
            return RpcException.invalidParams(f.getMessage());
        }
        return domain(f);
    }

    // ---- state -----------------------------------------------------------------------------

    private final SecretStore secrets;
    private final Store store;
    private final EventBus events;
    private volatile SettingsService settings;
    private final McpOauth oauth;
    private volatile McpEventsService mcpEvents;
    private volatile McpElicitationService elicitation;
    private final AtomicLong nextModernHttpRpcId = new AtomicLong(1);

    public void useEvents(McpEventsService mcpEvents) {
        this.mcpEvents = mcpEvents;
    }

    public void useElicitation(McpElicitationService elicitation) {
        this.elicitation = elicitation;
    }

    McpEventsService eventsService() {
        return mcpEvents;
    }

    private final ReentrantLock mutations = new ReentrantLock();
    private final Map<String, Running> servers = new HashMap<>();
    private final AtomicLong nextGeneration = new AtomicLong(1);
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final ExecutorService probes = Executors.newVirtualThreadPerTaskExecutor();

    public McpService(SecretStore secrets, Store store, EventBus events) {
        this.secrets = secrets;
        this.store = store;
        this.events = events;
        this.oauth = new McpOauth(store);
    }

    public void useSettings(SettingsService settings) {
        this.settings = settings;
    }

    enum Runtime {
        STDIO,
        REMOTE,
        FAILED_STDIO
    }

    private static final class Running {
        Map<String, Object> config;
        Runtime runtime;
        Process process;
        long pid;
        McpConnection conn;
        Map<String, Object> status;
        int failures;
        long generation;
        volatile boolean modern;
    }

    public void register(Router router) {
        router.register("mcp.servers.list", (p, c) -> {
            try {
                return list(p.raw().get("workspaceId") instanceof String s && !s.isEmpty()
                        ? s
                        : null);
            } catch (Fail f) {
                throw domain(f);
            }
        });
        router.register("mcp.servers.create",
                (p, c) -> {
                    requirePresent(p, "config");
                    return locked(() -> create(p.raw().get("config")),
                            true);
                });
        router.register("mcp.servers.update",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    requirePresent(p, "config");
                    return locked(() -> update(id, p.raw().get("config")),
                            true);
                });
        router.register("mcp.servers.delete",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    return locked(() -> delete(id), false);
                });
        router.register(
                "mcp.servers.toggle",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    if (!(p.raw().get("enabled") instanceof Boolean enabled)) {
                        throw RpcException.invalidParams("enabled is required");
                    }
                    Object ws = p.raw().get("workspaceId");
                    if (ws != null && !(ws instanceof String s && !s.isEmpty())) {
                        throw RpcException.invalidParams("workspaceId must be a non-empty string");
                    }
                    return locked(() -> ws == null ? toggle(id, enabled) : toggleWorkspace((String) ws, id, enabled), true);
                });
        router.register("mcp.servers.restart",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    return locked(() -> restart(id), false);
                });
        router.register("mcp.servers.getStatus",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    try {
                        return getStatus(id);
                    } catch (Fail f) {
                        throw raw(f, false);
                    }
                });
        router.register("mcp.oauth.list", (p, c) -> oauth.list());
        router.register("mcp.oauth.get", (p, c) -> oauth.get(requireStr(p, "serverId")));
        router.register("mcp.oauth.set",
                (p, c) -> {
                    String id = requireStr(p, "serverId");
                    requirePresent(p, "tokenBag");
                    return oauth.set(id, p.raw().get("tokenBag"));
                });
        router.register("mcp.oauth.delete", (p, c) -> oauth.delete(requireStr(p, "serverId")));
        router.register(
                "mcp.testConnection",
                (p, c) -> {
                    String url = requireStr(p, "url");
                    if (url.strip().isEmpty()) {
                        throw RpcException.invalidParams("url is required");
                    }
                    Object headers = p.raw().get("headers");
                    String serverName = p.raw().get("serverName") instanceof String s ? s : null;
                    return testConnectionRpc(url, headers, serverName);
                });
    }

    private interface Op {
        Object run();
    }

    /** Mutations are serialized (intentd's {@code mcp.servers} account gate). */
    private Object locked(Op op, boolean invalidRaw) {
        mutations.lock();
        try {
            return op.run();
        } catch (Fail f) {
            throw raw(f, invalidRaw);
        } finally {
            mutations.unlock();
        }
    }

    private static void requirePresent(Params p, String name) {
        if (p.raw().get(name) == null) {
            throw RpcException.invalidParams("Missing required parameter: " + name);
        }
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    // ---- status values ---------------------------------------------------------------------

    static Map<String, Object> statusValue(String id, String state, Long pid,
            Long toolCount, String lastError, Long startedAt) {
        var m = new LinkedHashMap<String, Object>();
        m.put("serverId", id);
        m.put("state", state);
        if (pid != null) {
            m.put("pid", pid);
        }
        if (toolCount != null) {
            m.put("toolCount", toolCount);
        }
        if (lastError != null) {
            m.put("lastError", lastError);
        }
        if (startedAt != null) {
            m.put("startedAt", startedAt);
        }
        return m;
    }

    static Map<String, Object> stopped(String id) {
        return statusValue(id, "stopped", null, null, null, null);
    }

    static Map<String, Object> error(String id, String lastError) {
        return statusValue(id, "error", null, null, lastError, null);
    }

    static Map<String, Object> authRequired(String id, String lastError) {
        return statusValue(id, "auth_required", null, null, lastError, null);
    }

    static String configId(Map<String, Object> config) {
        return config.get("id") instanceof String s ? s : "";
    }

    // ---- config helpers --------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    static Map<String, Object> deepCopy(Map<String, Object> m) {
        return (Map<String, Object>) Json.parse(Json.write(m));
    }

    /** {@code redact_config}: every env / headers value becomes the placeholder. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> redact(Map<String, Object> config) {
        var c = deepCopy(config);
        for (String key : List.of("env", "headers")) {
            if (c.get(key) instanceof Map<?, ?> obj) {
                ((Map<String, Object>) obj).replaceAll((k, v) -> SettingsService.REDACTED);
            }
        }
        return c;
    }

    /** {@code merge_redacted_secrets}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> mergeRedacted(Map<String, Object> incoming, Map<String, Object> stored) {
        for (String key : List.of("env", "headers")) {
            if (!(incoming.get(key) instanceof Map<?, ?> raw)) {
                continue;
            }
            var obj = (Map<String, Object>) raw;
            Map<String, Object> storedObj = stored.get(key) instanceof Map<?, ?> s ? (Map<String, Object>) s : null;
            var it = obj.entrySet().iterator();
            while (it.hasNext()) {
                var e = it.next();
                if (!SettingsService.REDACTED.equals(e.getValue())) {
                    continue;
                }
                if (storedObj != null && storedObj.containsKey(e.getKey())) {
                    e.setValue(storedObj.get(e.getKey()));
                } else {
                    it.remove();
                }
            }
        }
        return incoming;
    }

    @SuppressWarnings("unchecked")
    static void rejectRedacted(Map<String, Object> config) {
        for (String key : List.of("env", "headers")) {
            if (config.get(key) instanceof Map<?, ?> obj) {
                for (var e : ((Map<String, Object>) obj).entrySet()) {
                    if (SettingsService.REDACTED.equals(e.getValue())) {
                        throw invalid(key + "." + e.getKey() + " must not be the redaction placeholder");
                    }
                }
            }
        }
    }

    /**
     * {@code normalize_config}: id (generated {@code srv-xxxxxxxx}), transport,
     * name, enabled.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> normalize(Object raw, String forcedId) {
        if (!(raw instanceof Map<?, ?> m)) {
            throw invalid("config must be an object");
        }
        var obj = deepCopy((Map<String, Object>) m);
        String id = forcedId != null
                ? forcedId
                : obj.get("id") instanceof String s && !s.isEmpty()
                        ? s
                        : "srv-" + UUID.randomUUID()
                                       .toString()
                                       .replace("-", "")
                                       .substring(0, 8);
        obj.put("id", id);
        String transport = obj.get("transport") instanceof String t ? t : "stdio";
        if (!List.of("stdio", "http", "sse").contains(transport)) {
            throw invalid("invalid transport: " + transport);
        }
        obj.put("transport", transport);
        if (transport.equals("stdio")) {
            if (!(obj.get("command") instanceof String c && !c.isEmpty())) {
                throw invalid("stdio server requires a non-empty command");
            }
        } else if (!(obj.get("url") instanceof String u && !u.isEmpty())) {
            throw invalid(transport + " server requires a url");
        }
        if (!(obj.get("name") instanceof String n && !n.isEmpty())) {
            obj.put("name", id);
        }
        if (!(obj.get("enabled") instanceof Boolean)) {
            obj.put("enabled", false);
        }
        return obj;
    }

    static void rejectPluginServer(String id) {
        if (!id.startsWith(Plugins.MCP_ID_PREFIX)) {
            return;
        }
        String plugin = mcpIdPlugin(id);
        throw invalid(plugin != null ? "mcp server " + id + " comes from plugin `" + plugin + "`; change the plugin instead" : "mcp server ids starting with `" + Plugins.MCP_ID_PREFIX + "` are reserved");
    }

    /** {@code mcp_id_plugin}. */
    static String mcpIdPlugin(String id) {
        if (!id.startsWith(Plugins.MCP_ID_PREFIX)) {
            return null;
        }
        String rest = id.substring(Plugins.MCP_ID_PREFIX.length());
        int slash = rest.indexOf('/');
        return slash < 0 ? null : rest.substring(0, slash);
    }

    // ---- settings --------------------------------------------------------------------------

    boolean enableUserServers() {
        Object v = settings == null ? null : settings.effective("mcp.enableUserServers");
        return !(v instanceof Boolean b) || b;
    }

    List<String> disabledServers() {
        Object v = settings == null ? null : settings.effective("mcp.disabledServers");
        var out = new ArrayList<String>();
        if (v instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String s) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    private void setDisabledServers(List<String> list) {
        if (settings != null) {
            settings.applyInternal("mcp.disabledServers", new ArrayList<Object>(list));
        }
    }

    // ---- stored configs --------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    Map<String, Object> readConfigs() {
        String raw = secrets.load(SETTING_KEY);
        var out = new LinkedHashMap<String, Object>();
        if (raw == null) {
            return out;
        }
        try {
            if (SerdeJson.parse(raw) instanceof Map<?, ?> m) {
                out.putAll((Map<String, Object>) m);
            }
        } catch (RuntimeException e) {
            // garbled: empty
        }
        return out;
    }

    private void writeConfigs(Map<String, Object> configs) {
        try {
            secrets.store(SETTING_KEY, Json.write(configs));
        } catch (IOException e) {
            throw internal("secret store write failed: " + FileService.ioText(e));
        }
    }

    /** {@code read_all_configs}: the user's configs plus enabled plugins' servers. */
    @SuppressWarnings("unchecked")
    Map<String, Object> readAllConfigs(List<String> disabled) {
        Map<String, Object> configs = readConfigs();
        var taken = new HashSet<String>();
        for (Object c : configs.values()) {
            if (c instanceof Map<?, ?> m && m.get("name") instanceof String n) {
                taken.add(n);
            }
        }
        List<Loaded> plugins;
        try {
            plugins = Plugins.enabledUserPlugins();
        } catch (RuntimeException e) {
            plugins = List.of();
        }
        for (Loaded p : plugins) {
            if (!p.mcpServers().isEmpty()) {
                try {
                    Files.createDirectories(p.dataDir());
                } catch (IOException e) {
                    System.err.println("cannot create PLUGIN_DATA for " + p.name() + ": " + e.getMessage());
                }
            }
        }
        for (var e : pluginConfigs(plugins).entrySet()) {
            var config = (Map<String, Object>) e.getValue();
            if (disabled.contains(e.getKey())) {
                config.put("enabled", false);
            }
            String name = config.get("name") instanceof String n ? n : "";
            if (taken.contains(name) || configs.containsKey(e.getKey())) {
                continue;
            }
            configs.put(e.getKey(), config);
        }
        return configs;
    }

    /** {@code normalize_spaced_bridge_command} + {@code mcp_configs}. */
    static Map<String, Object> pluginConfigs(List<Loaded> plugins) {
        String prop = System.getProperty("intentd.executable");
        String exe = prop != null && !prop.isEmpty()
                ? prop
                : ProcessHandle.current()
                        .info()
                        .command()
                        .orElse("intentd");
        String launcher = exe;
        var launcherEnv = new TreeMap<String, String>(Plugins::byteOrder);
        Path exePath = Path.of(exe);
        if (exe.codePoints().anyMatch(Plugins::rustWhitespace)
                && exePath.isAbsolute()
                && exePath.getParent() != null
                && exePath.getFileName()
                          .toString()
                          .codePoints()
                          .noneMatch(Plugins::rustWhitespace)) {
            launcher = exePath.getFileName().toString();
            var entries = new ArrayList<String>();
            entries.add(exePath.getParent().toString());
            String path = System.getenv("PATH");
            if (path != null) {
                for (String p : path.split(":")) {
                    if (!p.isEmpty()) {
                        entries.add(p);
                    }
                }
            }
            launcherEnv.put("PATH", String.join(":", entries));
        }
        var out = new LinkedHashMap<String, Object>();
        for (Loaded plugin : plugins) {
            for (var e : plugin.mcpServers().entrySet()) {
                String server = e.getKey();
                McpServer config = e.getValue();
                String id = Plugins.MCP_ID_PREFIX + plugin.name() + "/" + server;
                var value = new LinkedHashMap<String, Object>();
                if (config.transport().equals("stdio")) {
                    var env = new TreeMap<String, String>(Plugins::byteOrder);
                    env.putAll(launcherEnv);
                    env.putAll(config.env());
                    env.put(Plugins.ROOT_VAR, plugin.root().toString());
                    env.put(Plugins.DATA_VAR, plugin.dataDir().toString());
                    var launch = new ArrayList<Object>(
                            List.of(
                                    "plugin-exec",
                                    "--cwd",
                                    config.cwd().toString(),
                                    "--",
                                    config.command()));
                    launch.addAll(config.args());
                    value.put("transport", "stdio");
                    value.put("command", launcher);
                    value.put("args", launch);
                    value.put("env", new LinkedHashMap<String, Object>(env));
                } else {
                    value.put("transport", config.transport().equals("sse") ? "sse" : "http");
                    value.put("url", config.url());
                    if (!config.headers().isEmpty()) {
                        value.put("headers", new LinkedHashMap<String, Object>(config.headers()));
                    }
                }
                value.put("id", id);
                value.put("name", Plugins.mcpServerName(plugin.name(), server));
                value.put("enabled", true);
                value.put("plugin", plugin.name());
                out.put(id, value);
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requireConfig(String id) {
        Object c = readAllConfigs(disabledServers()).get(id);
        if (!(c instanceof Map<?, ?> m)) {
            throw notFound("mcp server not found: " + id);
        }
        return (Map<String, Object>) m;
    }

    // ---- service methods -------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    Map<String, Object> list(String workspaceId) {
        var configs = readAllConfigs(disabledServers());
        var list = new ArrayList<Map<String, Object>>();
        for (Object c : configs.values()) {
            if (c instanceof Map<?, ?> m) {
                list.add(redact((Map<String, Object>) m));
            }
        }
        list.sort((a, b) -> Plugins.byteOrder(configId(a), configId(b)));
        if (workspaceId != null) {
            List<String> off = store.tx(db -> store.workspaceMcpDisabled(db, workspaceId));
            for (var s : list) {
                s.put("workspaceDisabled", off.contains(configId(s)));
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("servers", new ArrayList<Object>(list));
        return out;
    }

    Map<String, Object> create(Object config) {
        var normalized = normalize(config, null);
        rejectRedacted(normalized);
        String id = configId(normalized);
        rejectPluginServer(id);
        var configs = readConfigs();
        if (configs.containsKey(id)) {
            throw invalid("mcp server already exists: " + id);
        }
        configs.put(id, normalized);
        writeConfigs(configs);
        return Map.of("server", redact(normalized));
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> update(String id, Object config) {
        rejectPluginServer(id);
        var configs = readConfigs();
        if (!(configs.get(id) instanceof Map<?, ?> stored)) {
            throw notFound("mcp server not found: " + id);
        }
        var normalized = mergeRedacted(normalize(config, id), (Map<String, Object>) stored);
        configs.put(id, normalized);
        writeConfigs(configs);
        boolean enabled = Boolean.TRUE.equals(normalized.get("enabled")) && enableUserServers() && !disabledServers().contains(id);
        if (enabled) {
            restartServer(normalized, true);
        } else {
            stop(id);
        }
        return Map.of("server", redact(normalized));
    }

    Map<String, Object> delete(String id) {
        rejectPluginServer(id);
        var configs = readConfigs();
        if (configs.remove(id) == null) {
            throw notFound("mcp server not found: " + id);
        }
        stop(id);
        writeConfigs(configs);
        return Map.of("success", true);
    }

    Map<String, Object> toggleWorkspace(String workspaceId, String id, boolean enabled) {
        requireConfig(id);
        boolean exists = store.tx(db -> store.setWorkspaceMcpDisabled(db, workspaceId, id, !enabled,
                Ids.now()));
        if (!exists) {
            throw notFound("workspace " + workspaceId);
        }
        if (!enabled && elicitation != null) {
            elicitation.cancelForWorkspaceServer(workspaceId, id);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("status", status(id));
        out.put("workspaceDisabled", !enabled);
        var toggled = new LinkedHashMap<String, Object>();
        toggled.put("serverId", id);
        toggled.put("workspaceDisabled", !enabled);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", workspaceId);
        data.put("changes", Map.of("mcpServerToggled", toggled));
        events.publish("workspace:updated", workspaceId, data);
        return out;
    }

    Map<String, Object> toggle(String id, boolean enabled) {
        var config = requireConfig(id);
        config.put("enabled", enabled);
        if (mcpIdPlugin(id) == null) {
            var configs = readConfigs();
            configs.put(id, config);
            writeConfigs(configs);
        }
        var disabled = disabledServers();
        boolean present = disabled.contains(id);
        if (enabled) {
            disabled.removeIf(id::equals);
        } else if (!present) {
            disabled.add(id);
        }
        setDisabledServers(disabled);
        Map<String, Object> st;
        if (enabled) {
            st = start(config, enableUserServers());
        } else {
            stop(id);
            st = stopped(id);
        }
        return Map.of("status", st);
    }

    Map<String, Object> restart(String id) {
        var config = requireConfig(id);
        return Map.of("status", restartServer(config, enableUserServers()));
    }

    Map<String, Object> getStatus(String id) {
        requireConfig(id);
        return Map.of("status", status(id));
    }

    // ---- boot / plugins / shutdown --------------------------------------------------------

    /**
     * {@code start_enabled}: start every eligible server, re-checking
     * eligibility around each start.
     */
    public void startEnabled() {
        if (stopping.get() || !enableUserServers()) {
            return;
        }
        for (String id : new ArrayList<>(readAllConfigs(disabledServers()).keySet())) {
            if (stopping.get()) {
                break;
            }
            var config = eligibleConfig(id);
            if (config == null || stopping.get()) {
                continue;
            }
            start(config, true);
            if (stopping.get()) {
                break;
            }
            var current = eligibleConfig(id);
            if (current == null) {
                stop(id);
            } else if (!current.equals(config)) {
                start(current, true);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> eligibleConfig(String id) {
        if (!enableUserServers() || disabledServers().contains(id)) {
            return null;
        }
        Object c = readAllConfigs(disabledServers()).get(id);
        if (!(c instanceof Map<?, ?> m) || !Boolean.TRUE.equals(m.get("enabled"))) {
            return null;
        }
        return (Map<String, Object>) m;
    }

    /** {@code sync_plugin_servers}: after a plugin change. */
    public void syncPluginServers(String refresh) {
        if (stopping.get()) {
            return;
        }
        mutations.lock();
        try {
            Map<String, Map<String, Object>> tracked = trackedConfigs();
            var ids = new TreeSet2();
            for (String id : tracked.keySet()) {
                ids.add(id);
            }
            for (String id : readAllConfigs(disabledServers()).keySet()) {
                ids.add(id);
            }
            for (String id : ids.sorted()) {
                if (mcpIdPlugin(id) == null) {
                    continue;
                }
                boolean forced = refresh != null && refresh.equals(mcpIdPlugin(id));
                var eligible = eligibleConfig(id);
                var current = tracked.get(id);
                if (eligible == null) {
                    if (current != null) {
                        stop(id);
                    }
                } else if (forced || !eligible.equals(current)) {
                    start(eligible, true);
                }
            }
        } finally {
            mutations.unlock();
        }
    }

    /** A byte-ordered id set. */
    private static final class TreeSet2 {
        private final TreeSet<String> set = new TreeSet<>(Plugins::byteOrder);

        void add(String s) {
            set.add(s);
        }

        List<String> sorted() {
            return new ArrayList<>(set);
        }
    }

    /** Starts the health monitor and, in the background, every enabled server. */
    public void startBackground() {
        Thread.ofVirtual()
                .name("mcp-boot")
                .start(() -> {
                    try {
                        startEnabled();
                    } catch (RuntimeException e) {
                        System.err.println("mcp boot start failed: " + e);
                    }
                });
        Thread.ofVirtual()
                .name("mcp-health")
                .start(() -> {
                    while (!stopping.get()) {
                        try {
                            Thread.sleep(HEALTH_INTERVAL_MS);
                        } catch (InterruptedException e) {
                            return;
                        }
                        if (stopping.get()) {
                            return;
                        }
                        try {
                            healthTick();
                        } catch (RuntimeException e) {
                            System.err.println("mcp health sweep failed: " + e);
                        }
                    }
                });
    }

    /** Reaps every running server (clean shutdown). */
    public void shutdown() {
        stopping.set(true);
        List<Running> victims;
        synchronized (servers) {
            victims = new ArrayList<>(servers.values());
            servers.clear();
        }
        for (Running r : victims) {
            reap(r);
        }
        probes.shutdownNow();
    }

    // ---- hub -------------------------------------------------------------------------------

    private void publish(Map<String, Object> status) {
        var data = new LinkedHashMap<String, Object>();
        data.put("serverId", status.get("serverId"));
        data.put("status", status);
        events.publish(STATUS_CHANGED, "", data);
    }

    // ---- tool forwarding (ws.mcp.*; remote agents' proxies) -------------------------------------

    /**
     * A remote agent's proxied {@code tools/call} (nodeProtocol 11) may run
     * this long.
     */
    static final Duration PROXY_TOOL_TIMEOUT = Duration.ofMinutes(10);

    private record Target(McpConnection conn, String url, Map<String, Object> config,
                          long generation, boolean modern) {}

    /**
     * {@code tool_target}: the live stdio connection, or the url of a running
     * {@code http} server. Untracked or not running is not-found; {@code sse}
     * takes no tool calls.
     */
    private Target toolTarget(String id) {
        synchronized (servers) {
            Running r = servers.get(id);
            if (r == null) {
                throw notFound("mcp server " + id + " is not running");
            }
            if (r.runtime == Runtime.STDIO) {
                if (r.conn == null) {
                    throw notFound("mcp server " + id + " is not running (state: error)");
                }
                return new Target(r.conn, null, r.config, r.generation, r.modern);
            }
            String transport = r.config.get("transport") instanceof String t ? t : "http";
            if (transport.equals("sse")) {
                throw new Fail(Kind.INVALID, "tool calls not supported over sse");
            }
            Object state = r.status.get("state");
            if (!"running".equals(state)) {
                throw notFound("mcp server "
                        + id
                        + " is not running (state: "
                        + (state == null ? "unknown" : state)
                        + ")");
            }
            if (!(r.config.get("url") instanceof String url) || url.isEmpty()) {
                throw invalid(transport + " server requires a url");
            }
            return new Target(null, url, r.config, r.generation, MODERN_HTTP_URLS.contains(url));
        }
    }

    boolean isRunning(String id) {
        try {
            toolTarget(id);
            return true;
        } catch (Fail f) {
            return f.kind != Kind.NOT_FOUND;
        }
    }

    private record ElicitationTarget(String workspaceId, String agentId, String serverId,
            String serverName) {}

    String serverDisplayName(String id) {
        synchronized (servers) {
            Running r = servers.get(id);
            if (r != null && r.config.get("name") instanceof String n && !n.isEmpty()) {
                return n;
            }
        }
        return id;
    }

    /**
     * {@code forward}: one tool request on the server's transport, bounded by
     * {@code timeout}.
     */
    Object forward(String id, String method, Object params,
                   Duration timeout) {
        return forward(id, method, params, timeout, null);
    }

    @SuppressWarnings("unchecked")
    Object forward(String id, String method, Object params,
                   Duration timeout, ElicitationTarget elicit) {
        Target t = toolTarget(id);
        boolean allowElicit = elicit != null && elicitation != null;
        if (t.conn() != null) {
            try {
                if ("tools/list".equals(method)) {
                    return stdioListToolsPaginated(t.conn(), t.modern(), timeout);
                }
                if (!t.modern()) {
                    return t.conn().request(method, params, timeout, true);
                }
                Map<String, Object> baseParams = params instanceof Map<?, ?> pm ? new LinkedHashMap<>((Map<String, Object>) pm) : new LinkedHashMap<>();
                Object currentParams = params;
                int round = 0;
                while (true) {
                    Object res = t.conn().request(method, withModernMeta(currentParams, allowElicit), timeout, true);
                    if (res instanceof Map<?, ?> rm && "input_required".equals(rm.get("resultType"))) {
                        if (!allowElicit) {
                            throw new Fail(Kind.UNSUPPORTED, "mcp " + method + " returned input_required in a non-interactive context");
                        }
                        if (round >= McpElicitationService.MAX_MRTR_ROUNDS) {
                            throw internal("mcp " + method + " exceeded maximum MRTR rounds (" + McpElicitationService.MAX_MRTR_ROUNDS + ")");
                        }
                        String reqState = rm.get("requestState") instanceof String s ? s : null;
                        currentParams = elicitation.resolveMrtrRetryParams(
                                baseParams,
                                rm.get("inputRequests"),
                                reqState,
                                elicit.workspaceId(),
                                elicit.agentId(),
                                elicit.serverId(),
                                elicit.serverName());
                        round++;
                        continue;
                    }
                    return res;
                }
            } catch (Failure e) {
                String m = e.getMessage() == null ? "" : e.getMessage();
                throw internal(m.contains("timed out") || m.contains("timeout")
                        ? "mcp " + method + " timed out"
                        : "mcp " + method + " failed: " + m);
            }
        }
        var headers = remoteHeaders(id, t.config());
        var client = client();
        if (t.modern()) {
            try {
                if ("tools/list".equals(method)) {
                    return modernHttpListToolsPaginated(client, t.url(), headers, timeout);
                }
                String toolName = "tools/call".equals(method) && params instanceof Map<?, ?> pm && pm.get("name") instanceof String n
                        ? n
                        : null;
                Map<String, Object> baseParams = params instanceof Map<?, ?> pm ? new LinkedHashMap<>((Map<String, Object>) pm) : new LinkedHashMap<>();
                Object currentParams = params;
                int round = 0;
                while (true) {
                    long rpcId = nextModernHttpRpcId.getAndIncrement();
                    var resp = postRpc(client, t.url(), headers, null, MCP_MODERN_PROTOCOL_VERSION,
                            method, toolName, rpc(rpcId, method, withModernMeta(currentParams, allowElicit)), timeout);
                    if (resp.statusCode() / 100 != 2) {
                        closeQuietly(resp);
                    }
                    checkStatus(resp.statusCode());
                    Object res = validateRpcResult(readRpcResponse(resp, rpcId), rpcId, method);
                    if (res instanceof Map<?, ?> rm && "input_required".equals(rm.get("resultType"))) {
                        if (!allowElicit) {
                            throw new Fail(Kind.UNSUPPORTED, "mcp " + method + " returned input_required in a non-interactive context");
                        }
                        if (round >= McpElicitationService.MAX_MRTR_ROUNDS) {
                            throw internal("mcp " + method + " exceeded maximum MRTR rounds (" + McpElicitationService.MAX_MRTR_ROUNDS + ")");
                        }
                        String reqState = rm.get("requestState") instanceof String s ? s : null;
                        currentParams = elicitation.resolveMrtrRetryParams(
                                baseParams,
                                rm.get("inputRequests"),
                                reqState,
                                elicit.workspaceId(),
                                elicit.agentId(),
                                elicit.serverId(),
                                elicit.serverName());
                        round++;
                        continue;
                    }
                    return res;
                }
            } catch (Fail f) {
                authFailed(id, t.generation(), f);
                throw f;
            }
        }
        var init = postRpc(client, t.url(), headers, null, null,
                initBody(), timeout);
        if (init.statusCode() / 100 != 2) {
            closeQuietly(init);
        }
        try {
            checkStatus(init.statusCode());
        } catch (Fail f) {
            authFailed(id, t.generation(), f);
            throw f;
        }
        String session = init.headers()
                             .firstValue("mcp-session-id")
                             .orElse(null);
        Object result = validateRpcResult(readRpcResponse(init, 1), 1, "initialize");
        String version = result instanceof Map<?, ?> m && m.get("protocolVersion") instanceof String v
                ? v
                : null;
        try {
            closeQuietly(postRpc(client, t.url(), headers, session, version,
                    rpc(null, "notifications/initialized", null), timeout));
        } catch (Fail ignored) {
            // The request below reports a dead session.
        }
        try {
            var resp = postRpc(client, t.url(), headers, session, version,
                    rpc(2L, method, params), timeout);
            if (resp.statusCode() / 100 != 2) {
                closeQuietly(resp);
            }
            checkStatus(resp.statusCode());
            return validateRpcResult(readRpcResponse(resp, 2), 2, method);
        } catch (Fail f) {
            authFailed(id, t.generation(), f);
            throw f;
        } finally {
            deleteSession(client, t.url(), headers, session, version);
        }
    }

    /**
     * A forwarded HTTP request that got 401/403 moves the tracked server to
     * auth_required.
     */
    private void authFailed(String id, long generation, Fail f) {
        if (!isAuthFailure(f)) {
            return;
        }
        Map<String, Object> status = null;
        synchronized (servers) {
            Running r = servers.get(id);
            if (r != null
                    && r.runtime == Runtime.REMOTE
                    && r.generation == generation
                    && !"auth_required".equals(r.status.get("state"))) {
                r.status = authRequired(id, f.getMessage());
                status = r.status;
            }
        }
        if (status != null) {
            publish(status);
        }
    }

    Object listTools(String id) {
        return forward(id, "tools/list", new LinkedHashMap<String, Object>(), TOOL_TIMEOUT);
    }

    Object callTool(String id, String tool, Object args,
                    Duration timeout) {
        return callTool(id, tool, args, timeout, null);
    }

    Object callTool(String id, String tool, Object args,
                    Duration timeout, ElicitationTarget elicit) {
        var params = new LinkedHashMap<String, Object>();
        params.put("name", tool);
        params.put("arguments", args == null ? new LinkedHashMap<String, Object>() : args);
        return forward(id, "tools/call", params, timeout, elicit);
    }

    /**
     * {@code require_agent_mcp}: {@code agentFeatures.mcpTools} and the
     * user-servers switch.
     */
    private void requireAgentMcp() {
        Object v = settings == null ? null : settings.effective("agentFeatures.mcpTools");
        if (Boolean.FALSE.equals(v)) {
            throw invalid("mcp: disabled in settings (agentFeatures.mcpTools = false)");
        }
        requireUserServers();
    }

    private void requireUserServers() {
        if (!enableUserServers()) {
            throw invalid("mcp: user servers disabled in settings (mcp.enableUserServers = false)");
        }
    }

    /**
     * {@code require_enabled_server}: defined, enabled, not globally or
     * workspace-disabled; its config.
     */
    private Map<String, Object> requireEnabledServer(String workspaceId, String id) {
        var config = requireConfig(id);
        if (!Boolean.TRUE.equals(config.get("enabled")) || disabledServers().contains(id)) {
            throw invalid("mcp server " + id + " is disabled");
        }
        if (workspaceId != null && store.tx(db -> store.workspaceMcpDisabled(db, workspaceId)).contains(id)) {
            throw invalid("mcp server " + id + " is disabled for this workspace");
        }
        return config;
    }

    /**
     * {@code ws.mcp.listServers}: a non-sensitive projection of every
     * configured server, by id.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> agentListServers(String workspaceId) {
        requireAgentMcp();
        List<String> off = workspaceId == null ? List.of() : store.tx(db -> store.workspaceMcpDisabled(db, workspaceId));
        var rows = new ArrayList<Map<String, Object>>();
        for (Object c : readAllConfigs(disabledServers()).values()) {
            if (!(c instanceof Map<?, ?> cm)) {
                continue;
            }
            var config = (Map<String, Object>) cm;
            String id = configId(config);
            var st = status(id);
            var m = new LinkedHashMap<String, Object>();
            m.put("id", id);
            m.put("name", config.get("name") instanceof String n ? n : id);
            m.put("transport", config.get("transport") instanceof String t ? t : "stdio");
            m.put("enabled", Boolean.TRUE.equals(config.get("enabled")));
            m.put("state", st.getOrDefault("state", "stopped"));
            if (st.get("toolCount") != null) {
                m.put("toolCount", st.get("toolCount"));
            }
            if (off.contains(id)) {
                m.put("workspaceDisabled", true);
            }
            rows.add(m);
        }
        rows.sort((a, b) -> Plugins.byteOrder(configId(a), configId(b)));
        return Map.of("servers", new ArrayList<Object>(rows));
    }

    Object agentListTools(String workspaceId, String id) {
        requireAgentMcp();
        requireEnabledServer(workspaceId, id);
        return listTools(id);
    }

    Object agentListEvents(String workspaceId, String id) {
        requireAgentMcp();
        requireEnabledServer(workspaceId, id);
        return forward(id, "events/list", new LinkedHashMap<String, Object>(), TOOL_TIMEOUT);
    }

    void requireAgentServerEnabled(String workspaceId, String id) {
        requireAgentMcp();
        requireEnabledServer(workspaceId, id);
    }

    Object agentCallTool(String workspaceId, String id, String tool,
                         Object args, Long timeoutMs) {
        return agentCallTool(workspaceId, null, id, tool, args, timeoutMs);
    }

    Object agentCallTool(String workspaceId, String agentId, String id,
                         String tool, Object args, Long timeoutMs) {
        requireAgentMcp();
        requireEnabledServer(workspaceId, id);
        Duration t = timeoutMs == null ? TOOL_TIMEOUT : Duration.ofMillis(timeoutMs);
        ElicitationTarget elicit = workspaceId != null
                        && agentId != null
                        && !agentId.isEmpty()
                        && elicitation != null
                ? new ElicitationTarget(workspaceId, agentId, id, serverDisplayName(id))
                : null;
        return callTool(id, tool, args,
                t.compareTo(TOOL_TIMEOUT_CAP) > 0 ? TOOL_TIMEOUT_CAP : t, elicit);
    }

    /**
     * A remote agent's proxied request (nodeProtocol 11): the launch's server
     * gates, then the hub must run it; its name.
     */
    String requireProxyServer(String workspaceId, String id) {
        requireUserServers();
        var config = requireEnabledServer(workspaceId, id);
        String name = config.get("name") instanceof String n && !n.isEmpty()
                ? n
                : id;
        if (!isRunning(id)) {
            throw invalid("mcp-proxy-unavailable: MCP server " + name + " is not running on the backend. Start it in Settings → MCP servers.");
        }
        return name;
    }

    /**
     * The user servers a remote agent of {@code workspaceId} gets proxied
     * (nodeProtocol 11): what a local agent's spawn merges (user servers on,
     * enabled, not disabled, a usable command or url, not the reserved
     * {@code workspace-mcp}), less those disabled for the workspace and
     * {@code sse} ones; {@code [{ name, serverId }]} by name.
     */
    @SuppressWarnings("unchecked")
    List<Object> proxiesFor(String workspaceId) {
        if (!enableUserServers()) {
            return List.of();
        }
        var disabled = disabledServers();
        List<String> off = workspaceId == null ? List.of() : store.tx(db -> store.workspaceMcpDisabled(db, workspaceId));
        var named = new TreeMap<String, String>();
        for (Object c : readAllConfigs(disabled).values()) {
            if (!(c instanceof Map<?, ?> cm)) {
                continue;
            }
            var config = (Map<String, Object>) cm;
            String id = configId(config);
            String transport = config.get("transport") instanceof String t ? t : "stdio";
            boolean usable = transport.equals("stdio")
                    ? config.get("command") instanceof String cmd && !cmd.isEmpty()
                    : transport.equals("http") && config.get("url") instanceof String u && !u.isEmpty();
            if (!Boolean.TRUE.equals(config.get("enabled"))
                    || disabled.contains(id)
                    || off.contains(id)
                    || !usable) {
                continue;
            }
            String name = config.get("name") instanceof String n && !n.isEmpty()
                    ? n
                    : id;
            if (!name.equals("workspace-mcp")) {
                named.put(name, id);
            }
        }
        var out = new ArrayList<Object>();
        named.forEach((name, id) -> out.add(Map.of("name", name, "serverId", id)));
        return out;
    }

    /** RpcException of a hub failure, as the bindings render it. */
    static RpcException asRpc(RuntimeException e) {
        if (e instanceof Fail f) {
            return domain(f);
        }
        return e instanceof RpcException r ? r : RpcException.internal(e.getMessage());
    }

    Map<String, Object> status(String id) {
        synchronized (servers) {
            Running r = servers.get(id);
            return r == null ? stopped(id) : new LinkedHashMap<>(r.status);
        }
    }

    private Map<String, Map<String, Object>> trackedConfigs() {
        synchronized (servers) {
            var out = new HashMap<String, Map<String, Object>>();
            servers.forEach((id, r) -> out.put(id, r.config));
            return out;
        }
    }

    private boolean stopInner(String id) {
        Running r;
        synchronized (servers) {
            r = servers.remove(id);
        }
        if (r == null) {
            return false;
        }
        reap(r);
        return true;
    }

    boolean stop(String id) {
        if (elicitation != null) {
            elicitation.cancelForServer(id);
        }
        boolean existed = stopInner(id);
        if (existed) {
            publish(stopped(id));
        }
        return existed;
    }

    private void register(String id, Running r) {
        Running displaced;
        synchronized (servers) {
            displaced = servers.put(id, r);
        }
        if (displaced != null) {
            reap(displaced);
        }
    }

    Map<String, Object> start(Map<String, Object> config, boolean enable) {
        String id = configId(config);
        stopInner(id);
        if (!enable) {
            var st = stopped(id);
            publish(st);
            return st;
        }
        String transport = config.get("transport") instanceof String t ? t : "stdio";
        if (!transport.equals("stdio")) {
            return startRemote(id, config);
        }
        var r = new Running();
        r.config = config;
        r.generation = nextGeneration.getAndIncrement();
        try {
            spawnStdio(config, r);
            r.runtime = Runtime.STDIO;
        } catch (Fail f) {
            r.runtime = Runtime.FAILED_STDIO;
            r.status = error(id, f.display());
        }
        register(id, r);
        publish(r.status);
        return new LinkedHashMap<>(r.status);
    }

    private Map<String, Object> startRemote(String id, Map<String, Object> config) {
        var r = new Running();
        r.config = config;
        r.runtime = Runtime.REMOTE;
        r.status = remoteProbeStatus(id, config);
        r.generation = nextGeneration.getAndIncrement();
        register(id, r);
        publish(r.status);
        return new LinkedHashMap<>(r.status);
    }

    Map<String, Object> restartServer(Map<String, Object> config, boolean enable) {
        stop(configId(config));
        return start(config, enable);
    }

    @SuppressWarnings("unchecked")
    private void spawnStdio(Map<String, Object> config, Running r) {
        String transport = config.get("transport") instanceof String t ? t : "stdio";
        if (!transport.equals("stdio")) {
            throw invalid("transport " + transport + " not supported (stdio only)");
        }
        if (!(config.get("command") instanceof String command && !command.isEmpty())) {
            throw invalid("stdio server requires a command");
        }
        var cmd = new ArrayList<String>();
        cmd.add(command);
        if (config.get("args") instanceof List<?> args) {
            for (Object a : args) {
                if (a instanceof String s) {
                    cmd.add(s);
                }
            }
        }
        var pb = new ProcessBuilder(Workloads.wrap(Workloads.Kind.MCP, cmd));
        if (config.get("env") instanceof Map<?, ?> env) {
            for (var e : ((Map<String, Object>) env).entrySet()) {
                pb.environment().put(e.getKey(),
                        e.getValue() instanceof String s ? s : Json.write(e.getValue()));
            }
        }
        Process p;
        try {
            p = pb.start();
        } catch (IOException e) {
            throw internal(command + ": " + FileService.ioText(e));
        }
        var conn = new McpConnection(p.getOutputStream(), p.getInputStream(), p.getErrorStream());
        Long tools;
        try {
            tools = handshake(conn, r);
        } catch (Fail f) {
            reapProcess(p);
            throw f;
        }
        r.process = p;
        r.pid = p.pid();
        r.conn = conn;
        r.status = statusValue(configId(config), "running", p.pid(), tools,
                null, System.currentTimeMillis());
    }

    private static Map<String, Object> clientInfo() {
        var m = new LinkedHashMap<String, Object>();
        m.put("name", "intentd");
        m.put("version", Version.DAEMON);
        return m;
    }

    private static Map<String, Object> modernMeta(boolean includeElicitation) {
        var caps = new LinkedHashMap<String, Object>();
        caps.put("extensions", Map.of(MCP_EVENTS_EXTENSION_ID, new LinkedHashMap<String, Object>()));
        if (includeElicitation) {
            var elicitCap = new LinkedHashMap<String, Object>();
            elicitCap.put("form", new LinkedHashMap<String, Object>());
            elicitCap.put("url", new LinkedHashMap<String, Object>());
            caps.put("elicitation", elicitCap);
        }
        var meta = new LinkedHashMap<String, Object>();
        meta.put(META_PROTOCOL_VERSION, MCP_MODERN_PROTOCOL_VERSION);
        meta.put(META_CLIENT_INFO, clientInfo());
        meta.put(META_CLIENT_CAPABILITIES, caps);
        return meta;
    }

    private static Map<String, Object> withModernMeta(Object params) {
        return withModernMeta(params, false);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> withModernMeta(Object params, boolean includeElicitation) {
        var out = params instanceof Map<?, ?> pm ? new LinkedHashMap<String, Object>((Map<String, Object>) pm) : new LinkedHashMap<String, Object>();
        out.put("_meta", modernMeta(includeElicitation));
        return out;
    }

    private static boolean isModernRpcErrorCode(long code) {
        return code == ERR_HEADER_MISMATCH || code == ERR_MISSING_REQUIRED_CAPABILITY || code == ERR_UNSUPPORTED_PROTOCOL_VERSION;
    }

    private static boolean isModernFailureMessage(String msg) {
        if (msg == null) {
            return false;
        }
        return msg.contains("JSON-RPC error -32020:") || msg.contains("JSON-RPC error -32021:") || msg.contains("JSON-RPC error -32022:");
    }

    private static boolean discoverSupportsModern(Object result) {
        if (!(result instanceof Map<?, ?> m) || !(m.get("supportedVersions") instanceof List<?> versions)) {
            return false;
        }
        return versions.contains(MCP_MODERN_PROTOCOL_VERSION);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> stdioListToolsPaginated(McpConnection conn, boolean modern, Duration timeout) throws Failure {
        var allTools = new ArrayList<Object>();
        Map<String, Object> lastPage = null;
        String cursor = modern ? "" : null;
        for (int page = 0; page < 64; page++) {
            var params = new LinkedHashMap<String, Object>();
            if (cursor != null) {
                params.put("cursor", cursor);
            }
            Object reqParams = modern ? withModernMeta(params) : params;
            Object v = conn.request("tools/list", reqParams, timeout, true);
            if (!(v instanceof Map<?, ?> m)) {
                var out = new LinkedHashMap<String, Object>();
                out.put("tools", allTools);
                return out;
            }
            lastPage = (Map<String, Object>) m;
            if (m.get("tools") instanceof List<?> l) {
                allTools.addAll(l);
            }
            String next = m.get("nextCursor") instanceof String nc && !nc.isEmpty()
                    ? nc
                    : null;
            if (next == null) {
                break;
            }
            cursor = next;
        }
        var out = lastPage != null ? new LinkedHashMap<String, Object>(lastPage) : new LinkedHashMap<String, Object>();
        out.put("tools", allTools);
        out.remove("nextCursor");
        return out;
    }

    private static Long handshake(McpConnection conn, Running r) {
        // Dual-era MCP 2026-07-28 negotiation (#4789): try server/discover first,
        // falling back to legacy initialize unless a modern-era error code is returned.
        try {
            Object discovered = conn.request("server/discover", withModernMeta(Map.of()), HANDSHAKE_TIMEOUT);
            if (discoverSupportsModern(discovered)) {
                r.modern = true;
                try {
                    var listed = stdioListToolsPaginated(conn, true, HANDSHAKE_TIMEOUT);
                    return listed.get("tools") instanceof List<?> l ? (long) l.size() : null;
                } catch (Failure e) {
                    return null;
                }
            }
        } catch (Failure e) {
            if (isModernFailureMessage(e.getMessage())) {
                throw internal("mcp server/discover failed: " + e.getMessage());
            }
        }
        r.modern = false;
        var init = new LinkedHashMap<String, Object>();
        init.put("protocolVersion", MCP_PROTOCOL_VERSION);
        init.put("capabilities", new LinkedHashMap<String, Object>());
        init.put("clientInfo", clientInfo());
        try {
            conn.request("initialize", init, HANDSHAKE_TIMEOUT);
        } catch (Failure e) {
            throw internal("mcp initialize failed: " + e.getMessage());
        }
        conn.notify("notifications/initialized", new LinkedHashMap<String, Object>());
        try {
            var listed = stdioListToolsPaginated(conn, false, HANDSHAKE_TIMEOUT);
            return listed.get("tools") instanceof List<?> l ? (long) l.size() : null;
        } catch (Failure e) {
            return null;
        }
    }

    private static void reap(Running r) {
        if (r.runtime == Runtime.STDIO && r.process != null) {
            reapProcess(r.process);
            r.conn.close();
        }
    }

    /**
     * SIGTERM to the process and its descendants, then SIGKILL after the grace
     * window.
     */
    static void reapProcess(Process p) {
        List<ProcessHandle> tree = new ArrayList<>(p.descendants().toList());
        p.destroy();
        tree.forEach(ProcessHandle::destroy);
        long deadline = System.currentTimeMillis() + TERM_GRACE_MS;
        while (p.isAlive() && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(REAP_POLL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (p.isAlive()) {
            p.destroyForcibly();
        }
        tree.forEach(h -> {
            if (h.isAlive()) {
                h.destroyForcibly();
            }
        });
        try {
            p.waitFor(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void healthTick() {
        List<Entry<String, Running>> targets;
        synchronized (servers) {
            targets = new ArrayList<>(servers.entrySet());
        }
        var remote = new ArrayList<Future<?>>();
        for (var e : targets) {
            if (stopping.get()) {
                break;
            }
            String id = e.getKey();
            Running r = e.getValue();
            if (r.runtime == Runtime.FAILED_STDIO) {
                continue;
            }
            if (r.runtime == Runtime.REMOTE) {
                Map<String, Object> config = r.config;
                remote.add(probes.submit(() -> reprobe(id, config)));
                continue;
            }
            boolean ok;
            if (r.modern) {
                if (r.process == null || !r.process.isAlive()) {
                    ok = false;
                } else {
                    try {
                        r.conn.request("server/discover", withModernMeta(Map.of()), PING_TIMEOUT);
                        ok = true;
                    } catch (Failure f) {
                        ok = false;
                    }
                }
            } else {
                try {
                    r.conn.request("ping", new LinkedHashMap<String, Object>(), PING_TIMEOUT);
                    ok = true;
                } catch (Failure f) {
                    ok = false;
                }
            }
            int failures;
            Map<String, Object> config;
            synchronized (servers) {
                Running cur = servers.get(id);
                if (cur == null) {
                    continue;
                }
                cur.failures = ok ? 0 : cur.failures + 1;
                failures = cur.failures;
                config = cur.config;
            }
            if (!ok && failures >= MAX_FAILURES && !stopping.get()) {
                System.err.println("mcp server " + id + " unhealthy; restarting");
                restartServer(config, true);
            }
        }
        for (Future<?> f : remote) {
            try {
                f.get();
            } catch (Exception ignored) {
                // a failed probe already stored its status
            }
        }
    }

    private void reprobe(String id, Map<String, Object> config) {
        var next = remoteProbeStatus(id, config);
        boolean changed;
        synchronized (servers) {
            Running r = servers.get(id);
            if (r == null || r.runtime != Runtime.REMOTE || !r.config.equals(config)) {
                return;
            }
            changed = !Objects.equals(r.status.get("state"), next.get("state"));
            if (!changed && r.status.containsKey("startedAt")) {
                next.put("startedAt", r.status.get("startedAt"));
            }
            r.status = next;
        }
        if (changed) {
            publish(next);
        }
    }

    /**
     * {@code remote_headers}: config headers, else the stored OAuth bag's
     * Authorization.
     */
    List<String[]> remoteHeaders(String id, Map<String, Object> config) {
        var headers = headerPairs(config.get("headers"));
        if (headers.stream().anyMatch(h -> h[0].equalsIgnoreCase("authorization"))) {
            return headers;
        }
        String serverUrl = config.get("url") instanceof String u ? u : null;
        try {
            String value = oauth.authorizationHeaderForUrl(id, serverUrl);
            if (value != null) {
                headers.add(new String[] {"Authorization", value});
            }
        } catch (RuntimeException e) {
            System.err.println("failed to read mcp oauth bag for " + id + ": " + e.getMessage());
        }
        return headers;
    }

    @SuppressWarnings("unchecked")
    static List<String[]> headerPairs(Object headers) {
        var out = new ArrayList<String[]>();
        if (headers instanceof Map<?, ?> m) {
            for (var e : ((Map<String, Object>) m).entrySet()) {
                out.add(new String[] {e.getKey(),
                        e.getValue() instanceof String s ? s : Json.write(e.getValue())});
            }
        }
        return out;
    }

    Map<String, Object> remoteProbeStatus(String id, Map<String, Object> config) {
        var headers = remoteHeaders(id, config);
        try {
            Long tools = probeRemote(config, headers);
            return statusValue(id, "running", null, tools, null,
                    System.currentTimeMillis());
        } catch (Fail f) {
            return isAuthFailure(f) ? authRequired(id, f.display()) : error(id, f.display());
        }
    }

    static boolean isAuthFailure(Fail f) {
        return f.kind == Kind.INTERNAL && (f.getMessage().startsWith("authentication failed (HTTP 401)") || f.getMessage().startsWith("authentication failed (HTTP 403)"));
    }

    // ---- HTTP ------------------------------------------------------------------------------

    static HttpClient client() {
        return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .followRedirects(Redirect.NEVER)
                .connectTimeout(HANDSHAKE_TIMEOUT)
                .build();
    }

    Long probeRemote(Map<String, Object> config, List<String[]> headers) {
        String transport = config.get("transport") instanceof String t ? t : "stdio";
        if (!(config.get("url") instanceof String url && !url.isEmpty())) {
            throw invalid(transport + " server requires a url");
        }
        var client = client();
        Future<Long> f = probes.submit(() -> transport.equals("sse") ? probeSse(client, url, headers) : probeHttpHandshake(client, url, headers));
        try {
            return f.get(PROBE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            f.cancel(true);
            throw internal("probe timed out");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Fail fail) {
                throw fail;
            }
            throw internal("probe failed: " + e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw internal("probe timed out");
        }
    }

    private static Builder request(String url, List<String[]> headers) {
        Builder b;
        try {
            b = HttpRequest.newBuilder(URI.create(url));
        } catch (IllegalArgumentException e) {
            throw internal("request to " + WhatwgUrl.scrub(url) + " failed: builder error");
        }
        b.timeout(HANDSHAKE_TIMEOUT);
        for (String[] h : headers) {
            try {
                b.header(h[0], h[1]);
            } catch (IllegalArgumentException e) {
                throw internal("request to " + WhatwgUrl.scrub(url) + " failed: builder error");
            }
        }
        return b;
    }

    static Fail classifySendError(Exception e, String url) {
        String scrubbed = WhatwgUrl.scrub(url);
        if (e instanceof HttpTimeoutException || e instanceof HttpConnectTimeoutException) {
            return internal("request to " + scrubbed + " timed out");
        }
        if (e instanceof ConnectException || e.getCause() instanceof ConnectException) {
            return internal("unreachable from daemon host: " + scrubbed);
        }
        return internal("request to "
                + scrubbed
                + " failed: "
                + (e.getMessage() == null ? e.toString() : e.getMessage()));
    }

    private static <T> HttpResponse<T> send(HttpClient client, HttpRequest req, BodyHandler<T> handler,
            String url) {
        try {
            return client.send(req, handler);
        } catch (IOException e) {
            throw classifySendError(e, url);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw internal("request to " + WhatwgUrl.scrub(url) + " timed out");
        } catch (IllegalArgumentException e) {
            throw internal("request to " + WhatwgUrl.scrub(url) + " failed: builder error");
        }
    }

    static void checkStatus(int code) {
        if (code / 100 == 2) {
            return;
        }
        if (code == 401 || code == 403) {
            throw internal("authentication failed (HTTP " + code + ") — authenticate or check configured credentials");
        }
        if (code >= 500 && code <= 599) {
            throw internal("server error (HTTP " + code + ")");
        }
        throw internal("unexpected HTTP " + code + " from server");
    }

    private static Long probeSse(HttpClient client, String url, List<String[]> headers) {
        var req = request(url, headers)
                .header("Accept", "text/event-stream")
                .GET()
                .build();
        HttpResponse<InputStream> resp = send(client, req, BodyHandlers.ofInputStream(), url);
        try {
            resp.body().close();
        } catch (IOException ignored) {
            // the stream is never read
        }
        checkStatus(resp.statusCode());
        return null;
    }

    private static final Set<String> MODERN_HTTP_URLS = ConcurrentHashMap.newKeySet();

    private static HttpResponse<InputStream> postRpc(
            HttpClient client,
            String url,
            List<String[]> headers,
            String session,
            String version,
            Map<String, Object> body,
            Duration timeout) {
        return postRpc(client, url, headers, session, version, null,
                null, body, timeout);
    }

    private static HttpResponse<InputStream> postRpc(
            HttpClient client,
            String url,
            List<String[]> headers,
            String session,
            String version,
            String mcpMethod,
            String mcpName,
            Map<String, Object> body,
            Duration timeout) {
        var b = request(url, headers)
                .header("Accept", HTTP_ACCEPT)
                .header("Content-Type", "application/json")
                .timeout(timeout)
                .POST(BodyPublishers.ofString(Json.write(body)));
        if (session != null) {
            b.header("Mcp-Session-Id", session);
        }
        if (version != null) {
            b.header("MCP-Protocol-Version", version);
        }
        if (mcpMethod != null) {
            b.header("Mcp-Method", mcpMethod);
        }
        if (mcpName != null && !mcpName.isEmpty()) {
            b.header("Mcp-Name", mcpName);
        }
        return send(client, b.build(), BodyHandlers.ofInputStream(), url);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> modernHttpListToolsPaginated(HttpClient client, String url, List<String[]> headers,
            Duration timeout) {
        var allTools = new ArrayList<Object>();
        Map<String, Object> lastPage = null;
        String cursor = "";
        long reqId = 2L;
        for (int page = 0; page < 64; page++) {
            var params = new LinkedHashMap<String, Object>();
            params.put("cursor", cursor);
            var resp = postRpc(client, url, headers, null, MCP_MODERN_PROTOCOL_VERSION, "tools/list",
                    null, rpc(reqId, "tools/list", withModernMeta(params)), timeout);
            if (resp.statusCode() / 100 != 2) {
                closeQuietly(resp);
            }
            checkStatus(resp.statusCode());
            Object res = validateRpcResult(readRpcResponse(resp, reqId), reqId, "tools/list");
            reqId++;
            if (!(res instanceof Map<?, ?> m)) {
                break;
            }
            lastPage = (Map<String, Object>) m;
            if (m.get("tools") instanceof List<?> l) {
                allTools.addAll(l);
            }
            String next = m.get("nextCursor") instanceof String nc && !nc.isEmpty()
                    ? nc
                    : null;
            if (next == null) {
                break;
            }
            cursor = next;
        }
        var out = lastPage != null ? new LinkedHashMap<String, Object>(lastPage) : new LinkedHashMap<String, Object>();
        out.put("tools", allTools);
        out.remove("nextCursor");
        return out;
    }

    private static void closeQuietly(HttpResponse<InputStream> resp) {
        try {
            resp.body().close();
        } catch (IOException ignored) {
            // nothing to read
        }
    }

    private static Map<String, Object> initBody() {
        var params = new LinkedHashMap<String, Object>();
        params.put("protocolVersion", MCP_HTTP_PROTOCOL_VERSION);
        params.put("capabilities", new LinkedHashMap<String, Object>());
        params.put("clientInfo", clientInfo());
        var init = new LinkedHashMap<String, Object>();
        init.put("jsonrpc", "2.0");
        init.put("id", 1L);
        init.put("method", "initialize");
        init.put("params", params);
        return init;
    }

    private static Map<String, Object> rpc(Long id, String method, Object params) {
        var m = new LinkedHashMap<String, Object>();
        m.put("jsonrpc", "2.0");
        if (id != null) {
            m.put("id", id);
        }
        m.put("method", method);
        if (params != null) {
            m.put("params", params);
        }
        return m;
    }

    /**
     * {@code read_rpc_response}: a JSON body, or the SSE {@code data:} frame
     * with {@code id}.
     */
    static Object readRpcResponse(HttpResponse<InputStream> resp, long id) {
        String ct = resp.headers()
                        .firstValue("content-type")
                        .orElse("");
        try (InputStream in = resp.body()) {
            if (!ct.startsWith("text/event-stream")) {
                String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                try {
                    return SerdeJson.parse(text);
                } catch (Error e) {
                    throw internal("invalid JSON-RPC response: " + e.getMessage());
                }
            }
            var buf = new StringBuilder();
            byte[] chunk = new byte[8192];
            int n;
            while ((n = in.read(chunk)) > 0) {
                buf.append(new String(chunk, 0, n, StandardCharsets.UTF_8));
                Object v = sseResponseForId(buf.toString(), id);
                if (v != null) {
                    return v;
                }
            }
            Object v = sseResponseForId(buf.toString(), id);
            if (v == null) {
                throw internal("no JSON-RPC response in SSE stream");
            }
            return v;
        } catch (IOException e) {
            throw internal("read response failed: " + e.getMessage());
        }
    }

    static Object sseResponseForId(String buf, long id) {
        for (String line : SkillService.lines(buf)) {
            if (!line.startsWith("data:")) {
                continue;
            }
            try {
                Object v = SerdeJson.parse(SkillService.rustTrim(line.substring(5)));
                if (v instanceof Map<?, ?> m && Long.valueOf(id).equals(m.get("id"))) {
                    return v;
                }
            } catch (RuntimeException ignored) {
                // not JSON
            }
        }
        return null;
    }

    static Object validateRpcResult(Object envelope, long id, String method) {
        if (envelope instanceof Map<?, ?> m && m.containsKey("error")) {
            throw internal("mcp " + method + " failed: " + Json.write(m.get("error")));
        }
        if (!(envelope instanceof Map<?, ?> m) || !"2.0".equals(m.get("jsonrpc")) || !Long.valueOf(id).equals(m.get("id"))) {
            throw internal("mcp " + method + " failed: not a JSON-RPC 2.0 response");
        }
        if (!m.containsKey("result")) {
            throw internal("mcp " + method + " failed: response carries no result");
        }
        return m.get("result");
    }

    private static void deleteSession(HttpClient client, String url, List<String[]> headers,
            String session, String version) {
        if (session == null) {
            return;
        }
        try {
            var b = request(url, headers)
                    .header("Mcp-Session-Id", session)
                    .DELETE();
            if (version != null) {
                b.header("MCP-Protocol-Version", version);
            }
            client.send(b.build(), BodyHandlers.discarding());
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static Long probeHttpHandshake(HttpClient client, String url, List<String[]> headers) {
        // Dual-era MCP 2026-07-28 negotiation (#4789): try stateless server/discover first.
        try {
            var discResp = postRpc(client, url, headers, null, MCP_MODERN_PROTOCOL_VERSION, "server/discover",
                    null, rpc(1L, "server/discover", withModernMeta(Map.of())), HANDSHAKE_TIMEOUT);
            if (discResp.statusCode() / 100 != 2) {
                closeQuietly(discResp);
            }
            if (discResp.statusCode() == 401 || discResp.statusCode() == 403) {
                checkStatus(discResp.statusCode());
            }
            if (discResp.statusCode() / 100 == 2) {
                Object envelope = readRpcResponse(discResp, 1);
                if (envelope instanceof Map<?, ?> em
                        && em.get("error") instanceof Map<?, ?> err
                        && err.get("code") instanceof Number cn
                        && isModernRpcErrorCode(cn.longValue())) {
                    throw internal("mcp server/discover failed: " + Json.write(err));
                }
                if (envelope instanceof Map<?, ?> em && em.containsKey("result") && !em.containsKey("error")) {
                    Object res = em.get("result");
                    if (discoverSupportsModern(res)) {
                        MODERN_HTTP_URLS.add(url);
                        try {
                            var listed = modernHttpListToolsPaginated(client, url, headers, HANDSHAKE_TIMEOUT);
                            return listed.get("tools") instanceof List<?> l ? (long) l.size() : null;
                        } catch (Fail f) {
                            if (isAuthFailure(f)) {
                                throw f;
                            }
                            return null;
                        }
                    }
                }
            }
        } catch (Fail f) {
            if (isAuthFailure(f) || isModernFailureMessage(f.getMessage())) {
                throw f;
            }
            // Fall through to legacy initialize.
        }
        MODERN_HTTP_URLS.remove(url);
        var resp = postRpc(client, url, headers, null, null,
                initBody(), HANDSHAKE_TIMEOUT);
        if (resp.statusCode() / 100 != 2) {
            closeQuietly(resp);
        }
        checkStatus(resp.statusCode());
        String session = resp.headers()
                             .firstValue("mcp-session-id")
                             .orElse(null);
        Object envelope = readRpcResponse(resp, 1);
        Object result = validateRpcResult(envelope, 1, "initialize");
        String version = result instanceof Map<?, ?> m && m.get("protocolVersion") instanceof String v
                ? v
                : null;
        try {
            var r = postRpc(client, url, headers, session, version,
                    rpc(null, "notifications/initialized", null), HANDSHAKE_TIMEOUT);
            closeQuietly(r);
            if (r.statusCode() == 401 || r.statusCode() == 403) {
                deleteSession(client, url, headers, session, version);
                checkStatus(r.statusCode());
            }
        } catch (Fail f) {
            if (isAuthFailure(f)) {
                throw f;
            }
        }
        Long tools = null;
        try {
            var r = postRpc(client, url, headers, session, version,
                    rpc(2L, "tools/list", new LinkedHashMap<String, Object>()), HANDSHAKE_TIMEOUT);
            if (r.statusCode() / 100 == 2) {
                try {
                    Object v = readRpcResponse(r, 2);
                    if (v instanceof Map<?, ?> m && m.get("result") instanceof Map<?, ?> res && res.get("tools") instanceof List<?> l) {
                        tools = (long) l.size();
                    }
                } catch (Fail ignored) {
                    // best effort
                }
            } else {
                closeQuietly(r);
                if (r.statusCode() == 401 || r.statusCode() == 403) {
                    deleteSession(client, url, headers, session, version);
                    checkStatus(r.statusCode());
                }
            }
        } catch (Fail f) {
            if (isAuthFailure(f)) {
                throw f;
            }
        }
        deleteSession(client, url, headers, session, version);
        return tools;
    }

    // ---- mcp.testConnection ----------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Map<String, Object> testConnectionRpc(String url, Object rawHeaders, String serverName) {
        var headers = headerPairs(rawHeaders);
        boolean hasAuth = headers.stream().anyMatch(h -> h[0].equalsIgnoreCase("authorization"));
        if (!hasAuth && serverName != null && !serverName.isEmpty()) {
            Object saved = readAllConfigs(List.of()).get(serverName);
            if (saved instanceof Map<?, ?> m && m.get("url") instanceof String savedUrl && WhatwgUrl.sameOrigin(savedUrl, url)) {
                try {
                    String value = oauth.authorizationHeaderForUrl(serverName, url);
                    if (value != null) {
                        headers.add(new String[] {"Authorization", value});
                    }
                } catch (RuntimeException ignored) {
                    // intentd ignores a failed bag read here
                }
            }
        }
        return testConnection(url, headers);
    }

    /**
     * {@code test_connection}: one initialize POST, mapped onto a connection
     * status.
     */
    static Map<String, Object> testConnection(String url, List<String[]> headers) {
        var out = new LinkedHashMap<String, Object>();
        try {
            var resp = postRpc(client(), url, headers, null, null,
                    initBody(), HANDSHAKE_TIMEOUT);
            closeQuietly(resp);
            int s = resp.statusCode();
            if (s == 401 || s == 403) {
                out.put("status", "auth_required");
                out.put("statusCode", (long) s);
                out.put("errorMessage", "authentication required (HTTP " + s + ") — check configured headers");
            } else if (s < 500) {
                out.put("status", "connected");
                out.put("statusCode", (long) s);
            } else {
                out.put("status", "error");
                out.put("statusCode", (long) s);
                out.put("errorMessage", "server error (HTTP " + s + ")");
            }
        } catch (Fail f) {
            out.put("status", "error");
            out.put("errorMessage",
                    f.kind == Kind.INTERNAL ? f.getMessage() : f.display());
        }
        return out;
    }

    /**
     * For the agent surface later: whether the hub runs the server's stdio
     * process.
     */
    Set<String> trackedIds() {
        synchronized (servers) {
            return new HashSet<>(servers.keySet());
        }
    }
}
