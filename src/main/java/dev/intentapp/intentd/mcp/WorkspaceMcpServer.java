package dev.intentapp.intentd.mcp;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import dev.intentapp.intentd.js.JsEngine;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.js.JsEngine.JsError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.Toon.ToonError;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.HelpError;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Inputs;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.ModelOptions;

/**
 * intent-acp's {@code WorkspaceMcpServer}: one MCP tool, {@code
 * workspace_api}, that runs the agent's JavaScript with the {@code ws.*}
 * preludes; each {@code host()} frame passes the sub-agent / feature /
 * retired gates and goes to the daemon's {@link Bindings}. Results come back
 * as TOON (or pretty JSON), spilled to a file past the output limit.
 */
public final class WorkspaceMcpServer {
    public static final String MCP_PROTOCOL_VERSION = "2024-11-05";
    public static final String MCP_MODERN_PROTOCOL_VERSION = "2026-07-28";
    private static final List<String> SUPPORTED_PROTOCOL_VERSIONS = List.of(MCP_MODERN_PROTOCOL_VERSION, "2025-11-25", "2025-06-18", "2025-03-26", MCP_PROTOCOL_VERSION);
    private static final long UNSUPPORTED_PROTOCOL_VERSION_CODE = -32022L;
    private static final String META_PROTOCOL_VERSION = "io.modelcontextprotocol/protocolVersion";
    private static final String META_SERVER_INFO = "io.modelcontextprotocol/serverInfo";
    public static final Duration WORKSPACE_API_TIMEOUT = Duration.ofSeconds(30);
    static final int DEFAULT_MAX_OUTPUT_CHARS = 100_000;
    static final int OUTPUT_PREVIEW_CHARS = 2000;

    /**
     * The daemon side of {@code host()}: a {@code ns.method} with its args, or
     * a {@link JsEngine.HostError}.
     */
    public interface Bindings {
        Object dispatch(String method, Object args);

        /** {@code agent_is_retired} for the caller. */
        default boolean callerRetired() {
            return false;
        }

        /** {@code workspaceApi.toonOutput} / {@code workspaceApi.maxOutputChars}. */
        default Object setting(String path) {
            return null;
        }

        /** The workspace checkout path (oversized outputs go next to it), or null. */
        default String workspacePath() {
            return null;
        }

        /** {@code is_plain_folder}. */
        default boolean plainFolder() {
            return false;
        }

        default boolean offersSetupRetry() {
            return false;
        }
    }

    private final String name = "workspace-mcp";
    private final String version;
    private final boolean isChief;
    private final Features configured;
    private final boolean isSubAgent;
    private final List<ModelOptions> modelOptions;
    private final boolean plainFolder;
    private final boolean compactToolDescriptions;
    private final boolean v310Docs;

    /**
     * Whether this daemon serves {@code remoteMachines.models} (it advertises
     * {@code remoteMachines: 1}): then every bridge installs {@code
     * ws.agent.machineModels} unless {@link #machineModels(boolean)} says
     * otherwise (a remote agent's bridge on its machine).
     */
    public static volatile boolean remoteMachinesCapability;

    private volatile Boolean machineModels;

    /**
     * Sets whether this bridge installs {@code ws.agent.machineModels},
     * whatever the daemon serves.
     */
    /** The frozen {@code ws.note.updateMetadata} sentence harness 3.21 replaces. */
    static final String FIXED_SPEC_TITLE = " The spec note title is always `Spec` and cannot be changed.";

    static final String RENAMABLE_SPEC_TITLE = " Renaming the spec (id `spec`) changes only its title; it stays the root note.";

    private boolean renamableSpecHelp;

    /**
     * Harness 3.21's {@code ws.help} (intentd WORKSPACE_API_DOCS_V3_21): the
     * spec can be renamed.
     */
    public WorkspaceMcpServer renamableSpecHelp(boolean on) {
        this.renamableSpecHelp = on;
        return this;
    }

    public WorkspaceMcpServer machineModels(boolean on) {
        this.machineModels = on;
        return this;
    }

    boolean installsMachineModels() {
        Boolean own = machineModels;
        return own != null ? own : remoteMachinesCapability;
    }

    private final Duration timeout;
    private final Supplier<Bindings> bindings;

    public WorkspaceMcpServer(
            String version,
            boolean isChief,
            Features features,
            boolean isSubAgent,
            List<ModelOptions> modelOptions,
            boolean plainFolder,
            boolean compactToolDescriptions,
            boolean v310Docs,
            Duration timeout,
            Supplier<Bindings> bindings) {
        this.version = version;
        this.isChief = isChief;
        this.configured = features;
        this.isSubAgent = isSubAgent;
        this.modelOptions = modelOptions;
        this.plainFolder = plainFolder;
        this.compactToolDescriptions = compactToolDescriptions;
        this.v310Docs = v310Docs;
        this.timeout = timeout;
        this.bindings = bindings;
    }

    /**
     * {@code default_workspace_api_timeout} ({@code
     * INTENTD_WORKSPACE_API_TIMEOUT_MS}).
     */
    public static Duration defaultTimeout() {
        String raw = System.getenv("INTENTD_WORKSPACE_API_TIMEOUT_MS");
        if (raw != null) {
            try {
                long ms = Long.parseLong(WorkspaceApiDocs.trim(raw));
                if (ms > 0) {
                    return Duration.ofMillis(ms);
                }
            } catch (NumberFormatException ignored) {
                // default
            }
        }
        return WORKSPACE_API_TIMEOUT;
    }

    public Duration timeout() {
        return timeout;
    }

    Features effective() {
        return WorkspaceApiDocs.effective(configured, isSubAgent, isChief);
    }

    Inputs inputs() {
        return new Inputs(
                isChief,
                effective(),
                modelOptions,
                isSubAgent,
                plainFolder,
                null,
                compactToolDescriptions,
                installsMachineModels() ? List.of("agent.machineModels") : List.of());
    }

    /** The {@code workspace_api} tool description for this bridge. */
    public String toolDescription() {
        return v310Docs ? WorkspaceApiDocs.v310ToolDescription(inputs()) : WorkspaceApiDocs.v1ToolDescription(inputs());
    }

    /** The system prompt's API reference (truncating providers), or null. */
    public String promptReference() {
        return v310Docs ? WorkspaceApiDocs.v310PromptReference(inputs()) : WorkspaceApiDocs.v1PromptReference(inputs());
    }

    // ---- JSON-RPC --------------------------------------------------------------------------------

    /** {@code handle_message}: null for notifications. */
    @SuppressWarnings("unchecked")
    public Object handle(Object message) {
        if (!(message instanceof Map<?, ?> m) || !(m.get("method") instanceof String method) || !m.containsKey("id")) {
            return null;
        }
        Object id = m.get("id");
        String modernVersion = m.get("params") instanceof Map<?, ?> pm && pm.get("_meta") instanceof Map<?, ?> meta && meta.get(META_PROTOCOL_VERSION) instanceof String v
                ? v
                : null;
        if (modernVersion != null && !SUPPORTED_PROTOCOL_VERSIONS.contains(modernVersion)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("supported", new ArrayList<Object>(SUPPORTED_PROTOCOL_VERSIONS));
            data.put("requested", modernVersion);
            return errWithData(id, UNSUPPORTED_PROTOCOL_VERSION_CODE, "Unsupported protocol version", data);
        }
        boolean isModern = MCP_MODERN_PROTOCOL_VERSION.equals(modernVersion);
        return switch (method) {
            case "server/discover" -> ok(id, discoverResult());
            case "initialize" -> ok(id, initializeResult());
            case "ping" -> ok(id, new LinkedHashMap<String, Object>());
            case "tools/list" -> {
                var result = listTools();
                if (isModern) {
                    stampModernResult(result, true);
                }
                yield ok(id, result);
            }
            case "tools/call" -> {
                Object resp = callTool(id, m.get("params"));
                if (isModern && resp instanceof Map<?, ?> rm && rm.get("result") instanceof Map<?, ?> res) {
                    stampModernResult((Map<String, Object>) res, false);
                }
                yield resp;
            }
            default -> err(id, -32601, "Unknown method: " + method);
        };
    }

    private Map<String, Object> discoverResult() {
        var tools = new LinkedHashMap<String, Object>();
        tools.put("listChanged", false);
        var caps = new LinkedHashMap<String, Object>();
        caps.put("tools", tools);
        var info = new LinkedHashMap<String, Object>();
        info.put("name", name);
        info.put("version", version);
        var meta = new LinkedHashMap<String, Object>();
        meta.put(META_SERVER_INFO, info);
        var out = new LinkedHashMap<String, Object>();
        out.put("resultType", "complete");
        out.put("supportedVersions", new ArrayList<Object>(SUPPORTED_PROTOCOL_VERSIONS));
        out.put("capabilities", caps);
        out.put("_meta", meta);
        out.put("ttlMs", 3_600_000L);
        out.put("cacheScope", "private");
        return out;
    }

    @SuppressWarnings("unchecked")
    private void stampModernResult(Map<String, Object> result, boolean cacheable) {
        result.putIfAbsent("resultType", "complete");
        var meta = result.get("_meta") instanceof Map<?, ?> existing ? (Map<String, Object>) existing : new LinkedHashMap<String, Object>();
        result.put("_meta", meta);
        var info = new LinkedHashMap<String, Object>();
        info.put("name", name);
        info.put("version", version);
        meta.put(META_SERVER_INFO, info);
        if (cacheable) {
            result.putIfAbsent("ttlMs", 3_600_000L);
            result.putIfAbsent("cacheScope", "private");
        }
    }

    private Map<String, Object> initializeResult() {
        var tools = new LinkedHashMap<String, Object>();
        tools.put("listChanged", false);
        var caps = new LinkedHashMap<String, Object>();
        caps.put("tools", tools);
        var info = new LinkedHashMap<String, Object>();
        info.put("name", name);
        info.put("version", version);
        var out = new LinkedHashMap<String, Object>();
        out.put("protocolVersion", MCP_PROTOCOL_VERSION);
        out.put("capabilities", caps);
        out.put("serverInfo", info);
        return out;
    }

    private Map<String, Object> listTools() {
        var props = new LinkedHashMap<String, Object>();
        for (String p : List.of("code", "summary")) {
            var t = new LinkedHashMap<String, Object>();
            t.put("type", "string");
            props.put(p, t);
        }
        var schema = new LinkedHashMap<String, Object>();
        schema.put("type", "object");
        schema.put("properties", props);
        schema.put("required", new ArrayList<Object>(List.of("code", "summary")));
        var tool = new LinkedHashMap<String, Object>();
        tool.put("name", "workspace_api");
        tool.put("description", toolDescription());
        tool.put("inputSchema", schema);
        var out = new LinkedHashMap<String, Object>();
        out.put("tools", new ArrayList<Object>(List.of(tool)));
        return out;
    }

    private Object callTool(Object id, Object rawParams) {
        Map<?, ?> params = rawParams instanceof Map<?, ?> p ? p : Map.of();
        if (!(params.get("name") instanceof String toolName)) {
            return err(id, -32602, "Missing tool name");
        }
        if (!toolName.equals("workspace_api")) {
            return err(id, -32602, "Tool not found: " + toolName);
        }
        Object args = params.containsKey("arguments") ? params.get("arguments") : new LinkedHashMap<>();
        if (!(args instanceof Map<?, ?> a) || !(a.get("summary") instanceof String)) {
            return err(id, -32602, "`summary` is required and must be a string");
        }
        return ok(id, dispatchWorkspaceApi(a));
    }

    static Map<String, Object> ok(Object id, Object result) {
        var out = new LinkedHashMap<String, Object>();
        out.put("jsonrpc", "2.0");
        out.put("id", id);
        out.put("result", result);
        return out;
    }

    static Map<String, Object> err(Object id, long code, String message) {
        return errWithData(id, code, message, null);
    }

    static Map<String, Object> errWithData(Object id, long code, String message,
            Object data) {
        var e = new LinkedHashMap<String, Object>();
        e.put("code", code);
        e.put("message", message);
        if (data != null) {
            e.put("data", data);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("jsonrpc", "2.0");
        out.put("id", id);
        out.put("error", e);
        return out;
    }

    // ---- workspace_api ---------------------------------------------------------------------------

    static Map<String, Object> textResult(String text, boolean isError) {
        var item = new LinkedHashMap<String, Object>();
        item.put("type", "text");
        item.put("text", text);
        var out = new LinkedHashMap<String, Object>();
        out.put("content", new ArrayList<Object>(List.of(item)));
        out.put("isError", isError);
        return out;
    }

    /** {@code dispatch_workspace_api}. */
    Map<String, Object> dispatchWorkspaceApi(Map<?, ?> args) {
        if (!(args.get("code") instanceof String code)) {
            return textResult("`code` is required and must be a string", true);
        }
        Features f = effective();
        Bindings b = bindings.get();
        String prelude = Preludes.forAgentBridge(f, isSubAgent, isChief, installsMachineModels());
        if (b.offersSetupRetry()) {
            prelude += Preludes.retrySetupPrelude();
        }
        String full = prelude + "\nconst __wsapi_user = await (async () => { " + code + "\n})();\n" + "return { __k: __wsapi_user === undefined ? 'u' : 'v', __v: __wsapi_user };";
        Object value;
        try {
            long deadline = System.nanoTime() + timeout.toNanos();
            value = JsEngine.eval(
                    full,
                    timeout,
                    JsEngine.DEFAULT_MEMORY_LIMIT_BYTES,
                    arg -> ScopedValue.where(EVAL_DEADLINE, deadline)
                            .where(EVAL_BUDGET, timeout)
                            .call(() -> host(b, f, arg)));
        } catch (JsError e) {
            return textResult(formatJsError(e), true);
        }
        if (!(value instanceof Map<?, ?> env) || !(env.get("__k") instanceof String k)) {
            return textResult("Error: engine: unexpected workspace_api envelope", true);
        }
        if (k.equals("u")) {
            return textResult("(no return value)", false);
        }
        if (!k.equals("v")) {
            return textResult("Error: engine: unexpected workspace_api envelope", true);
        }
        Object v = env.get("__v");
        if (v instanceof Map<?, ?> vm && vm.get("__mcpContentItems") instanceof List<?> items) {
            var out = new LinkedHashMap<String, Object>();
            out.put("content", new ArrayList<Object>(items));
            out.put("isError", false);
            return out;
        }
        boolean toon = !(b.setting("workspaceApi.toonOutput") instanceof Boolean t) || t;
        int maxChars = DEFAULT_MAX_OUTPUT_CHARS;
        if (b.setting("workspaceApi.maxOutputChars") instanceof Number n && Double.isFinite(n.doubleValue()) && n.doubleValue() >= 0) {
            maxChars = (int) Math.min(Integer.MAX_VALUE, n.doubleValue());
        }
        String[] rendered = render(v, toon);
        return finalizeOutput(b, rendered[0], rendered[1], maxChars);
    }

    /**
     * The {@code System.nanoTime} deadline of the evaluation whose host frame
     * is running ({@code EvalBudget}).
     */
    public static final ScopedValue<Long> EVAL_DEADLINE = ScopedValue.newInstance();

    /** The whole budget of the evaluation whose host frame is running. */
    public static final ScopedValue<Duration> EVAL_BUDGET = ScopedValue.newInstance();

    /** The current evaluation's whole budget (the bridge default outside one). */
    public static Duration evalBudget() {
        return EVAL_BUDGET.isBound() ? EVAL_BUDGET.get() : defaultTimeout();
    }

    /** The time left in the current evaluation's budget, or null outside one. */
    public static Duration remainingBudget() {
        if (!EVAL_DEADLINE.isBound()) {
            return null;
        }
        return Duration.ofNanos(Math.max(0, EVAL_DEADLINE.get() - System.nanoTime()));
    }

    /**
     * A background hook run: {@code body} (an async function body that
     * returns the envelope) after this bridge's preludes, each host frame
     * passing the same gates and wrapped by {@code around}.
     */
    public Object evalScript(String body, Duration budget, Function<Supplier<Object>, Object> around) throws JsError {
        Features f = effective();
        Bindings b = bindings.get();
        String prelude = Preludes.forAgentBridge(f, isSubAgent, isChief, installsMachineModels());
        long deadline = System.nanoTime() + budget.toNanos();
        return JsEngine.eval(
                prelude + "\n" + body,
                budget,
                JsEngine.DEFAULT_MEMORY_LIMIT_BYTES,
                arg ->
                        ScopedValue.where(EVAL_DEADLINE, deadline)
                                .where(EVAL_BUDGET, budget)
                                .call(() -> around.apply(() -> host(b, f, arg))));
    }

    /** {@code render_workspace_api_value}: (text, file extension). */
    static String[] render(Object value, boolean toon) {
        boolean structured = value instanceof Map<?, ?> || value instanceof List<?>;
        if (toon && structured) {
            try {
                return new String[] {Toon.encode(value), "toon"};
            } catch (ToonError ignored) {
                // pretty JSON below
            }
        }
        return new String[] {SerdePretty.write(value), structured ? "json" : "txt"};
    }

    private Map<String, Object> finalizeOutput(Bindings b, String text, String ext,
            int maxChars) {
        if (maxChars == 0) {
            return textResult(text, false);
        }
        int total = text.codePointCount(0, text.length());
        if (total <= maxChars) {
            return textResult(text, false);
        }
        String path = null;
        String reason = null;
        String checkout = b.workspacePath();
        if (checkout == null) {
            reason = "workspace has no on-disk checkout path";
        } else {
            Path folder = Path.of(checkout).getParent();
            if (folder == null || folder.toString().isEmpty()) {
                reason = "checkout path `" + checkout + "` has no parent directory";
            } else {
                Path dir = folder.resolve("tool-outputs");
                String stamp = DateTimeFormatter.ISO_INSTANT.format(Instant.now()
                        .truncatedTo(ChronoUnit.NANOS))
                        .replace(':', '-');
                String shortId = UUID.randomUUID()
                                     .toString()
                                     .replace("-", "")
                                     .substring(0, 8);
                Path file = dir.resolve(stamp + "-" + shortId + "." + ext);
                try {
                    Files.createDirectories(dir);
                    Files.writeString(file, text);
                    path = file.toString();
                } catch (IOException e) {
                    reason = e.getMessage();
                }
            }
        }
        if (path != null) {
            String preview = text.substring(0, text.offsetByCodePoints(0, Math.min(OUTPUT_PREVIEW_CHARS, total)));
            return textResult(
                    "Output too large: "
                            + total
                            + " characters (limit: "
                            + maxChars
                            + "). "
                            + "The full output was written to:\n"
                            + path
                            + "\n\n"
                            + "This file is OUTSIDE the workspace root (a sibling of the repo "
                            + "checkout), so `ws.file.read` cannot reach it. Inspect it "
                            + "selectively with terminal commands (grep, head, tail, ranged "
                            + "reads) or absolute-path file tools instead of reading it "
                            + "whole.\n\nFirst "
                            + OUTPUT_PREVIEW_CHARS
                            + " characters:\n"
                            + preview,
                    false);
        }
        String head = text.substring(0, text.offsetByCodePoints(0, maxChars));
        return textResult(
                "Output too large: "
                        + total
                        + " characters (limit: "
                        + maxChars
                        + "). "
                        + "The full output could NOT be written to a file ("
                        + reason
                        + "), so "
                        + "everything past the first "
                        + maxChars
                        + " characters was dropped. "
                        + "Re-run the call with a narrower query (filter, project fewer "
                        + "fields, or page the results) to see the rest.\n\n"
                        + "First "
                        + maxChars
                        + " characters:\n"
                        + head,
                false);
    }

    // ---- host frames -----------------------------------------------------------------------------

    static final String SUB_AGENT_PROPOSE_SIBLING_DENIED = WorkspaceApiDocs.s("dispatch.SUB_AGENT_PROPOSE_SIBLING_DENIED");
    static final String SUB_AGENT_APPLY_PROPOSAL_DENIED = WorkspaceApiDocs.s("dispatch.SUB_AGENT_APPLY_PROPOSAL_DENIED");
    static final String SUB_AGENT_CREATE_TOP_LEVEL_DENIED = WorkspaceApiDocs.s("dispatch.SUB_AGENT_CREATE_TOP_LEVEL_DENIED");

    /** {@code workspace_host_dispatch} for one frame. */
    Object host(Bindings b, Features f, Object arg) {
        Map<?, ?> a = arg instanceof Map<?, ?> m ? m : Map.of();
        if (!(a.get("method") instanceof String method)) {
            throw new HostError("host: `method` is required");
        }
        if (isSubAgent && method.startsWith("app.question.")) {
            throw new HostError("host: " + WorkspaceApiDocs.SUB_AGENT_QUESTION_DENIED);
        }
        if (isSubAgent && method.startsWith("secret.")) {
            throw new HostError("host: " + WorkspaceApiDocs.SUB_AGENT_SECRET_DENIED);
        }
        if (isSubAgent && method.equals("workspace.proposeSibling")) {
            throw new HostError("host: " + SUB_AGENT_PROPOSE_SIBLING_DENIED);
        }
        if (isSubAgent && method.equals("workspace.applyProposal")) {
            throw new HostError("host: " + SUB_AGENT_APPLY_PROPOSAL_DENIED);
        }
        boolean topLevel = method.equals("agent.create") && a.get("args") instanceof Map<?, ?> am && Boolean.TRUE.equals(am.get("topLevel"));
        if (isSubAgent && topLevel) {
            throw new HostError("host: " + SUB_AGENT_CREATE_TOP_LEVEL_DENIED);
        }
        if (topLevel && !f.peerAgents()) {
            throw new HostError("host: `agent.create` with topLevel: true is disabled in settings " + "(agentFeatures.peerAgents = false)");
        }
        String feature = WorkspaceApiDocs.deniedFeature(f, method);
        if (feature != null) {
            throw new HostError("host: method `" + method + "` is disabled in settings (" + feature + " = false)");
        }
        if (!method.equals("agent.send") && !method.equals("agent.sendToTask") && b.callerRetired()) {
            throw new HostError("host: this agent session is retired — the session is inert and no further " + "workspace_api calls run (only the user can restore it via agent.restore)");
        }
        Object args = a.get("args");
        if (method.startsWith("help.")) {
            return help(b, f, method.substring(5), args);
        }
        try {
            return b.dispatch(method, args);
        } catch (HostError e) {
            throw new HostError(Suggest.withSignature(isChief, f, isSubAgent, method, e.getMessage()));
        }
    }

    private Object help(Bindings b, Features f, String rest,
                        Object args) {
        boolean plain = b.plainFolder();
        String ns = args instanceof Map<?, ?> m && m.get("namespace") instanceof String s
                ? s
                : null;
        String text;
        switch (rest) {
            case "get" -> {
                if (ns != null) {
                    String trimmedNs = ns.strip();
                    if (isChief
                            && (trimmedNs.equalsIgnoreCase("guide") || trimmedNs.toLowerCase(Locale.ROOT).startsWith("guide.") || trimmedNs.toLowerCase(Locale.ROOT).startsWith("guide "))) {
                        if (trimmedNs.equalsIgnoreCase("guide")) {
                            return AppGuide.index();
                        }
                        if (trimmedNs.toLowerCase(Locale.ROOT).startsWith("guide.")) {
                            String slug = trimmedNs.substring("guide.".length()).strip();
                            String sec = AppGuide.section(slug);
                            if (sec == null) {
                                throw new HostError("unknown guide section `" + slug + "`. Call ws.help(\"guide\") to list sections.");
                            }
                            return sec;
                        }
                        return AppGuide.search(trimmedNs.substring("guide ".length()));
                    }
                    String norm = normalizeTopic(ns);
                    String top = norm.contains(".") ? norm.substring(0, norm.indexOf('.')) : norm;
                    if (plain && List.of("git", "pr", "mr").contains(top)) {
                        throw new HostError("ws." + top + " is not available in plain-folder workspaces");
                    }
                    try {
                        text = WorkspaceApiDocs.helpNamespace(isChief, f, isSubAgent, norm);
                    } catch (HelpError err) {
                        int dot = norm.lastIndexOf('.');
                        if (dot < 0 || !err.getMessage().startsWith("unknown namespace")) {
                            throw new HostError(err.getMessage());
                        }
                        try {
                            text = WorkspaceApiDocs.helpNamespace(isChief, f, isSubAgent, norm.substring(0, dot));
                        } catch (HelpError err2) {
                            throw new HostError(err.getMessage());
                        }
                    }
                } else {
                    text = WorkspaceApiDocs.helpIndex(isChief, f);
                }
                boolean watch = WorkspaceApiDocs.lines(text)
                        .stream()
                        .anyMatch(l -> WorkspaceApiDocs.trimStart(l).startsWith("ws.agent.watch("));
                if (watch) {
                    text += "\n\nFor ws.agent.watch, the target's own out-of-turn continuation keeps the same waiting period and does not send another advisory.";
                }
                if (plain) {
                    text = WorkspaceApiDocs.plainFolderDescription(text);
                }
                if (ns != null && normalizeTopic(ns).equals("workspace") && b.offersSetupRetry()) {
                    text += "\n" + WorkspaceApiDocs.s("bindings/workspace.RETRY_SETUP_HELP");
                }
                String help = v310Docs ? WorkspaceApiDocs.v310Help(text) : text;
                return renamableSpecHelp ? help.replaceFirst(Pattern.quote(FIXED_SPEC_TITLE), RENAMABLE_SPEC_TITLE) : help;
            }
            case "suggest" -> throw new HostError(Suggest.unknownMethodMessage(isChief, f, isSubAgent, args));
            default -> throw new HostError("host: unknown method `help." + rest + "`");
        }
    }

    static String normalizeTopic(String topic) {
        String t = WorkspaceApiDocs.trim(topic);
        while (t.startsWith("ws.")) {
            t = t.substring(3);
        }
        while (t.endsWith("*")) {
            t = t.substring(0, t.length() - 1);
        }
        while (t.endsWith(".")) {
            t = t.substring(0, t.length() - 1);
        }
        return t;
    }

    /** {@code format_js_error}. */
    static String formatJsError(JsError e) {
        String msg = e.getMessage();
        return switch (e.kind) {
            case "timeout" -> "Error: " + msg;
            case "engine" -> "Error: " + msg.substring("engine error: ".length());
            default -> {
                String m = msg.substring("javascript error: ".length());
                if (m.contains("SyntaxError")
                        || m.contains("unexpected token")
                        || m.contains("expected identifier")
                        || m.contains("unexpected end of input")
                        || m.contains("Unexpected end of input")
                        || m.contains("Invalid or unexpected token")) {
                    yield "SyntaxError in your code: " + m + ". Check for unclosed brackets, braces, quotes, or template literals.";
                }
                if (m.contains("TypeError") && m.contains("Cannot read properties of undefined")) {
                    int start = m.indexOf("(reading '");
                    if (start >= 0) {
                        String r = m.substring(start + 10);
                        int end = r.indexOf('\'');
                        if (end >= 0) {
                            yield "TypeError: Attempted to call '" + r.substring(0, end) + "' on an undefined object. Check that the namespace exists on the `ws` object (e.g. ws.workspace).";
                        }
                    }
                    yield "TypeError: " + m;
                }
                yield "Error: " + m;
            }
        };
    }

    /** {@code serde_json::to_string_pretty}. */
    public static final class SerdePretty {
        public static String write(Object v) {
            var sb = new StringBuilder();
            write(v, 0, sb);
            return sb.toString();
        }

        private static void write(Object v, int indent, StringBuilder sb) {
            if (v instanceof Map<?, ?> m) {
                if (m.isEmpty()) {
                    sb.append("{}");
                    return;
                }
                sb.append("{\n");
                int i = 0;
                for (var e : m.entrySet()) {
                    sb.append("  ".repeat(indent + 1))
                      .append(Json.write(String.valueOf(e.getKey())))
                      .append(": ");
                    write(e.getValue(), indent + 1, sb);
                    if (++i < m.size()) {
                        sb.append(',');
                    }
                    sb.append('\n');
                }
                sb.append("  ".repeat(indent)).append('}');
            } else if (v instanceof List<?> l) {
                if (l.isEmpty()) {
                    sb.append("[]");
                    return;
                }
                sb.append("[\n");
                for (int i = 0; i < l.size(); i++) {
                    sb.append("  ".repeat(indent + 1));
                    write(l.get(i), indent + 1, sb);
                    if (i + 1 < l.size()) {
                        sb.append(',');
                    }
                    sb.append('\n');
                }
                sb.append("  ".repeat(indent)).append(']');
            } else {
                sb.append(Json.write(v));
            }
        }
    }
}
