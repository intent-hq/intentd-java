package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.BackendReports.Known;

/**
 * The Assistant's generic daemon RPC ({@code ws.rpc.*}): method classes from
 * intentd's catalog, reads run now through an in-process loopback frame,
 * mutating calls and batches are held as an {@code rpc-call} proposal until
 * the owner approves them with {@code agent.resolveRpcProposal}. Only the
 * local backend exists here (no client-reported remote backends).
 */
final class AgentRpc {
    static final String PROPOSAL_KIND = "rpc-call";
    static final String LOCAL = "local";
    static final int MAX_BATCH_CALLS = 100;
    static final int MAX_HELD_PROPOSALS = 200;
    static final int MAX_REPORT_BYTES = 12_000;
    static final int MAX_ITEM_RESULT_BYTES = 2_000;
    static final Duration APPROVED_CALL_TIMEOUT = Duration.ofSeconds(120);
    static final Duration APPROVAL_RUN_BUDGET = Duration.ofSeconds(600);
    static final Duration BUDGET_MARGIN = Duration.ofMillis(1_500);
    static final int FORBIDDEN_CODE = -32003;
    static final int UNSUPPORTED_CODE = -32601;
    static final int INTERNAL_CODE = -32603;
    static final String DOC_FILE_URL = "https://github.com/intent-hq/intent/blob/main/docs/protocol/";

    private static final String[][] NAMESPACE_DOCS = {
        {"accept-changes", "methods/workspace.md"},
        {"agent", "methods/agents.md"},
        {"backends", "methods/agents.md"},
        {"browser", "methods/files-terminal-browser.md"},
        {"client", "methods/client-hello.md"},
        {"cloudMachines", "methods/nodes.md"},
        {"comment", "methods/notes-tasks.md"},
        {"crossWorkspace", "methods/misc-namespaces.md"},
        {"debug", "methods/system-observability.md"},
        {"desktop", "methods/desktop.md"},
        {"discussion", "methods/multiplayer.md"},
        {"drafts", "methods/search-drafts.md"},
        {"event", "06-events.md"},
        {"events", "06-events.md"},
        {"executor", "methods/nodes.md"},
        {"file", "methods/files-terminal-browser.md"},
        {"file-tracking", "methods/change-tracking.md"},
        {"git", "methods/git.md"},
        {"gitRoot", "methods/workspace.md"},
        {"github", "methods/integrations.md"},
        {"hook", "methods/hooks.md"},
        {"identity", "methods/integrations.md"},
        {"input", "methods/input.md"},
        {"invite", "methods/multiplayer.md"},
        {"linear", "methods/integrations.md"},
        {"mcp", "methods/mcp-servers.md"},
        {"models", "methods/models-providers.md"},
        {"note", "methods/notes-tasks.md"},
        {"plugin", "methods/plugins.md"},
        {"pr", "methods/pr.md"},
        {"prMonitor", "methods/pr.md"},
        {"presence", "methods/presence.md"},
        {"principal", "methods/multiplayer.md"},
        {"providers", "methods/provider-profiles.md"},
        {"push", "methods/push.md"},
        {"remoteMachines", "methods/nodes.md"},
        {"rules", "methods/misc-namespaces.md"},
        {"script", "methods/scripts.md"},
        {"scriptMonitor", "methods/script-monitors.md"},
        {"search", "methods/search-drafts.md"},
        {"secret", "methods/secrets.md"},
        {"sentry", "methods/integrations.md"},
        {"server", "methods/client-hello.md"},
        {"settings", "methods/settings.md"},
        {"skill", "methods/misc-namespaces.md"},
        {"sourceControl", "methods/integrations.md"},
        {"specialist", "methods/misc-namespaces.md"},
        {"stats", "methods/system-observability.md"},
        {"task", "methods/notes-tasks.md"},
        {"terminal", "methods/files-terminal-browser.md"},
        {"unsloth", "methods/system-observability.md"},
        {"voice", "methods/voice.md"},
        {"workspace", "methods/workspace.md"}
    };

    /** A daemon error as the RPC surface returns it. */
    record RpcError(long code, String message, Object data) {
        Map<String, Object> toValue() {
            var m = new LinkedHashMap<String, Object>();
            m.put("code", code);
            m.put("message", message);
            if (data != null) {
                m.put("data", data);
            }
            return m;
        }

        static RpcError coded(long code, String dataCode, String message) {
            return new RpcError(code, message, new LinkedHashMap<String, Object>(Map.of("code", dataCode)));
        }

        String dataCode() {
            return data instanceof Map<?, ?> d && d.get("code") instanceof String s
                    ? s
                    : null;
        }
    }

    private record CatalogRow(String method, String kind, String reason) {}

    record HeldCall(String backend, String backendName, String method,
                    Object params) {}

    private static final class Held {
        final String workspaceId;
        final String agentId;
        final List<HeldCall> calls;
        boolean running;

        Held(String workspaceId, String agentId, List<HeldCall> calls) {
            this.workspaceId = workspaceId;
            this.agentId = agentId;
            this.calls = calls;
        }
    }

    private final Router router;
    private final AgentService agents;
    private final Map<String, CatalogRow> catalog = new LinkedHashMap<>();
    private final Map<String, String> forbidden = new HashMap<>();
    private final Map<String, String> unsupported = new HashMap<>();
    private final Map<String, Held> held = new HashMap<>();

    @SuppressWarnings("unchecked")
    AgentRpc(Router router, AgentService agents) {
        this.router = router;
        this.agents = agents;
        try (InputStream in = AgentRpc.class.getResourceAsStream("/dev/intentapp/intentd/rpc/agent-rpc-catalog.json")) {
            var doc = (Map<String, Object>) Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
            for (Object o : (List<Object>) doc.get("methods")) {
                var m = (Map<String, Object>) o;
                catalog.put(
                        (String) m.get("method"),
                        new CatalogRow((String) m.get("method"), (String) m.get("class"),
                                (String) m.get("reason")));
            }
            ((Map<String, Object>) doc.get("forbidden")).forEach((k, v) -> forbidden.put(k, (String) v));
            ((Map<String, Object>) doc.get("unsupported")).forEach((k, v) -> unsupported.put(k, (String) v));
        } catch (IOException | RuntimeException e) {
            throw new IllegalStateException("agent RPC catalog is missing or malformed", e);
        }
    }

    void register(Router r) {
        r.register(
                "agent.rpcMethods",
                (p, c) -> {
                    var rows = methods();
                    var out = new LinkedHashMap<String, Object>();
                    out.put("count", (long) rows.size());
                    out.put("methods", rows);
                    return out;
                });
        r.register("agent.resolveRpcProposal", (p, c) -> resolveRpcProposal(p.raw()));
    }

    // ---- classes -------------------------------------------------------------------------------

    /** {@code agent_rpc_class}. */
    String classify(String method) {
        if (forbidden.containsKey(method)) {
            return "forbidden-to-agent";
        }
        if (unsupported.containsKey(method) || method.endsWith(".subscribe") || method.endsWith(".unsubscribe")) {
            return "unsupported-on-agent-path";
        }
        var row = catalog.get(method);
        if (row == null || row.kind().equals("mutation")) {
            return "mutating";
        }
        return row.kind().equals("subscription") ? "unsupported-on-agent-path" : "read";
    }

    /** {@code summary}: the catalog reason, plus the agent-path reason. */
    String summary(String method) {
        String reason = forbidden.containsKey(method) ? forbidden.get(method) : unsupported.get(method);
        var row = catalog.get(method);
        if (row != null && reason != null) {
            return row.reason() + " Agent path: " + reason;
        }
        return row != null ? row.reason() : reason;
    }

    static String docUrl(String method) {
        int dot = method.indexOf('.');
        String ns = dot < 0 ? method : method.substring(0, dot);
        for (String[] d : NAMESPACE_DOCS) {
            if (d[0].equals(ns)) {
                return DOC_FILE_URL + d[1];
            }
        }
        return null;
    }

    /** Every cataloged method this daemon serves, with its agent class. */
    List<Object> methods() {
        var out = new ArrayList<Object>();
        for (var row : catalog.values()) {
            if (!router.has(row.method())) {
                continue;
            }
            var m = new LinkedHashMap<String, Object>();
            m.put("method", row.method());
            m.put("class", classify(row.method()));
            String s = summary(row.method());
            m.put("summary", s == null ? "" : s);
            String doc = docUrl(row.method());
            if (doc != null) {
                m.put("doc", doc);
            }
            out.add(m);
        }
        return out;
    }

    RpcError refusal(String method, String cls) {
        return switch (cls) {
            case "forbidden-to-agent" ->
                    RpcError.coded(FORBIDDEN_CODE, "forbidden-to-agent", "`"
                            + method
                            + "` is not available to the Assistant, even with approval: "
                            + (summary(method) == null ? "owner-only" : summary(method)));
            case "unsupported-on-agent-path" -> RpcError.coded(UNSUPPORTED_CODE, "unsupported-on-agent-path", "`" + method + "` needs a client connection's state (hello, subscriptions or streams) and cannot run through ws.rpc");
            default -> null;
        };
    }

    // ---- loopback ------------------------------------------------------------------------------

    /** A local client connection for one loopback frame. */
    private static final class Loopback implements Connection {
        private String clientId;

        @Override
        public boolean isLocal() {
            return true;
        }

        @Override
        public String clientId() {
            return clientId;
        }

        @Override
        public void setClientId(String id) {
            clientId = id;
        }

        @Override
        public void send(String message) {
            // notifications have no reader here
        }

        @Override
        public void onClose(Runnable action) {
            action.run();
        }
    }

    static RpcError timeoutError(String method, Duration wait) {
        return RpcError.coded(INTERNAL_CODE, "agent-rpc-timeout", "`" + method + "` did not answer within " + String.format(Locale.ROOT, "%.1f", wait.toMillis() / 1000.0) + "s (the workspace_api call budget). It may still finish; check its effect before retrying.");
    }

    /** One frame as a desktop client's, on a fresh thread (no agent binding). */
    @SuppressWarnings("unchecked")
    Object callLocal(String method, Object params, Duration wait) throws RpcErrorException {
        Object p = params;
        if ((method.equals("agent.sendMessage") || method.equals("agent.queueMessage")) && p instanceof Map<?, ?> m) {
            var copy = new LinkedHashMap<>((Map<String, Object>) m);
            copy.remove("interpretCommands");
            p = copy;
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("jsonrpc", "2.0");
        frame.put("id", "agent-rpc");
        frame.put("method", method);
        frame.put("params", p);
        String text = Json.write(frame);
        var future = new CompletableFuture<String>();
        Thread.ofVirtual().start(() -> {
            try {
                router.handle(text, new Loopback(), future::complete);
                future.complete(null);
            } catch (RuntimeException e) {
                future.completeExceptionally(e);
            }
        });
        String reply;
        try {
            reply = future.get(Math.max(1, wait.toMillis()), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new RpcErrorException(timeoutError(method, wait));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RpcErrorException(RpcError.coded(INTERNAL_CODE, "agent-rpc-unavailable", "interrupted"));
        } catch (ExecutionException e) {
            throw new RpcErrorException(RpcError.coded(INTERNAL_CODE, "agent-rpc-unavailable", "loopback failed: " + e.getCause()));
        }
        if (reply == null) {
            throw new RpcErrorException(RpcError.coded(INTERNAL_CODE, "agent-rpc-unavailable", "loopback closed before a reply"));
        }
        var parsed = (Map<String, Object>) Json.parse(reply);
        if (parsed.get("error") instanceof Map<?, ?> err) {
            long code = err.get("code") instanceof Number n ? n.longValue() : INTERNAL_CODE;
            String message = err.get("message") instanceof String s ? s : "error";
            throw new RpcErrorException(new RpcError(code, message, err.get("data")));
        }
        return parsed.get("result");
    }

    static final class RpcErrorException extends Exception {
        final RpcError error;

        RpcErrorException(RpcError error) {
            super(error.message(), null, false, false);
            this.error = error;
        }
    }

    // ---- describe ------------------------------------------------------------------------------

    static RpcException assistantOnly() {
        return new RpcException(FORBIDDEN_CODE, "forbidden: ws.rpc is only available in the Assistant workspace", null);
    }

    private RpcError resolveBackend(Object backend) {
        return target(backend).error();
    }

    /**
     * Where a {@code ws.rpc} call goes: here ({@code remote} null), a reported
     * backend, or an error.
     */
    record Target(Known remote, RpcError error) {
        String id() {
            return remote == null ? LOCAL : remote.id();
        }
    }

    /** {@code resolve_backend}: null, {@code "local"} or a {@code backends()} id. */
    Target target(Object backend) {
        String id = backend instanceof String s ? s.strip() : "";
        if (id.isEmpty() || id.equals(LOCAL)) {
            return new Target(null, null);
        }
        String fp = Clients.localFingerprint.get();
        if (fp != null && !fp.isBlank() && BackendReports.normalizedFingerprint(fp).equals(id)) {
            return new Target(null, null);
        }
        for (var known : BackendReports.INSTANCE.merged(fp)) {
            if (known.id().equals(id)) {
                return new Target(known, null);
            }
        }
        return new Target(null, RpcError.coded(-32602, "unknown-backend", "unknown backend `" + id + "`: list the reachable ones with ws.rpc.backends()"));
    }

    private static Map<String, Object> localBackend() {
        var b = new LinkedHashMap<String, Object>();
        b.put("id", LOCAL);
        b.put("name", HostService.prettyHostname());
        b.put("local", true);
        return b;
    }

    /**
     * {@code agent_rpc_describe_op}: {@code info}, {@code methods}, {@code
     * backends}.
     */
    Map<String, Object> describe(String workspaceId, String what, Map<String, Object> args) {
        if (!WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw assistantOnly();
        }
        if (what.equals("backends")) {
            return BackendReports.INSTANCE.view(Clients.current, Clients.localFingerprint.get(), HostService.prettyHostname());
        }
        var target = target(args.get("backend"));
        if (target.error() != null) {
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", false);
            out.put("error", target.error().toValue());
            return out;
        }
        if (target.remote() != null && (what.equals("info") || what.equals("methods"))) {
            return describeRemote(what, target.remote(), args);
        }
        return switch (what) {
            case "info" -> {
                var out = new LinkedHashMap<String, Object>();
                out.put("backend", localBackend());
                out.put("daemonVersion", Version.DAEMON);
                out.put("protocolVersion", Version.PROTOCOL);
                out.put("source", "https://github.com/intent-hq/intentd/tree/v" + Version.DAEMON);
                out.put("protocolDocs", "https://github.com/intent-hq/intent/tree/main/docs/protocol");
                out.put("docsNote", "The protocol docs track the monorepo's intentd pin, not this exact release; the intentd source at v<daemonVersion> is the exact match.");
                out.put("cli", "intentd call <method> --params '<json>' is the equivalent CLI form used in docs. Do not run it; use ws.rpc.call.");
                yield out;
            }
            case "methods" -> {
                String prefix = args.get("prefix") instanceof String s ? s : "";
                String cls = args.get("class") instanceof String s ? s : null;
                var rows = new ArrayList<Object>();
                for (Object o : methods()) {
                    var m = (Map<?, ?>) o;
                    if (((String) m.get("method")).startsWith(prefix) && (cls == null || cls.equals(m.get("class")))) {
                        rows.add(m);
                    }
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("backend", LOCAL);
                out.put("count", (long) rows.size());
                out.put("methods", rows);
                yield out;
            }
            default -> throw RpcException.invalidParams("invalid params: unknown ws.rpc view `" + what + "`");
        };
    }

    /** {@code info} / {@code methods} of a reported backend, relayed. */
    private Map<String, Object> describeRemote(String what, Known backend, Map<String, Object> args) {
        long budgetMs = args.get("budgetMs") instanceof Long b && b >= 0
                ? b
                : 25_000;
        Duration budget = Duration.ofMillis(budgetMs).minus(BUDGET_MARGIN);
        if (budget.isNegative()) {
            budget = Duration.ZERO;
        }
        try {
            if (what.equals("info")) {
                Object status = BackendReports.relay(Clients.current, backend, "system.status", new LinkedHashMap<String, Object>(), budget);
                var b = new LinkedHashMap<String, Object>();
                b.put("id", backend.id());
                b.put("name", backend.name());
                b.put("local", false);
                var out = new LinkedHashMap<String, Object>();
                out.put("backend", b);
                out.put("daemonVersion",
                        status instanceof Map<?, ?> m && m.get("version") instanceof String v
                                ? v
                                : "");
                out.put("protocolVersion",
                        status instanceof Map<?, ?> m && m.get("protocolVersion") instanceof String v
                                ? v
                                : "");
                String version = (String) out.get("daemonVersion");
                out.put("source", "https://github.com/intent-hq/intentd/tree/v" + version);
                out.put("protocolDocs", "https://github.com/intent-hq/intent/tree/main/docs/protocol");
                out.put("docsNote", "The protocol docs track the monorepo's intentd pin, not this exact release; the intentd source at v<daemonVersion> is the exact match.");
                out.put("cli", "intentd call <method> --params '<json>' is the equivalent CLI form used in docs. Do not run it; use ws.rpc.call.");
                return out;
            }
            Object reply = BackendReports.relay(Clients.current, backend, "agent.rpcMethods", new LinkedHashMap<String, Object>(), budget);
            String prefix = args.get("prefix") instanceof String s ? s : "";
            String cls = args.get("class") instanceof String s ? s : null;
            var rows = new ArrayList<Object>();
            if (reply instanceof Map<?, ?> m && m.get("methods") instanceof List<?> all) {
                for (Object o : all) {
                    if (o instanceof Map<?, ?> r
                            && r.get("method") instanceof String name
                            && name.startsWith(prefix)
                            && (cls == null || cls.equals(r.get("class")))) {
                        rows.add(r);
                    }
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("backend", backend.id());
            out.put("count", (long) rows.size());
            out.put("methods", rows);
            return out;
        } catch (RpcErrorException e) {
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", false);
            out.put("backend", backend.id());
            out.put("error", e.error.toValue());
            return out;
        }
    }

    /**
     * One call where its backend is: relayed for a reported backend, here
     * otherwise.
     */
    Object run(HeldCall c, Duration wait) throws RpcErrorException {
        if (c.backend().equals(LOCAL)) {
            return callLocal(c.method(), c.params(), wait);
        }
        var target = target(c.backend());
        if (target.error() != null) {
            throw new RpcErrorException(target.error());
        }
        if (target.remote() == null) {
            return callLocal(c.method(), c.params(), wait);
        }
        return BackendReports.relay(Clients.current, target.remote(), c.method(),
                c.params(), wait);
    }

    // ---- call ----------------------------------------------------------------------------------

    record CallSpec(String method, Object params, Object backend) {}

    private static Map<String, Object> failure(int index, Object backend, String method,
            String cls, RpcError error) {
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", false);
        out.put("index", (long) index);
        out.put("backend", backend);
        out.put("method", method);
        if (cls != null) {
            out.put("class", cls);
        }
        out.put("error", error.toValue());
        return out;
    }

    /**
     * {@code agent_rpc_call_op}: one read runs now; anything else is held for
     * approval.
     */
    Map<String, Object> call(String workspaceId, String agentId, List<CallSpec> calls,
            boolean batch, String title, Duration budget) {
        if (!WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw assistantOnly();
        }
        if (agentId == null) {
            throw new RpcException(FORBIDDEN_CODE, "forbidden: ws.rpc needs a calling agent", null);
        }
        if (calls.isEmpty()) {
            throw RpcException.invalidParams("invalid params: at least one call is required");
        }
        if (calls.size() > MAX_BATCH_CALLS) {
            throw RpcException.invalidParams("invalid params: a batch holds at most " + MAX_BATCH_CALLS + " calls");
        }
        long started = System.nanoTime();
        long classDeadline = started + budget.minus(BUDGET_MARGIN).toNanos();
        var remoteClasses = new HashMap<String, Object>();
        var holding = new ArrayList<HeldCall>();
        var classes = new ArrayList<String>();
        for (int i = 0; i < calls.size(); i++) {
            var spec = calls.get(i);
            String method = spec.method() == null ? "" : spec.method().strip();
            if (method.isEmpty()) {
                throw RpcException.invalidParams("invalid params: call " + i + ": method is required");
            }
            var target = target(spec.backend());
            if (target.error() != null) {
                return failure(i, spec.backend(), method, null,
                        target.error());
            }
            Object params = spec.params();
            if (params == null) {
                params = new LinkedHashMap<String, Object>();
            } else if (!(params instanceof Map<?, ?>)) {
                throw RpcException.invalidParams("invalid params: call " + i + ": params must be an object");
            }
            String cls = BackendReports.classFor(this, Clients.current, target.remote(), method, classDeadline,
                    remoteClasses);
            var refusal = refusal(method, cls);
            if (refusal != null) {
                return failure(i, target.id(), method, cls, refusal);
            }
            if (target.remote() != null) {
                // A remote call needs an online relay before a card is shown.
                try {
                    BackendReports.pickRelay(Clients.current, target.remote());
                } catch (RpcErrorException e) {
                    return failure(i, target.id(), method, null, e.error);
                }
            }
            holding.add(
                    new HeldCall(
                            target.id(),
                            target.remote() == null ? HostService.prettyHostname() : target.remote().name(),
                            method,
                            params));
            classes.add(cls);
        }
        if (!batch && classes.getFirst().equals("read")) {
            Duration remaining = budget.minusNanos(System.nanoTime() - started).minus(BUDGET_MARGIN);
            var c = holding.getFirst();
            var out = new LinkedHashMap<String, Object>();
            out.put("backend", c.backend());
            out.put("method", c.method());
            try {
                if (remaining.isNegative() || remaining.isZero()) {
                    throw new RpcErrorException(timeoutError(c.method(), Duration.ZERO));
                }
                Object result = run(c, remaining);
                out.put("ok", true);
                out.put("result", result);
            } catch (RpcErrorException e) {
                out.put("ok", false);
                out.put("error", e.error.toValue());
            }
            return out;
        }
        return holdForApproval(workspaceId, agentId, title, holding, classes);
    }

    private Map<String, Object> holdForApproval(String workspaceId, String agentId, String title,
            List<HeldCall> calls, List<String> classes) {
        String proposalId = "rpc-" + UUID.randomUUID();
        var callsJson = new ArrayList<Object>();
        for (int i = 0; i < calls.size(); i++) {
            var c = calls.get(i);
            var backend = new LinkedHashMap<String, Object>();
            backend.put("id", c.backend());
            backend.put("name", c.backendName());
            backend.put("local", c.backend().equals(LOCAL));
            var row = new LinkedHashMap<String, Object>();
            row.put("index", (long) i);
            row.put("backend", backend);
            row.put("method", c.method());
            row.put("class", classes.get(i));
            String s = summary(c.method());
            row.put("summary", s == null ? "" : s);
            row.put("params", c.params());
            callsJson.add(row);
        }
        String t = title == null ? "" : title.strip();
        if (t.isEmpty()) {
            t = calls.size() == 1 ? "Run " + calls.getFirst().method() : "Run " + calls.size() + " daemon calls";
        } else if (t.codePointCount(0, t.length()) > 200) {
            t = t.substring(0, t.offsetByCodePoints(0, 200));
        }
        String place = "On " + calls.getFirst().backendName();
        String summary = calls.size() == 1 ? place + "." : place + ", in order. Stops at the first failure.";
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", t);
        preview.put("summary", summary);
        preview.put("applyLabel", "Approve");
        var payload = new LinkedHashMap<String, Object>();
        payload.put("operation", "rpc.call");
        payload.put("proposalId", proposalId);
        payload.put("calls", callsJson);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", PROPOSAL_KIND);
        proposal.put("applyToolCallId", proposalId);
        proposal.put("preview", preview);
        proposal.put("payload", payload);
        synchronized (held) {
            if (held.size() >= MAX_HELD_PROPOSALS) {
                throw RpcException.invalidParams("invalid params: " + MAX_HELD_PROPOSALS + " ws.rpc approvals are already waiting; ask the user to approve or reject them first");
            }
            held.put(proposalId, new Held(workspaceId, agentId, List.copyOf(calls)));
        }
        var reply = new LinkedHashMap<String, Object>();
        reply.put("ok", true);
        reply.put("status", "pending-approval");
        reply.put("proposalId", proposalId);
        reply.put("calls", (long) calls.size());
        reply.put("message", "Nothing has run yet. The user sees an approval card; you receive a proposal_resolved notice with the per-call results on a later turn. End your turn now.");
        var text = new LinkedHashMap<String, Object>();
        text.put("type", "text");
        text.put("text", Json.writePretty(reply));
        var resource = new LinkedHashMap<String, Object>();
        resource.put("uri", ToolBlocks.proposalResourceUri(proposal));
        resource.put("name", t);
        resource.put("mimeType", ToolBlocks.PROPOSAL_MIME);
        resource.put("text", Json.write(proposal));
        var item = new LinkedHashMap<String, Object>();
        item.put("type", "resource");
        item.put("resource", resource);
        var out = new LinkedHashMap<String, Object>(reply);
        out.put("__mcpContentItems", new ArrayList<Object>(List.of(text, item)));
        return out;
    }

    // ---- approval ------------------------------------------------------------------------------

    /**
     * {@code guard_plain_rpc_resolution}: an rpc-call card cannot be applied
     * through agent.resolveProposal; a dismissal claims the held entry.
     */
    boolean guardPlainResolution(String proposalId, String outcome) {
        synchronized (held) {
            var h = held.get(proposalId);
            if (h == null && !proposalId.startsWith("rpc-")) {
                return false;
            }
            if (outcome.equals("applied")) {
                throw RpcException.invalidParams("invalid params: rpc-call proposals are approved with agent.resolveRpcProposal");
            }
            if (h == null) {
                return false;
            }
            if (h.running) {
                throw RpcException.conflict(new LinkedHashMap<>(Map.of("proposalId", proposalId, "state", "running")));
            }
            h.running = true;
            return true;
        }
    }

    void settleDismissed(String agentId, String proposalId, boolean recorded) {
        boolean durable = recorded || agents.pending.proposalOutcome(agentId, proposalId) != null;
        synchronized (held) {
            if (durable) {
                held.remove(proposalId);
            } else if (held.get(proposalId) instanceof Held h) {
                h.running = false;
            }
        }
    }

    /** {@code agent_resolve_rpc_proposal_op}. */
    Map<String, Object> resolveRpcProposal(Map<String, Object> p) {
        String agentId = AgentService.requireAgentId(p);
        if (!(p.get("proposalId") instanceof String proposalId)) {
            throw RpcException.invalidParams("Missing required parameter: proposalId");
        }
        if (!(p.get("decision") instanceof String decision)) {
            throw RpcException.invalidParams("Missing required parameter: decision");
        }
        String ws = AgentService.requireWorkspace(p);
        if (Caller.principalId() == null || CallerAgent.id() != null) {
            throw new RpcException(FORBIDDEN_CODE, "forbidden: only the owner can approve or reject Assistant calls", null);
        }
        boolean approve = switch (decision) {
            case "approve" -> true;
            case "reject" -> false;
            default -> throw RpcException.invalidParams("invalid params: decision must be \"approve\" or \"reject\"");
        };
        var s = agents.load(agentId);
        if (s == null || !s.workspaceId.equals(ws)) {
            throw RpcException.notFound("not found: agent session " + agentId);
        }
        boolean pending = agents.pending.isPendingProposal(agentId, proposalId);
        List<HeldCall> run;
        synchronized (held) {
            var h = held.get(proposalId);
            if (h != null && (!h.agentId.equals(agentId) || !h.workspaceId.equals(ws))) {
                throw RpcException.notFound("not found: proposal " + proposalId);
            }
            if (h != null && h.running) {
                throw RpcException.conflict(new LinkedHashMap<>(Map.of("proposalId", proposalId, "state", "running")));
            }
            if (h != null && !pending) {
                var cur = new LinkedHashMap<String, Object>();
                cur.put("proposalId", proposalId);
                cur.put("state", "turn-in-progress");
                cur.put("detail", "The Assistant's turn has not ended yet; try again in a moment.");
                throw RpcException.conflict(cur);
            }
            if (h != null && !approve) {
                held.remove(proposalId);
                var out = agents.pending.resolveProposal(ws, agentId, proposalId, "dismissed", null, null,
                        PendingInput.MAX_DETAIL_LEN);
                out.put("items", new ArrayList<Object>());
                return out;
            }
            if (h != null) {
                h.running = true;
                run = h.calls;
            } else {
                run = null;
            }
        }
        if (run == null) {
            return resolveMissing(ws, agentId, proposalId, pending);
        }
        if (agents.pending.proposalOutcome(agentId, proposalId) != null) {
            synchronized (held) {
                held.remove(proposalId);
            }
            return resolveMissing(ws, agentId, proposalId, false);
        }
        var items = runApproved(run);
        String report = approvedReport(items);
        Object outcome;
        try {
            var resolved = agents.pending.resolveProposal(ws, agentId, proposalId, "applied", report, null,
                    MAX_REPORT_BYTES + 256);
            outcome = resolved.get("outcome");
        } catch (RuntimeException e) {
            outcome = "applied";
        } finally {
            synchronized (held) {
                held.remove(proposalId);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("proposalId", proposalId);
        out.put("outcome", outcome);
        out.put("items", items);
        return out;
    }

    private Map<String, Object> resolveMissing(String ws, String agentId, String proposalId,
            boolean pending) {
        var out = agents.pending.resolveProposal(ws, agentId, proposalId, "dismissed", null, null,
                PendingInput.MAX_DETAIL_LEN);
        if (pending) {
            out.put("expired", true);
            out.put("items", new ArrayList<Object>());
        }
        return out;
    }

    private List<Object> runApproved(List<HeldCall> calls) {
        var items = new ArrayList<Object>();
        boolean stopped = false;
        long deadline = System.nanoTime() + APPROVAL_RUN_BUDGET.toNanos();
        for (int i = 0; i < calls.size(); i++) {
            var c = calls.get(i);
            var item = new LinkedHashMap<String, Object>();
            item.put("index", (long) i);
            item.put("backend", c.backend());
            item.put("method", c.method());
            if (stopped) {
                item.put("status", "skipped");
                items.add(item);
                continue;
            }
            Duration wait = APPROVED_CALL_TIMEOUT;
            long left = deadline - System.nanoTime();
            if (left < wait.toNanos()) {
                wait = Duration.ofNanos(Math.max(0, left));
            }
            if (wait.isZero()) {
                item.put("status", "skipped");
                stopped = true;
                items.add(item);
                continue;
            }
            var refusal = c.backend().equals(LOCAL) ? refusal(c.method(), classify(c.method())) : null;
            try {
                if (refusal != null) {
                    throw new RpcErrorException(refusal);
                }
                item.put("status", "done");
                item.put("result", run(c, wait));
            } catch (RpcErrorException e) {
                item.put("status",
                        "agent-rpc-timeout".equals(e.error.dataCode()) || BackendReports.outcomeUnknown(e.error)
                                ? "unknown"
                                : "failed");
                item.remove("result");
                item.put("error", e.error.toValue());
                stopped = true;
            }
            items.add(item);
        }
        return items;
    }

    private static Object boundedResult(Object result, int cap) {
        String text = Json.write(result);
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= cap) {
            return result;
        }
        int end = cap;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("truncated", true);
        out.put("bytes", (long) bytes.length);
        out.put("preview", new String(bytes, 0, end, StandardCharsets.UTF_8));
        return out;
    }

    /** {@code approved_report}: the per-call report, shrunk to fit 12,000 bytes. */
    @SuppressWarnings("unchecked")
    static String approvedReport(List<Object> items) {
        for (Integer cap : new Integer[] {MAX_ITEM_RESULT_BYTES, 400, 0}) {
            String text = renderReport(items, cap);
            if (text.getBytes(StandardCharsets.UTF_8).length <= MAX_REPORT_BYTES) {
                return text;
            }
        }
        byte[] bytes = renderReport(items, 0).getBytes(StandardCharsets.UTF_8);
        int end = MAX_REPORT_BYTES;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(bytes, 0, end, StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private static String renderReport(List<Object> items, int cap) {
        var rows = new ArrayList<Object>();
        for (Object o : items) {
            var row = new LinkedHashMap<>((Map<String, Object>) o);
            if (row.containsKey("result")) {
                if (cap == 0) {
                    row.remove("result");
                } else {
                    row.put("result", boundedResult(row.get("result"), cap));
                }
            }
            rows.add(row);
        }
        return "ws.rpc ran the approved calls in order. Per-call report: " + Json.write(rows);
    }
}
