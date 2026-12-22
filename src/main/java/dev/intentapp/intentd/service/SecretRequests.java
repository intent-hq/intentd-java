package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost.OutputFilter;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;

/**
 * Agent secret requests (PROTOCOL §5.56). A top-level agent asks for a
 * secret with {@code ws.secret.request}; the user answers through a masked
 * card that calls {@code secret.provide}, so the value never enters the
 * transcript. The value reaches only that agent's {@code ws.host.exec}
 * calls through {@code secretEnv}, with exact matches redacted from their
 * output. Memory only: values are lost on restart; only the outcome is
 * persisted ({@code secretRequestResolutions}).
 */
final class SecretRequests {
    static final String MIME = "application/vnd.intent.secret-request+json";
    static final int MAX_PENDING_PER_AGENT = 8;
    static final int MAX_VALUE_BYTES = 16 * 1024;
    static final int MAX_REASON_CHARS = 500;
    static final int MAX_NAME_LEN = 64;
    static final int MAX_SECRET_ENV_ENTRIES = 32;
    static final int MAX_ANSWERED_PER_AGENT = 32;
    static final int MAX_RESOLUTIONS = 100;
    static final String CODE_REQUEST_UNKNOWN = "secret-request-unknown";
    static final String CODE_INVALID_PARAMS = "invalid-params";
    static final String CODE_UNAVAILABLE = "secret-unavailable";
    static final String CODE_DELIVERY_FAILED = "secret-delivery-failed";
    static final String MACHINE_OFFLINE = "machine-offline";

    /**
     * A remote agent's secrets on its machine (§5.56 "Remote agents";
     * nodeProtocol 14).
     */
    interface MachineSecrets {
        boolean isRemote(String agentId);

        /**
         * {@code op} is put, forget (name null: all) or list; at most 10 s,
         * connecting included.
         */
        MachineAnswer call(String agentId, String op, String name,
                           String value);

        /** A forget without a name for each remote agent of the workspace (archive). */
        void forgetAll(String workspaceId);
    }

    /** kind: stored, names, forgotten, queued, failed or offline. */
    record MachineAnswer(String kind, List<String> names, boolean forgotten) {}

    volatile MachineSecrets machine;

    private record Pending(String requestId, String name) {}

    private record Answered(String requestId, String name, String outcome) {}

    private static final class Entry {
        final TreeMap<String, String> values = new TreeMap<>();
        final List<Pending> pending = new ArrayList<>();
        final Set<String> surfaced = new HashSet<>();
        final ArrayDeque<Answered> answered = new ArrayDeque<>();

        boolean isEmpty() {
            return values.isEmpty() && pending.isEmpty() && answered.isEmpty();
        }
    }

    private record Key(String workspaceId, String agentId) {}

    private final Map<Key, Entry> agents = new HashMap<>();
    private final Map<String, Key> requests = new HashMap<>();
    private final AgentService service;

    SecretRequests(AgentService service) {
        this.service = service;
    }

    // ---- errors --------------------------------------------------------------------------------

    static RpcException error(String code, String message) {
        return new RpcException(RpcException.INVALID_PARAMS, message, new LinkedHashMap<>(Map.of("code", code)));
    }

    static RpcException invalid(String message) {
        return error(CODE_INVALID_PARAMS, message);
    }

    static RpcException unknownRequest(String requestId) {
        return error(CODE_REQUEST_UNKNOWN, "secret request " + requestId + " is not pending: it was already answered, or it was lost when Intent restarted. Ask the agent to request the secret again.");
    }

    static RpcException remoteUnavailable(String name) {
        return error(CODE_UNAVAILABLE, CODE_UNAVAILABLE + ": secret " + name + " is not available to this agent. Secrets are held in memory on this agent's machine and are lost when Intent restarts there or on the backend. Call ws.secret.request({ name: \"" + name + "\", reason }) and end your turn.");
    }

    static RpcException unavailable(String name) {
        return error(CODE_UNAVAILABLE, CODE_UNAVAILABLE + ": secret " + name + " is not available to this agent. Secrets are held in memory and are lost when Intent restarts. Call ws.secret.request({ name: \"" + name + "\", reason }) and end your turn.");
    }

    /** {@code validate_secret_name}. */
    static void validateName(String name) {
        boolean valid = name.length() <= MAX_NAME_LEN
                && !name.isEmpty()
                && name.charAt(0) >= 'A'
                && name.charAt(0) <= 'Z';
        for (int i = 1;
             valid && i < name.length();
             i++) {
            char c = name.charAt(i);
            valid = c >= 'A' && c <= 'Z'
                    || c >= '0' && c <= '9'
                    || c == '_';
        }
        if (!valid) {
            throw invalid("invalid secret name " + Json.write(name) + ": use 1-" + MAX_NAME_LEN + " characters of A-Z, 0-9 and _, starting with a letter (for example OPENROUTER_API_KEY)");
        }
    }

    // ---- wire ----------------------------------------------------------------------------------

    void register(Router router) {
        router.register(
                "secret.provide",
                (p, c) -> {
                    String ws = AgentService.requireWorkspace(p.raw());
                    String requestId = requireStr(p.raw(), "requestId");
                    if (!(p.raw().get("value") instanceof String value)) {
                        throw RpcException.invalidParams("Missing required parameter: value");
                    }
                    return answer(ws, requestId, "provided", value);
                });
        router.register(
                "secret.dismiss",
                (p, c) -> answer(AgentService.requireWorkspace(p.raw()), requireStr(p.raw(), "requestId"), "declined", null));
        router.register("secret.list",
                (p, c) -> list(AgentService.requireWorkspace(p.raw()), AgentService.requireAgentId(p.raw())));
        router.register(
                "secret.forget",
                (p, c) -> forget(AgentService.requireWorkspace(p.raw()), AgentService.requireAgentId(p.raw()), requireStr(p.raw(), "name")));
    }

    private static String requireStr(Map<String, Object> p, String key) {
        if (p.get(key) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + key);
    }

    private Session session(String ws, String agentId) {
        var s = service.load(agentId);
        if (s == null || !s.workspaceId.equals(ws)) {
            throw RpcException.notFound("not found: agent session " + agentId);
        }
        return s;
    }

    // ---- ops -----------------------------------------------------------------------------------

    /** {@code secret_request_op}: the ticket ({@code requestId}, {@code created}). */
    Map<String, Object> request(String ws, String agentId, String name,
            String reason) {
        validateName(name);
        String r = reason.strip();
        if (r.isEmpty()) {
            throw invalid("reason is required: say why the agent needs the secret");
        }
        if (r.codePointCount(0, r.length()) > MAX_REASON_CHARS) {
            throw invalid("reason must be at most " + MAX_REASON_CHARS + " characters");
        }
        var s = session(ws, agentId);
        if (s.parentAgentId != null || s.isBackground) {
            throw invalid("only top-level agents can request secrets; report the need to your parent instead");
        }
        String requestId;
        boolean created;
        synchronized (this) {
            var key = new Key(ws, agentId);
            var entry = agents.computeIfAbsent(key, k -> new Entry());
            var existing = entry.pending.stream()
                                .filter(pe -> pe.name().equals(name))
                                .findFirst();
            if (existing.isPresent()) {
                requestId = existing.get().requestId();
                created = false;
            } else {
                if (entry.pending.size() >= MAX_PENDING_PER_AGENT) {
                    throw invalid("this agent already has " + MAX_PENDING_PER_AGENT + " unanswered secret requests; end your turn and wait for the user to answer them");
                }
                requestId = "sec-" + UUID.randomUUID()
                        .toString()
                        .replace("-", "")
                        .substring(0, 16);
                entry.pending.add(new Pending(requestId, name));
                requests.put(requestId, key);
                created = true;
            }
        }
        var now = service.load(agentId);
        if (now == null || now.retiredAt != null) {
            clearAgent(agentId);
            throw RpcException.notFound("not found: agent session " + agentId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("requestId", requestId);
        out.put("agentId", agentId);
        out.put("name", name);
        out.put("reason", r);
        out.put("created", created);
        return out;
    }

    synchronized boolean hasPending(String ws, String agentId) {
        var e = agents.get(new Key(ws, agentId));
        return e != null && !e.pending.isEmpty();
    }

    /** {@code mark_surfaced}: the persisted cards now await the user. */
    synchronized void markSurfaced(String ws, String agentId, List<String> requestIds) {
        var e = agents.get(new Key(ws, agentId));
        if (e != null) {
            for (var pe : e.pending) {
                if (requestIds.contains(pe.requestId())) {
                    e.surfaced.add(pe.requestId());
                }
            }
        }
    }

    Map<String, Object> list(String ws, String agentId) {
        session(ws, agentId);
        var secrets = new ArrayList<Object>();
        var pending = new ArrayList<Object>();
        var answered = new ArrayList<Object>();
        synchronized (this) {
            var e = agents.get(new Key(ws, agentId));
            if (e != null) {
                e.values.keySet().forEach(n -> secrets.add(new LinkedHashMap<String, Object>(Map.of("name", n))));
                for (var pe : e.pending) {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("requestId", pe.requestId());
                    m.put("name", pe.name());
                    pending.add(m);
                }
                for (var a : e.answered) {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("requestId", a.requestId());
                    m.put("name", a.name());
                    m.put("outcome", a.outcome());
                    answered.add(m);
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("secrets", secrets);
        out.put("pendingRequests", pending);
        out.put("answeredRequests", answered);
        var m = machine;
        if (m != null && m.isRemote(agentId)) {
            // A remote agent's values are on its machine.
            secrets.clear();
            var answer = m.call(agentId, "list", null, null);
            if (answer.kind().equals("names")) {
                answer.names().forEach(n -> secrets.add(new LinkedHashMap<String, Object>(Map.of("name", n))));
            } else {
                out.put("secretsUnavailable", MACHINE_OFFLINE);
            }
        }
        return out;
    }

    Map<String, Object> forget(String ws, String agentId, String name) {
        validateName(name);
        session(ws, agentId);
        var m = machine;
        if (m != null && m.isRemote(agentId)) {
            var answer = m.call(agentId, "forget", name, null);
            var out = new LinkedHashMap<String, Object>();
            out.put("ok", true);
            out.put("forgotten", answer.kind().equals("forgotten") && answer.forgotten());
            if (answer.kind().equals("queued")) {
                out.put("deferred", true);
            }
            return out;
        }
        boolean forgotten;
        synchronized (this) {
            var key = new Key(ws, agentId);
            var e = agents.get(key);
            forgotten = e != null && e.values.remove(name) != null;
            if (e != null && e.isEmpty()) {
                agents.remove(key);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("forgotten", forgotten);
        return out;
    }

    /** {@code secret_answer_op}: provide or decline a pending request. */
    Map<String, Object> answer(String ws, String requestId, String outcome,
            String value) {
        if (value != null) {
            if (value.isEmpty()) {
                throw invalid("value must be a non-empty string");
            }
            if (value.getBytes(StandardCharsets.UTF_8).length > MAX_VALUE_BYTES) {
                throw invalid("value must be at most " + MAX_VALUE_BYTES + " bytes");
            }
        }
        String owner;
        synchronized (this) {
            var key = requests.get(requestId);
            if (key == null || !key.workspaceId().equals(ws)) {
                throw unknownRequest(requestId);
            }
            owner = key.agentId();
        }
        var s = service.load(owner);
        if (s == null || !s.workspaceId.equals(ws) || s.retiredAt != null) {
            clearAgent(owner);
            throw unknownRequest(requestId);
        }
        String name;
        var m = machine;
        if (outcome.equals("provided")
                && value != null
                && m != null
                && m.isRemote(owner)) {
            name = deliver(requestId, owner, value, m);
        } else {
            synchronized (this) {
                var key = requests.remove(requestId);
                var e = key == null ? null : agents.get(key);
                var pe = e == null ? null : e.pending.stream()
                        .filter(x -> x.requestId().equals(requestId))
                        .findFirst()
                        .orElse(null);
                if (pe == null) {
                    throw unknownRequest(requestId);
                }
                e.pending.remove(pe);
                e.surfaced.remove(requestId);
                if (outcome.equals("provided") && value != null) {
                    e.values.put(pe.name(), value);
                }
                if (e.answered.size() >= MAX_ANSWERED_PER_AGENT) {
                    e.answered.pollFirst();
                }
                e.answered.addLast(new Answered(requestId, pe.name(), outcome));
                name = pe.name();
            }
        }
        service.pending.recordSecretResolution(ws, owner, requestId, outcome);
        String content = outcome.equals("provided") ? "The user provided secret " + name + ". Use it with ws.host.exec (short commands, ≤20s) or ws.script.start / ws.script.run on a command-mode script with secretEnv: [\"" + name + "\"]; its value is never shown to you." : "The user declined to provide secret " + name + ".";
        var metadata = new LinkedHashMap<String, Object>();
        metadata.put("type", outcome.equals("provided") ? "secret_provided" : "secret_declined");
        metadata.put("source", "system");
        metadata.put("requestId", requestId);
        metadata.put("name", name);
        try {
            service.deliverWake(ws, owner, content, metadata, null);
        } catch (RuntimeException e) {
            System.err.println("secret request notice delivery failed: " + e.getMessage());
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("requestId", requestId);
        out.put("name", name);
        return out;
    }

    /**
     * {@code deliver_to_machine}: the value goes only to the agent's machine,
     * and the request is answered only once the machine holds it. While it
     * travels the request is claimed (another answer fails unknown);
     * otherwise it returns to pending, the machine is asked to forget the
     * name, and the call fails {@code secret-delivery-failed}. No copy is kept
     * here.
     */
    private String deliver(String requestId, String owner, String value,
                           MachineSecrets m) {
        Key key;
        Pending pe;
        synchronized (this) {
            key = requests.remove(requestId);
            var e = key == null ? null : agents.get(key);
            pe = e == null ? null : e.pending.stream()
                    .filter(x -> x.requestId().equals(requestId))
                    .findFirst()
                    .orElse(null);
            if (pe == null) {
                throw unknownRequest(requestId);
            }
        }
        var answer = m.call(owner, "put", pe.name(), value);
        synchronized (this) {
            var e = agents.get(key);
            boolean still = e != null && e.pending.contains(pe);
            if (still && answer.kind().equals("stored")) {
                e.pending.remove(pe);
                e.surfaced.remove(requestId);
                if (e.answered.size() >= MAX_ANSWERED_PER_AGENT) {
                    e.answered.pollFirst();
                }
                e.answered.addLast(new Answered(requestId, pe.name(), "provided"));
                return pe.name();
            }
            if (still) {
                requests.put(requestId, key);
            }
            String name = pe.name();
            Thread.ofVirtual().start(() -> m.call(owner, "forget", name, null));
            if (still) {
                throw error(CODE_DELIVERY_FAILED, "secret-delivery-failed: couldn't deliver the secret to this agent's machine: it is offline or needs an update. Try again when it is online.");
            }
        }
        // The agent or its workspace ended while the value travelled.
        throw unknownRequest(requestId);
    }

    /**
     * {@code decline_secret_requests_on_message}: dismissing a message declines
     * its cards.
     */
    void declineOnMessage(String ws, String agentId, Object content) {
        for (String requestId : requestIds(content)) {
            boolean owned;
            synchronized (this) {
                var key = requests.get(requestId);
                owned = key != null && key.workspaceId().equals(ws) && key.agentId().equals(agentId);
            }
            if (owned) {
                try {
                    answer(ws, requestId, "declined", null);
                } catch (RuntimeException e) {
                    System.err.println("secret request decline failed: " + e.getMessage());
                }
            }
        }
    }

    /**
     * {@code secret_request_ids}: the request ids of a message's secret-request
     * cards.
     */
    static List<String> requestIds(Object content) {
        var out = new ArrayList<String>();
        if (content instanceof List<?> blocks) {
            for (Object b : blocks) {
                if (b instanceof Map<?, ?> m
                        && "resource".equals(m.get("type"))
                        && m.get("resource") instanceof Map<?, ?> r
                        && MIME.equals(r.get("mimeType"))
                        && r.get("text") instanceof String text) {
                    try {
                        if (Json.parse(text) instanceof Map<?, ?> payload && payload.get("requestId") instanceof String id) {
                            out.add(id);
                        }
                    } catch (RuntimeException e) {
                        // not a card
                    }
                }
            }
        }
        return out;
    }

    synchronized void clearAgent(String agentId) {
        agents.keySet().removeIf(k -> k.agentId().equals(agentId));
        requests.values().removeIf(k -> k.agentId().equals(agentId));
    }

    synchronized void clearWorkspace(String ws) {
        agents.keySet().removeIf(k -> k.workspaceId().equals(ws));
        requests.values().removeIf(k -> k.workspaceId().equals(ws));
    }

    // ---- host.exec secretEnv -------------------------------------------------------------------

    /** {@code parse_secret_env}: (variable, secret name) pairs. */
    static List<String[]> parseSecretEnv(Object spec) {
        var pairs = new ArrayList<String[]>();
        String shape = "secretEnv must be an array of secret names or an object mapping variable names to secret names";
        if (spec instanceof List<?> items) {
            for (Object i : items) {
                if (!(i instanceof String n)) {
                    throw invalid(shape);
                }
                pairs.add(new String[] {n, n});
            }
        } else if (spec instanceof Map<?, ?> map) {
            for (var e : map.entrySet()) {
                if (!(e.getValue() instanceof String n)) {
                    throw invalid("secretEnv." + e.getKey() + " must be a secret name string");
                }
                pairs.add(new String[] {String.valueOf(e.getKey()), n});
            }
        } else {
            throw invalid(shape);
        }
        if (pairs.size() > MAX_SECRET_ENV_ENTRIES) {
            throw invalid("secretEnv may name at most " + MAX_SECRET_ENV_ENTRIES + " secrets");
        }
        for (String[] p : pairs) {
            if (p[0].isEmpty() || p[0].contains("=") || p[0].contains("\0")) {
                throw invalid("secretEnv variable name " + Json.write(p[0]) + " is not a valid environment variable name");
            }
            validateName(p[1]);
        }
        return pairs;
    }

    /**
     * {@code redact}: leftmost-longest exact matches become {@code
     * [secret:NAME]}.
     */
    static String redact(String text, Map<String, String> secrets) {
        var entries = secrets.entrySet()
                             .stream()
                             .filter(e -> !e.getValue().isEmpty())
                             .toList();
        if (entries.isEmpty()) {
            return text;
        }
        var out = new StringBuilder(text.length());
        int i = 0;
        while (i < text.length()) {
            String bestName = null;
            int bestLen = 0;
            for (var e : entries) {
                String v = e.getValue();
                if (v.length() > bestLen && text.startsWith(v, i)) {
                    bestLen = v.length();
                    bestName = e.getKey();
                }
            }
            if (bestName != null) {
                out.append("[secret:")
                   .append(bestName)
                   .append(']');
                i += bestLen;
            } else {
                out.append(text.charAt(i));
                i++;
            }
        }
        return out.toString();
    }

    /**
     * {@code exec_with_secrets}: resolve {@code secretEnv} into the env, run,
     * redact stdout and stderr.
     */
    Object exec(String ws, String agentId, Map<Object, Object> args,
                Function<Map<Object, Object>, Object> run) {
        return execWith(args, name -> {
            synchronized (this) {
                var e = agents.get(new Key(ws, agentId));
                return e == null ? null : e.values.get(name);
            }
        },
                SecretRequests::unavailable,
                run);
    }

    /**
     * {@code exec_with_secrets} over any store: {@code lookup} gives a held
     * value or null, {@code missing} the error for a name not held.
     */
    @SuppressWarnings("unchecked")
    static Object execWith(Map<Object, Object> args, Function<String, String> lookup, Function<String, RpcException> missing,
                           Function<Map<Object, Object>, Object> run) {
        Object spec = args.remove("secretEnv");
        if (spec == null) {
            return run.apply(args);
        }
        var pairs = parseSecretEnv(spec);
        var resolved = new LinkedHashMap<String, String>();
        for (String[] p : pairs) {
            String v = lookup.apply(p[1]);
            if (v == null) {
                throw missing.apply(p[1]);
            }
            resolved.put(p[1], v);
        }
        Object envRaw = args.get("env");
        var env = new LinkedHashMap<String, Object>();
        if (envRaw instanceof Map<?, ?> m) {
            m.forEach((k, v) -> env.put(String.valueOf(k), v));
        } else if (envRaw != null) {
            throw RpcException.invalidParams("Invalid parameter: env must be an object of string values");
        }
        for (String[] p : pairs) {
            env.put(p[0], resolved.get(p[1]));
        }
        args.put("env", env);
        Object result = run.apply(args);
        if (result instanceof Map<?, ?> rm) {
            var copy = new LinkedHashMap<>((Map<String, Object>) rm);
            for (String stream : List.of("stdout", "stderr")) {
                if (copy.get(stream) instanceof String t) {
                    copy.put(stream, redact(t, resolved));
                }
            }
            return copy;
        }
        return result;
    }

    // ---- per-run script secretEnv (#4680) ------------------------------------------------------

    /**
     * Resolved per-run secrets for one command-mode script execution: env vars
     * to overlay last on the child process and a streaming PTY output filter.
     */
    record ScriptSecretRun(List<Map.Entry<String, String>> env, OutputFilter outputFilter) {}

    /**
     * Resolve {@code secretEnv} from {@code agentId}'s memory-only vault into a
     * {@link ScriptSecretRun}, or null when {@code secretEnv} is empty.
     */
    ScriptSecretRun resolveScriptSecretEnv(String ws, String agentId, Object spec) {
        return resolveScriptSecretEnvWith(spec, name -> {
            synchronized (this) {
                var e = agents.get(new Key(ws, agentId));
                return e == null ? null : e.values.get(name);
            }
        },
                SecretRequests::unavailable);
    }

    static ScriptSecretRun resolveScriptSecretEnvWith(Object spec, Function<String, String> lookup, Function<String, RpcException> missing) {
        var pairs = parseSecretEnv(spec);
        if (pairs.isEmpty()) {
            return null;
        }
        var resolved = new LinkedHashMap<String, String>();
        for (String[] p : pairs) {
            String v = lookup.apply(p[1]);
            if (v == null) {
                throw missing.apply(p[1]);
            }
            resolved.put(p[1], v);
        }
        var env = new ArrayList<Map.Entry<String, String>>(pairs.size());
        for (String[] p : pairs) {
            env.add(Map.entry(p[0], resolved.get(p[1])));
        }
        return new ScriptSecretRun(env, new StreamingSecretRedactor(resolved));
    }

    /**
     * Streaming byte redactor matching {@link #redact} across arbitrary chunk
     * boundaries, including Unix PTY ONLCR ({@code \n -> \r\n}) and LF/CRLF
     * variants, with chunk-boundary holdback and buffer zeroing (#4680).
     */
    static final class StreamingSecretRedactor implements OutputFilter {
        private final List<byte[]> values = new ArrayList<>();
        private final List<byte[]> placeholders = new ArrayList<>();
        private final boolean[] firstBytes = new boolean[256];
        private final int maxLen;
        private byte[] pending = new byte[0];

        StreamingSecretRedactor(Map<String, String> secrets) {
            int max = 0;
            for (var e : secrets.entrySet()) {
                byte[] raw = e.getValue().getBytes(StandardCharsets.UTF_8);
                if (raw.length == 0) {
                    continue;
                }
                byte[] placeholder = ("[secret:" + e.getKey() + "]").getBytes(StandardCharsets.UTF_8);
                for (byte[] variant : ptySecretVariants(raw)) {
                    firstBytes[variant[0] & 0xff] = true;
                    if (variant.length > max) {
                        max = variant.length;
                    }
                    values.add(variant);
                    placeholders.add(placeholder);
                }
            }
            this.maxLen = max;
        }

        private static List<byte[]> ptySecretVariants(byte[] raw) {
            var out = new ArrayList<byte[]>();
            out.add(raw);
            boolean hasLf = false;
            boolean hasCrlf = false;
            for (int i = 0; i < raw.length; i++) {
                if (raw[i] == '\n') {
                    hasLf = true;
                    if (i > 0 && raw[i - 1] == '\r') {
                        hasCrlf = true;
                    }
                }
            }
            if (!hasLf) {
                return out;
            }
            var onlcr = new ByteArrayOutputStream(raw.length + 8);
            for (byte b : raw) {
                if (b == '\n') {
                    onlcr.write('\r');
                }
                onlcr.write(b);
            }
            addUnique(out, onlcr.toByteArray());
            if (hasCrlf) {
                var lf = new ByteArrayOutputStream(raw.length);
                for (int i = 0; i < raw.length; i++) {
                    if (raw[i] == '\r' && i + 1 < raw.length && raw[i + 1] == '\n') {
                        lf.write('\n');
                        i++;
                    } else {
                        lf.write(raw[i]);
                    }
                }
                addUnique(out, lf.toByteArray());
                var crlf = new ByteArrayOutputStream(raw.length + 8);
                for (int i = 0; i < raw.length; i++) {
                    if (raw[i] == '\n' && (i == 0 || raw[i - 1] != '\r')) {
                        crlf.write('\r');
                    }
                    crlf.write(raw[i]);
                }
                addUnique(out, crlf.toByteArray());
            }
            return out;
        }

        private static void addUnique(List<byte[]> list, byte[] candidate) {
            for (byte[] existing : list) {
                if (Arrays.equals(existing, candidate)) {
                    return;
                }
            }
            list.add(candidate);
        }

        private int holdFrom(int cursor) {
            int len = pending.length;
            int startMin = Math.max(cursor, Math.max(0, len - Math.max(0, maxLen - 1)));
            for (int pos = startMin; pos < len; pos++) {
                if (!firstBytes[pending[pos] & 0xff]) {
                    continue;
                }
                int suffixLen = len - pos;
                for (byte[] v : values) {
                    if (v.length > suffixLen && startsWithAt(pending, pos, v, suffixLen)) {
                        return pos;
                    }
                }
            }
            return len;
        }

        private static boolean startsWithAt(byte[] haystack, int pos, byte[] needle,
                int len) {
            for (int i = 0; i < len; i++) {
                if (haystack[pos + i] != needle[i]) {
                    return false;
                }
            }
            return true;
        }

        private int longestMatchAt(byte[] buf, int pos) {
            if (!firstBytes[buf[pos] & 0xff]) {
                return -1;
            }
            int bestIdx = -1;
            int bestLen = 0;
            int remaining = buf.length - pos;
            for (int i = 0; i < values.size(); i++) {
                byte[] v = values.get(i);
                if (v.length > bestLen && v.length <= remaining && startsWithAt(buf, pos, v, v.length)) {
                    bestLen = v.length;
                    bestIdx = i;
                }
            }
            return bestIdx;
        }

        @Override
        public byte[] push(byte[] bytes) {
            if (values.isEmpty() || bytes == null || bytes.length == 0) {
                return bytes == null ? new byte[0] : bytes;
            }
            byte[] next = new byte[pending.length + bytes.length];
            System.arraycopy(pending, 0, next, 0, pending.length);
            System.arraycopy(bytes, 0, next, pending.length, bytes.length);
            Arrays.fill(pending, (byte) 0);
            pending = next;

            var out = new ByteArrayOutputStream(pending.length);
            int cursor = 0;
            while (true) {
                int hold = holdFrom(cursor);
                if (cursor >= hold) {
                    break;
                }
                int matchPos = -1;
                int matchIdx = -1;
                for (int pos = cursor; pos < hold; pos++) {
                    int idx = longestMatchAt(pending, pos);
                    if (idx >= 0) {
                        matchPos = pos;
                        matchIdx = idx;
                        break;
                    }
                }
                if (matchPos >= 0) {
                    out.write(pending, cursor, matchPos - cursor);
                    byte[] ph = placeholders.get(matchIdx);
                    out.write(ph, 0, ph.length);
                    cursor = matchPos + values.get(matchIdx).length;
                } else {
                    out.write(pending, cursor, hold - cursor);
                    cursor = hold;
                    break;
                }
            }
            if (cursor > 0) {
                byte[] remaining = Arrays.copyOfRange(pending, cursor, pending.length);
                Arrays.fill(pending, (byte) 0);
                pending = remaining;
            }
            return out.toByteArray();
        }

        @Override
        public byte[] finish() {
            if (pending.length == 0) {
                return new byte[0];
            }
            if (values.isEmpty()) {
                byte[] out = pending;
                pending = new byte[0];
                return out;
            }
            var out = new ByteArrayOutputStream(pending.length);
            int pos = 0;
            while (pos < pending.length) {
                int idx = longestMatchAt(pending, pos);
                if (idx >= 0) {
                    byte[] ph = placeholders.get(idx);
                    out.write(ph, 0, ph.length);
                    pos += values.get(idx).length;
                } else {
                    out.write(pending[pos]);
                    pos++;
                }
            }
            Arrays.fill(pending, (byte) 0);
            pending = new byte[0];
            return out.toByteArray();
        }
    }
}
