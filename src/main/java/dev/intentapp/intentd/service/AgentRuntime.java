package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AcpMapping.Chunk;
import dev.intentapp.intentd.service.AcpMapping.Notice;
import dev.intentapp.intentd.service.AcpMapping.ToolCall;
import dev.intentapp.intentd.service.AcpMapping.Usage;
import dev.intentapp.intentd.service.AcpSession.Activity;
import dev.intentapp.intentd.service.AcpSession.PromptOutcome;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentTerminals.Reply;
import dev.intentapp.intentd.store.Store;

/**
 * Live agent processes and prompt turns (first slice of intentd's {@code
 * AgentManager} / {@code agent_session} turn loop): spawn the provider,
 * {@code initialize} / {@code authenticate} / {@code session/new}, run one
 * {@code session/prompt} per user message, map {@code session/update}s into
 * the transcript and {@code chat:stream:delta} / {@code agent:tool:call}
 * events, persist the assistant row, then {@code agent:stream:end} and
 * {@code agent:idle}. Only the {@code mock} provider (intentd's E2E agent)
 * spawns so far.
 */
final class AgentRuntime {
    static final Duration INITIALIZE_TIMEOUT = AcpSession.envMillis("INTENTD_ACP_INITIALIZE_TIMEOUT_MS", Duration.ofSeconds(30));

    private final Store store;
    private final EventBus events;
    private final Map<String, Live> live = new ConcurrentHashMap<>();

    /** The in-flight turn slots ({@code slots}): agents with a turn admitted. */
    final Set<String> busy = ConcurrentHashMap.newKeySet();

    /** The send queues, set by {@link AgentService}. */
    AgentQueue queue;

    /** {@code try_begin_turn}: claim the agent's turn slot; false when busy. */
    boolean tryBegin(String agentId) {
        return busy.add(agentId);
    }

    boolean isBusy(String agentId) {
        return busy.contains(agentId);
    }

    /**
     * The shared PTY host for {@code terminal/*}; null answers them as
     * unsupported.
     */
    volatile PtyHost pty;

    AgentRuntime(Store store, EventBus events) {
        this.store = store;
        this.events = events;
    }

    /** One running provider process. */
    static final class Live {
        Process process;
        AcpConnection conn;
        String acpSessionId;
        final ReentrantLock turn = new ReentrantLock();
        volatile Transcript transcript;
        final Activity activity = new Activity();
        Path root;
        Session session;

        /** PTYs this agent created with {@code terminal/create}. */
        final Set<Long> terminals = ConcurrentHashMap.newKeySet();
    }

    static final class Failure extends RuntimeException {
        Failure(String m) {
            super(m, null, false, false);
        }
    }

    // ---- spawn ----------------------------------------------------------------------------------

    private Path cwd(String workspaceId) {
        var rows = store.tx(db -> store.rows(db, "SELECT path, worktree_path, repository_path FROM workspace WHERE id = ?", workspaceId));
        if (!rows.isEmpty()) {
            for (String col : List.of("path", "worktree_path", "repository_path")) {
                if (rows.getFirst().get(col) instanceof String p && Files.isDirectory(Path.of(p))) {
                    return Path.of(p);
                }
            }
        }
        return Path.of(System.getProperty("java.io.tmpdir"));
    }

    private Live ensureLive(Session s) {
        Live existing = live.get(s.id);
        if (existing != null && existing.process.isAlive() && !existing.conn.stdoutClosed()) {
            return existing;
        }
        if (!"mock".equals(s.provider)) {
            throw new Failure("provider " + s.provider + " cannot be launched by intentd-java yet");
        }
        String script = System.getenv("MOCK_AGENT_SCRIPT_PATH");
        if (script == null) {
            throw new Failure("mock provider requires MOCK_AGENT_SCRIPT_PATH");
        }
        Path cwd = cwd(s.workspaceId);
        var pb = new ProcessBuilder("node", script).directory(cwd.toFile());
        Process p;
        try {
            p = pb.start();
        } catch (IOException e) {
            throw new Failure("failed to spawn provider: " + FileService.ioText(e));
        }
        var l = new Live();
        l.process = p;
        l.conn = new AcpConnection(p.getOutputStream(), p.getInputStream(), p.getErrorStream(),
                List.of());
        l.conn.onNotification(n -> onNotification(s, l, n));
        l.root = cwd;
        l.session = s;
        l.conn.onRequest(r -> onRequest(l, r));
        try {
            initialize(l.conn);
            var auth = new LinkedHashMap<String, Object>();
            auth.put("methodId", "none");
            l.conn.request("authenticate", auth);
            var created = AcpSession.newSession(l.conn, cwd.toString(), new ArrayList<>(), null);
            l.acpSessionId = (String) created.get("sessionId");
        } catch (AcpConnection.Failure f) {
            McpService.reapProcess(p);
            throw new Failure(f.getMessage());
        }
        store.tx(db -> store.exec(db, "UPDATE agent_session SET acp_session_id = ? WHERE id = ?", l.acpSessionId, s.id));
        live.put(s.id, l);
        return l;
    }

    static void initialize(AcpConnection conn) throws AcpConnection.Failure {
        var fs = new LinkedHashMap<String, Object>();
        fs.put("readTextFile", true);
        fs.put("writeTextFile", true);
        var session = new LinkedHashMap<String, Object>();
        session.put("notices", new LinkedHashMap<String, Object>());
        var caps = new LinkedHashMap<String, Object>();
        caps.put("fs", fs);
        caps.put("terminal", true);
        caps.put("session", session);
        var info = new LinkedHashMap<String, Object>();
        info.put("name", "Intent");
        info.put("version", Version.DAEMON);
        var params = new LinkedHashMap<String, Object>();
        params.put("protocolVersion", 1L);
        params.put("clientCapabilities", caps);
        params.put("clientInfo", info);
        conn.request("initialize", params, INITIALIZE_TIMEOUT);
    }

    /**
     * Agent→client requests: auto-approved permissions; the rest are not served
     * yet.
     */
    @SuppressWarnings("unchecked")
    private void onRequest(Live l, Incoming r) {
        try {
            if (r.method().equals("fs/read_text_file") || r.method().equals("fs/write_text_file")) {
                fileRequest(l, r);
                return;
            }
            if (r.method().equals("session/request_permission")) {
                permission(l, r);
                return;
            }
            if (r.method().equals("cursor/ask_question")) {
                var outcome = new LinkedHashMap<String, Object>();
                outcome.put("outcome", "skipped");
                outcome.put("reason", "No one can answer questions in this session; continue with your best judgement and state any assumptions.");
                l.conn.respondResult(r.id(), Map.of("outcome", outcome));
                return;
            }
            if (r.method().startsWith("terminal/")) {
                AgentTerminals.handle(pty, l, r);
                return;
            }
            if (r.method().equals("cursor/task")) {
                l.conn.respondResult(r.id(), new LinkedHashMap<String, Object>());
                return;
            }
            l.conn.respondError(r.id(), -32601, "method not found: " + r.method(), null);
        } catch (AcpConnection.Failure ignored) {
            // the agent went away
        }
    }

    // ---- permissions (intent_acp::permission + handler) -------------------------------------------

    static final Duration PERMISSION_TIMEOUT = Duration.ofMinutes(5);
    private final AtomicLong permissionCounter = new AtomicLong();

    /** Outstanding interactive prompts: request id → [data, future outcome]. */
    record PendingPermission(Map<String, Object> data, CompletableFuture<Map<String, Object>> outcome) {}

    final Map<String, PendingPermission> pendingPermissions = new ConcurrentHashMap<>();

    /** {@code assess_risk_level}. */
    static String riskLevel(String title) {
        String lower = title.toLowerCase(Locale.ROOT);
        for (String h : List.of("delete", "remove", "execute", "write", "modify", "create",
                "launch")) {
            if (lower.contains(h)) {
                return "high";
            }
        }
        for (String w : List.of("read", "view", "list", "get")) {
            if (lower.contains(w)) {
                return "low";
            }
        }
        return "medium";
    }

    private static Map<String, Object> optionView(String id, String label, boolean destructive,
            String kind, String scope) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("label", label);
        m.put("description", null);
        m.put("destructive", destructive);
        if (kind != null) {
            m.put("kind", kind);
        }
        if (scope != null) {
            m.put("scope", scope);
        }
        return m;
    }

    /** {@code normalize_options}: the agent's options, or Allow / Deny. */
    static List<Map<String, Object>> normalizeOptions(List<?> options) {
        var out = new ArrayList<Map<String, Object>>();
        if (options.isEmpty()) {
            out.add(optionView("allow_once", "Allow", false, "allow_once", null));
            out.add(optionView("reject_once", "Deny", true, "reject_once", null));
            return out;
        }
        for (Object o : options) {
            var opt = (Map<?, ?>) o;
            String kind = opt.get("kind") instanceof String k && List.of("allow_once", "allow_always", "reject_once", "reject_always").contains(k)
                    ? k
                    : null;
            String label = (String) opt.get("name");
            String scope = null;
            if ("allow_always".equals(kind)) {
                String lower = label.toLowerCase(Locale.ROOT);
                if (lower.contains("this session") || lower.contains("this conversation")) {
                    scope = "chat";
                }
            }
            out.add(optionView((String) opt.get("optionId"), label,
                    kind != null && kind.startsWith("reject"), kind, scope));
        }
        return out;
    }

    /**
     * {@code select_option}: the first option whose destructiveness matches,
     * else the first.
     */
    static String selectOption(List<Map<String, Object>> options, boolean allow) {
        for (var o : options) {
            if ((Boolean) o.get("destructive") != allow) {
                return (String) o.get("id");
            }
        }
        return options.isEmpty() ? null : (String) options.getFirst().get("id");
    }

    String policyFor(Session s) {
        String own = s.permissionPolicy == null ? null : s.permissionPolicy.strip().toLowerCase(Locale.ROOT);
        if (own != null && List.of("interactive", "allow", "auto", "deny").contains(own)) {
            return own;
        }
        return defaultPolicy.get();
    }

    volatile Supplier<String> defaultPolicy = () -> "allow";

    private static boolean validOptions(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return false;
        }
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> m)
                    || !(m.get("optionId") instanceof String)
                    || !(m.get("name") instanceof String)
                    || !(m.get("kind") instanceof String)) {
                return false;
            }
        }
        return true;
    }

    private Map<String, Object> agentActor(Session s) {
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", s.id);
        actor.put("name", s.name);
        return actor;
    }

    private void permission(Live l, Incoming r) throws AcpConnection.Failure {
        if (!(r.params() instanceof Map<?, ?> p)
                || !(p.get("sessionId") instanceof String)
                || !(p.get("toolCall") instanceof Map<?, ?> tc)
                || !(tc.get("toolCallId") instanceof String)
                || !validOptions(p.get("options"))) {
            l.conn.respondError(r.id(), -32602, "invalid params: invalid permission request", null);
            return;
        }
        Session s = l.session;
        String requestId = "perm_" + System.currentTimeMillis() + "_" + permissionCounter.incrementAndGet();
        String title = tc.get("title") instanceof String t ? t : "Permission required";
        Object rawInput = tc.get("rawInput");
        var options = normalizeOptions((List<?>) p.get("options"));
        String risk = riskLevel(title);
        var data = new LinkedHashMap<String, Object>();
        data.put("requestId", requestId);
        data.put("sessionId", s.id);
        data.put("title", title);
        data.put("description", rawInput == null ? null : "Tool input: " + Json.write(rawInput));
        data.put("options", options);
        data.put("agentName", s.name);
        data.put("riskLevel", risk);
        data.put("timestamp", System.currentTimeMillis());
        String policy = policyFor(s);
        Boolean allow = switch (policy) {
            case "allow" -> true;
            case "deny" -> false;
            case "auto" -> risk.equals("low");
            default -> null;
        };
        Map<String, Object> outcome;
        if (allow != null) {
            events.publishAs("agent:permission:request", s.workspaceId,
                    agentActor(s), s.id, data);
            String selected = selectOption(options, allow);
            outcome = new LinkedHashMap<>();
            if (selected != null) {
                outcome.put("outcome", "selected");
                outcome.put("optionId", selected);
            } else {
                outcome.put("outcome", "cancelled");
            }
        } else {
            var pending = new PendingPermission(data, new CompletableFuture<>());
            pendingPermissions.put(requestId, pending);
            events.publishAs("agent:permission:request", s.workspaceId,
                    agentActor(s), s.id, data);
            try {
                outcome = pending.outcome().get(PERMISSION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                pendingPermissions.remove(requestId);
                outcome = new LinkedHashMap<>();
                outcome.put("outcome", "cancelled");
            }
        }
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("requestId", requestId);
        resolved.put("outcome", outcome);
        events.publishAs("agent:permission:resolved", s.workspaceId,
                agentActor(s), s.id, resolved);
        l.conn.respondResult(r.id(), Map.of("outcome", outcome));
    }

    /** {@code respond_permission}: whether a pending prompt took the outcome. */
    boolean respondPermission(String requestId, Map<String, Object> outcome) {
        PendingPermission p = pendingPermissions.remove(requestId);
        return p != null && p.outcome().complete(outcome);
    }

    // ---- fs/* (intent_acp::fs + handler) ----------------------------------------------------------

    /** {@code normalize_lexical}: drop {@code .}, fold {@code ..}. */
    static Path normalizeLexical(Path path) {
        Path out = path.getRoot() == null ? Path.of("") : path.getRoot();
        for (Path part : path) {
            String name = part.toString();
            if (name.equals(".")) {
                continue;
            }
            if (name.equals("..")) {
                Path parent = out.getParent();
                if (parent != null || (out.getRoot() == null && !out.toString().isEmpty())) {
                    out = parent == null ? Path.of("") : parent;
                } else if (out.getRoot() == null) {
                    out = out.resolve("..");
                }
                continue;
            }
            out = out.resolve(name);
        }
        return out;
    }

    /**
     * {@code FileService::resolve}: inside the workspace lexically. Bug fix
     * vs intentd (bugs note #34): the nearest existing ancestor's real path
     * must also stay inside the real workspace, so a symlink cannot lead
     * the agent's file requests outside it.
     */
    static Path resolveInside(Path root, String requested) throws AcpConnection.Failure {
        Path base = normalizeLexical(root);
        Path req = Path.of(requested);
        Path resolved = normalizeLexical(req.isAbsolute() ? req : base.resolve(req));
        if (!resolved.startsWith(base)) {
            throw new AcpConnection.Failure("fs", "filesystem error: path is outside workspace scope: " + requested, null);
        }
        try {
            Path realBase = base.toRealPath();
            Path probe = resolved;
            while (probe != null && !Files.exists(probe, LinkOption.NOFOLLOW_LINKS)) {
                probe = probe.getParent();
            }
            if (probe != null && !probe.toRealPath().startsWith(realBase)) {
                throw new AcpConnection.Failure("fs", "filesystem error: path is outside workspace scope: " + requested, null);
            }
        } catch (IOException e) {
            // an unreadable ancestor: the read / write below reports it
        }
        return resolved;
    }

    /**
     * An optional {@code u32} read with serde_with's {@code DefaultOnError}:
     * anything else is absent.
     */
    private static Long u32(Object v) {
        return v instanceof Long n && n >= 0 && n <= 0xFFFFFFFFL
                ? n
                : null;
    }

    /**
     * ACP's {@code line} (1-based first line) and {@code limit} (most lines)
     * window over a read. intentd ignores both and returns the whole file;
     * the port applies them. Line 0 reads from the start.
     */
    static String lineWindow(String content, Long line, Long limit) {
        if (line == null && limit == null) {
            return content;
        }
        long skip = line == null || line == 0
                ? 0
                : line - 1;
        long take = limit == null ? Long.MAX_VALUE : limit;
        int start = 0;
        for (long i = 0;
             i < skip && start < content.length();
             i++) {
            int nl = content.indexOf('\n', start);
            start = nl < 0 ? content.length() : nl + 1;
        }
        int end = start;
        for (long i = 0;
             i < take && end < content.length();
             i++) {
            int nl = content.indexOf('\n', end);
            end = nl < 0 ? content.length() : nl + 1;
        }
        return content.substring(start, end);
    }

    private void fileRequest(Live l, Incoming r) throws AcpConnection.Failure {
        boolean write = r.method().equals("fs/write_text_file");
        Map<?, ?> p;
        try {
            p = write ? AgentTerminals.struct(r.params(), "WriteTextFileRequest", 4, List.of("sessionId", "path", "content")) : AgentTerminals.struct(r.params(), "ReadTextFileRequest", 5, List.of("sessionId", "path"));
        } catch (Reply e) {
            l.conn.respondError(r.id(), e.code, e.getMessage(), null);
            return;
        }
        Path path;
        try {
            path = resolveInside(l.root, (String) p.get("path"));
        } catch (AcpConnection.Failure f) {
            l.conn.respondError(r.id(), -32603, f.getMessage(), null);
            return;
        }
        if (!write) {
            try {
                String content = lineWindow(Plugins.readUtf8(path), u32(p.get("line")), u32(p.get("limit")));
                l.conn.respondResult(r.id(), Map.of("content", content));
            } catch (IOException e) {
                l.conn.respondError(r.id(), -32603, "filesystem error: read " + path + ": " + FileService.ioText(e), null);
            }
            return;
        }
        boolean existed = Files.exists(path);
        try {
            if (path.getParent() != null) {
                try {
                    Files.createDirectories(path.getParent());
                } catch (IOException e) {
                    l.conn.respondError(r.id(), -32603, "filesystem error: create_dir_all " + path.getParent() + ": " + FileService.ioText(e), null);
                    return;
                }
            }
            Files.writeString(path, (String) p.get("content"));
        } catch (IOException e) {
            l.conn.respondError(r.id(), -32603, "filesystem error: write " + path + ": " + FileService.ioText(e), null);
            return;
        }
        Path rootNorm = normalizeLexical(l.root);
        String rel = path.startsWith(rootNorm) ? rootNorm.relativize(path).toString() : path.toString();
        var data = new LinkedHashMap<String, Object>();
        data.put("path", rel);
        data.put("relativePath", rel);
        data.put("action", existed ? "modify" : "create");
        var actor = new LinkedHashMap<String, Object>();
        actor.put("type", "agent");
        actor.put("id", l.session.id);
        actor.put("name", l.session.name);
        events.publishAs("file:changed", l.session.workspaceId, actor, l.session.id, data);
        l.conn.respondResult(r.id(), new LinkedHashMap<String, Object>());
    }

    // ---- transcript -----------------------------------------------------------------------------

    /** The assistant message being built ({@code Transcript}). */
    static final class Transcript {
        final String messageId;
        final List<Map<String, Object>> blocks = new ArrayList<>();
        final StringBuilder text = new StringBuilder();
        boolean pendingThought;
        final Map<String, Integer> toolUse = new LinkedHashMap<>();
        final Map<String, Integer> toolResult = new LinkedHashMap<>();

        /**
         * When this turn last sent {@code agent:stream:activity} ({@code
         * System.nanoTime}).
         */
        Long lastActivityEmit;

        /** The turn's start ({@code turnStartedAt}). */
        String startedAt;

        /**
         * Set by {@code agent.stop}: the turn is over, its worker must not
         * persist or emit.
         */
        boolean aborted;

        Transcript(String messageId) {
            this.messageId = messageId;
        }

        String blockId(int index) {
            return messageId + ":" + index;
        }

        int pushChunk(String t, boolean thought) {
            if (thought != pendingThought) {
                flushText();
                pendingThought = thought;
            }
            text.append(t);
            return blocks.size();
        }

        @SuppressWarnings("unchecked")
        int pushBlock(Object content) {
            flushText();
            int index = blocks.size();
            var block = content instanceof Map<?, ?> m ? new LinkedHashMap<>((Map<String, Object>) m) : new LinkedHashMap<String, Object>();
            block.put("id", blockId(index));
            blocks.add(block);
            return index;
        }

        void flushText() {
            if (!text.isEmpty()) {
                var block = new LinkedHashMap<String, Object>();
                block.put("type", pendingThought ? "thinking" : "text");
                block.put("id", blockId(blocks.size()));
                block.put("text", text.toString());
                blocks.add(block);
                text.setLength(0);
            }
            pendingThought = false;
        }

        List<String> textBlocks() {
            var out = new ArrayList<String>();
            for (var b : blocks) {
                if ("text".equals(b.get("type")) && b.get("text") instanceof String t) {
                    out.add(t);
                }
            }
            if (!text.isEmpty() && !pendingThought) {
                out.add(text.toString());
            }
            return out;
        }
    }

    /** {@code ACTIVITY_THROTTLE}: at most one activity frame per second per turn. */
    static final Duration ACTIVITY_THROTTLE = Duration.ofSeconds(1);

    private void onNotification(Session s, Live l, Map<String, Object> note) {
        l.activity.touch();
        Transcript t = l.transcript;
        if (t == null) {
            return;
        }
        synchronized (t) {
            if (!t.aborted) {
                route(s, t, note);
            }
        }
    }

    private void route(Session s, Transcript t, Map<String, Object> note) {
        var mapped = AcpMapping.map((String) note.get("method"), note.get("params"));
        switch (mapped) {
            case null -> {
                // unmapped (plan, modes, …)
            }
            case Chunk c -> {
                int index;
                String blockType;
                if (c.text() != null) {
                    index = t.pushChunk(c.text(), c.thought());
                    blockType = c.thought() ? "thinking" : "text";
                } else {
                    blockType = c.content() instanceof Map<?, ?> m && m.get("type") instanceof String ty
                            ? ty
                            : "unknown";
                    index = t.pushBlock(c.content());
                }
                var delta = new LinkedHashMap<String, Object>();
                delta.put("agentId", s.id);
                delta.put("content", c.content());
                delta.put("messageId", t.messageId);
                delta.put("blockIndex", (long) index);
                delta.put("blockId", t.blockId(index));
                delta.put("blockType", blockType);
                if (c.text() != null) {
                    delta.put("textOffset", (long) (t.text.toString().getBytes(StandardCharsets.UTF_8).length - c.text().getBytes(StandardCharsets.UTF_8).length));
                }
                events.publishAgent("chat:stream:delta", s.workspaceId, s.id, delta);
                long now = System.nanoTime();
                if (t.lastActivityEmit == null || now - t.lastActivityEmit >= ACTIVITY_THROTTLE.toNanos()) {
                    t.lastActivityEmit = now;
                    var activity = new LinkedHashMap<String, Object>();
                    activity.put("agentId", s.id);
                    activity.put("messageId", t.messageId);
                    AgentPreview.stamp(activity,
                            AgentPreview.liveResponseAndDigest(t.textBlocks(), !t.text.isEmpty() && !t.pendingThought));
                    events.publishAgent("agent:stream:activity", s.workspaceId, s.id, activity);
                }
            }
            case ToolCall tc -> recordTool(s, t, tc);
            case Usage u -> {
                // context usage overlay comes with the stats slice
            }
            case Notice n -> {
                // diagnostics only
            }
        }
    }

    private void recordTool(Session s, Transcript t, ToolCall tc) {
        Integer use = t.toolUse.get(tc.toolCallId());
        if (use == null) {
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "tool_use");
            block.put("toolUseId", tc.toolCallId());
            block.put("name", tc.toolName());
            block.put("input", tc.input());
            use = t.pushBlock(block);
            t.toolUse.put(tc.toolCallId(), use);
        }
        Integer result = t.toolResult.get(tc.toolCallId());
        if ((tc.status().equals("completed") || tc.status().equals("error")) && result == null) {
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "tool_result");
            block.put("toolUseId", tc.toolCallId());
            block.put("content", tc.output());
            block.put("isError", tc.status().equals("error"));
            result = t.pushBlock(block);
            t.toolResult.put(tc.toolCallId(), result);
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("toolName", tc.toolName());
        data.put("title", tc.title());
        data.put("toolKind", tc.toolKind());
        data.put("toolCallId", tc.toolCallId());
        data.put("input", tc.input());
        data.put("status", tc.status());
        data.put("messageId", t.messageId);
        data.put("blockIndex", (long) use);
        data.put("blockId", t.blockId(use));
        if (tc.output() != null) {
            data.put("output", tc.output());
        }
        if (result != null) {
            data.put("resultBlockIndex", (long) result);
            data.put("resultBlockId", t.blockId(result));
        }
        events.publishAgent("agent:tool:call", s.workspaceId, s.id, data);
    }

    // ---- messages -------------------------------------------------------------------------------

    /**
     * Appends a message row and refreshes the session's preview columns; the
     * stored row id.
     */
    Map<String, Object> appendMessage(String agentId, String id, String role,
            List<Map<String, Object>> content, Map<String, Object> metadata, String createdAt) {
        String json = Json.write(content);
        store.tx(db -> {
            store.exec(
                    db,
                    "INSERT INTO agent_message (id, agent_id, seq, role, content, metadata, created_at) VALUES (?,?," + "(SELECT COALESCE(MAX(seq), -1) + 1 FROM agent_message WHERE agent_id = ?),?,?,?,?)",
                    id,
                    agentId,
                    agentId,
                    role,
                    json,
                    metadata == null ? null : Json.write(metadata),
                    createdAt);
            if (role.equals("user") || role.equals("assistant")) {
                String column = role.equals("user") ? "last_user_preview" : "last_assistant_preview";
                var toolUse = AgentPreview.lastToolUse(content);
                store.exec(
                        db,
                        "UPDATE agent_session SET " + column + " = ?, last_message_role = ?, last_message_id = ?, last_tool_use_preview = ? WHERE id = ?",
                        AgentPreview.previewColumn(role, content),
                        role,
                        id,
                        toolUse == null ? null : Json.write(toolUse),
                        agentId);
            }
            return null;
        });
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("role", role);
        m.put("content", content);
        m.put("metadata", metadata);
        return m;
    }

    /**
     * {@code publish_agent_message_events}: {@code agent:message} and
     * {@code agent:last-message} for a stored row. A user row also carries its
     * correlation ids and the resolved {@code author}.
     */
    void publishMessageEvents(String workspaceId, String agentId, Map<String, Object> message,
            String turnId) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("agentId", agentId);
        payload.put("messageId", message.get("id"));
        payload.put("role", message.get("role"));
        if (turnId != null) {
            payload.put("turnId", turnId);
        }
        Map<?, ?> metadata = message.get("metadata") instanceof Map<?, ?> md ? md : null;
        if (metadata != null && metadata.get("queueInfo") instanceof Map<?, ?> qi && qi.get("queuedMessageId") instanceof String qid) {
            payload.put("queuedMessageId", qid);
        }
        var last = new LinkedHashMap<String, Object>(payload);
        String role = (String) message.get("role");
        if (role.equals("user") || role.equals("assistant")) {
            last.put("lastMessageRole", role);
            last.put("lastMessageId", message.get("id"));
            var texts = AgentPreview.textBlocks(message.get("content"));
            String preview = role.equals("assistant") ? AgentPreview.lastResponseAndDigest(texts).response() : AgentPreview.userText(texts);
            if (preview != null) {
                last.put(role.equals("assistant") ? "lastAgentResponse" : "lastUserMessage", preview);
            }
            var toolUse = AgentPreview.lastToolUse(message.get("content"));
            if (toolUse != null) {
                last.put("lastToolUse", toolUse);
            }
        }
        if (role.equals("user")) {
            for (String field : List.of("submissionIds", "recoverySources")) {
                if (metadata != null && metadata.containsKey(field)) {
                    payload.put(field, metadata.get(field));
                }
            }
            var author = Principals.author(store, workspaceId, metadata);
            if (author != null) {
                payload.put("author", author);
                last.put("author", author);
            }
        }
        events.publishSession("agent:message", workspaceId, agentId, payload);
        events.publishSession("agent:last-message", workspaceId, agentId, last);
    }

    // ---- turns ----------------------------------------------------------------------------------

    /** Runs one prompt turn on a virtual thread. */
    void startTurn(Session s, String text, String turnId) {
        Thread.ofVirtual()
                .name("agent-turn-" + s.id)
                .start(() -> runTurn(s, text, turnId));
    }

    /**
     * {@code persist_status(_with_stop_reason)}: stores the status and
     * publishes {@code agent:status-changed}; {@code clearStop} also clears
     * the stop reason (a new turn).
     */
    private void setStatus(Session s, String status, boolean active,
                           boolean clearStop) {
        String ts = Ids.now();
        store.tx(db -> store.exec(db, clearStop ? "UPDATE agent_session SET status = ?, is_active = ?, updated_at = ?, stop_reason = NULL, stop_reason_timestamp = NULL WHERE id = ?" : "UPDATE agent_session SET status = ?, is_active = ?, updated_at = ? WHERE id = ?",
                status, active ? 1 : 0, ts, s.id));
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("status", status);
        data.put("isActive", active);
        if (clearStop) {
            data.put("stopReason", null);
            data.put("stopReasonTimestamp", null);
        }
        events.publishAgent("agent:status-changed", s.workspaceId, s.id, data);
    }

    /**
     * One turn, then intentd's worker exit: a completed turn ends ({@code
     * end_turn}: status idle, slot released) and the queue drains; a failed
     * turn releases the slot; a stopped one was already ended by {@code
     * agent.stop}.
     */
    private void runTurn(Session s, String text, String turnId) {
        String outcome = "failed";
        try {
            outcome = turnBody(s, text, turnId);
        } finally {
            if (outcome.equals("done")) {
                setStatus(s, "idle", false, false);
                busy.remove(s.id);
                queue.persist(s.id);
                drain(s);
            } else if (outcome.equals("failed")) {
                busy.remove(s.id);
            }
        }
    }

    private String turnBody(Session s, String text, String turnId) {
        Live l;
        try {
            l = ensureLive(s);
        } catch (Failure f) {
            failed(s, f.getMessage(), turnId);
            return "failed";
        }
        l.turn.lock();
        try {
            setStatus(s, "active", true, true);
            var t = new Transcript(EventBus.uuidV7());
            String started = Ids.now();
            t.startedAt = started;
            l.transcript = t;
            l.activity.touch();
            var prompt = new ArrayList<Object>();
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", text);
            prompt.add(block);
            var status = new LinkedHashMap<String, Object>();
            status.put("agentId", s.id);
            status.put("workspaceId", s.workspaceId);
            status.put("phase", "prompt");
            status.put("message", "Sent prompt\u2026");
            status.put("level", "info");
            status.put("timestamp", System.currentTimeMillis());
            events.publishAgent("agent:stream:status", s.workspaceId, s.id, status);
            PromptOutcome outcome;
            try {
                outcome = AcpSession.prompt(l.conn, l.acpSessionId, prompt, l.activity);
            } catch (AcpConnection.Failure f) {
                if (!release(l, t)) {
                    return "aborted";
                }
                setStatus(s, "error", false, false);
                failed(s, f.getMessage(), turnId);
                return "failed";
            }
            if (!release(l, t)) {
                return "aborted";
            }
            t.flushText();
            boolean persisted = false;
            String stop = outcome.stopReason();
            boolean abnormal = !stop.equals("end_turn") && !stop.equals("stream_complete");
            if (!t.blocks.isEmpty() || abnormal) {
                String ended = Ids.now();
                var meta = new LinkedHashMap<String, Object>();
                meta.put("turnStartedAt", started);
                meta.put("turnEndedAt", ended);
                if (abnormal) {
                    meta.put("finishReason", stop);
                }
                var message = appendMessage(s.id, t.messageId, "assistant", t.blocks, meta, ended);
                publishMessageEvents(s.workspaceId, s.id, message, turnId);
                persisted = true;
            }
            var end = new LinkedHashMap<String, Object>();
            end.put("agentId", s.id);
            if (persisted) {
                end.put("messageId", t.messageId);
            }
            if (turnId != null) {
                end.put("turnId", turnId);
            }
            if (abnormal) {
                end.put("finishReason", stop);
            }
            AgentPreview.stamp(end, AgentPreview.lastResponseAndDigest(t.textBlocks()));
            events.publishAgent("agent:stream:end", s.workspaceId, s.id, end);
            var idle = new LinkedHashMap<String, Object>();
            idle.put("agentId", s.id);
            idle.put("reason", "stream_complete");
            idle.put("finishReason", stop);
            idle.put("status", "idle");
            String summary = summary(t.blocks);
            if (summary != null) {
                idle.put("lastResponseSummary", summary);
            }
            stampSessionSummary(s.id, idle);
            idle.put("isWaitingForOtherAgents", false);
            if (!queue.hasReadyToSend(s.id)) {
                events.publishAgent("agent:idle", s.workspaceId, s.id, idle);
            }
            return "done";
        } finally {
            l.turn.unlock();
        }
    }

    /** {@code last_response_summary}: text blocks joined, the last 500 characters. */
    static String summary(List<Map<String, Object>> blocks) {
        var parts = new ArrayList<String>();
        for (var b : blocks) {
            if ("text".equals(b.get("type")) && b.get("text") instanceof String tx) {
                parts.add(tx);
            }
        }
        String text = String.join(" ", parts);
        if (text.isEmpty()) {
            return null;
        }
        int[] cps = text.codePoints().toArray();
        if (cps.length > 500) {
            return "..." + new String(cps, cps.length - 500, 500);
        }
        return text;
    }

    private void failed(Session s, String error, String turnId) {
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("error", error);
        if (turnId != null) {
            data.put("turnId", turnId);
        }
        events.publishAgent("agent:failed", s.workspaceId, s.id, data);
    }

    /**
     * Ends the live turn {@code t} for its worker: false when {@code agent.stop}
     * already took it over.
     */
    private static boolean release(Live l, Transcript t) {
        synchronized (t) {
            if (t.aborted) {
                return false;
            }
            l.transcript = null;
            return true;
        }
    }

    /**
     * {@code agent.stop} ({@code AgentManager::interrupt}, reason {@code
     * user_stop}): saves the streamed-so-far reply as an interrupted row,
     * sends {@code session/cancel}, marks the agent idle, then emits the
     * interrupted {@code agent:stream:end} and {@code agent:idle}. An agent
     * with no live session is stopped like intentd's kill fallback, which
     * emits nothing.
     */
    void interrupt(String agentId) {
        interrupt(agentId, "user_stop", null);
    }

    /**
     * {@code interrupt_inner} for {@code reason}: {@code user_stop} (agent.stop)
     * or {@code preempted_by_message} (a send-now preempting the turn, which
     * returns false and does nothing when no turn is in flight, and skips the
     * idle event and the drain). True when a turn was cut.
     */
    boolean interrupt(String agentId, String reason, Map<String, Object> interruptedBy) {
        boolean preemption = reason.equals("preempted_by_message");
        Live l = live.get(agentId);
        if (l == null || l.acpSessionId == null) {
            return false;
        }
        if (preemption && l.transcript == null) {
            return false;
        }
        Session s = l.session;
        Transcript t = l.transcript;
        List<Map<String, Object>> blocks = null;
        if (t != null) {
            synchronized (t) {
                if (!t.aborted && l.transcript == t) {
                    t.aborted = true;
                    l.transcript = null;
                    t.flushText();
                    blocks = new ArrayList<>(t.blocks);
                }
            }
        }
        String interruptedId = null;
        var texts = new ArrayList<String>();
        if (blocks != null) {
            String ended = Ids.now();
            var meta = new LinkedHashMap<String, Object>();
            meta.put("turnStartedAt", t.startedAt);
            meta.put("turnEndedAt", ended);
            meta.put("interrupted", true);
            meta.put("stopReason", "interrupted");
            meta.put("status", "interrupted");
            meta.put("interruptReason", reason);
            if (preemption && interruptedBy != null) {
                meta.put("interruptedBy", interruptedBy);
            }
            var message = appendMessage(s.id, t.messageId, "assistant", blocks, meta, ended);
            publishMessageEvents(s.workspaceId, s.id, message, null);
            interruptedId = t.messageId;
            texts.addAll(AgentPreview.textBlocks(blocks));
        }
        try {
            AcpSession.cancel(l.conn, l.acpSessionId);
        } catch (RuntimeException e) {
            // the transport already closed
        }
        if (blocks != null) {
            setStatus(s, "idle", false, false);
            busy.remove(s.id);
        }
        var end = new LinkedHashMap<String, Object>();
        end.put("agentId", s.id);
        end.put("stopReason", "interrupted");
        end.put("interruptReason", reason);
        if (preemption && interruptedBy != null) {
            end.put("interruptedBy", interruptedBy);
        }
        if (interruptedId != null) {
            end.put("messageId", interruptedId);
        }
        AgentPreview.stamp(end, AgentPreview.lastResponseAndDigest(texts));
        events.publishAgent("agent:stream:end", s.workspaceId, s.id, end);
        if (preemption) {
            return true;
        }
        var idle = new LinkedHashMap<String, Object>();
        idle.put("agentId", s.id);
        idle.put("reason", "interrupted");
        idle.put("status", "idle");
        stampSessionSummary(s.id, idle);
        if (!queue.hasReadyToSend(s.id)) {
            events.publishAgent("agent:idle", s.workspaceId, s.id, idle);
        }
        queue.persist(s.id);
        drain(s);
        return true;
    }

    /**
     * The session fields {@code agent:idle} carries: name, background flag,
     * a muted flag and the completion report when set.
     */
    private void stampSessionSummary(String agentId, Map<String, Object> idle) {
        var fresh = store.tx(db -> store.rows(db, "SELECT name, is_background, notifications_muted, completion_report FROM agent_session WHERE id = ?", agentId));
        if (fresh.isEmpty()) {
            return;
        }
        var row = fresh.getFirst();
        idle.put("agentName", row.get("name"));
        idle.put("isBackground", Long.valueOf(1).equals(row.get("is_background")));
        if (Long.valueOf(1).equals(row.get("notifications_muted"))) {
            idle.put("notificationsMuted", true);
        }
        if (row.get("completion_report") instanceof String report) {
            idle.put("completionReport", report);
            idle.put("report", report);
        }
    }

    // ---- queue drain (agent_manager::try_drain_queue) --------------------------------------------

    /** {@code DEQUEUE_WAIT_ANNOTATION_MIN_MS}, overridable for tests. */
    static long dequeueWaitMinMs() {
        String v = System.getenv("INTENTD_DEQUEUE_WAIT_MIN_MS");
        try {
            return v == null ? 5_000 : Long.parseLong(v.strip());
        } catch (NumberFormatException e) {
            return 5_000;
        }
    }

    /**
     * {@code try_drain_queue}: when the agent is free and ready entries wait,
     * deliver two or more as one combined turn, else the first alone.
     */
    void drain(Session s) {
        if (isBusy(s.id) || !queue.hasReadyToSend(s.id)) {
            return;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT status, retired_at, workspace_id FROM agent_session WHERE id = ?", s.id));
        if (rows.isEmpty()) {
            queue.drop(s.id);
            return;
        }
        if ("error".equals(rows.getFirst().get("status")) || rows.getFirst().get("retired_at") != null) {
            return;
        }
        if (!tryBegin(s.id)) {
            return;
        }
        var batch = queue.dequeueReadyBatch(s.id, 2);
        if (batch != null && !batch.isEmpty()) {
            flush(s, batch);
            return;
        }
        var next = queue.dequeue(s.id);
        if (next == null) {
            busy.remove(s.id);
            return;
        }
        queue.persist(s.id);
        annotateDequeueWait(next);
        stampQueuedMessageId(next);
        queue.publishProcessing(s.id, s.workspaceId, List.of(next));
        if (!next.persisted) {
            persistUser(s, next, next.turnId);
        }
        queue.finishDraining(s.id);
        queue.publishUpdated(s.id, s.workspaceId);
        startTurn(s, next.content, next.turnId);
    }

    /**
     * {@code prepare_flush_turn_claimed}: one combined turn, one stored row per
     * entry.
     */
    private void flush(Session s, List<QueuedMessage> entries) {
        queue.persist(s.id);
        for (var e : entries) {
            annotateDequeueWait(e);
            stampQueuedMessageId(e);
        }
        stampFlushBatchId(entries);
        queue.publishProcessing(s.id, s.workspaceId, entries);
        String combinedTurn = entries.getFirst().turnId;
        for (var e : entries) {
            if (!e.persisted) {
                persistUser(s, e, combinedTurn);
                e.persisted = true;
            }
        }
        queue.finishDraining(s.id);
        queue.publishUpdated(s.id, s.workspaceId);
        startTurn(s, combinedPrompt(entries), combinedTurn);
    }

    /** {@code flush_combined_prompt}: wire-only, never stored. */
    static String combinedPrompt(List<QueuedMessage> entries) {
        var out = new StringBuilder(entries.size() + " queued messages while you were working");
        for (int i = 0; i < entries.size(); i++) {
            out.append("\n\nMessage #")
               .append(i + 1)
               .append(":\n")
               .append(entries.get(i).content);
        }
        return out.toString();
    }

    /**
     * {@code annotate_dequeue_wait}: an entry that waited at least the
     * threshold gets the harness wait note and {@code queueInfo.queuedAt /
     * waitedMs}.
     */
    @SuppressWarnings("unchecked")
    static void annotateDequeueWait(QueuedMessage m) {
        if (m.messageMetadata instanceof Map<?, ?> md && md.get("monitorId") != null) {
            return;
        }
        if (m.persisted || m.content.contains(Harness.DEQUEUE_WAIT_NOTE_PREFIX)) {
            return;
        }
        Instant queued;
        try {
            queued = Instant.parse(m.queuedAt);
        } catch (RuntimeException e) {
            return;
        }
        long elapsedMs = Duration.between(queued, Instant.now()).toMillis();
        if (elapsedMs < dequeueWaitMinMs()) {
            return;
        }
        var h = Harness.latest();
        m.content = m.content + "\n\n" + h.dequeueWaitNote(m.queuedAt, h.waitDuration(elapsedMs / 1000));
        var info = new LinkedHashMap<String, Object>();
        info.put("queuedAt", m.queuedAt);
        info.put("waitedMs", Math.max(0, elapsedMs));
        if (m.messageMetadata == null) {
            var md = new LinkedHashMap<String, Object>();
            md.put("queueInfo", info);
            m.messageMetadata = md;
        } else if (m.messageMetadata instanceof Map<?, ?> md) {
            ((Map<String, Object>) md).putIfAbsent("queueInfo", info);
        }
    }

    /**
     * {@code stamp_queued_message_id}: correlation ids plus {@code
     * queueInfo.queuedMessageId}.
     */
    @SuppressWarnings("unchecked")
    static void stampQueuedMessageId(QueuedMessage m) {
        m.stampCorrelation();
        if (m.persisted) {
            return;
        }
        var md = (Map<String, Object>) m.messageMetadata;
        if (!(md.get("queueInfo") instanceof Map<?, ?>)) {
            md.put("queueInfo", new LinkedHashMap<String, Object>());
        }
        ((Map<String, Object>) md.get("queueInfo")).put("queuedMessageId", m.id);
    }

    /**
     * {@code stamp_flush_batch_id}: one shared {@code queueInfo.batchId} for a
     * flush of two or more.
     */
    @SuppressWarnings("unchecked")
    static void stampFlushBatchId(List<QueuedMessage> entries) {
        if (entries.size() < 2) {
            return;
        }
        String batch = UUID.randomUUID().toString();
        for (var m : entries) {
            if (m.persisted) {
                continue;
            }
            if (m.messageMetadata == null) {
                m.messageMetadata = new LinkedHashMap<String, Object>();
            }
            if (m.messageMetadata instanceof Map<?, ?> md) {
                var map = (Map<String, Object>) md;
                if (!map.containsKey("queueInfo")) {
                    map.put("queueInfo", new LinkedHashMap<String, Object>());
                }
                if (map.get("queueInfo") instanceof Map<?, ?> qi) {
                    ((Map<String, Object>) qi).putIfAbsent("batchId", batch);
                }
            }
        }
    }

    /**
     * {@code persist_user}: a drained entry's user row under a fresh id; the
     * text block carries the entry's metadata minus the correlation, app id
     * and principal keys.
     */
    @SuppressWarnings("unchecked")
    private void persistUser(Session s, QueuedMessage m, String turnId) {
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", m.content);
        if (m.messageMetadata instanceof Map<?, ?> md) {
            var copy = new LinkedHashMap<String, Object>((Map<String, Object>) md);
            copy.remove("submissionIds");
            copy.remove("recoverySources");
            copy.remove("userAppMessageId");
            copy.remove(Principals.FROM_PRINCIPAL_ID);
            if (!copy.isEmpty()) {
                block.put("messageMetadata", copy);
            }
        } else if (m.messageMetadata != null) {
            block.put("messageMetadata", m.messageMetadata);
        }
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        String now = Ids.now();
        var message = appendMessage(s.id, "user-msg-" + UUID.randomUUID(), "user", blocks,
                m.messageMetadata instanceof Map<?, ?> md ? (Map<String, Object>) md : null, now);
        publishMessageEvents(s.workspaceId, s.id, message, turnId);
    }

    /** Stops every live process (shutdown). */
    void shutdown() {
        for (var l : live.values()) {
            l.conn.close();
            McpService.reapProcess(l.process);
            AgentTerminals.release(pty, l);
        }
        live.clear();
    }

    /** Stops one agent's process (delete / retire). */
    void stop(String agentId) {
        Live l = live.remove(agentId);
        if (l != null) {
            l.conn.close();
            McpService.reapProcess(l.process);
            AgentTerminals.release(pty, l);
        }
    }
}
