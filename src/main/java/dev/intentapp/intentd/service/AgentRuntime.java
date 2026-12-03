package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AcpMapping.Chunk;
import dev.intentapp.intentd.service.AcpMapping.Notice;
import dev.intentapp.intentd.service.AcpMapping.ToolCall;
import dev.intentapp.intentd.service.AcpMapping.Usage;
import dev.intentapp.intentd.service.AcpSession.Activity;
import dev.intentapp.intentd.service.AcpSession.PromptOutcome;
import dev.intentapp.intentd.service.AgentModel.Session;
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
            if (r.method().equals("session/request_permission") && r.params() instanceof Map<?, ?> p && p.get("options") instanceof List<?> options) {
                String chosen = null;
                for (Object o : options) {
                    if (o instanceof Map<?, ?> opt
                            && opt.get("kind") instanceof String kind
                            && kind.startsWith("allow")
                            && opt.get("optionId") instanceof String id) {
                        chosen = id;
                        break;
                    }
                }
                var outcome = new LinkedHashMap<String, Object>();
                if (chosen == null) {
                    outcome.put("outcome", "cancelled");
                } else {
                    outcome.put("outcome", "selected");
                    outcome.put("optionId", chosen);
                }
                l.conn.respondResult(r.id(), Map.of("outcome", outcome));
                return;
            }
            l.conn.respondError(r.id(), -32601, "method not found: " + r.method(), null);
        } catch (AcpConnection.Failure ignored) {
            // the agent went away
        }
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

    private static String missingField(Map<?, ?> p, String... fields) {
        for (String f : fields) {
            if (!(p.get(f) instanceof String)) {
                return f;
            }
        }
        return null;
    }

    private void fileRequest(Live l, Incoming r) throws AcpConnection.Failure {
        boolean write = r.method().equals("fs/write_text_file");
        if (!(r.params() instanceof Map<?, ?> p)) {
            l.conn.respondError(r.id(), -32602, "invalid params: invalid type: null, expected struct", null);
            return;
        }
        String missing = write ? missingField(p, "sessionId", "path", "content") : missingField(p, "sessionId", "path");
        if (missing != null) {
            l.conn.respondError(r.id(), -32602, "invalid params: missing field `" + missing + "`", null);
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
                String content = Plugins.readUtf8(path);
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

    private void onNotification(Session s, Live l, Map<String, Object> note) {
        l.activity.touch();
        Transcript t = l.transcript;
        if (t == null) {
            return;
        }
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
                events.publishSession("chat:stream:delta", s.workspaceId, s.id, delta);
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
        events.publishSession("agent:tool:call", s.workspaceId, s.id, data);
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
                var texts = new ArrayList<String>();
                for (var b : content) {
                    if ("text".equals(b.get("type")) && b.get("text") instanceof String tx) {
                        texts.add(tx);
                    }
                }
                String column = role.equals("user") ? "last_user_preview" : "last_assistant_preview";
                String preview = role.equals("user") ? userText(texts) : lastResponse(texts);
                store.exec(db, "UPDATE agent_session SET " + column + " = ?, last_message_role = ?, last_message_id = ?, last_tool_use_preview = NULL WHERE id = ?",
                        preview, role, id, agentId);
            }
            return null;
        });
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("role", role);
        m.put("content", content);
        return m;
    }

    static String userText(List<String> blocks) {
        String text = SkillService.rustTrim(String.join("\n", blocks));
        return text.isEmpty() ? null : text;
    }

    /**
     * {@code last_response_and_digest_from_blocks}' response half (digest spans
     * stripped).
     */
    static String lastResponse(List<String> blocks) {
        String last = null;
        for (String block : blocks) {
            String text = SkillService.rustTrim(block);
            if (text.isEmpty()) {
                continue;
            }
            String cleaned = SkillService.rustTrim(text.replaceAll("(?s)<agent_digest>.*?</agent_digest>", ""));
            if (cleaned.isEmpty()) {
                continue;
            }
            String line = null;
            for (String l : SkillService.lines(cleaned)) {
                if (!SkillService.rustTrim(l).isEmpty()) {
                    line = SkillService.rustTrim(l);
                }
            }
            last = line != null ? line : cleaned.codePoints()
                    .limit(200)
                    .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                    .toString();
        }
        return last;
    }

    void publishMessageEvents(String workspaceId, String agentId, Map<String, Object> message,
            List<String> texts) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("agentId", agentId);
        payload.put("messageId", message.get("id"));
        payload.put("role", message.get("role"));
        events.publishSession("agent:message", workspaceId, agentId, payload);
        var last = new LinkedHashMap<String, Object>(payload);
        String role = (String) message.get("role");
        if (role.equals("user") || role.equals("assistant")) {
            last.put("lastMessageRole", role);
            last.put("lastMessageId", message.get("id"));
            String preview = role.equals("assistant") ? lastResponse(texts) : userText(texts);
            if (preview != null) {
                last.put(role.equals("assistant") ? "lastAgentResponse" : "lastUserMessage", preview);
            }
        }
        events.publishSession("agent:last-message", workspaceId, agentId, last);
    }

    // ---- turns ----------------------------------------------------------------------------------

    /** Runs one prompt turn on a virtual thread. */
    void startTurn(Session s, String text) {
        Thread.ofVirtual()
                .name("agent-turn-" + s.id)
                .start(() -> runTurn(s, text));
    }

    private void setStatus(String agentId, String status) {
        store.tx(db -> store.exec(db, "UPDATE agent_session SET status = ?, updated_at = ? WHERE id = ?",
                status, Ids.now(), agentId));
    }

    private void runTurn(Session s, String text) {
        Live l;
        try {
            l = ensureLive(s);
        } catch (Failure f) {
            failed(s, f.getMessage());
            return;
        }
        l.turn.lock();
        try {
            setStatus(s.id, "active");
            var t = new Transcript(EventBus.uuidV7());
            String started = Ids.now();
            l.transcript = t;
            l.activity.touch();
            var prompt = new ArrayList<Object>();
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", text);
            prompt.add(block);
            PromptOutcome outcome;
            try {
                outcome = AcpSession.prompt(l.conn, l.acpSessionId, prompt, l.activity);
            } catch (AcpConnection.Failure f) {
                l.transcript = null;
                setStatus(s.id, "error");
                failed(s, f.getMessage());
                return;
            }
            l.transcript = null;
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
                publishMessageEvents(s.workspaceId, s.id, message, t.textBlocks());
                persisted = true;
            }
            setStatus(s.id, "idle");
            var end = new LinkedHashMap<String, Object>();
            end.put("agentId", s.id);
            if (persisted) {
                end.put("messageId", t.messageId);
            }
            if (abnormal) {
                end.put("finishReason", stop);
            }
            String preview = lastResponse(t.textBlocks());
            if (preview != null) {
                end.put("lastAgentResponse", preview);
            }
            events.publishSession("agent:stream:end", s.workspaceId, s.id, end);
            var idle = new LinkedHashMap<String, Object>();
            idle.put("agentId", s.id);
            idle.put("reason", "stream_complete");
            idle.put("finishReason", stop);
            idle.put("status", "idle");
            String summary = summary(t.blocks);
            if (summary != null) {
                idle.put("lastResponseSummary", summary);
            }
            idle.put("agentName", s.name);
            idle.put("isBackground", s.isBackground);
            idle.put("isWaitingForOtherAgents", false);
            events.publishSession("agent:idle", s.workspaceId, s.id, idle);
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

    private void failed(Session s, String error) {
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("error", error);
        events.publishSession("agent:failed", s.workspaceId, s.id, data);
    }

    /** Stops every live process (shutdown). */
    void shutdown() {
        for (var l : live.values()) {
            l.conn.close();
            McpService.reapProcess(l.process);
        }
        live.clear();
    }

    /** Stops one agent's process (delete / retire). */
    void stop(String agentId) {
        Live l = live.remove(agentId);
        if (l != null) {
            l.conn.close();
            McpService.reapProcess(l.process);
        }
    }
}
