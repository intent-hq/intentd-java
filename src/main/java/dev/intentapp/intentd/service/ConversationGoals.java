package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Caller;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Conversation goal (PROTOCOL §5.5): the {@code /goal} command and
 * {@code agent.setGoal}. Both validate, compare-and-set the stored goal
 * (never advancing {@code updatedAt}), write one transcript-only
 * {@code goal_command} notice row outside any turn, and emit
 * {@code agent:updated { agentId, goal, goalSetBy }} when the goal changed.
 * Nothing here wakes the agent or touches its queue or turn state.
 */
final class ConversationGoals {
    static final String COMMAND = "/goal";
    static final int MAX_CHARS = 1000;
    static final String NOTICE_TYPE = "goal_command";
    static final String ATTACHMENTS_ERROR = "/goal does not take attachments";
    static final String TOO_LONG_ERROR = "goal is too long (max 1000 characters)";
    static final String NO_GOAL_NOTICE = "No goal set. Send /goal followed by what done looks like.";
    static final String REMOVED_NOTICE = "Goal removed.";
    static final int SET_BY_NAME_CAP_BYTES = 128;
    private static final int MAX_WRITE_ATTEMPTS = 8;

    private final Store store;
    private final EventBus events;
    private final AgentService agents;

    ConversationGoals(Store store, EventBus events, AgentService agents) {
        this.store = store;
        this.events = events;
        this.agents = agents;
    }

    // ---- errors --------------------------------------------------------------------------------

    static RpcException tooLong() {
        return new RpcException(RpcException.INVALID_PARAMS, TOO_LONG_ERROR, GitCli.ordered("code", "goal-too-long", "maxLength", (long) MAX_CHARS));
    }

    static RpcException attachments() {
        return new RpcException(RpcException.INVALID_PARAMS, ATTACHMENTS_ERROR, GitCli.ordered("code", "goal-attachments-not-allowed"));
    }

    static RpcException agentNotFound() {
        return new RpcException(RpcException.INVALID_PARAMS, "agent not found", null);
    }

    static RpcException agentRetired() {
        return new RpcException(RpcException.INVALID_PARAMS, "agent is retired", GitCli.ordered("code", "agent-retired"));
    }

    // ---- pure helpers --------------------------------------------------------------------------

    /** {@code parse_command}: the statement after {@code /goal}, or null. */
    static String parseCommand(String content) {
        String t = content.strip();
        if (!t.startsWith(COMMAND)) {
            return null;
        }
        String rest = t.substring(COMMAND.length());
        if (rest.isEmpty()) {
            return "";
        }
        return Character.isWhitespace(rest.codePointAt(0)) ? rest.strip() : null;
    }

    /** {@code metadata_is_plain}: absent, null, or an object without {@code type}. */
    static boolean metadataIsPlain(Object metadata) {
        return metadata == null || metadata instanceof Map<?, ?> m && !m.containsKey("type");
    }

    /** {@code normalize}: trimmed goal, null when empty; too long is an error. */
    static String normalize(String goal) {
        String t = goal == null ? "" : goal.strip();
        if (t.isEmpty()) {
            return null;
        }
        if (t.codePointCount(0, t.length()) > MAX_CHARS) {
            throw tooLong();
        }
        return t;
    }

    static String writeAction(String current, String next) {
        if (Objects.equals(current, next)) {
            return "unchanged";
        }
        if (current == null) {
            return "set";
        }
        return next == null ? "cleared" : "updated";
    }

    static boolean writes(String action) {
        return action.equals("set") || action.equals("updated") || action.equals("cleared");
    }

    static String noticeText(String action, String goal) {
        if (goal == null) {
            return action.equals("cleared") || action.equals("unchanged")
                    ? REMOVED_NOTICE
                    : NO_GOAL_NOTICE;
        }
        return switch (action) {
            case "set" -> "Goal set: " + goal;
            case "updated" -> "Goal updated: " + goal;
            case "unchanged" -> "Goal unchanged: " + goal;
            case "shown" -> "Current goal: " + goal;
            default -> REMOVED_NOTICE;
        };
    }

    static String capName(String name) {
        if (name == null) {
            return null;
        }
        var sb = new StringBuilder();
        name.codePoints()
            .filter(c -> !Character.isISOControl(c))
            .forEach(sb::appendCodePoint);
        String s = sb.toString();
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= SET_BY_NAME_CAP_BYTES) {
            return s;
        }
        int end = SET_BY_NAME_CAP_BYTES;
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(bytes, 0, end, StandardCharsets.UTF_8);
    }

    /**
     * {@code goal_command_statement}: the {@code /goal} statement of an
     * {@code agent.sendMessage}, or null when the send is ordinary text.
     */
    static String commandStatement(Map<String, Object> p, String content) {
        if (!Boolean.TRUE.equals(p.get("interpretCommands")) || CallerAgent.id() != null) {
            return null;
        }
        if (!metadataIsPlain(p.get("messageMetadata"))) {
            return null;
        }
        String statement = parseCommand(content);
        if (statement == null) {
            return null;
        }
        if (hasBlocks(p.get("imageBlocks")) || hasBlocks(p.get("fileBlocks"))) {
            throw attachments();
        }
        return statement;
    }

    private static boolean hasBlocks(Object v) {
        return v != null && !(v instanceof List<?> l && l.isEmpty());
    }

    // ---- service path --------------------------------------------------------------------------

    private record Target(String workspaceId, String goal, Object setBy) {}

    /** {@code goal_target}: the agent's workspace and stored goal after the gates. */
    private Target target(String workspaceId, String agentId) {
        if (CallerAgent.id() != null) {
            throw new RpcException(-32003, "forbidden: agents cannot set a conversation goal", null);
        }
        var s = agents.load(agentId);
        if (s == null || workspaceId != null && !workspaceId.equals(s.workspaceId)) {
            throw agentNotFound();
        }
        if (s.retiredAt != null) {
            throw agentRetired();
        }
        var w = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElseThrow(ConversationGoals::agentNotFound);
        if (w.str("retired_at") != null) {
            throw WorkspaceService.retired(s.workspaceId);
        }
        return new Target(s.workspaceId, s.goal, s.goalSetBy);
    }

    /** {@code goal_writer}: the bound wire principal's attribution snapshot. */
    private Map<String, Object> writer() {
        String id = Caller.principalId();
        if (id == null) {
            return null;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT id, display_name, login FROM principal WHERE id = ?", id));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var m = new LinkedHashMap<String, Object>();
        m.put("principalId", r.get("id"));
        m.put("displayName", capName((String) r.get("display_name")));
        m.put("login", capName((String) r.get("login")));
        return m;
    }

    private record Written(String action, String goal, Object setBy) {}

    private Written write(String ws, String agentId, Target t,
                          String next) {
        String current = t.goal();
        Object currentSetBy = t.setBy();
        Map<String, Object> writer = null;
        boolean writerRead = false;
        for (int i = 0; i < MAX_WRITE_ATTEMPTS; i++) {
            String action = writeAction(current, next);
            if (!writes(action)) {
                return new Written(action, current, currentSetBy);
            }
            if (next != null && !writerRead) {
                writer = writer();
                writerRead = true;
            }
            Map<String, Object> setBy = next == null ? null : writer;
            String setByJson = setBy == null ? null : Json.write(setBy);
            String expected = current;
            int n = store.tx(db -> store.exec(db, "UPDATE agent_session SET goal = ?, goal_set_by = ? WHERE id = ? AND workspace_id = ? AND goal IS ? AND goal IS NOT ?",
                    next, setByJson, agentId, ws, expected, next));
            if (n > 0) {
                var data = new LinkedHashMap<String, Object>();
                data.put("agentId", agentId);
                data.put("goal", next);
                data.put("goalSetBy", setBy);
                events.publishSession("agent:updated", ws, agentId, data);
                return new Written(action, next, setBy);
            }
            var s = agents.load(agentId);
            if (s == null) {
                throw agentNotFound();
            }
            current = s.goal;
            currentSetBy = s.goalSetBy;
        }
        throw RpcException.internal("the conversation goal kept changing concurrently; try again");
    }

    /**
     * {@code persist_goal_notice}: the transcript-only notice row; returns its
     * id.
     */
    private String notice(String ws, String agentId, String action,
                          String goal) {
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", noticeText(action, goal));
        var blocks = new ArrayList<Map<String, Object>>();
        blocks.add(block);
        var md = new LinkedHashMap<String, Object>();
        md.put("type", NOTICE_TYPE);
        md.put("action", action);
        md.put("goal", goal);
        String principal = Caller.principalId();
        if (principal != null) {
            md.put("fromPrincipalId", principal);
        }
        String id = EventBus.uuidV7();
        var message = agents.runtime.appendMessage(agentId, id, "system", blocks, md,
                Ids.now());
        agents.runtime.publishMessageEvents(ws, agentId, message, null);
        return id;
    }

    private String noticeAfterWrite(String ws, String agentId, String action,
            String goal) {
        try {
            return notice(ws, agentId, action, goal);
        } catch (RuntimeException e) {
            System.err.println("conversation goal stored but its notice row could not be written: " + e);
            return null;
        }
    }

    /** {@code agent_set_goal_op}. */
    Map<String, Object> setGoal(Map<String, Object> p) {
        if (!(p.get("agentId") instanceof String agentId) || agentId.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: agentId");
        }
        if (!p.containsKey("goal")) {
            throw RpcException.invalidParams("invalid params: goal is required (a string or null)");
        }
        Object raw = p.get("goal");
        if (raw != null && !(raw instanceof String)) {
            throw RpcException.invalidParams("invalid params: goal must be a string or null");
        }
        String next = normalize((String) raw);
        String wsParam = p.get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        var t = target(wsParam, agentId);
        var w = write(t.workspaceId(), agentId, t, next);
        var out = new LinkedHashMap<String, Object>();
        out.put("action", w.action());
        out.put("goal", w.goal());
        if (w.setBy() != null) {
            out.put("goalSetBy", w.setBy());
        }
        if (writes(w.action())) {
            String id = noticeAfterWrite(t.workspaceId(), agentId, w.action(),
                    w.goal());
            if (id != null) {
                out.put("noticeMessageId", id);
            }
        }
        return out;
    }

    /** {@code agent_goal_command_op}: show (empty statement) or set the goal. */
    Map<String, Object> command(String workspaceId, String agentId, String statement) {
        String next = normalize(statement);
        var t = target(workspaceId, agentId);
        Written w = next == null ? new Written("shown", t.goal(), t.setBy()) : write(t.workspaceId(), agentId, t, next);
        String noticeId = writes(w.action()) ? noticeAfterWrite(t.workspaceId(), agentId, w.action(),
                w.goal())
                : notice(t.workspaceId(), agentId, w.action(),
                w.goal());
        var cmd = new LinkedHashMap<String, Object>();
        cmd.put("name", "goal");
        cmd.put("action", w.action());
        cmd.put("goal", w.goal());
        if (w.setBy() != null) {
            cmd.put("goalSetBy", w.setBy());
        }
        if (noticeId != null) {
            cmd.put("noticeMessageId", noticeId);
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("success", true);
        out.put("queued", false);
        out.put("command", cmd);
        return out;
    }
}
