package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentRuntime.Transcript;
import dev.intentapp.intentd.service.Pagination.Newest;

/**
 * {@code chat.subscribe} / {@code chat.unsubscribe} (§7.1): the structured
 * live transcript of one agent. A seq-0 snapshot (the newest {@code
 * agent.getConversation} page bounded by {@code limit}, the merged live turn
 * and the activity flags; a {@code sinceMessageId} resume; the progressive
 * history mode), then block deltas ({@code subscriptions.rs} {@code
 * ChatDeltaState}): text/thinking chunks (full text or {@code textDelta}
 * fragments), tool blocks, the terminal reconcile with orphan {@code
 * removedIds}, non-assistant row deltas, and a fresh snapshot after a
 * transcript invalidation. Port difference: the writer does not conflate
 * buffered chunk deltas under backpressure, and a lag drops events instead
 * of re-snapshotting.
 */
public final class ChatChannel {
    static final int DEFAULT_LIMIT = 20;
    static final int MAX_LIMIT = 200;
    static final List<String> EVENTS = List.of("chat:stream:delta", "agent:tool:call", "agent:stream:end", "agent:message", "agent:updated");

    private final EventBus events;
    private final AgentService agents;

    public ChatChannel(EventBus events, AgentService agents) {
        this.events = events;
        this.agents = agents;
    }

    public void register(Router router) {
        router.register("chat.subscribe", this::subscribe);
        router.register("chat.unsubscribe", (p, c) -> {
            if (!(p.raw().get("subscriptionId") instanceof String sid) || sid.isEmpty()) {
                throw RpcException.invalidParams("subscriptionId is required");
            }
            return Map.of("success", events.unsubscribe(c, sid));
        });
    }

    // ---- snapshots ----

    private Conversation conversation() {
        return new Conversation(agents.store, agents.runtime);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> page(String agent, int limit) {
        Session s = agents.load(agent);
        if (s == null) {
            throw RpcException.notFound("Agent not found");
        }
        return conversation().page(s, agent, (long) limit, null, null,
                null, false);
    }

    /** {@code chat_snapshot}. */
    Map<String, Object> snapshot(String agent, String since, int limit) {
        Map<String, Object> snap;
        boolean overlay = true;
        try {
            snap = new LinkedHashMap<>(page(agent, limit));
        } catch (RpcException e) {
            snap = emptySnapshot(agent);
            overlay = !"not-found".equals(e.data() instanceof Map<?, ?> d ? d.get("code") : null);
        }
        if (since != null) {
            resumeFilter(snap, since);
        }
        if (overlay) {
            overlayLive(agent, snap, limit);
        }
        return snap;
    }

    private static Map<String, Object> emptySnapshot(String agent) {
        var m = new LinkedHashMap<String, Object>();
        m.put("agentId", agent);
        m.put("messages", new ArrayList<>());
        m.put("truncated", false);
        m.put("totalMessages", 0L);
        m.put("nextToken", null);
        return m;
    }

    @SuppressWarnings("unchecked")
    private static void resumeFilter(Map<String, Object> snap, String since) {
        var messages = (List<Object>) snap.get("messages");
        int found = -1;
        for (int i = 0;
             messages != null && i < messages.size();
             i++) {
            if (messages.get(i) instanceof Map<?, ?> m && since.equals(m.get("id"))) {
                found = i;
                break;
            }
        }
        if (found >= 0) {
            snap.put("messages",
                    new ArrayList<>(messages.subList(found + 1, messages.size())));
            snap.put("resumed", true);
            snap.put("truncated", false);
            snap.put("nextToken", null);
        } else {
            snap.put("resumed", false);
        }
    }

    /**
     * {@code overlay_live_state}: merge the live slot and stamp the activity
     * flags.
     */
    @SuppressWarnings("unchecked")
    private void overlayLive(String agent, Map<String, Object> snap, int limit) {
        boolean streaming = agents.runtime.isBusy(agent);
        Transcript live = agents.runtime.liveTurn(agent);
        if (live != null) {
            String messageId;
            List<Map<String, Object>> blocks;
            synchronized (live) {
                messageId = live.messageId;
                blocks = live.snapshotBlocks();
            }
            if (!blocks.isEmpty()) {
                var copy = (List<Object>) Json.parse(Json.write(blocks));
                ToolBlocks.slimMessageBlocks(copy, null);
                mergeLive(snap, agent, messageId, copy, streaming, limit);
            }
        }
        Map<String, Object> lite;
        try {
            lite = (Map<String, Object>) agents.get(Map.of("agentId", agent)).get("agent");
        } catch (RuntimeException e) {
            lite = Map.of();
        }
        snap.put("isResponding", Boolean.TRUE.equals(lite.get("isResponding")));
        snap.put("isWaitingOnTool", Boolean.TRUE.equals(lite.get("isWaitingOnTool")));
        snap.put("isWaitingForOtherAgents", Boolean.TRUE.equals(lite.get("isWaitingForOtherAgents")));
        snap.put("waitingForAgentIds", lite.get("waitingForAgentIds") instanceof List<?> l ? l : List.of());
        snap.put("turnInFlight", Boolean.TRUE.equals(lite.get("turnInFlight")));
        snap.put("lastStreamActivityAt", lite.get("lastStreamActivityAt"));
    }

    @SuppressWarnings("unchecked")
    private static void mergeLive(Map<String, Object> snap, String agent, String messageId,
            List<Object> blocks, boolean streaming, int limit) {
        long total = snap.get("totalMessages") instanceof Number n ? n.longValue() : 0;
        var messages = new ArrayList<Object>((List<Object>) snap.getOrDefault("messages", List.of()));
        for (Object m : messages) {
            if (m instanceof Map<?, ?> row && messageId.equals(row.get("id"))) {
                return;
            }
        }
        var row = new LinkedHashMap<String, Object>();
        row.put("id", messageId);
        row.put("agentId", agent);
        row.put("seq", total);
        row.put("role", "assistant");
        row.put("contentBlocks", blocks);
        row.put("timestamp", Ids.now());
        row.put("isStreaming", streaming);
        messages.add(row);
        snap.put("messages", messages);
        snap.put("totalMessages", total + 1);
        // rebudget_merged_page: the limit, then the slim byte budget, anchored at the newest row.
        int lo = Math.max(0, messages.size() - limit);
        var sizes = new ArrayList<Integer>();
        for (Object m : messages.subList(lo, messages.size())) {
            sizes.add((int) ToolBlocks.serializedSize(m));
        }
        lo += Pagination.budgetPage(sizes, new Newest(), ToolBlocks.SLIM_PAGE_BUDGET)[0];
        if (lo == 0) {
            return;
        }
        Object boundary = ((Map<?, ?>) messages.get(lo)).get("seq");
        messages.subList(0, lo).clear();
        if (boundary instanceof Number b) {
            snap.put("truncated", true);
            snap.put("nextToken", Pagination.remintBackward((int) b.longValue()));
        }
    }

    // ---- subscribe ----

    private Object subscribe(Params p, Connection c) {
        Map<String, Object> raw = p.raw();
        if (!(raw.get("agentId") instanceof String agent) || agent.isEmpty()) {
            throw RpcException.invalidParams("agentId is required");
        }
        int limit = DEFAULT_LIMIT;
        Object l = raw.get("limit");
        if (l != null) {
            if (!(l instanceof Long n) || n < 1 || n > MAX_LIMIT) {
                throw RpcException.invalidParams("limit must be an integer between 1 and 200");
            }
            limit = (int) (long) n;
        }
        String since = null;
        Object s = raw.get("sinceMessageId");
        if (s != null) {
            if (!(s instanceof String str)) {
                throw RpcException.invalidParams("sinceMessageId must be a string");
            }
            since = str.isEmpty() ? null : str;
        }
        boolean progressive = false;
        Object h = raw.get("historyDelivery");
        if (h != null) {
            if ("progressive".equals(h)) {
                progressive = true;
            } else if (!"snapshot".equals(h)) {
                throw RpcException.invalidParams("historyDelivery must be \"snapshot\" or \"progressive\"");
            }
        }
        boolean incremental = false;
        Object e = raw.get("deltaEncoding");
        if (e != null) {
            if ("incremental".equals(e)) {
                incremental = true;
            } else if (!"full".equals(e)) {
                throw RpcException.invalidParams("deltaEncoding must be \"full\" or \"incremental\"");
            }
        }
        Object pr = raw.get("projection");
        if (pr != null && !"slim".equals(pr)) {
            throw RpcException.invalidParams("projection must be \"slim\"");
        }
        String replaceGroup = raw.get("replaceGroup") instanceof String g ? g : null;
        var state = new State(agent, incremental);
        String[] id = new String[1];
        var seq = new AtomicLong(1);
        int lim = limit;
        String sinceId = since;
        boolean prog = progressive;
        var subscription = events.subscribeChannel(
                c,
                EVENTS,
                null,
                replaceGroup,
                () -> initial(id[0], agent, sinceId, lim, prog, state,
                        seq),
                event -> frames(id[0], agent, event, lim, prog, state,
                        seq),
                () -> recovery(id[0], agent, lim, prog, state, seq));
        id[0] = subscription.id();
        Router.afterReply(subscription::start);
        return Map.of("subscriptionId", id[0]);
    }

    /** Frames joined for the writer ({@code '\0'} separates frames). */
    private static String join(List<String> frames) {
        return frames.isEmpty() ? null : String.join("\u0000", frames);
    }

    @SuppressWarnings("unchecked")
    private String initial(
            String sid,
            String agent,
            String since,
            int limit,
            boolean progressive,
            State state,
            AtomicLong seq) {
        var frames = new ArrayList<String>();
        Map<String, Object> snap;
        List<Map<String, Object>> history = new ArrayList<>();
        if (!progressive || since != null) {
            snap = snapshot(agent, since, limit);
        } else {
            snap = null;
        }
        if (progressive) {
            if (snap != null && Boolean.TRUE.equals(snap.get("resumed"))) {
                stampComplete(snap, limit);
            } else {
                var first = progressiveStart(agent, limit, history);
                if (since != null) {
                    first.put("resumed", false);
                }
                snap = first;
            }
        }
        if (state.incremental) {
            snap.put("deltaEncoding", "incremental");
        }
        frames.add(NoteService.subscriptionPush(sid, "snapshot", 0, "snapshot", snap, false,
                null));
        state.seedFromSnapshot(snap);
        for (var frame : history) {
            if (frame.get("message") instanceof Map<?, ?> m) {
                state.seedHistory((Map<String, Object>) m);
            }
            frames.add(NoteService.subscriptionPush(sid, "history", seq.getAndIncrement(), "history", frame,
                    false, null));
        }
        return join(frames);
    }

    private static void stampComplete(Map<String, Object> snap, int target) {
        int received = snap.get("messages") instanceof List<?> l ? l.size() : 0;
        snap.put("historyDelivery", "progressive");
        var ih = new LinkedHashMap<String, Object>();
        ih.put("target", (long) target);
        ih.put("received", (long) received);
        ih.put("complete", true);
        snap.put("initialHistory", ih);
    }

    /**
     * {@code InitialHistory}: the newest row as the snapshot, then one older
     * row per history frame until the target or the start, and the terminal
     * frame with the cursor.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> progressiveStart(String agent, int target, List<Map<String, Object>> frames) {
        Session s = agents.load(agent);
        if (s == null) {
            var snap = emptySnapshot(agent);
            snap.remove("truncated");
            snap.remove("nextToken");
            snap.put("historyDelivery", "progressive");
            snap.put(
                    "initialHistory",
                    Map.of("target", (long) target, "received", 0L, "complete",
                            true));
            snap.put("nextToken", null);
            snap.put("truncated", false);
            return snap;
        }
        var conv = conversation();
        var snap = new LinkedHashMap<>(conv.historyBatch(s, agent, null, 1));
        var rows = (List<Object>) snap.get("messages");
        Object persistedId = rows.isEmpty() ? null : ((Map<?, ?>) rows.getFirst()).get("id");
        long persistedSeq = rows.isEmpty() ? 0 : ((Number) ((Map<?, ?>) rows.getFirst()).get("seq"))
                .longValue();
        overlayLive(agent, snap, 1);
        rows = (List<Object>) snap.get("messages");
        int received = rows.size();
        long before = persistedId == null
                ? 0
                : !rows.isEmpty() && persistedId.equals(((Map<?, ?>) rows.getFirst()).get("id"))
                        ? persistedSeq
                        : persistedSeq + 1;
        Object total = snap.get("totalMessages");
        snap.put("historyDelivery", "progressive");
        var ih = new LinkedHashMap<String, Object>();
        ih.put("target", (long) target);
        ih.put("received", (long) received);
        ih.put("complete", received == 0);
        snap.put("initialHistory", ih);
        snap.put("nextToken", null);
        snap.put("truncated", false);
        if (received == 0) {
            return snap;
        }
        while (true) {
            if (received < target && before > 0) {
                var batch = (List<Object>) conv.historyBatch(s, agent, before, target - received).get("messages");
                if (batch.isEmpty()) {
                    before = 0;
                    continue;
                }
                for (Object row : batch) {
                    if (received >= target) {
                        break;
                    }
                    before = ((Number) ((Map<?, ?>) row).get("seq")).longValue();
                    received++;
                    var f = new LinkedHashMap<String, Object>();
                    f.put("message", row);
                    f.put("target", (long) target);
                    f.put("received", (long) received);
                    f.put("complete", false);
                    frames.add(f);
                }
                continue;
            }
            String next = Pagination.remintBackward((int) before);
            var f = new LinkedHashMap<String, Object>();
            f.put("target", (long) target);
            f.put("received", (long) received);
            f.put("complete", true);
            f.put("nextToken", next);
            f.put("truncated", next != null);
            f.put("totalMessages", total);
            frames.add(f);
            return snap;
        }
    }

    @SuppressWarnings("unchecked")
    private String frames(
            String sid,
            String agent,
            Map<String, Object> event,
            int limit,
            boolean progressive,
            State state,
            AtomicLong seq) {
        if (!agent.equals(event.get("sessionId"))) {
            return null;
        }
        var data = event.get("data") instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.<String, Object>of();
        if ("agent:updated".equals(event.get("type"))) {
            if (!data.containsKey("truncatedCount") && !data.containsKey("replacedCount")) {
                return null;
            }
            return recovery(sid, agent, limit, progressive, state, seq);
        }
        Map<String, Object> delta = state.delta(event, data);
        if (delta == null) {
            return null;
        }
        var out = new ArrayList<String>();
        for (Map<String, Object> part : split(delta)) {
            out.add(NoteService.subscriptionPush(sid, "delta", seq.getAndIncrement(), "delta", part,
                    false, null));
        }
        return join(out);
    }

    /**
     * A fresh snapshot at the next seq ({@code resumed: false}) that reseeds the
     * delta mapper: after a transcript edit, and the lag self-heal when the
     * connection dropped frames of this channel (intentd {@code
     * attempt_chat_recovery}; one retry, never an empty page).
     */
    private String recovery(String sid, String agent, int limit,
                            boolean progressive, State state, AtomicLong seq) {
        Map<String, Object> snap = null;
        for (int attempt = 0;
             attempt < 2 && snap == null;
             attempt++) {
            try {
                snap = new LinkedHashMap<>(page(agent, limit));
            } catch (RuntimeException e) {
                snap = null;
            }
        }
        if (snap == null) {
            return null;
        }
        overlayLive(agent, snap, limit);
        if (progressive) {
            stampComplete(snap, limit);
        }
        if (state.incremental) {
            snap.put("deltaEncoding", "incremental");
        }
        snap.put("resumed", false);
        state.reset();
        state.seedFromSnapshot(snap);
        return NoteService.subscriptionPush(sid, "snapshot", seq.getAndIncrement(), "snapshot", snap,
                false, null);
    }

    /**
     * {@code split_chat_delta}: an over-budget envelope becomes several,
     * removals last.
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> split(Map<String, Object> delta) {
        if (ToolBlocks.serializedSize(delta) <= ToolBlocks.SLIM_PAGE_BUDGET) {
            return List.of(delta);
        }
        var entries = new ArrayList<Object[]>();
        for (Object e : (List<Object>) delta.getOrDefault("added", List.of())) {
            entries.add(new Object[] {true, e});
        }
        for (Object e : (List<Object>) delta.getOrDefault("updated", List.of())) {
            entries.add(new Object[] {false, e});
        }
        long base = ToolBlocks.serializedSize(envelope(List.of(), List.of(), List.of()));
        var out = new ArrayList<Map<String, Object>>();
        var a = new ArrayList<Object>();
        var u = new ArrayList<Object>();
        long size = base;
        for (Object[] entry : entries) {
            long bytes = ToolBlocks.serializedSize(entry[1]) + 1;
            if (size + bytes > ToolBlocks.SLIM_PAGE_BUDGET && !(a.isEmpty() && u.isEmpty())) {
                out.add(envelope(new ArrayList<>(a), new ArrayList<>(u), List.of()));
                a.clear();
                u.clear();
                size = base;
            }
            size += bytes;
            ((boolean) entry[0] ? a : u).add(entry[1]);
        }
        out.add(envelope(a, u, (List<?>) delta.getOrDefault("removedIds", List.of())));
        return out;
    }

    // ---- the delta mapper (ChatDeltaState) ----

    final class State {
        final String agent;
        final boolean incremental;
        final Map<String, String> textAcc = new HashMap<>();
        final Map<String, String> snapshotText = new HashMap<>();
        final Map<String, Map<String, Object>> mediaAcc = new HashMap<>();
        final Set<String> seen = new HashSet<>();
        final Set<String> emitted = new HashSet<>();
        String messageId;
        final List<Object[]> liveBlocks = new ArrayList<>();

        State(String agent, boolean incremental) {
            this.agent = agent;
            this.incremental = incremental;
        }

        void reset() {
            textAcc.clear();
            snapshotText.clear();
            mediaAcc.clear();
            seen.clear();
            emitted.clear();
            messageId = null;
            liveBlocks.clear();
        }

        void resetTurn() {
            textAcc.clear();
            mediaAcc.clear();
            seen.clear();
            emitted.clear();
            messageId = null;
            liveBlocks.clear();
        }

        @SuppressWarnings("unchecked")
        void seedFromSnapshot(Map<String, Object> snap) {
            if (!(snap.get("messages") instanceof List<?> messages)) {
                return;
            }
            snapshotText.clear();
            for (Object m : messages) {
                if (m instanceof Map<?, ?> row) {
                    seedHistory((Map<String, Object>) row);
                }
            }
            Map<String, Object> streamingRow = null;
            for (Object m : messages) {
                if (m instanceof Map<?, ?> row && Boolean.TRUE.equals(row.get("isStreaming"))) {
                    streamingRow = (Map<String, Object>) row;
                    break;
                }
            }
            if (streamingRow == null || !(streamingRow.get("id") instanceof String mid)) {
                return;
            }
            messageId = mid;
            boolean seeded = false;
            if (streamingRow.get("contentBlocks") instanceof List<?> blocks) {
                for (Object b : blocks) {
                    if (!(b instanceof Map<?, ?> block) || !(block.get("id") instanceof String bid)) {
                        continue;
                    }
                    seen.add(bid);
                    emitted.add(bid);
                    String type = block.get("type") instanceof String t ? t : null;
                    if ("text".equals(type) || "thinking".equals(type)) {
                        rememberMarker(bid, type);
                        if (block.get("text") instanceof String text) {
                            textAcc.put(bid, text);
                        }
                        if (block.get("media") instanceof Map<?, ?> media) {
                            mediaAcc.put(bid, new LinkedHashMap<>((Map<String, Object>) media));
                        }
                    } else {
                        remember(bid, (Map<String, Object>) block);
                    }
                    seeded = true;
                }
            }
            if (!seeded) {
                rememberMarker(mid + ":0", "text");
            }
        }

        void seedHistory(Map<String, Object> msg) {
            if (msg.get("contentBlocks") instanceof List<?> blocks) {
                for (Object b : blocks) {
                    if (b instanceof Map<?, ?> block
                            && ("text".equals(block.get("type")) || "thinking".equals(block.get("type")))
                            && block.get("id") instanceof String id
                            && block.get("text") instanceof String text) {
                        snapshotText.put(id, text);
                    }
                }
            }
        }

        Map<String, Object> delta(Map<String, Object> event, Map<String, Object> data) {
            String type = (String) event.get("type");
            switch (type) {
                case "chat:stream:delta", "agent:tool:call" -> {
                    Map<String, Object> closed = closeSuperseded(data);
                    Map<String, Object> live = type.equals("chat:stream:delta") ? chunk(data) : tool(data);
                    return merge(closed, live);
                }
                case "agent:stream:end" -> {
                    if (messageId == null && data.get("messageId") instanceof String m) {
                        messageId = m;
                    }
                    Map<String, Object> d = reconcile();
                    resetTurn();
                    return d;
                }
                case "agent:message" -> {
                    return messageRow(data);
                }
                default -> {
                    return null;
                }
            }
        }

        private Map<String, Object> closeSuperseded(Map<String, Object> data) {
            if (!(data.get("messageId") instanceof String next) || messageId == null || messageId.equals(next)) {
                return null;
            }
            Map<String, Object> closed = reconcile();
            resetTurn();
            return closed;
        }

        @SuppressWarnings("unchecked")
        private List<Object> newestMessages() {
            try {
                return (List<Object>) page(agent, DEFAULT_LIMIT).get("messages");
            } catch (RuntimeException e) {
                return null;
            }
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> messageRow(Map<String, Object> data) {
            if (!(data.get("role") instanceof String role) || role.equals("assistant") || !(data.get("messageId") instanceof String mid)) {
                return null;
            }
            List<Object> messages = newestMessages();
            if (messages == null) {
                return null;
            }
            Map<String, Object> closed = null;
            if (messageId != null) {
                Long rowSeq = seqOf(messages, messageId);
                Long userSeq = seqOf(messages, mid);
                if (rowSeq != null && userSeq != null && rowSeq < userSeq) {
                    closed = reconcileRows(messageId, messages);
                    resetTurn();
                }
            }
            Map<String, Object> msg = null;
            for (Object m : messages) {
                if (m instanceof Map<?, ?> row && mid.equals(row.get("id"))) {
                    msg = (Map<String, Object>) row;
                }
            }
            if (msg == null) {
                return closed;
            }
            String realRole = msg.get("role") instanceof String r ? r : role;
            if (realRole.equals("assistant") || !(msg.get("contentBlocks") instanceof List<?> blocks)) {
                return closed;
            }
            Object seqv = msg.get("seq");
            Object ts = msg.get("timestamp");
            Object metadata = msg.get("metadata");
            Object appMessageId = msg.get("appMessageId");
            Object author = msg.get("author");
            var added = new ArrayList<Object>();
            var updated = new ArrayList<Object>();
            for (int i = 0; i < blocks.size(); i++) {
                var block = new LinkedHashMap<String, Object>((Map<String, Object>) blocks.get(i));
                String bid = block.get("id") instanceof String id && !id.isEmpty()
                        ? id
                        : mid + ":" + i;
                block.put("id", bid);
                boolean isAdded = seen.add(bid);
                var entity = entity(mid, realRole, block, seqv, ts, true);
                if (metadata != null) {
                    entity.put("metadata", metadata);
                }
                if (appMessageId != null) {
                    entity.put("appMessageId", appMessageId);
                }
                if (author != null) {
                    entity.put("author", author);
                }
                (isAdded ? added : updated).add(entity);
            }
            Map<String, Object> row = added.isEmpty() && updated.isEmpty()
                    ? null
                    : envelope(added, updated, List.of());
            return merge(closed, row);
        }

        private Long seqOf(List<Object> messages, String id) {
            for (Object m : messages) {
                if (m instanceof Map<?, ?> row && id.equals(row.get("id")) && row.get("seq") instanceof Number n) {
                    return n.longValue();
                }
            }
            return null;
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> chunk(Map<String, Object> data) {
            if (!(data.get("blockId") instanceof String blockId) || !(data.get("messageId") instanceof String mid) || !data.containsKey("content")) {
                return null;
            }
            String blockType = data.get("blockType") instanceof String t ? t : "text";
            Object content = data.get("content");
            Map<String, Object> block;
            if (blockType.equals("text") || blockType.equals("thinking")) {
                String chunk = content instanceof String c ? c : "";
                String snapshot = snapshotText.get(blockId);
                String acc = textAcc.computeIfAbsent(blockId, k -> snapshot == null ? "" : snapshot);
                if (snapshot != null) {
                    seen.add(blockId);
                }
                if (data.get("textOffset") instanceof Long offset) {
                    byte[] accBytes = acc.getBytes(StandardCharsets.UTF_8);
                    byte[] chunkBytes = chunk.getBytes(StandardCharsets.UTF_8);
                    long overlap = Math.max(0, accBytes.length - offset);
                    if (overlap >= chunkBytes.length) {
                        return null;
                    }
                    if (overlap > 0) {
                        int o = (int) overlap;
                        if ((chunkBytes[o] & 0xC0) == 0x80) {
                            return null;
                        }
                        chunk = new String(Arrays.copyOfRange(chunkBytes, o, chunkBytes.length), StandardCharsets.UTF_8);
                    }
                }
                acc = acc + chunk;
                textAcc.put(blockId, acc);
                Map<String, Object> chunkMedia = data.get("media") instanceof Map<?, ?> md ? (Map<String, Object>) md : null;
                if (chunkMedia != null) {
                    mediaAcc.computeIfAbsent(blockId, k -> new LinkedHashMap<>()).putAll(chunkMedia);
                }
                block = new LinkedHashMap<>();
                block.put("type", blockType);
                block.put("id", blockId);
                if (incremental) {
                    block.put("textDelta", chunk);
                } else {
                    block.put("text", acc);
                    boundLiveText(block);
                }
                if (chunkMedia != null) {
                    block.put("media", chunkMedia);
                }
                rememberMarker(blockId, blockType);
            } else {
                if (!(content instanceof Map<?, ?> obj)) {
                    return null;
                }
                block = new LinkedHashMap<>((Map<String, Object>) obj);
                block.put("id", blockId);
                remember(blockId, block);
            }
            messageId = mid;
            boolean added = note(blockId);
            var entity = entity(mid, "assistant", block, null, null, false);
            return added ? envelope(List.of(entity), List.of(), List.of()) : envelope(List.of(), List.of(entity), List.of());
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> tool(Map<String, Object> data) {
            if (!(data.get("blockId") instanceof String blockId) || !(data.get("messageId") instanceof String mid) || !(data.get("toolCallId") instanceof String callId)) {
                return null;
            }
            messageId = mid;
            String status = data.get("status") instanceof String st ? st : "started";
            Map<String, Object> use = ToolBlocks.toolUseBlock(
                    blockId,
                    str(data.get("toolName")),
                    str(data.get("title")),
                    data.get("input"),
                    callId,
                    str(data.get("toolKind")),
                    status,
                    data.get("mcp"));
            ToolBlocks.slimToolBlock(use);
            boolean useAdded = note(blockId);
            remember(blockId, use);
            var added = new ArrayList<Object>();
            var updated = new ArrayList<Object>();
            (useAdded ? added : updated).add(entity(mid, "assistant", use, null, null, false));
            if (status.equals("completed") || status.equals("error")) {
                if (data.containsKey("output") && data.get("resultBlockId") instanceof String resultId) {
                    var result = new LinkedHashMap<String, Object>();
                    result.put("type", "tool_result");
                    result.put("id", resultId);
                    result.put("tool_use_id", callId);
                    result.put("output", data.get("output"));
                    result.put("is_error", status.equals("error"));
                    ToolBlocks.slimToolBlock(result);
                    boolean resAdded = note(resultId);
                    remember(resultId, result);
                    (resAdded ? added : updated).add(entity(mid, "assistant", result, null, null, false));
                }
                List<?> registered = data.get("registeredAttachments") instanceof List<?> r ? r : null;
                if (status.equals("completed") || registered != null && !registered.isEmpty()) {
                    List<?> items = registered != null
                            ? registered
                            : ToolBlocks.liftProposalResource(data.get("output")) instanceof Object item ? List.of(item) : List.of();
                    List<?> ids = data.get("proposalBlockIds") instanceof List<?> pid ? pid : List.of();
                    for (int i = 0; i < Math.min(items.size(), ids.size()); i++) {
                        if (!(ids.get(i) instanceof String attachId)) {
                            continue;
                        }
                        Map<String, Object> attach = ToolBlocks.proposalResourceBlock(attachId, items.get(i));
                        boolean a = note(attachId);
                        remember(attachId, attach);
                        (a ? added : updated).add(entity(mid, "assistant", attach, null, null, false));
                    }
                }
            }
            return envelope(added, updated, List.of());
        }

        private static String str(Object v) {
            return v instanceof String s ? s : "";
        }

        private Map<String, Object> reconcile() {
            if (messageId == null) {
                return null;
            }
            List<Object> messages = newestMessages();
            if (messages == null) {
                messages = newestMessages();
            }
            if (messages == null) {
                return bestEffort(messageId);
            }
            return reconcileRows(messageId, messages);
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> reconcileRows(String mid, List<Object> messages) {
            var added = new ArrayList<Object>();
            var updated = new ArrayList<Object>();
            var persisted = new HashSet<String>();
            for (Object m : messages) {
                if (!(m instanceof Map<?, ?> msg) || !mid.equals(msg.get("id"))) {
                    continue;
                }
                Object seqv = msg.get("seq");
                Object ts = msg.get("timestamp");
                Object metadata = msg.get("metadata");
                if (msg.get("contentBlocks") instanceof List<?> blocks) {
                    for (Object b : blocks) {
                        if (!(b instanceof Map<?, ?> block) || !(block.get("id") instanceof String bid)) {
                            continue;
                        }
                        persisted.add(bid);
                        boolean isAdded = !seen.contains(bid);
                        var entity = entity(mid, "assistant", new LinkedHashMap<>((Map<String, Object>) block), seqv, ts,
                                true);
                        if (metadata != null) {
                            entity.put("metadata", metadata);
                        }
                        (isAdded ? added : updated).add(entity);
                    }
                }
            }
            var removed = new TreeSet<String>();
            for (String id : emitted) {
                if (!persisted.contains(id)) {
                    removed.add(id);
                }
            }
            return envelope(added, updated, new ArrayList<>(removed));
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> bestEffort(String mid) {
            var updated = new ArrayList<Object>();
            for (Object[] e : liveBlocks) {
                String id = (String) e[0];
                Map<String, Object> block = (Map<String, Object>) e[1];
                String t = block.get("type") instanceof String s ? s : "";
                if (!block.containsKey("text") && (t.equals("text") || t.equals("thinking"))) {
                    var b = new LinkedHashMap<String, Object>();
                    b.put("type", t);
                    b.put("id", id);
                    b.put("text", textAcc.getOrDefault(id, ""));
                    if (mediaAcc.containsKey(id)) {
                        b.put("media", mediaAcc.get(id));
                    }
                    boundLiveText(b);
                    block = b;
                }
                updated.add(entity(mid, "assistant", block, null, null, true));
            }
            return envelope(List.of(), updated, List.of());
        }

        private void remember(String id, Map<String, Object> block) {
            for (Object[] e : liveBlocks) {
                if (e[0].equals(id)) {
                    e[1] = block;
                    return;
                }
            }
            liveBlocks.add(new Object[] {id, block});
        }

        private void rememberMarker(String id, String type) {
            var marker = new LinkedHashMap<String, Object>();
            marker.put("type", type);
            marker.put("id", id);
            remember(id, marker);
        }

        private boolean note(String id) {
            emitted.add(id);
            return seen.add(id);
        }

        private Map<String, Object> entity(String mid, String role, Map<String, Object> block,
                Object seqv, Object ts, boolean complete) {
            var e = new LinkedHashMap<String, Object>();
            e.put("agentId", agent);
            e.put("messageId", mid);
            e.put("role", role);
            if (seqv != null) {
                e.put("messageSeq", seqv);
            }
            if (ts != null) {
                e.put("timestamp", ts);
            }
            if (complete) {
                e.put("streamingComplete", true);
            }
            e.put("block", block);
            return e;
        }
    }

    /**
     * {@code bound_live_text}: a slim live text block over the page budget is
     * cut to a preview.
     */
    private static void boundLiveText(Map<String, Object> block) {
        if (ToolBlocks.serializedSize(block) <= ToolBlocks.SLIM_PAGE_BUDGET) {
            return;
        }
        var list = new ArrayList<Object>(List.of(block));
        ToolBlocks.fitOversizedSlimRow(list, ToolBlocks.serializedSize(block), ToolBlocks.SLIM_PAGE_BUDGET);
    }

    private static Map<String, Object> envelope(List<?> added, List<?> updated,
            List<?> removed) {
        var m = new LinkedHashMap<String, Object>();
        m.put("added", added);
        m.put("updated", updated);
        m.put("removedIds", removed);
        return m;
    }

    /** {@code merge_deltas}: concatenate two envelopes. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> merge(Map<String, Object> first, Map<String, Object> second) {
        if (first == null) {
            return second;
        }
        if (second == null) {
            return first;
        }
        var out = new LinkedHashMap<String, Object>();
        for (String k : List.of("added", "updated", "removedIds")) {
            var l = new ArrayList<Object>((List<Object>) first.getOrDefault(k, List.of()));
            l.addAll((List<Object>) second.getOrDefault(k, List.of()));
            out.put(k, l);
        }
        return out;
    }
}
