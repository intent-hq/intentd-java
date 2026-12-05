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
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Provider worker observations ({@code agent_workers.rs},
 * {@code intent-acp/src/workers.rs}, PROTOCOL §5.5b): a bounded, memory-only
 * projection of the background workers an allowlisted adapter reports through
 * the AIR async-tasks extension. First terminal report wins, seen-ID
 * tombstones survive eviction, ended rows are evicted before running ones,
 * and only a provider frame changes a row.
 */
final class AgentWorkers {
    static final int MAX_ROWS = 256;
    static final int MAX_SEEN = 1024;
    static final long MAX_SAFE_INTEGER = (1L << 53) - 1;
    static final String STOP_METHOD = "_session/async_task/stop";

    /**
     * {@code interrupted_agent.reason} of an agent shut down with running
     * workers.
     */
    static final String INTERRUPTED_WITH_WORKERS_REASON = "background_workers";

    static final List<String> TERMINAL = List.of("completed", "failed", "stopped");
    static final List<String> WORKER_UPDATES = List.of("async_task_spawned", "async_task_state_update", "async_task_progress");
    static final List<String> GENUINE_TOOL_FIELDS = List.of("status", "title", "kind", "rawInput", "rawOutput", "content",
            "locations");

    /** An adapter the daemon pins (§5.5b table). */
    record Adapter(String provider, String name, String version,
                   String source) {}

    private static volatile List<Adapter> adapters;

    /** {@code SUPPORTED_ADAPTERS}: codex-acp and claude-agent-acp at their pins. */
    static List<Adapter> supportedAdapters() {
        List<Adapter> a = adapters;
        if (a != null) {
            return a;
        }
        var out = new ArrayList<Adapter>();
        for (String[] p : new String[][] {{"codex", "codex-air"}, {"claude-code", "claude-air"}}) {
            Map<String, Object> cfg = ProviderService.provider(p[0]);
            if (cfg != null && cfg.get("npxOnlyPackage") instanceof String spec) {
                int at = spec.lastIndexOf('@');
                if (at > 0 && at < spec.length() - 1) {
                    out.add(new Adapter(p[0], spec.substring(0, at), spec.substring(at + 1), p[1]));
                }
            }
        }
        adapters = List.copyOf(out);
        return adapters;
    }

    static String baseProvider(String provider) {
        int at = provider.indexOf('@');
        return at < 0 ? provider : provider.substring(0, at);
    }

    static Adapter adapterFor(String provider) {
        String base = baseProvider(provider);
        return supportedAdapters()
                .stream()
                .filter(a -> a.provider.equals(base))
                .findFirst()
                .orElse(null);
    }

    /** {@code is_control}. */
    static boolean control(int c) {
        return c <= 0x1f || c == 0x7f;
    }

    /** {@code is_wire_id}. */
    static boolean wireId(String v) {
        return v != null
                && !v.isEmpty()
                && v.getBytes(StandardCharsets.UTF_8).length <= 256
                && v.codePoints().noneMatch(AgentWorkers::control);
    }

    /** {@code bounded}: controls become spaces, cut on a char boundary. */
    static String bounded(String value, int maxBytes) {
        var out = new StringBuilder();
        int bytes = 0;
        int i = 0;
        while (i < value.length()) {
            int c = value.codePointAt(i);
            i += Character.charCount(c);
            if (control(c)) {
                c = ' ';
            }
            int len = c < 0x80
                    ? 1
                    : c < 0x800
                            ? 2
                            : c < 0x10000 ? 3 : 4;
            if (bytes + len > maxBytes) {
                break;
            }
            out.appendCodePoint(c);
            bytes += len;
        }
        return out.toString();
    }

    static String acceptedTaskType(String provider, Object taskType) {
        if (!(taskType instanceof String s)) {
            return null;
        }
        String t = SkillService.rustTrim(bounded(s, 64));
        if (t.isEmpty() || t.equals("agent") || t.equals("local_agent")) {
            return null;
        }
        if (baseProvider(provider).equals("codex") && !t.equals("shell")) {
            return null;
        }
        return t;
    }

    // ------------------------------------------------------------ frames

    enum Routing {
        WORKER,
        MARKER,
        FORWARD
    }

    /** {@code route}: worker reports and backgrounded markers never reach turns. */
    static Routing route(Map<?, ?> params) {
        if (!(params.get("update") instanceof Map<?, ?> update) || !(update.get("sessionUpdate") instanceof String kind)) {
            return Routing.FORWARD;
        }
        if (WORKER_UPDATES.contains(kind)) {
            return Routing.WORKER;
        }
        if (kind.equals("tool_call_update") && backgroundedMarker(update) && GENUINE_TOOL_FIELDS.stream().noneMatch(update::containsKey)) {
            return Routing.MARKER;
        }
        return Routing.FORWARD;
    }

    static boolean backgroundedMarker(Map<?, ?> update) {
        return update.get("_meta") instanceof Map<?, ?> meta
                && meta.get("jetbrains") instanceof Map<?, ?> j
                && j.get("air") instanceof Map<?, ?> a
                && a.get("asyncTasks") instanceof Map<?, ?> t
                && Boolean.TRUE.equals(t.get("backgrounded"));
    }

    /** {@code request_async_tasks}: the AIR extension request in {@code _meta}. */
    @SuppressWarnings("unchecked")
    static void requestAsyncTasks(Map<String, Object> meta) {
        if (!(meta.get("jetbrains") instanceof Map<?, ?>)) {
            meta.put("jetbrains", new LinkedHashMap<String, Object>());
        }
        var jetbrains = (Map<String, Object>) meta.get("jetbrains");
        if (!(jetbrains.get("air") instanceof Map<?, ?>)) {
            jetbrains.put("air", new LinkedHashMap<String, Object>());
        }
        var air = (Map<String, Object>) jetbrains.get("air");
        air.put("version", 1L);
        if (!(air.get("capabilities") instanceof List<?>)) {
            air.put("capabilities", new ArrayList<Object>());
        }
        var caps = new ArrayList<Object>((List<Object>) air.get("capabilities"));
        if (caps.stream().noneMatch("asyncTasks"::equals)) {
            caps.add("asyncTasks");
        }
        air.put("capabilities", caps);
    }

    record Frame(String sessionId, Map<?, ?> update, long receivedAtMs) {}

    private static final long ANCHOR_WALL = System.currentTimeMillis();
    private static final long ANCHOR_NANOS = System.nanoTime();

    /** {@code now_ms}: wall time at first use plus monotonic elapsed time. */
    static long nowMs() {
        return ANCHOR_WALL + (System.nanoTime() - ANCHOR_NANOS) / 1_000_000L;
    }

    // -------------------------------------------------------- projection

    static final class Row {
        String asyncTaskId;
        String toolCallId;
        String name;
        String taskType;
        boolean canStop;
        long firstObservedAt;
        long observedAt;
        String providerState;

        boolean ended() {
            return TERMINAL.contains(providerState);
        }
    }

    /** The receiving scope of one outer ACP connection. */
    static final class Scope {
        final String workspaceId;
        final String agentId;
        final String provider;
        String acpSessionId;
        final String connectionGeneration;

        Scope(String workspaceId, String agentId, String provider,
              String acpSessionId, String connectionGeneration) {
            this.workspaceId = workspaceId;
            this.agentId = agentId;
            this.provider = provider;
            this.acpSessionId = acpSessionId;
            this.connectionGeneration = connectionGeneration;
        }

        Scope copy() {
            return new Scope(workspaceId, agentId, provider, acpSessionId, connectionGeneration);
        }
    }

    /** {@code Projection}: the bounded view of one generation. */
    static final class Projection {
        Scope scope;
        final Adapter adapter;
        final String unsupported;
        String continuity;
        final List<Row> rows = new ArrayList<>();
        final Set<String> seen = new HashSet<>();
        long now;
        boolean truncated;
        final int maxRows;
        final int maxSeen;

        Projection(Scope scope, String name, String version,
                   boolean negotiated) {
            this(scope, name, version, negotiated, MAX_ROWS, MAX_SEEN);
        }

        Projection(Scope scope, String name, String version,
                   boolean negotiated, int maxRows, int maxSeen) {
            this.scope = scope;
            this.adapter = adapterFor(scope.provider);
            if (adapter == null) {
                unsupported = "provider";
            } else if (!adapter.name.equals(name) || !adapter.version.equals(version)) {
                unsupported = "adapter-version";
            } else if (!negotiated) {
                unsupported = "not-negotiated";
            } else {
                unsupported = null;
            }
            continuity = scope.connectionGeneration != null ? "continuous" : "lost";
            this.maxRows = maxRows;
            this.maxSeen = maxSeen;
        }

        static Projection noSession(String workspaceId, String agentId, String provider) {
            return new Projection(new Scope(workspaceId, agentId, provider, null, null),
                    null, null, false);
        }

        String generation() {
            return scope.connectionGeneration;
        }

        /** {status, reason}; reason null only when supported. */
        String[] supportState() {
            if (scope.acpSessionId == null || scope.connectionGeneration == null) {
                return new String[] {"unavailable", "no-session"};
            }
            if (unsupported != null) {
                return new String[] {"unsupported", unsupported};
            }
            if (continuity.equals("lost")) {
                return new String[] {"unavailable", "continuity-lost"};
            }
            return new String[] {"supported", null};
        }

        boolean supported() {
            return supportState()[1] == null;
        }

        boolean bindSession(String sessionId) {
            if (sessionId.equals(scope.acpSessionId) || !wireId(sessionId)) {
                return false;
            }
            if (scope.acpSessionId != null) {
                rows.clear();
                seen.clear();
                truncated = false;
            }
            scope.acpSessionId = sessionId;
            return true;
        }

        long clock(long t) {
            now = Long.compareUnsigned(now, t) >= 0 ? now : t;
            return now;
        }

        boolean ingest(Frame frame) {
            if (!supported() || !continuity.equals("continuous")) {
                return false;
            }
            if (frame.sessionId == null || !frame.sessionId.equals(scope.acpSessionId)) {
                return false;
            }
            Map<?, ?> u = frame.update;
            if (!(u.get("asyncTaskId") instanceof String taskId) || !wireId(taskId)) {
                return false;
            }
            String toolCallId = null;
            if (u.containsKey("toolCallId")) {
                if (u.get("toolCallId") instanceof String s && wireId(s)) {
                    toolCallId = s;
                } else {
                    return false;
                }
            }
            String kind = u.get("sessionUpdate") instanceof String k ? k : null;
            String taskType = "async_task_spawned".equals(kind) ? acceptedTaskType(scope.provider, u.get("taskType")) : null;
            long at = frame.receivedAtMs;
            if (Long.compareUnsigned(at, MAX_SAFE_INTEGER) > 0) {
                return false;
            }
            if ("async_task_spawned".equals(kind) && taskType == null) {
                if (!seen.contains(taskId) && seen.size() < maxSeen) {
                    seen.add(taskId);
                }
                return false;
            }
            boolean spawned = taskType != null;
            String endedState = null;
            if ("async_task_state_update".equals(kind) && u.get("state") instanceof String st && TERMINAL.contains(st)) {
                endedState = st;
            }
            if (!spawned && endedState == null) {
                return false;
            }
            clock(at);
            String state = spawned ? "running" : endedState;
            for (Row row : rows) {
                if (row.asyncTaskId.equals(taskId)) {
                    if (spawned || row.ended() || at < row.observedAt) {
                        return false;
                    }
                    row.providerState = state;
                    row.observedAt = at;
                    return true;
                }
            }
            if (seen.contains(taskId)) {
                return false;
            }
            if (seen.size() >= maxSeen) {
                boolean changed = !truncated;
                truncated = true;
                return changed;
            }
            seen.add(taskId);
            if (rows.size() >= maxRows) {
                int victim = 0;
                for (int i = 0; i < rows.size(); i++) {
                    if (rows.get(i).ended()) {
                        victim = i;
                        break;
                    }
                }
                rows.remove(victim);
                truncated = true;
            }
            var row = new Row();
            row.asyncTaskId = taskId;
            row.toolCallId = toolCallId;
            row.name = u.get("name") instanceof String n ? bounded(n, 512) : null;
            row.taskType = taskType;
            row.canStop = spawned && Boolean.TRUE.equals(u.get("canStop"));
            row.firstObservedAt = at;
            row.observedAt = at;
            row.providerState = state;
            rows.add(row);
            return true;
        }

        boolean disconnect() {
            if (!continuity.equals("continuous")) {
                return false;
            }
            continuity = "disconnected";
            return true;
        }

        boolean hasRunningWorkers() {
            return supported() && continuity.equals("continuous") && rows.stream().anyMatch(r -> r.providerState.equals("running"));
        }

        /** {@code running_worker_ids}. */
        List<String> runningWorkerIds() {
            if (!(supported() && continuity.equals("continuous"))) {
                return List.of();
            }
            return rows.stream()
                       .filter(r -> r.providerState.equals("running"))
                       .map(r -> r.asyncTaskId)
                       .toList();
        }

        Map<String, Object> snapshot(long t) {
            long asOf = clock(t);
            var out = new LinkedHashMap<String, Object>();
            out.put("workspaceId", scope.workspaceId);
            out.put("agentId", scope.agentId);
            out.put("provider", scope.provider);
            out.put("acpSessionId", scope.acpSessionId);
            out.put("connectionGeneration", scope.connectionGeneration);
            String[] s = supportState();
            var support = new LinkedHashMap<String, Object>();
            support.put("status", s[0]);
            if (s[1] != null) {
                support.put("reason", s[1]);
            }
            out.put("support", support);
            out.put("continuity", continuity);
            out.put("asOf", asOf);
            out.put("truncated", truncated);
            var workers = new ArrayList<Object>();
            for (Row r : rows) {
                workers.add(rowJson(r));
            }
            out.put("workers", workers);
            return out;
        }

        private Map<String, Object> rowJson(Row r) {
            var identity = new LinkedHashMap<String, Object>();
            identity.put("workspaceId", scope.workspaceId);
            identity.put("agentId", scope.agentId);
            identity.put("provider", scope.provider);
            identity.put("acpSessionId", scope.acpSessionId);
            identity.put("connectionGeneration", scope.connectionGeneration);
            identity.put("asyncTaskId", r.asyncTaskId);
            var row = new LinkedHashMap<String, Object>();
            row.put("identity", identity);
            if (r.toolCallId != null) {
                row.put("toolCallId", r.toolCallId);
            }
            if (r.name != null) {
                row.put("name", r.name);
            }
            if (r.taskType != null) {
                row.put("taskType", r.taskType);
            }
            row.put("canStop", r.canStop);
            row.put("firstObservedAt", r.firstObservedAt);
            row.put("observedAt", r.observedAt);
            row.put("providerState", r.providerState);
            row.put("source", adapter == null ? "unknown" : adapter.source);
            row.put("cause", "unavailable");
            row.put("exitEvidence", Map.of("kind", "unknown"));
            if (r.providerState.equals("running") && !continuity.equals("continuous")) {
                row.put("status", "unknown");
                row.put("unknownReason", continuity);
            } else {
                row.put("status", r.providerState);
            }
            return row;
        }

        /** {@code stop_decision}: null is not-found; "" declines; else the session. */
        String stopDecision(String generation, String asyncTaskId) {
            if (!generation.equals(generation())) {
                return null;
            }
            Row row = rows.stream()
                          .filter(r -> r.asyncTaskId.equals(asyncTaskId))
                          .findFirst()
                          .orElse(null);
            if (row == null) {
                return null;
            }
            if (!supported()
                    || !continuity.equals("continuous")
                    || !row.providerState.equals("running")
                    || !row.canStop) {
                return "";
            }
            return scope.acpSessionId;
        }
    }

    // ---------------------------------------------------------- registry

    private static final class Entry {
        Projection projection;
        final AcpConnection connection;
        final AtomicBoolean fence = new AtomicBoolean();

        Entry(Projection projection, AcpConnection connection) {
            this.projection = projection;
            this.connection = connection;
        }
    }

    private final Map<String, Entry> entries = new HashMap<>();

    /** Start a new generation; the previous generation's rows are cleared. */
    synchronized Map<String, Object> begin(Scope scope, AcpConnection connection) {
        var p = new Projection(scope, null, null, false);
        Map<String, Object> snapshot = p.snapshot(nowMs());
        Entry old = entries.put(scope.agentId, new Entry(p, connection));
        if (old != null) {
            old.fence.set(true);
        }
        return snapshot;
    }

    synchronized String generationFor(String agentId, AcpConnection connection) {
        Entry e = entries.get(agentId);
        return e != null && e.connection == connection
                ? e.projection.generation()
                : null;
    }

    private Entry current(String agentId, String generation) {
        Entry e = entries.get(agentId);
        return e != null && generation != null && generation.equals(e.projection.generation())
                ? e
                : null;
    }

    /** {@code negotiate}: the adapter identity and extension request. */
    synchronized Map<String, Object> negotiate(String agentId, String generation, String name,
            String version, boolean negotiated) {
        Entry e = current(agentId, generation);
        if (e == null) {
            return null;
        }
        Scope scope = e.projection.scope.copy();
        scope.acpSessionId = null;
        String continuity = e.projection.continuity;
        e.projection = new Projection(scope, name, version, negotiated);
        e.projection.continuity = continuity;
        return e.projection.snapshot(nowMs());
    }

    synchronized Map<String, Object> bindSession(String agentId, String generation, String sessionId) {
        Entry e = current(agentId, generation);
        return e != null && e.projection.bindSession(sessionId)
                ? e.projection.snapshot(nowMs())
                : null;
    }

    synchronized Map<String, Object> ingest(String agentId, String generation, Frame frame) {
        Entry e = current(agentId, generation);
        return e != null && e.projection.ingest(frame)
                ? e.projection.snapshot(nowMs())
                : null;
    }

    synchronized Map<String, Object> disconnect(String agentId, String generation) {
        Entry e = current(agentId, generation);
        if (e == null) {
            return null;
        }
        e.fence.set(true);
        return e.projection.disconnect() ? e.projection.snapshot(nowMs()) : null;
    }

    /** {@code release}: the session was disposed; the no-session snapshot. */
    synchronized Map<String, Object> release(String agentId) {
        Entry e = entries.remove(agentId);
        if (e == null) {
            return null;
        }
        e.fence.set(true);
        Scope s = e.projection.scope;
        return Projection.noSession(s.workspaceId, s.agentId, s.provider).snapshot(nowMs());
    }

    synchronized Map<String, Object> snapshot(String agentId) {
        Entry e = entries.get(agentId);
        return e == null ? null : e.projection.snapshot(nowMs());
    }

    /** {@code RunningWorker}: a worker the provider still reports running. */
    record RunningWorker(String asyncTaskId, String name) {}

    /**
     * {@code running_workers}: the agent's current generation and the running
     * workers it vouches for, with their names; null without a generation.
     */
    synchronized Map.Entry<String, List<RunningWorker>> runningWorkers(String agentId) {
        Entry e = entries.get(agentId);
        if (e == null || e.projection.generation() == null) {
            return null;
        }
        var p = e.projection;
        List<RunningWorker> jobs = !(p.supported() && p.continuity.equals("continuous")) ? List.of() : p.rows.stream()
                .filter(r -> r.providerState.equals("running"))
                .map(r -> new RunningWorker(r.asyncTaskId, r.name))
                .toList();
        return Map.entry(p.generation(), jobs);
    }

    synchronized boolean hasRunningWorkers(String agentId) {
        Entry e = entries.get(agentId);
        return e != null && e.projection.hasRunningWorkers();
    }

    synchronized boolean workspaceHasRunningWorkers(String workspaceId) {
        return entries.values()
                      .stream()
                      .anyMatch(e -> e.projection.scope.workspaceId.equals(workspaceId) && e.projection.hasRunningWorkers());
    }

    /**
     * {@code running_worker_agents}: (agent, workspace) of every generation
     * that vouches for a running worker, sorted by agent id.
     */
    synchronized List<String[]> runningWorkerAgents() {
        var out = new ArrayList<String[]>();
        for (var e : entries.entrySet()) {
            if (e.getValue().projection.hasRunningWorkers()) {
                out.add(new String[] {e.getKey(), e.getValue().projection.scope.workspaceId});
            }
        }
        out.sort((a, b) -> AgentWorkers.byteOrder(a[0], b[0]));
        return out;
    }

    static int byteOrder(String a, String b) {
        return Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    /** What {@link #stopTarget} resolved. */
    record StopTarget(boolean decline, AcpConnection connection, String sessionId,
                      AtomicBoolean fence) {}

    /** {@code stop_target}: null is not-found. */
    synchronized StopTarget stopTarget(String agentId, String generation, String asyncTaskId) {
        Entry e = entries.get(agentId);
        if (e == null) {
            return null;
        }
        String decision = e.projection.stopDecision(generation, asyncTaskId);
        if (decision == null) {
            return null;
        }
        if (decision.isEmpty()) {
            return new StopTarget(true, null, null, null);
        }
        if (e.connection == null || e.connection.stdoutClosed() || e.fence.get()) {
            return new StopTarget(false, null, null, null);
        }
        return new StopTarget(false, e.connection, decision, e.fence);
    }
}
