package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractMap.SimpleEntry;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Logger;
import java.util.regex.Pattern;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.McpBridge;
import dev.intentapp.intentd.mcp.McpConfig;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer;
import dev.intentapp.intentd.mcp.WorkspaceMcpServer.SerdePretty;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AcpConnection.Incoming;
import dev.intentapp.intentd.service.AcpMapping.AvailableCommands;
import dev.intentapp.intentd.service.AcpMapping.Chunk;
import dev.intentapp.intentd.service.AcpMapping.Mapped;
import dev.intentapp.intentd.service.AcpMapping.McpIdentity;
import dev.intentapp.intentd.service.AcpMapping.Notice;
import dev.intentapp.intentd.service.AcpMapping.ToolCall;
import dev.intentapp.intentd.service.AcpMapping.Usage;
import dev.intentapp.intentd.service.AcpSession.Activity;
import dev.intentapp.intentd.service.AcpSession.PromptOutcome;
import dev.intentapp.intentd.service.AcpSession.Watchdog;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentTerminals.Reply;
import dev.intentapp.intentd.service.AgentTmp.Held;
import dev.intentapp.intentd.service.AgentWorkers.Frame;
import dev.intentapp.intentd.service.AgentWorkers.RunningWorker;
import dev.intentapp.intentd.service.AgentWorkers.Scope;
import dev.intentapp.intentd.service.Harness.TurnEnvelope;
import dev.intentapp.intentd.service.MessagePayloads.Row;
import dev.intentapp.intentd.service.PromptBreakdown.Tag;
import dev.intentapp.intentd.service.ProviderLaunch.Launch;
import dev.intentapp.intentd.service.SkillCatalog.Environment;
import dev.intentapp.intentd.service.SkillCatalog.McpServerState;
import dev.intentapp.intentd.service.SystemPrompt.Inputs;
import dev.intentapp.intentd.service.TurnAttachments.Attachment;
import dev.intentapp.intentd.service.UnslothServers.Endpoint;
import dev.intentapp.intentd.service.UnslothServers.StartError;
import dev.intentapp.intentd.service.UsageStats.Cost;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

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
    private static final Logger LOG = Logger.getLogger(AgentRuntime.class.getName());

    static final Duration INITIALIZE_TIMEOUT = AcpSession.envMillis("INTENTD_ACP_INITIALIZE_TIMEOUT_MS", Duration.ofSeconds(30));

    final Store store;
    final EventBus events;
    private final Map<String, Live> live = new ConcurrentHashMap<>();

    /** The in-flight turn slots ({@code slots}): agents with a turn admitted. */
    final Set<String> busy = new BusySet();

    /**
     * The turn slots, keyed by agent. A claim and its release are the workspace
     * activity edges ({@link WorkspaceStatus#begin} / {@link WorkspaceStatus#end}).
     */
    private final class BusySet extends AbstractSet<String> {
        private final Map<String, String> slots = new ConcurrentHashMap<>();

        @Override
        public boolean add(String agentId) {
            String ws = workspaceOf(agentId);
            if (slots.putIfAbsent(agentId, ws == null ? "" : ws) != null) {
                return false;
            }
            var status = WorkspaceStatus.current();
            if (status != null && ws != null) {
                status.begin(ws);
            }
            return true;
        }

        @Override
        public boolean remove(Object agentId) {
            String ws = slots.remove(agentId);
            if (ws == null) {
                return false;
            }
            var status = WorkspaceStatus.current();
            if (status != null && !ws.isEmpty()) {
                status.end(ws);
            }
            return true;
        }

        @Override
        public boolean contains(Object agentId) {
            return slots.containsKey(agentId);
        }

        @Override
        public Iterator<String> iterator() {
            var it = slots.keySet().iterator();
            return new Iterator<>() {
                String last;

                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public String next() {
                    last = it.next();
                    return last;
                }

                @Override
                public void remove() {
                    BusySet.this.remove(last);
                }
            };
        }

        @Override
        public int size() {
            return slots.size();
        }
    }

    private String workspaceOf(String agentId) {
        Live l = live.get(agentId);
        if (l != null && l.session != null && l.session.workspaceId != null) {
            return l.session.workspaceId;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT workspace_id FROM agent_session WHERE id = ?", agentId));
        return rows.isEmpty() ? null : (String) rows.getFirst().get("workspace_id");
    }

    /** Agents with a live provider process. */
    int liveCount() {
        return live.size();
    }

    /**
     * Remote (executor) launches admitted against the shared limits, by
     * registry key; they count with local processes and are never evicted.
     */
    final Set<String> remoteAdmitted = ConcurrentHashMap.newKeySet();

    /**
     * {@code ProcessRegistry::size}: local provider processes plus admitted
     * remote launches.
     */
    int registrySize() {
        int local = 0;
        for (var l : live.values()) {
            if (l.provider != null) {
                local++;
            }
        }
        return local + remoteAdmitted.size();
    }

    /**
     * {@code reclaim_for_remote} then {@code try_admit}: while a limit would
     * deny the launch, take back an idle local process (the slot cap's least
     * recently used; for the budget the largest attributed, and only when the
     * idle ones together could clear the overshoot); never while a local
     * spawn waits. Then admit, or return the {@code CapacityRefusal} (the
     * budget's wins). A key already admitted (a relaunch) stays admitted.
     */
    Map<String, Object> admitRemote(String key) {
        if (remoteAdmitted.contains(key)) {
            return null;
        }
        while (queuedSpawns.get() == 0 && reclaimOneForRemote()) {
            // Re-evaluate after each eviction.
        }
        int used = registrySize();
        int cap = processCap();
        var t = tree;
        long over = t == null ? -1 : t.denies(used);
        if (over >= 0) {
            var m = new LinkedHashMap<String, Object>();
            m.put("limit", "memory");
            m.put("chargedMemoryBytes", over);
            m.put("memoryBudgetBytes", t.budgetBytes);
            return m;
        }
        if (used >= cap) {
            var m = new LinkedHashMap<String, Object>();
            m.put("limit", "count");
            m.put("runningAgents", (long) used);
            m.put("agentCap", (long) cap);
            return m;
        }
        if (t != null) {
            t.adjust(1);
        }
        remoteAdmitted.add(key);
        return null;
    }

    /** {@code deregister} of a remote entry. */
    void releaseRemote(String key) {
        var t = tree;
        if (remoteAdmitted.remove(key) && t != null) {
            t.adjust(-1);
        }
    }

    /**
     * {@code evict_while_over_budget}: while the charge is over the budget,
     * evict idle local processes largest attributed first (agents with
     * running workers last), re-checking before each kill; no TTL and no spawn
     * needed. Each eviction credits the victim's attributed bytes.
     */
    int reapOverBudget() {
        var t = tree;
        if (t == null || t.denies(registrySize()) < 0) {
            return 0;
        }
        var idle = new ArrayList<Entry<String, Live>>();
        for (var e : live.entrySet()) {
            var l = e.getValue();
            if (l.provider != null && l.transcript == null && !isBusy(e.getKey())) {
                idle.add(e);
            }
        }
        idle.sort(
                (a, b) -> {
                    boolean wa = workers.hasRunningWorkers(a.getKey());
                    boolean wb = workers.hasRunningWorkers(b.getKey());
                    if (wa != wb) {
                        return wa ? 1 : -1;
                    }
                    int c = Long.compare(t.attributed(b.getKey()), t.attributed(a.getKey()));
                    return c != 0 ? c : Long.compare(b.getValue().activity.idleMs(),
                            a.getValue().activity.idleMs());
                });
        int evicted = 0;
        for (var e : idle) {
            if (t.denies(registrySize()) < 0) {
                break;
            }
            String id = e.getKey();
            Live l = e.getValue();
            if (!tryBegin(id)) {
                continue;
            }
            try {
                if (live.get(id) != l || l.transcript != null) {
                    continue;
                }
                int used = registrySize();
                LOG.info("process registry: over-budget idle process evicted: " + id);
                Session victim = l.session;
                if (victim != null) {
                    publishProcessEvent("agent:process:evicted", id, victim.workspaceId, used, processCap(),
                            "memory-budget");
                }
                long attributed = t.attributed(id);
                McpService.reapProcess(l.process);
                l.cleanup.run();
                live.remove(id, l);
                t.adjust(-1);
                t.creditExtra(attributed - TreeMemory.PROVISIONAL_AGENT_BYTES);
                evicted++;
            } finally {
                busy.remove(id);
            }
        }
        return evicted;
    }

    /** One eviction for a remote launch; false when none is needed or possible. */
    private boolean reclaimOneForRemote() {
        int used = registrySize();
        int cap = processCap();
        var t = tree;
        long over = t == null ? -1 : t.denies(used);
        var idle = new ArrayList<Entry<String, Live>>();
        for (var e : live.entrySet()) {
            var l = e.getValue();
            if (l.provider != null && l.transcript == null && !isBusy(e.getKey())) {
                idle.add(e);
            }
        }
        String reason;
        if (over >= 0) {
            long reclaimable = idle.stream()
                                   .mapToLong(e -> t.attributed(e.getKey()))
                                   .sum();
            if (over - reclaimable >= t.budgetBytes) {
                return false;
            }
            idle.sort((a, b) -> {
                boolean wa = workers.hasRunningWorkers(a.getKey());
                boolean wb = workers.hasRunningWorkers(b.getKey());
                if (wa != wb) {
                    return wa ? 1 : -1;
                }
                return Long.compare(t.attributed(b.getKey()), t.attributed(a.getKey()));
            });
            reason = "memory-budget";
        } else if (used >= cap) {
            idle.sort((a, b) -> {
                boolean wa = workers.hasRunningWorkers(a.getKey());
                boolean wb = workers.hasRunningWorkers(b.getKey());
                if (wa != wb) {
                    return wa ? 1 : -1;
                }
                return Long.compare(b.getValue().activity.idleMs(),
                        a.getValue().activity.idleMs());
            });
            reason = "slots";
        } else {
            return false;
        }
        for (var e : idle) {
            String id = e.getKey();
            Live l = e.getValue();
            if (!tryBegin(id)) {
                continue;
            }
            try {
                if (live.get(id) != l || l.transcript != null) {
                    continue;
                }
                Session victim = l.session;
                LOG.info("process registry: LRU idle process evicted for a remote launch (" + reason + "): " + id);
                if (victim != null) {
                    publishProcessEvent("agent:process:evicted", id, victim.workspaceId, used, cap, reason);
                }
                long attributed = t == null ? 0 : t.attributed(id);
                McpService.reapProcess(l.process);
                l.cleanup.run();
                live.remove(id, l);
                if (t != null) {
                    t.adjust(-1);
                    if ("memory-budget".equals(reason)) {
                        t.creditExtra(attributed - TreeMemory.PROVISIONAL_AGENT_BYTES);
                    }
                }
                return true;
            } finally {
                busy.remove(id);
            }
        }
        return false;
    }

    /** The send queues, set by {@link AgentService}. */
    AgentQueue queue;

    /** Effective settings by dotted path, set by {@link AgentService}. */
    volatile Function<String, Object> setting = path -> null;

    /**
     * {@code resolve_selected_profile}: the selection gate, then the overlay a
     * new process for a provider reference runs with (null: none).
     */
    volatile Function<String, ProfileEnv> profileEnv = ref -> null;

    /**
     * Registers a started provider process with the profile activation
     * registry: (workspace, agent, reference, fingerprint) → its release, or
     * null when untracked.
     */
    interface ProfileProcess {
        Runnable register(String workspaceId, String agentId, String reference,
                          String fingerprint);
    }

    volatile ProfileProcess profileProcess = (w, a, r, f) -> null;

    /**
     * Quota failover ({@code try_quota_failover}): moves the agent of a turn
     * that failed for quota onto the next untried backup and returns the new
     * selection, or null when nothing moved. {@code tried} is the turn's chain.
     */
    interface QuotaFailover {
        String trySwitch(Session s, List<String> tried, String error);

        /** {@code has_quota_failover_candidate}: a backup is left for this turn. */
        default boolean hasCandidate(Session s, List<String> tried) {
            return false;
        }
    }

    volatile QuotaFailover quotaFailover = (s, tried, error) -> null;

    static final int MAX_SPAWN_ATTEMPTS = 3;

    static final String PROVIDER_STALL_BLOCKER_PREFIX = "Turn ended after a provider stall: ";
    static final String UNSOLICITED_STALL_BLOCKER_PREFIX = "Unsolicited provider activity stopped: ";

    /**
     * {@code is_daemon_stall_blocker_reason}: a reserved, daemon-raised blocker
     * reason.
     */
    static boolean isDaemonStallBlockerReason(String reason) {
        return reason != null && (reason.startsWith(PROVIDER_STALL_BLOCKER_PREFIX) || reason.startsWith(UNSOLICITED_STALL_BLOCKER_PREFIX));
    }

    private static long envMs(String name, long fallback) {
        String v = System.getenv(name);
        if (v != null) {
            try {
                return Long.parseUnsignedLong(v);
            } catch (NumberFormatException e) {
                // the default
            }
        }
        return fallback;
    }

    /** {@code stream_stall_ms}: the mid-turn stall advisory threshold (5 min). */
    static long streamStallMs() {
        return envMs("INTENTD_STREAM_STALL_MS", 5 * 60_000L);
    }

    /**
     * {@code open_tool_call_stall_ms}: the advisory ceiling while a tool call
     * is open (15 min).
     */
    static long openToolCallStallMs() {
        return envMs("INTENTD_OPEN_TOOL_CALL_STALL_MS", 15 * 60_000L);
    }

    /**
     * {@code provider_stall_terminal_ms}: tool-free silence that fails the turn
     * (20 min).
     */
    static long providerStallTerminalMs() {
        return envMs("INTENTD_PROVIDER_STALL_TERMINAL_MS", 20 * 60_000L);
    }

    /**
     * {@code open_tool_call_terminal_ms}: silence under an open tool call that
     * fails the turn (25 min).
     */
    static long openToolCallTerminalMs() {
        return envMs("INTENTD_OPEN_TOOL_CALL_TERMINAL_MS", 25 * 60_000L);
    }

    /** The watchdog's poll: a sixth of the smallest threshold, 10 ms to 15 s. */
    static long stallCheckMs() {
        long min = Math.min(
                Math.min(streamStallMs(), openToolCallStallMs()),
                Math.min(providerStallTerminalMs(), openToolCallTerminalMs()));
        return Math.max(10, Math.min(15_000, min / 6));
    }

    /**
     * {@code open_tool_call_label}: {@code "{id} ({name}: {title})"} of the
     * smallest open id.
     */
    static String openToolCallLabel(Transcript t) {
        if (t.openToolCalls.isEmpty()) {
            return null;
        }
        String id = t.openToolCalls.iterator().next();
        Integer index = t.toolUse.get(id);
        Map<String, Object> block = index == null || index >= t.blocks.size()
                ? null
                : t.blocks.get(index);
        String name = block != null && block.get("name") instanceof String n
                ? n
                : "unknown tool";
        String title = block != null
                        && block.get("input") instanceof Map<?, ?> in
                        && in.get("_acpTitle") instanceof String ti
                        && !ti.isEmpty()
                ? ti
                : null;
        return title == null ? id + " (" + name + ")" : id + " (" + name + ": " + title + ")";
    }

    /**
     * The mid-turn stall watchdog (monorepo#3402, intent#5395): past the
     * advisory threshold (the open-tool ceiling while a tool call is open) one
     * {@code agent:stream:status} {@code stalled}; activity after it a {@code
     * resumed}; past the terminal threshold the turn fails with a provider
     * stall.
     */
    private Watchdog stallWatchdog(Session s, Transcript t) {
        long advisory = streamStallMs();
        long openAdvisory = openToolCallStallMs();
        long terminal = providerStallTerminalMs();
        long openTerminal = openToolCallTerminalMs();
        boolean[] stalled = {false};
        long[] last = {0};
        return new Watchdog() {
            @Override
            public void settle(long silent) {
                if (stalled[0] && silent < last[0]) {
                    stalled[0] = false;
                    publishStatus(s, "resumed", "Stream activity resumed", "info", null);
                }
            }

            @Override
            public void tick(long silent) throws AcpConnection.Failure {
                settle(silent);
                last[0] = silent;
                stallTick(s, t, silent, stalled, advisory, openAdvisory,
                        terminal, openTerminal);
            }
        };
    }

    private void stallTick(
            Session s,
            Transcript t,
            long silent,
            boolean[] stalled,
            long advisory,
            long openAdvisory,
            long terminal,
            long openTerminal)
            throws AcpConnection.Failure {
        {
            boolean open = !t.openToolCalls.isEmpty();
            if (!stalled[0] && silent >= (open ? openAdvisory : advisory)) {
                stalled[0] = true;
                LOG.warning("mid-turn stream stall — no session/update past threshold: " + s.id + " " + silent + " ms");
                publishStatus(s, "stalled", "No model activity for " + silent / 1000 + "s", "warn", silent);
            }
            if (silent >= (open ? openTerminal : terminal)) {
                String label = openToolCallLabel(t);
                String d = AcpSession.rustDurationDebug(Duration.ofMillis(silent));
                throw new AcpConnection.Failure(
                        "stall",
                        label != null ? "provider stall: no session/update for " + d + " with tool call " + label + " still open" : "provider stall: no session/update for " + d + " with no tool call in flight",
                        null);
            }
        }
    }

    /**
     * The terminal provider stall's blocker-style attention (intent#5395),
     * under the reserved prefix so the agent's next successful turn clears it.
     */
    private void raiseStallBlocker(Session s, Transcript t, long silent) {
        String label = openToolCallLabel(t);
        String d = AcpSession.rustDurationDebug(Duration.ofMillis(silent));
        String reason = label != null ? PROVIDER_STALL_BLOCKER_PREFIX
                + "no session/update from the provider for "
                + d
                + " with tool call "
                + label
                + " still open (open-tool terminal threshold "
                + AcpSession.rustDurationDebug(Duration.ofMillis(openToolCallTerminalMs()))
                + "; error class: provider stall). The tool call never reported completion and emitted nothing for the whole window, so the turn was failed instead of waiting for the idle timeout; the agent is stopping with status error and its provider process is restarted on the next turn. Retry the turn to continue."
                : PROVIDER_STALL_BLOCKER_PREFIX
                + "no session/update from the provider for "
                + d
                + " with no tool call in flight (terminal threshold "
                + AcpSession.rustDurationDebug(Duration.ofMillis(providerStallTerminalMs()))
                + "; error class: provider stall). The provider is neither streaming nor running a tool, so the turn was failed instead of waiting for the idle timeout; the agent is stopping with status error and its provider process is restarted on the next turn. Retry the turn to continue.";
        var svc = service;
        if (svc == null) {
            return;
        }
        try {
            CallerAgent.runAs(s.id, () -> svc.requestAttention(s.workspaceId, "blocker", reason, s.id));
        } catch (RuntimeException e) {
            LOG.warning("failed to raise attention for the provider stall: " + e.getMessage());
        }
    }

    private void publishStatus(Session s, String phase, String message,
            String level, Long silentMs) {
        var status = new LinkedHashMap<String, Object>();
        status.put("agentId", s.id);
        status.put("workspaceId", s.workspaceId);
        status.put("phase", phase);
        status.put("message", message);
        status.put("level", level);
        if (silentMs != null) {
            status.put("silentMs", silentMs);
        }
        status.put("timestamp", System.currentTimeMillis());
        events.publishAgent("agent:stream:status", s.workspaceId, s.id, status);
    }

    static final int MAX_TRANSIENT_PROMPT_FETCH_RETRIES = 2;

    /**
     * {@code transient_prompt_retry_base_ms}: {@code
     * INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS}, else 1 s.
     */
    static long transientPromptRetryBaseMs() {
        String v = System.getenv("INTENTD_TRANSIENT_PROMPT_RETRY_BASE_MS");
        if (v != null) {
            try {
                return Long.parseUnsignedLong(v);
            } catch (NumberFormatException e) {
                // the default
            }
        }
        return 1000;
    }

    static final List<Long> DEFAULT_RETRY_BACKOFF_MS = List.of(5000L, 15000L);

    /**
     * {@code is_retryable_spawn_error}: only explicitly known transient
     * failures (a session setup or handshake failure, a closed stdout, a
     * timeout).
     */
    static boolean retryableSpawn(String msg) {
        if (msg == null) {
            return false;
        }
        return msg.contains("session/new failed")
                || msg.contains("session/load failed")
                || msg.contains("handshake failed")
                || msg.contains("agent stdout closed")
                || msg.contains("timed out");
    }

    /**
     * {@code retry_backoff_ms}: {@code INTENTD_SPAWN_RETRY_BACKOFF_MS}
     * ("a,b") verbatim, else 5 s and 15 s jittered to 50-150 %.
     */
    static long spawnBackoffMs(int attempt) {
        String env = System.getenv("INTENTD_SPAWN_RETRY_BACKOFF_MS");
        List<Long> delays = null;
        if (env != null) {
            try {
                var parsed = new ArrayList<Long>();
                for (String part : env.split(",", -1)) {
                    parsed.add(Long.parseUnsignedLong(part.strip()));
                }
                delays = parsed;
            } catch (NumberFormatException e) {
                delays = null;
            }
        }
        boolean jitter = delays == null;
        if (delays == null) {
            delays = DEFAULT_RETRY_BACKOFF_MS;
        }
        if (attempt - 1 >= delays.size()) {
            return 0;
        }
        long d = delays.get(attempt - 1);
        return jitter ? (long) (d * (0.5 + ThreadLocalRandom.current().nextDouble())) : d;
    }

    /** The timed return to the home provider (provider_return.rs). */
    interface ProviderReturnHooks {
        /** {@code begin_provider_return} at the start of a new turn. */
        void begin(String agentId);

        /** {@code announce_provider_return_if_pending} once home accepted the turn. */
        void announce(String workspaceId, String agentId);

        /** {@code note_provider_working}: the attempt produced output. */
        void working(String agentId, String provider, Instant attemptStarted);
    }

    volatile ProviderReturnHooks providerReturn = new ProviderReturnHooks() {
        @Override
        public void begin(String agentId) {}

        @Override
        public void announce(String workspaceId, String agentId) {}

        @Override
        public void working(String agentId, String provider, Instant attemptStarted) {}
    };

    /** Per-agent failover chain of the user turn in flight (references tried). */
    private final Map<String, List<String>> failoverChains = new ConcurrentHashMap<>();

    /**
     * Agents whose current message is a turn a quota failover cut short after
     * it did work.
     */
    final Set<String> failoverReplays = ConcurrentHashMap.newKeySet();

    static final int MAX_CONSECUTIVE_IDLE_TIMEOUT_REDRIVES = 3;
    static final int MAX_CONSECUTIVE_TRUNCATION_REDRIVES = 3;

    /** Consecutive truncation redrives per agent (cleared by a clean completion). */
    private final Map<String, Integer> truncationStreak = new ConcurrentHashMap<>();

    /**
     * {@code silent_tail_suspect_ms}: 8 minutes, or {@code
     * INTENTD_SILENT_TAIL_SUSPECT_MS}.
     */
    static long silentTailSuspectMs() {
        return envMs("INTENTD_SILENT_TAIL_SUSPECT_MS", 8 * 60_000L);
    }

    /** Back-to-back prompt idle timeouts of the current worker run. */
    private final Map<String, Integer> idleTimeoutStreak = new ConcurrentHashMap<>();

    /** The pending warning turn after an idle timeout: {@code [text, turnId]}. */
    private final Map<String, String[]> idleWarnings = new ConcurrentHashMap<>();

    /**
     * {@code STALE_CANCEL_WINDOW}: a daemon cancel can surface on a prompt this
     * long after.
     */
    static final long STALE_CANCEL_WINDOW_MS = 60_000;

    /** When the daemon last wrote {@code session/cancel} per agent (nanoTime). */
    private final Map<String, Long> staleCancels = new ConcurrentHashMap<>();

    /** {@code arm_stale_cancel}. */
    void armStaleCancel(String agentId) {
        staleCancels.put(agentId, System.nanoTime());
    }

    /**
     * {@code take_stale_cancel}: true for a cancel within the window; always
     * clears it.
     */
    boolean takeStaleCancel(String agentId) {
        Long at = staleCancels.remove(agentId);
        return at != null && (System.nanoTime() - at) / 1_000_000 <= STALE_CANCEL_WINDOW_MS;
    }

    // ---- idle agent reaping (§5.6/§6.7; intentd spawn_idle_reap_loop, evict_idle_older_than) ----

    static final long GB = 1024L * 1024 * 1024;
    static final long WORKER_KEEPALIVE_CAP_MS = 24L * 60 * 60 * 1000;

    /** Total RAM from /proc/meminfo, or 0 when unknown. */
    static long totalMemoryBytes() {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                if (line.startsWith("MemTotal:")) {
                    return Long.parseLong(line.substring(9)
                            .replace("kB", "")
                            .strip())
                            * 1024;
                }
            }
        } catch (IOException | RuntimeException e) {
            // unknown
        }
        return 0;
    }

    /**
     * {@code compute_process_cap}: (RAM - 8 GB) per GB, 4..100, lower on a
     * small host.
     */
    static int computeProcessCap(long total) {
        long budgetGb = Math.max(0, total - 8 * GB) / GB;
        int today = (int) Math.min(100, Math.max(4, budgetGb));
        if (total > 0 && total < 12 * GB) {
            long reserve = Math.min(8 * GB, Math.max(GB, total / 2));
            int small = (int) Math.min(100, Math.max(2, (total - reserve) / GB));
            return Math.min(today, small);
        }
        return today;
    }

    /**
     * The process cap: {@code agents.maxConcurrent} when positive, else the
     * RAM-based default.
     */
    int processCap() {
        if (setting.apply("agents.maxConcurrent") instanceof Number n && n.longValue() > 0) {
            return (int) n.longValue();
        }
        long total = totalMemoryBytes();
        return total == 0 ? 8 : computeProcessCap(total);
    }

    /**
     * {@code reap_timings}: {@code INTENTD_IDLE_REAP_MS} (TTL and interval),
     * else the TTL from {@code agents.idleReapMinutes} (0 = off) with an
     * interval of a quarter of it, 30 s to 5 min.
     */
    static long[] reapTimings(long minutes) {
        String env = System.getenv("INTENTD_IDLE_REAP_MS");
        if (env != null) {
            try {
                long ms = Long.parseLong(env.strip());
                if (ms > 0) {
                    return new long[] {ms, ms};
                }
            } catch (NumberFormatException e) {
                // the setting
            }
        }
        if (minutes <= 0) {
            return null;
        }
        long ttl = minutes * 60_000;
        return new long[] {ttl, Math.min(300_000, Math.max(30_000, ttl / 4))};
    }

    /** {@code spawn_idle_reap_loop}: the TTL sweep, off when the TTL is 0. */
    void startIdleReaper() {
        Object m = setting.apply("agents.idleReapMinutes");
        long[] ttlTimings = reapTimings(m instanceof Number n ? n.longValue() : 10);
        var t0 = tree;
        boolean budget = t0 != null && t0.budgetBytes > 0;
        if (ttlTimings == null && !budget) {
            LOG.info("idle agent reaping disabled (agents.idleReapMinutes = 0)");
            return;
        }
        // spawn_idle_reap_loop: with the budget on, the sweep runs at least every 30 s (the budget drain's
        // reaction time); with TTL reaping off it runs only the drain.
        long floor = 30_000;
        String drainSeam = System.getenv("INTENTD_BUDGET_DRAIN_MS");
        if (budget && drainSeam != null) {
            // A Java test seam: the budget drain's cadence (intentd's is the fixed 30 s floor).
            try {
                floor = Math.max(50, Long.parseLong(drainSeam.strip()));
            } catch (NumberFormatException ignored) {
                // The floor.
            }
        }
        long[] timings = ttlTimings == null ? new long[] {-1, floor} : new long[] {ttlTimings[0], budget ? Math.min(ttlTimings[1], floor) : ttlTimings[1]};
        Thread.ofVirtual()
                .name("idle-reaper")
                .start(() -> {
                    while (!shuttingDown) {
                        try {
                            Thread.sleep(timings[1]);
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            if (timings[0] > 0) {
                                int reaped = reapIdleOlderThan(timings[0]);
                                if (reaped > 0) {
                                    LOG.info("idle agent sweep evicted " + reaped + " idle agents");
                                }
                            }
                            if (budget) {
                                int drained = reapOverBudget();
                                if (drained > 0) {
                                    LOG.info("over-budget sweep evicted " + drained + " idle agents");
                                }
                            }
                        } catch (RuntimeException e) {
                            LOG.warning("idle agent sweep failed: " + e.getMessage());
                        }
                    }
                });
    }

    private void publishProcessEvent(String type, String agentId, String workspaceId,
            int used, int cap, String reason) {
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", agentId);
        data.put("used", (long) used);
        data.put("cap", (long) cap);
        data.put("reason", reason);
        events.publishAgent(type, workspaceId, agentId, data);
    }

    /**
     * {@code acquire} (slot cap only): a local provider spawn proceeds under
     * the process cap; at the cap the least recently used idle process is
     * evicted ({@code agent:process:evicted} reason {@code slots}; agents with
     * running workers last); with none to evict the spawn waits ({@code
     * agent:process:queued}, then {@code agent:process:resumed} when
     * admitted). Claim-before-kill as in the TTL sweep. The aggregate memory
     * budget is checked first ({@link TreeMemory#denies}); its refusal wins the
     * reason ({@code memory-budget}) when both limits bind.
     */
    private void admitSpawn(Session s) {
        try {
            admitSpawnLoop(s);
        } finally {
            if (queuedFlag.remove(s.id)) {
                queuedSpawns.decrementAndGet();
            }
        }
    }

    /**
     * The aggregate memory budget's sampler and state, or null before boot
     * wires it.
     */
    volatile TreeMemory tree;

    /**
     * Spawns waiting at the gate (slot cap or memory budget), for {@code
     * system.status}.
     */
    final AtomicInteger queuedSpawns = new AtomicInteger();

    private final Set<String> queuedFlag = ConcurrentHashMap.newKeySet();

    private void admitSpawnLoop(Session s) {
        String queued = null;
        while (!shuttingDown) {
            int cap = processCap();
            var others = new ArrayList<Entry<String, Live>>();
            for (var e : live.entrySet()) {
                if (e.getValue().provider != null && !e.getKey().equals(s.id)) {
                    others.add(e);
                }
            }
            // The budget wins the label when both limits bind: a freed slot alone cannot clear it.
            var t = tree;
            int used = others.size() + remoteAdmitted.size();
            long over = t == null ? -1 : t.denies(used);
            String reason = over >= 0 ? "memory-budget" : "slots";
            if (used < cap && over < 0) {
                if (t != null) {
                    // Charged now: the spawn shows in a tree sample only up to a sampling period later.
                    t.adjust(1);
                }
                if (queued != null) {
                    publishProcessEvent("agent:process:resumed", s.id, s.workspaceId, others.size(), cap,
                            queued);
                }
                return;
            }
            others.sort((a, b) -> {
                boolean wa = workers.hasRunningWorkers(a.getKey());
                boolean wb = workers.hasRunningWorkers(b.getKey());
                if (wa != wb) {
                    return wa ? 1 : -1;
                }
                return Long.compare(b.getValue().activity.idleMs(),
                        a.getValue().activity.idleMs());
            });
            boolean evicted = false;
            for (var e : others) {
                String id = e.getKey();
                Live l = e.getValue();
                if (l.transcript != null || isBusy(id) || !tryBegin(id)) {
                    continue;
                }
                try {
                    if (live.get(id) != l || l.transcript != null) {
                        continue;
                    }
                    Session victim = l.session;
                    LOG.info("process registry: idle process evicted (" + reason + "): " + id);
                    if (victim != null) {
                        publishProcessEvent("agent:process:evicted", id, victim.workspaceId, others.size(), cap,
                                reason);
                    }
                    McpService.reapProcess(l.process);
                    l.cleanup.run();
                    live.remove(id, l);
                    if (t != null) {
                        t.adjust(-1);
                    }
                    evicted = true;
                } finally {
                    busy.remove(id);
                }
                break;
            }
            if (evicted) {
                continue;
            }
            if (queued == null) {
                queued = reason;
                if (queuedFlag.add(s.id)) {
                    queuedSpawns.incrementAndGet();
                }
                LOG.info(over >= 0 ? "process registry: spawn queued (aggregate memory budget): " + s.id + " charged " + over + " of " + t.budgetBytes : "process registry: at the cap, spawn queued: " + s.id);
                publishProcessEvent("agent:process:queued", s.id, s.workspaceId, others.size(), cap,
                        reason);
            }
            try {
                Thread.sleep(250);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * {@code evict_idle_older_than}: every idle local process quiet for {@code
     * ttlMs} is killed (claim-before-kill: the turn slot is claimed first, so
     * no turn can start on it mid-kill) and {@code agent:process:evicted}
     * ({@code reason: "idle-ttl"}) is published; an agent with running provider
     * workers is kept up to 24 h. The next turn starts a fresh process.
     */
    int reapIdleOlderThan(long ttlMs) {
        int evicted = 0;
        for (var e : new ArrayList<>(live.entrySet())) {
            String id = e.getKey();
            Live l = e.getValue();
            if (l.provider == null || l.transcript != null || isBusy(id)) {
                continue; // a remote or busy agent, or a turn in flight
            }
            long idle = l.activity.idleMs();
            if (idle < ttlMs || (workers.hasRunningWorkers(id) && idle < WORKER_KEEPALIVE_CAP_MS)) {
                continue;
            }
            if (!tryBegin(id)) {
                continue;
            }
            try {
                if (live.get(id) != l || l.transcript != null) {
                    continue;
                }
                int used = live.size();
                LOG.info("process registry: idle process evicted (TTL sweep): " + id);
                Session s = l.session;
                if (s != null) {
                    var data = new LinkedHashMap<String, Object>();
                    data.put("agentId", id);
                    data.put("used", (long) used);
                    data.put("cap", (long) processCap());
                    data.put("reason", "idle-ttl");
                    events.publishAgent("agent:process:evicted", s.workspaceId, id, data);
                }
                McpService.reapProcess(l.process);
                l.cleanup.run();
                live.remove(id, l);
                evicted++;
            } finally {
                busy.remove(id);
            }
        }
        if (evicted > 0) {
            for (var e : List.copyOf(live.keySet())) {
                // a queued send may now drain (post-sweep kick)
                if (queue.hasReadyToSend(e) && !isBusy(e)) {
                    Session s = loadSession.apply(e);
                    if (s != null) {
                        drain(s);
                    }
                }
            }
        }
        return evicted;
    }

    // ---- steering a running turn (PROTOCOL §5.5; intentd agent_manager/steer.rs) -------------

    static final String STEERING_METHOD = "_session/steering";
    static final Duration STEERING_TIMEOUT = Duration.ofSeconds(15);

    /**
     * The last published steer support per agent ({@code agent:updated {
     * steerable }}).
     */
    private final Map<String, Boolean> steerables = new ConcurrentHashMap<>();

    /**
     * nodeProtocol 27 (#4232): remote steer route per agent, guarded by
     * placement machineId and monotonic generation.
     */
    record RemoteSteerRoute(String workspaceId, String machineId, long generation,
                            Function<List<Object>, Boolean> sender) {}

    private final Map<String, RemoteSteerRoute> remoteSteerRoutes = new ConcurrentHashMap<>();
    private final AtomicLong remoteSteerGen = new AtomicLong();
    private final Object steerPublishLock = new Object();

    private void publishSteerable(String workspaceId, String agentId) {
        synchronized (steerPublishLock) {
            boolean now = steerable(agentId);
            Boolean prev = steerables.put(agentId, now);
            if (prev == null ? now : prev != now) {
                var data = new LinkedHashMap<String, Object>();
                data.put("agentId", agentId);
                data.put("steerable", now);
                events.publishAgent("agent:updated", workspaceId, agentId, data);
            }
        }
    }

    /** Registers or clears a remote agent's steer route for {@code machineId}. */
    long setRemoteSteerRoute(String workspaceId, String agentId, String machineId,
            boolean supported, Function<List<Object>, Boolean> sender) {
        if (!supported || sender == null) {
            remoteSteerRoutes.computeIfPresent(agentId, (k, cur) -> cur.machineId().equals(machineId) ? null : cur);
            publishSteerable(workspaceId, agentId);
            return 0L;
        }
        long gen = remoteSteerGen.incrementAndGet();
        remoteSteerRoutes.put(agentId, new RemoteSteerRoute(workspaceId, machineId, gen, sender));
        publishSteerable(workspaceId, agentId);
        return gen;
    }

    /**
     * Clears a remote steer route if it still matches {@code machineId} (and
     * optional {@code generation > 0}).
     */
    void clearRemoteSteerRoute(String workspaceId, String agentId, String machineId,
            long generation) {
        remoteSteerRoutes.computeIfPresent(agentId,
                (k, cur) -> {
                    if (!cur.machineId().equals(machineId)) {
                        return cur;
                    }
                    if (generation > 0 && cur.generation() != generation) {
                        return cur;
                    }
                    return null;
                });
        publishSteerable(workspaceId, agentId);
    }

    /** Captures all active remote steer route generations for {@code machineId}. */
    Map<String, Long> captureRemoteSteerRoutes(String machineId) {
        var out = new LinkedHashMap<String, Long>();
        for (var e : remoteSteerRoutes.entrySet()) {
            if (e.getValue()
                 .machineId()
                 .equals(machineId)) {
                out.put(e.getKey(),
                        e.getValue().generation());
            }
        }
        return out;
    }

    /**
     * {@code install_steer_route}: the session steers when initialize's {@code
     * _meta.steering.supported} is true; a change publishes {@code
     * agent:updated { agentId, steerable }}.
     */
    private void installSteerRoute(Session s, Live l, Map<String, Object> init) {
        boolean advertised = init != null
                && init.get("_meta") instanceof Map<?, ?> meta
                && meta.get("steering") instanceof Map<?, ?> st
                && Boolean.TRUE.equals(st.get("supported"));
        // method_for: Antigravity (agy acp) does not advertise steering but steers with a second
        // concurrent session/prompt.
        String base = s.provider == null
                ? ""
                : s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
        l.steerConcurrent = !advertised && ANTIGRAVITY_PROVIDER.equals(base);
        steerHandoffs.remove(s.id);
        advertised = advertised || l.steerConcurrent;
        l.steerable = advertised;
        publishSteerable(s.workspaceId, s.id);
    }

    /**
     * The live session's steer support ({@code agent.getSession}'s {@code
     * steerable}).
     */
    boolean steerable(String agentId) {
        Live l = live.get(agentId);
        if (l != null
                && l.steerable
                && l.process != null
                && l.process.isAlive()) {
            return true;
        }
        return remoteSteerRoutes.containsKey(agentId);
    }

    /**
     * {@code SteerTarget}: idle, queue (no turn can take it yet), unsupported,
     * live.
     */
    String steerTarget(String agentId) {
        if (!isBusy(agentId)) {
            return "idle";
        }
        if (remoteSteerRoutes.containsKey(agentId)) {
            return "live";
        }
        Live l = live.get(agentId);
        if (l == null || !l.steerable) {
            return "unsupported";
        }
        if (l.transcript == null || l.acpSessionId == null) {
            return "queue";
        }
        return "live";
    }

    /**
     * {@code split_turn_for_steer} (#4086, #4718): before a steer, the running
     * turn persists its finished blocks as its own assistant row and carries
     * still-open tool calls (and proposals) plus any open streaming
     * {@code text}/{@code thinking} block intact into the new row, so work
     * finished between two steers stays above the steered message without
     * slicing an in-flight block mid-stream.
     */
    void splitTurnForSteer(String agentId) {
        Live l = live.get(agentId);
        Transcript t = l == null ? null : l.transcript;
        Session s = l == null ? null : l.session;
        if (t == null || s == null) {
            return;
        }
        List<Map<String, Object>> blocks;
        String rowId;
        String segmentStart;
        String movedPending;
        String movedMessageId;
        int movedBlockIndex;
        String movedBlockId;
        String movedBlockType;
        synchronized (t) {
            if (t.aborted || l.transcript != t) {
                return;
            }
            if (t.blocks.isEmpty() && t.text.isEmpty()) {
                return;
            }
            var movedIndices = new HashSet<Integer>();
            for (String callId : t.openToolCalls) {
                Integer ui = t.toolUse.get(callId);
                if (ui != null) {
                    movedIndices.add(ui);
                }
                Integer ri = t.toolResult.get(callId);
                if (ri != null) {
                    movedIndices.add(ri);
                }
            }
            movedIndices.addAll(t.proposalIndex.values());
            var kept = new ArrayList<Map<String, Object>>();
            var carried = new ArrayList<Map<String, Object>>();
            var newIndexByOld = new HashMap<Integer, Integer>();
            for (int i = 0; i < t.blocks.size(); i++) {
                if (movedIndices.contains(i)) {
                    newIndexByOld.put(i, carried.size());
                    carried.add(t.blocks.get(i));
                } else {
                    kept.add(t.blocks.get(i));
                }
            }
            blocks = kept;
            rowId = t.messageId;
            segmentStart = t.startedAt;
            t.messageId = EventBus.uuidV7();
            t.blocks.clear();
            for (int i = 0; i < carried.size(); i++) {
                var moved = new LinkedHashMap<String, Object>(carried.get(i));
                moved.put("id", t.blockId(i));
                t.blocks.add(moved);
            }
            var nextToolUse = new LinkedHashMap<String, Integer>();
            for (var e : t.toolUse.entrySet()) {
                Integer ni = newIndexByOld.get(e.getValue());
                if (ni != null) {
                    nextToolUse.put(e.getKey(), ni);
                }
            }
            t.toolUse.clear();
            t.toolUse.putAll(nextToolUse);
            var nextToolResult = new LinkedHashMap<String, Integer>();
            for (var e : t.toolResult.entrySet()) {
                Integer ni = newIndexByOld.get(e.getValue());
                if (ni != null) {
                    nextToolResult.put(e.getKey(), ni);
                }
            }
            t.toolResult.clear();
            t.toolResult.putAll(nextToolResult);
            var nextProposals = new LinkedHashMap<String, Integer>();
            for (var e : t.proposalIndex.entrySet()) {
                Integer ni = newIndexByOld.get(e.getValue());
                if (ni != null) {
                    nextProposals.put(e.getKey(), ni);
                }
            }
            t.proposalIndex.clear();
            t.proposalIndex.putAll(nextProposals);
            t.startedAt = Ids.now();
            movedPending = t.text.toString();
            movedMessageId = t.messageId;
            movedBlockIndex = t.blocks.size();
            movedBlockId = t.blockId(movedBlockIndex);
            movedBlockType = t.pendingThought ? "thinking" : "text";
        }
        if (!blocks.isEmpty()) {
            String ended = Ids.now();
            var meta = new LinkedHashMap<String, Object>();
            meta.put("turnStartedAt", segmentStart);
            meta.put("turnEndedAt", ended);
            try {
                var message = appendMessage(s.id, rowId, "assistant", blocks, meta, ended);
                publishMessageEvents(s.workspaceId, s.id, message, currentTurns.get(s.id));
            } catch (RuntimeException e) {
                LOG.warning("steer split persist failed: " + s.id + ": " + e.getMessage());
                return;
            }
        }
        publishMovedPendingText(s, movedMessageId, movedBlockIndex, movedBlockId, movedBlockType, movedPending);
    }

    private void publishMovedPendingText(Session s, String messageId, int blockIndex,
            String blockId, String blockType, String pending) {
        if (pending.isEmpty()) {
            return;
        }
        var delta = new LinkedHashMap<String, Object>();
        delta.put("agentId", s.id);
        delta.put("content", pending);
        delta.put("messageId", messageId);
        delta.put("blockIndex", (long) blockIndex);
        delta.put("blockId", blockId);
        delta.put("blockType", blockType);
        delta.put("textOffset", 0L);
        events.publishAgent("chat:stream:delta", s.workspaceId, s.id, delta);
    }

    boolean deliverSteer(String agentId, String text) {
        return deliverSteer(agentId, text, null, null, null);
    }

    /**
     * {@code deliver_steer}: the steer prompt is the composed text, then the
     * message's resolved image and file attachments, then its note references,
     * as an ordinary turn's prompt.
     */
    boolean deliverSteer(String agentId, String text, Object imageBlocks,
                         Object fileBlocks, Object noteIds) {
        var block = new LinkedHashMap<String, Object>();
        block.put("type", "text");
        block.put("text", text);
        var prompt = new ArrayList<Object>();
        prompt.add(block);
        prompt.addAll(Attachments.promptBlocks(store, imageBlocks, fileBlocks));
        var remoteRoute = remoteSteerRoutes.get(agentId);
        if (remoteRoute != null) {
            prompt.addAll(TurnContext.noteReferenceBlocks(store, remoteRoute.workspaceId(), noteIds));
            try {
                return Boolean.TRUE.equals(remoteRoute.sender().apply(prompt));
            } catch (RuntimeException e) {
                LOG.warning("remote steer failed; delivering as an ordinary send: " + agentId + ": " + e.getMessage());
                return false;
            }
        }
        Live l = live.get(agentId);
        if (l == null || l.acpSessionId == null) {
            return false;
        }
        Session owner = l.session;
        if (owner != null) {
            prompt.addAll(TurnContext.noteReferenceBlocks(store, owner.workspaceId, noteIds));
        }
        if (l.steerConcurrent) {
            // Arm the handoff before the write: the running prompt resolves within milliseconds of this one.
            var handoff = new CompletableFuture<PromptOutcome>();
            steerHandoffs.computeIfAbsent(agentId, k -> new ConcurrentLinkedDeque<>()).add(handoff);
            String sessionId = l.acpSessionId;
            Thread.ofVirtual()
                    .name("steer-handoff-" + agentId)
                    .start(() -> {
                        try {
                            handoff.complete(AcpSession.prompt(l.conn, sessionId, prompt, l.activity));
                        } catch (AcpConnection.Failure f) {
                            handoff.completeExceptionally(f);
                        } catch (RuntimeException e) {
                            handoff.completeExceptionally(e);
                        }
                    });
            return true;
        }
        var params = new LinkedHashMap<String, Object>();
        params.put("sessionId", l.acpSessionId);
        params.put("prompt", prompt);
        params.put("_meta", Map.of("steering", Map.of("idleBehavior", "promptRequired")));
        try {
            Object r = l.conn.request(STEERING_METHOD, params, STEERING_TIMEOUT);
            boolean injected = r instanceof Map<?, ?> m && "injected".equals(m.get("outcome"));
            if (!injected) {
                LOG.fine("steer not injected; delivering as an ordinary send: " + agentId);
            }
            return injected;
        } catch (AcpConnection.Failure f) {
            LOG.warning("steer request failed; delivering as an ordinary send: " + agentId + ": " + f.getMessage());
            return false;
        }
    }

    /** {@code ANTIGRAVITY_PROVIDER}. */
    static final String ANTIGRAVITY_PROVIDER = "antigravity";

    /** Pending concurrent-prompt steers per agent, oldest first. */
    private final Map<String, Deque<CompletableFuture<PromptOutcome>>> steerHandoffs = new ConcurrentHashMap<>();

    /**
     * {@code follow_steer_handoffs}: after a prompt resolves, each pending
     * concurrent-prompt steer is awaited in order; the last result is the
     * turn's. An error ends the chain through the turn's ordinary handling.
     */
    private PromptOutcome followSteerHandoffs(String agentId, PromptOutcome outcome) throws AcpConnection.Failure {
        var q = steerHandoffs.get(agentId);
        while (q != null) {
            var next = q.poll();
            if (next == null) {
                break;
            }
            LOG.fine("steer handoff: the turn continues on the steering prompt: " + agentId);
            try {
                outcome = next.get();
            } catch (ExecutionException e) {
                if (e.getCause() instanceof AcpConnection.Failure f) {
                    throw f;
                }
                throw AcpConnection.Failure.transport("steering prompt ended without a result");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AcpConnection.Failure.transport("steering prompt ended without a result");
            }
        }
        return outcome;
    }

    /** The host suspend detector, or null while {@code wakeResume} is off. */
    volatile SuspendTracker suspend;

    /**
     * {@code is_transient_upstream_disconnect} or {@code
     * is_transient_provider_fetch_failure}: a cancel, an auth, protocol or
     * idle-timeout failure and a provider stall never count.
     */
    static boolean transientUpstreamDisconnect(AcpConnection.Failure f) {
        if (f.rpcCode != null && f.rpcCode == -32800) {
            return false;
        }
        if (f.kind != null && Set.of("auth", "protocol", "idle", "stall").contains(f.kind)) {
            return false;
        }
        return QuotaErrors.messageIsTransientUpstreamDisconnect(f.getMessage()) || QuotaErrors.isTransientProviderFetchFailure(f.kind, f.rpcCode, f.rpcMessage, f.getMessage());
    }

    /**
     * {@code enroll_suspend_interrupted_turn}: the partial turn is persisted
     * tagged {@code system_suspend} (an empty one still records a row), an
     * {@code interrupted_agent} row records the running status, the terminal
     * event is the interrupted {@code agent:stream:end} (not {@code
     * agent:failed}), deferred attention is surfaced, the child is stopped (the
     * resume starts a fresh one), and a debounced self-heal resumes it even if
     * no wake broadcast follows.
     */
    private void enrollSuspendInterrupted(Session s, Live l, Transcript t,
            String turnId) {
        String ended = Ids.now();
        var meta = new LinkedHashMap<String, Object>();
        meta.put("turnStartedAt", t.startedAt);
        meta.put("turnEndedAt", ended);
        meta.put("interrupted", true);
        meta.put("stopReason", "interrupted");
        meta.put("status", "interrupted");
        meta.put("interruptReason", "system_suspend");
        var blocks = new ArrayList<>(t.blocks);
        String messageId = null;
        try {
            var message = appendMessage(s.id, t.messageId, "assistant", blocks, meta, ended);
            publishMessageEvents(s.workspaceId, s.id, message, turnId);
            messageId = t.messageId;
        } catch (RuntimeException e) {
            LOG.warning("suspend enrollment: the partial turn was not stored: " + s.id + ": " + e.getMessage());
        }
        var rows = store.tx(db -> store.rows(db, "SELECT status FROM agent_session WHERE id = ?", s.id));
        String prev = rows.isEmpty() || rows.getFirst().get("status") == null
                ? "active"
                : String.valueOf(rows.getFirst().get("status"));
        try {
            store.tx(db -> store.exec(db, "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) VALUES (?, ?, ?, ?, 'system_suspend') " + "ON CONFLICT(agent_id) DO UPDATE SET prev_status = excluded.prev_status, interrupted_at = excluded.interrupted_at, reason = excluded.reason, resolution = 'pending', resolved_at = NULL",
                    s.id, s.workspaceId, prev, ended));
            Thread.ofVirtual()
                    .name("suspend-self-heal-" + s.id)
                    .start(() -> {
                        try {
                            Thread.sleep(envMs("INTENTD_WAKE_RESUME_SELF_HEAL_MS", 2000));
                        } catch (InterruptedException e) {
                            return;
                        }
                        var svc = service;
                        if (svc != null && !shuttingDown) {
                            svc.resumeSuspendInterrupted();
                        }
                    });
        } catch (RuntimeException e) {
            LOG.warning("failed to enroll suspend-interrupted agent row: " + s.id + ": " + e.getMessage());
        }
        var end = new LinkedHashMap<String, Object>();
        end.put("agentId", s.id);
        end.put("stopReason", "interrupted");
        end.put("interruptReason", "system_suspend");
        if (messageId != null) {
            end.put("messageId", messageId);
        }
        if (turnId != null) {
            end.put("turnId", turnId);
        }
        AgentPreview.stamp(end, AgentPreview.lastResponseAndDigest(AgentPreview.textBlocks(blocks)));
        events.publishAgent("agent:stream:end", s.workspaceId, s.id, end);
        if (service != null) {
            service.flushDeferredAttention(s.id);
        }
        // kill_child_only: the resume opens a fresh process.
        if (live.remove(s.id, l)) {
            McpService.reapProcess(l.process);
            l.cleanup.run();
        }
        setStatus(s, "idle", false, false);
        busy.remove(s.id);
        queue.persist(s.id);
        drain(s);
    }

    /** Agents whose current turn already used its one silent redrive. */
    private final Set<String> silentRedrives = ConcurrentHashMap.newKeySet();

    /** {@code agent_has_assistant_after_last_user}. */
    boolean assistantAfterLastUser(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT 1 FROM agent_message WHERE agent_id = ? AND role = 'assistant' AND seq > COALESCE((SELECT MAX(seq) FROM agent_message WHERE agent_id = ? AND role = 'user'), -1) LIMIT 1",
                agentId, agentId));
        return !rows.isEmpty();
    }

    /**
     * {@code attempt_did_work}: an assistant row after the newest user row
     * that is not just empty or a short quota notice (each failed hop leaves
     * its own row).
     */
    boolean attemptDidWork(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT content FROM agent_message WHERE agent_id = ? AND role = 'assistant' AND seq > COALESCE((SELECT MAX(seq) FROM agent_message WHERE agent_id = ? AND role = 'user'), -1)",
                agentId, agentId));
        for (var r : rows) {
            Object content = SerdeJson.parse((String) r.get("content"));
            if (!(content instanceof List<?> blocks)) {
                return true;
            }
            var text = new StringBuilder();
            boolean onlyText = true;
            for (Object o : blocks) {
                if (o instanceof Map<?, ?> b && "text".equals(b.get("type"))) {
                    text.append(b.get("text") instanceof String t ? t : "");
                } else {
                    onlyText = false;
                    break;
                }
            }
            String trimmed = text.toString().strip();
            boolean notice = onlyText
                    && (trimmed.isEmpty() || (trimmed.codePointCount(0, trimmed.length()) <= 400 && QuotaErrors.messageIsQuotaExceeded(trimmed)));
            if (!notice) {
                return true;
            }
        }
        return false;
    }

    /** The RPC router the workspace_api bindings call into. */
    volatile Router router;

    volatile NoteService notes;
    volatile CommentService comments;
    volatile EventSubscriptions subscriptions;
    volatile CompletionWatches watches;
    volatile HookService hooks;
    volatile HostExec hostExec;
    volatile BrowserTabs browserTabs;
    volatile DesktopControl desktop;
    volatile PrimitiveService primitives;
    volatile ScriptMonitors scriptMonitors;
    volatile ScriptService scripts;
    volatile AgentService service;

    /**
     * The MCP service (Intent's configured servers for the skills block), when
     * wired.
     */
    volatile McpService mcp;

    /** Fresh session rows by agent id, set by {@link AgentService}. */
    volatile Function<String, Session> loadSession = id -> null;

    /**
     * Workspace setup state ({@code workspace_setup_status}), set by {@link
     * AgentService}.
     */
    volatile Function<String, Map<String, Object>> setupState = ws -> null;

    /** {@code setup_failure_notified}: agents already told that setup failed. */
    private final Set<String> setupFailureNotified = ConcurrentHashMap.newKeySet();

    /**
     * {@code build_turn_prompt}'s text: the body with intentd's envelope —
     * the first-turn system prompt, the state snapshot line (and blocker
     * recovery guidance), the setup notice, the naming nudge, the lineage note
     * and the specialist role reminder. Stdin context, attachments, note
     * references and the conversation goal are not ported yet.
     */
    String buildTurnPrompt(Session s, String body) {
        Session fresh = loadSession.apply(s.id);
        Session cur = fresh != null ? fresh : s;
        var h = Harness.latest();
        String prepend = null;
        // Quota failover mid-turn (§5.54): when the failed attempt already persisted work after the
        // current user row, the backup continues that turn instead of getting the message again.
        boolean failoverReplay = failoverReplays.contains(s.id);
        boolean wasRecreated = recreated.remove(s.id);
        if (wasRecreated) {
            String cut = failoverReplay ? HistoryXml.cutShortPrompt(store, s.id, replayToolChars.getAsInt()) : null;
            body = cut != null ? cut : HistoryXml.replayPrompt(store, s.id, body, replayToolChars.getAsInt());
        } else if (failoverReplay && assistantAfterLastUser(s.id)) {
            body = HistoryXml.QUOTA_FAILOVER_CONTINUATION;
        }
        boolean armed = prependPending.remove(s.id);
        if (armed) {
            var stored = store.tx(db -> store.rows(db, "SELECT system_prompt FROM agent_session_prompt WHERE agent_id = ?", s.id));
            String raw = stored.isEmpty() ? null : (String) stored.getFirst().get("system_prompt");
            String prompt = raw == null ? null : SkillService.rustTrim(raw);
            if (prompt != null && !prompt.isEmpty()) {
                prepend = h.firstTurnPrependBlock(prompt);
            }
        }
        String handoff = importHandoff(cur, armed);
        if (handoff != null) {
            prepend = handoff;
        }
        String snapshot = snapshotLine(cur);
        String guidance = blockerGuidance(cur);
        String state = snapshot != null && guidance != null
                ? snapshot + "\n" + guidance
                : snapshot != null ? snapshot : guidance;
        String setup = setupNotice(cur);
        String naming = namingNudge(cur);
        String lineage = lineageNote(cur);
        String pendingClient = pendingSenderClient.remove(s.id);
        Clients clientReg = browserTabs != null ? browserTabs.clients() : null;
        var host = remoteHost;
        boolean isRemoteAgent = host != null && host.placed(cur.id);
        String senderHint = SenderMachineHint.prepareAndCommit(store, clientReg, isRemoteAgent, cur, pendingClient, wasRecreated);
        String goal = cur.goal == null ? null : h.conversationGoalBlock(cur.goal);
        String stdin = TurnContext.stdinContext(cur.workspaceId, pendingTurnOptions.remove(s.id));
        // agent_role_reminder: rebuilt every turn for a specialist agent from its frozen identity (a frozen
        // name without a frozen reminder stays silent).
        String reminder = null;
        if (cur.specialist != null
                && cur.metadata instanceof Map<?, ?> md
                && md.get("specialistName") instanceof String specialistName
                && md.get("specialistRoleReminder") instanceof String roleReminder) {
            reminder = h.roleReminderPrefix(specialistName, roleReminder);
        }
        return h.composeTurnPrompt(new TurnEnvelope(prepend, state, setup, stdin, naming, lineage,
                senderHint, reminder, goal, body));
    }

    /**
     * {@code apply_import_handoff}: an imported session's first Intent turn
     * carries a note about the move (and the system prompt where the provider
     * takes it on the first turn).
     */
    @SuppressWarnings("unchecked")
    String importHandoff(Session s, boolean prependArmed) {
        if (!(s.metadata instanceof Map<?, ?> md) || !(md.get("importedSession") instanceof Map<?, ?> imported) || !Boolean.TRUE.equals(imported.get("handoffPending"))) {
            return null;
        }
        var w = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElse(null);
        Path checkoutPath = w == null ? null : GitService.worktreePath(w);
        String providerId = imported.get("provider") instanceof String pr
                ? pr
                : s.provider == null ? "" : s.provider;
        String base = providerId.contains("@") ? providerId.substring(0, providerId.indexOf('@')) : providerId;
        var cfg = ProviderService.provider(base);
        String display = cfg == null ? base : (String) cfg.get("displayName");
        String note = SessionImport.handoffNote(
                display,
                imported.get("sourceCwd") instanceof String c ? c : null,
                checkoutPath == null ? null : checkoutPath.toString(),
                w == null ? null : w.title());
        String systemPrompt = null;
        if (prependArmed
                || (cfg != null && "FirstTurnPrepend".equals(cfg.get("injectionMechanism")))
                || "antigravity".equals(base)) {
            var stored = store.tx(db -> store.rows(db, "SELECT system_prompt FROM agent_session_prompt WHERE agent_id = ?", s.id));
            String raw = stored.isEmpty() ? null : (String) stored.getFirst().get("system_prompt");
            systemPrompt = raw == null || SkillService.rustTrim(raw).isEmpty()
                    ? null
                    : SkillService.rustTrim(raw);
        }
        return Harness.latest().firstTurnPrependBlock(systemPrompt == null ? note : systemPrompt + "\n\n" + note);
    }

    /** {@code clear_import_handoff}: the provider accepted the handoff turn. */
    @SuppressWarnings("unchecked")
    void clearImportHandoff(String agentId) {
        Session cur = loadSession.apply(agentId);
        if (cur == null
                || !(cur.metadata instanceof Map<?, ?> md)
                || !(md.get("importedSession") instanceof Map<?, ?> imported)
                || !Boolean.TRUE.equals(imported.get("handoffPending"))) {
            return;
        }
        store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(metadata, '$.importedSession.handoffPending', json('false')) WHERE id = ?", agentId));
    }

    @SuppressWarnings("unchecked")
    boolean feature(Session s, String key) {
        Map<String, Object> f = s.harnessFeatures instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Object v = f != null && f.containsKey(key)
                ? f.get(key)
                : setting.apply("agentFeatures." + key);
        return !Boolean.FALSE.equals(v);
    }

    /**
     * {@code agent_state_snapshot_line}: the snapshot as JSON when the
     * stateSnapshot feature is on and the snapshot is not trivial. PR
     * monitors and PRs are not ported yet and count as none.
     */
    String snapshotLine(Session s) {
        if (!feature(s, "stateSnapshot")) {
            return null;
        }
        var snap = agentSnapshot(s);
        boolean trivial = snap.size() == 2;
        return trivial ? null : Harness.latest().snapshotLine(Json.write(snap));
    }

    /** {@code build_agent_snapshot} with the parts the port has. */
    Map<String, Object> agentSnapshot(Session s) {
        var snap = new LinkedHashMap<String, Object>();
        DesktopControl d = desktop;
        snap.put("desktopControl",
                d == null ? Map.of("status", "inactive") : d.currentState(s.id));
        String iso = Ids.now();
        int dot = iso.indexOf('.');
        snap.put("time", dot >= 0 ? iso.substring(0, dot) + "Z" : iso);
        long hookCount = hooks == null ? 0 : hooks.activeCount(s.id);
        if (hookCount > 0) {
            snap.put("hooks", hookCount);
        }
        long watchCount = watches == null ? 0 : watches.forParent(s.id).size();
        if (watchCount > 0) {
            snap.put("agentWatches", watchCount);
        }
        long queued = queue.size(s.id);
        var counts = store.tx(db -> store.rows(db, "SELECT COALESCE(SUM(CASE WHEN status NOT IN ('Completed', 'error', 'deleted') AND is_active = 1 THEN 1 ELSE 0 END), 0) AS active, " + "COALESCE(SUM(CASE WHEN status NOT IN ('Completed', 'error', 'deleted') THEN 1 ELSE 0 END), 0) AS unsettled, " + "COALESCE(SUM(CASE WHEN status IN ('pending', 'active', 'Processing', 'Waiting') THEN 1 ELSE 0 END), 0) AS running " + "FROM agent_session WHERE parent_agent_id = ? AND retired_at IS NULL",
                s.id))
                          .getFirst();
        if (queued > 0) {
            snap.put("queuedMessages", queued);
        }
        long subscriptionCount = subscriptions == null ? 0 : subscriptions.waitEntries(s.id).size();
        if (subscriptionCount > 0) {
            snap.put("eventSubscriptions", subscriptionCount);
        }
        for (String k : List.of("active", "unsettled", "running")) {
            long n = counts.get(k) instanceof Long l ? l : 0;
            if (n > 0) {
                snap.put(k + "SubAgents", n);
            }
        }
        long questions = pending == null ? 0 : pending.pendingQuestionCount(s.id);
        if (questions > 0) {
            snap.put("numQuestionsAsked", questions);
        }
        // count_tasks_by_status: an unknown status counts as the default, not_started.
        var known = List.of("not_started", "waiting", "discussion_needed", "blocked", "in_progress", "review_required",
                "complete", "cancelled");
        var tasks = new TreeMap<String, Object>();
        for (var r : store.tx(db -> store.rows(db, "SELECT json_extract(task_json, '$.status') AS status, COUNT(*) AS n FROM note WHERE workspace_id = ? AND task_json IS NOT NULL AND id != 'spec' GROUP BY status",
                s.workspaceId))) {
            String st = r.get("status") instanceof String v && known.contains(v)
                    ? v
                    : "not_started";
            long n = r.get("n") instanceof Long l ? l : 0;
            tasks.merge(st, n, (a, b) -> (Long) a + (Long) b);
        }
        tasks.entrySet().removeIf(e -> (Long) e.getValue() <= 0 || e.getKey().equals("complete") || e.getKey().equals("cancelled"));
        if (!tasks.isEmpty()) {
            snap.put("tasks", tasks);
        }
        if (s.attentionRequestKind != null) {
            snap.put("pendingAttention", s.attentionRequestKind);
        }
        return snap;
    }

    /** {@code agent_blocker_recovery_guidance}. */
    String blockerGuidance(Session s) {
        return feature(s, "attentionRequests") && "blocker".equals(s.attentionRequestKind)
                ? "After confirming recovery, call ws.agent.resolveBlocker(reason) with evidence to clear your own blocker. Ordinary automatic wakes do not clear it; keep genuine blockers pending."
                : null;
    }

    /**
     * {@code build_setup_notice}: running setup on every turn; a failure once
     * per agent.
     */
    String setupNotice(Session s) {
        var st = setupState.apply(s.workspaceId);
        String state = st == null ? "unknown" : String.valueOf(st.get("state"));
        var h = Harness.latest();
        return switch (state) {
            case "pending", "running" -> h.setupInProgressNotice(SetupService.SETUP_TERMINAL_NAME);
            case "failed" ->
                    setupFailureNotified.add(s.id) ? h.setupFailedNotice(st.get("exitCode") instanceof Long c ? c : null, SetupService.SETUP_TERMINAL_NAME) : null;
            default -> null;
        };
    }

    private boolean hasAssistantMessage(String agentId) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM agent_message WHERE agent_id = ? AND role = 'assistant' LIMIT 1", agentId)).isEmpty();
    }

    /**
     * {@code is_generated_agent_name}: "Agent", "Agent N" (N >= 2) or "Agent <6
     * hex>".
     */
    static boolean isGeneratedAgentName(String name, String specialistName) {
        String n = SkillService.rustTrim(name);
        Predicate<String> matchesBase = base -> {
            if (n.equals(base)) {
                return true;
            }
            if (!n.startsWith(base + " ")) {
                return false;
            }
            String suffix = n.substring(base.length() + 1);
            if (suffix.isEmpty() || suffix.startsWith("0") || !suffix.chars().allMatch(c -> c >= '0' && c <= '9')) {
                return false;
            }
            try {
                return Long.parseUnsignedLong(suffix) >= 2;
            } catch (NumberFormatException e) {
                return false;
            }
        };
        if (matchesBase.test("Agent")) {
            return true;
        }
        if (n.startsWith("Agent ")) {
            String suffix = n.substring(6);
            if (suffix.length() == 6 && suffix.chars().allMatch(c ->
                    (c >= '0' && c <= '9')
                            || (c >= 'a' && c <= 'f')
                            || (c >= 'A' && c <= 'F'))) {
                return true;
            }
        }
        return specialistName != null && matchesBase.test(specialistName);
    }

    /**
     * {@code build_first_turn_naming_instruction}: before the first reply, a
     * generated agent name or a slug workspace title.
     */
    String namingNudge(Session s) {
        if (hasAssistantMessage(s.id)) {
            return null;
        }
        boolean chief = SystemPrompt.CHIEF_WORKSPACE_ID.equals(s.workspaceId);
        var workspace = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElse(null);
        boolean needsAgentName = !s.nameExplicitlySet
                && ((chief && List.of("", "New chat", "New chat with Assistant", "New chat with Intent", "Chief of Staff").contains(SkillService.rustTrim(s.name))) || isGeneratedAgentName(s.name, null));
        boolean needsTitle = !chief
                && workspace != null
                && (SkillService.rustTrim(workspace.title()).isEmpty() || Slugs.isWorkspaceSlug(SkillService.rustTrim(workspace.title())));
        if (!needsAgentName && !needsTitle) {
            return null;
        }
        var h = Harness.latest();
        String provider = s.provider;
        int at = provider == null ? -1 : provider.indexOf('@');
        String base = provider == null
                ? null
                : at >= 0 ? provider.substring(0, at) : provider;
        String agentRef = needsAgentName
                ? (base == null ? Harness.GENERIC_AGENT_NAMING_TOOL_REFERENCE : h.agentNamingToolReference(base))
                : null;
        String titleRef = needsTitle
                ? (base == null ? Harness.GENERIC_AGENT_NAMING_TOOL_REFERENCE : h.namingToolReference(base))
                : null;
        return h.namingNudge(agentRef, titleRef);
    }

    /**
     * {@code build_lineage_note}: before the first reply in a child workspace
     * of a live, unshared parent.
     */
    String lineageNote(Session s) {
        if (SystemPrompt.CHIEF_WORKSPACE_ID.equals(s.workspaceId)) {
            return null;
        }
        var workspace = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElse(null);
        String parentId = workspace == null ? null : workspace.str("parent_workspace_id");
        if (parentId == null || SystemPrompt.CHIEF_WORKSPACE_ID.equals(parentId) || hasAssistantMessage(s.id)) {
            return null;
        }
        var parent = store.tx(db -> store.findWorkspace(db, parentId)).orElse(null);
        if (parent == null || "deleted".equals(parent.str("status"))) {
            return null;
        }
        boolean shared = !store.tx(db -> store.rows(db, "SELECT 1 FROM workspace_member WHERE workspace_id = ? AND role IN ('collaborator', 'manager') LIMIT 1", s.workspaceId)).isEmpty();
        return shared ? null : Harness.latest().lineageNote(parent.id(), parent.title());
    }

    /**
     * {@code prepend_pending}: agents whose next prompt carries the system
     * prompt.
     */
    final Set<String> prependPending = ConcurrentHashMap.newKeySet();

    /**
     * The next turn's attachment blocks (images, file notices), taken when its
     * prompt is built.
     */
    final Map<String, List<Object>> pendingAttachments = new ConcurrentHashMap<>();

    /**
     * The next direct turn's prompt hints ({@code stdinContext}, {@code
     * contextReferences}).
     */
    final Map<String, Map<String, Object>> pendingTurnOptions = new ConcurrentHashMap<>();

    final Map<String, String> pendingSenderClient = new ConcurrentHashMap<>();

    /**
     * Unarchives a turn's archived workspace (set by the agent service); true
     * when it flipped it.
     */
    volatile BiFunction<String, Session, Boolean> autoUnarchive = (ws, s) -> false;

    /**
     * {@code recreated}: agents whose stored ACP session could not be reopened
     * and got a new one; their next prompt carries the prior conversation as
     * {@code <supervisor>} XML ({@link HistoryXml}).
     */
    final Set<String> recreated = ConcurrentHashMap.newKeySet();

    /**
     * {@code agents.historyReplayToolContentChars}, read live; the default
     * without settings.
     */
    volatile IntSupplier replayToolChars = () -> HistoryXml.DEFAULT_TOOL_CONTENT_CHARS;

    /**
     * The last turn's stop reason and failure text (discussion activity settles
     * from them).
     */
    private final Map<String, String> lastStopReason = new ConcurrentHashMap<>();

    private final Map<String, String> lastFailure = new ConcurrentHashMap<>();

    /**
     * {@code force_recreate}: agents whose next start must open a fresh
     * session instead of reopening the stored one (editAndRegenerate).
     */
    final Set<String> forceRecreate = ConcurrentHashMap.newKeySet();

    /**
     * {@code assemble_system_prompt_sections} at spawn: the session's system
     * prompt from its harness version, agent features and workspace; stored
     * on the session ({@code set_agent_session_system_prompt}).
     */
    @SuppressWarnings("unchecked")
    String assembleSystemPrompt(Session s, Path cwd) {
        var workspace = store.tx(db -> store.findWorkspace(db, s.workspaceId)).orElse(null);
        Map<String, Object> features = s.harnessFeatures instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        Predicate<String> feature = k -> {
            Object v = features != null && features.containsKey(k)
                    ? features.get(k)
                    : setting.apply("agentFeatures." + k);
            return !Boolean.FALSE.equals(v);
        };
        // WORKSPACE_COLUMNS does not select auto_commit_enabled: read the override directly.
        var overrideRows = store.tx(db -> store.rows(db, "SELECT auto_commit_enabled FROM workspace WHERE id = ?", s.workspaceId));
        Object autoCommit = overrideRows.isEmpty() ? null : overrideRows.getFirst().get("auto_commit_enabled");
        boolean autoCommitEnabled = autoCommit instanceof Long l ? l != 0 : !Boolean.FALSE.equals(setting.apply("git.autoCommit"));
        Map<String, McpServerState> servers = null;
        McpService m = mcp;
        if (m != null) {
            var disabled = m.disabledServers();
            servers = SkillCatalog.intentMcpServers(m.enableUserServers(), disabled, m.readAllConfigs(disabled));
        }
        // Bug #37 fix: the skills environment names the provider, not the agent type.
        // A remote agent's skills are its machine's: the backend's instructions carry no catalog for it.
        var host = remoteHost;
        var skills = host != null && host.placed(s.id)
                ? null
                : Environment.of(s.provider == null ? "" : s.provider, servers);
        String[] docs = workspaceApiDocs(s, workspace);
        var in = new Inputs(
                cwd,
                "interactive",
                null,
                s.parentAgentId != null || s.isBackground,
                autoCommitEnabled,
                Boolean.TRUE.equals(setting.apply("rtk.enabled")),
                feature,
                workspace,
                s.harnessVersion,
                s.workspaceId,
                s.skipAutoCommit,
                skills,
                ruleExecutor(s, cwd),
                docs[1]);
        var assembled = SystemPrompt.assembleDetailed(store, in);
        if (assembled == null) {
            return null;
        }
        assembled.appendTo(Tag.intent("provider-note", "Provider note"), SystemPrompt.withProviderNote(assembled.prompt, s.provider == null ? "" : s.provider));
        boolean isRemote = host != null && host.placed(s.id);
        if (isRemote && !SystemPrompt.CHIEF_WORKSPACE_ID.equals(s.workspaceId) && !host.worksInWorkspaceHome(s.workspaceId, s.id)) {
            assembled.appendTo(Tag.intent("remote-files", "Remote files notice"), assembled.prompt + "\n\n" + REMOTE_FILES_NOTICE);
        }
        String prompt = assembled.prompt;
        String stored = prompt;
        // The per-section breakdown (3.10 and 3.12 on), stored in the same write as the prompt it describes.
        String breakdown = PromptBreakdown.records(s.harnessVersion) ? Json.write(assembled.breakdown(s.harnessVersion, Ids.now(), docs[0], docs[1] != null)) : null;
        // set_agent_session_system_prompt: the prompt lives in agent_session_prompt (0205); a write
        // without a breakdown clears the stored one.
        store.tx(db -> store.exec(db, "INSERT INTO agent_session_prompt (agent_id, system_prompt, prompt_breakdown) VALUES (?, ?, ?) " + "ON CONFLICT(agent_id) DO UPDATE SET system_prompt = excluded.system_prompt, prompt_breakdown = excluded.prompt_breakdown",
                s.id, stored, breakdown));
        s.systemPrompt = prompt;
        return prompt;
    }

    /**
     * The {@code workspace_api} tool description this agent's bridge serves, and
     * for a provider that truncates tool descriptions the condensed reference as
     * a system prompt section ({@code workspace_api_prompt_reference}); either
     * may be null.
     */
    private String[] workspaceApiDocs(Session s, WorkspaceRow workspace) {
        try {
            String base = s.provider == null
                    ? ""
                    : s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
            Map<String, Object> cfg = ProviderService.provider(base);
            boolean truncating = cfg != null && Boolean.TRUE.equals(cfg.get("truncatesToolDescriptions"));
            boolean v310 = v310Docs(s.harnessVersion);
            var server = new WorkspaceMcpServer(
                    Version.DAEMON,
                    SystemPrompt.CHIEF_WORKSPACE_ID.equals(s.workspaceId),
                    sessionFeatures(s),
                    s.parentAgentId != null || s.isBackground,
                    List.of(),
                    workspace != null && workspace.flag("plain_folder"),
                    truncating,
                    v310,
                    WorkspaceMcpServer.defaultTimeout(),
                    () -> null)
                    .renamableSpecHelp(renamableSpecHelp(s.harnessVersion));
            String reference = server.promptReference();
            String section = reference == null || reference.isBlank()
                    ? null
                    : v310 ? WorkspaceApiDocs.v310PromptSection(reference) : WorkspaceApiDocs.v1PromptSection(reference);
            return new String[] {server.toolDescription(), section};
        } catch (RuntimeException e) {
            return new String[] {null, null};
        }
    }

    /**
     * {@code local_executor} for the session's provider: a remote agent's
     * machine reports nothing, so every rule file stays injected there.
     */
    private NativeRules.Executor ruleExecutor(Session s, Path cwd) {
        if (s.provider == null || cwd == null) {
            return null;
        }
        var host = remoteHost;
        if (host != null && host.placed(s.id)) {
            return null;
        }
        String base = s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
        ProfileEnv profile;
        try {
            profile = profileEnv.apply(s.provider);
        } catch (RuntimeException e) {
            profile = null;
        }
        ProfileEnv overlay = profile;
        try {
            return NativeRules.localExecutor(base, key -> {
                if (overlay == null) {
                    return null;
                }
                for (var e : overlay.entries()) {
                    if (e.key().equals(key)) {
                        return e.value();
                    }
                }
                return null;
            },
                    cwd);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code try_begin_turn}: claim the agent's turn slot; false when busy. */
    boolean tryBegin(String agentId) {
        return busy.add(agentId);
    }

    /**
     * Give back a slot {@link #tryBegin} claimed when the send fails before its
     * turn starts.
     */
    void releaseClaim(String agentId) {
        busy.remove(agentId);
    }

    /** The agents with a claimed turn slot. */
    List<String> busyAgents() {
        return List.copyOf(busy);
    }

    boolean isBusy(String agentId) {
        return busy.contains(agentId);
    }

    /** The in-flight turn's transcript, or null. */
    Transcript liveTurn(String agentId) {
        Live l = live.get(agentId);
        return l == null ? null : l.transcript;
    }

    /**
     * The shared PTY host for {@code terminal/*}; null answers them as
     * unsupported.
     */
    volatile PtyHost pty;

    /** The daemon-managed Unsloth servers, one per model (PROTOCOL §5.37). */
    final UnslothServers unsloth = new UnslothServers();

    /**
     * {@code agents_with_provider}: live local agents whose selection's base
     * provider is {@code providerId}, with the model each started on.
     */
    List<Entry<String, String>> agentsWithProvider(String providerId) {
        var out = new ArrayList<Entry<String, String>>();
        live.forEach((id, l) -> {
            String selection = l.provider;
            if (selection != null && l.remoteSelection == null) {
                String base = selection.contains("@") ? selection.substring(0, selection.indexOf('@')) : selection;
                if (base.equals(providerId)) {
                    out.add(new SimpleEntry<>(id, l.model));
                }
            }
        });
        return out;
    }

    /**
     * {@code unsloth_agents_by_model}: live unsloth agents per model, leaving
     * out {@code except}.
     */
    Map<String, Integer> unslothAgentsByModel(String except) {
        var counts = new HashMap<String, Integer>();
        for (var e : agentsWithProvider("unsloth")) {
            if (!e.getKey().equals(except) && e.getValue() != null) {
                counts.merge(e.getValue(), 1, Integer::sum);
            }
        }
        return counts;
    }

    /**
     * {@code start_unsloth_idle_reaper}: stop servers no live agent used for 15
     * minutes.
     */
    private void startUnslothIdleReaper() {
        Thread.ofVirtual()
                .name("unsloth-idle-reaper")
                .start(() -> {
                    while (!shuttingDown) {
                        try {
                            Thread.sleep(UnslothServers.IDLE_CHECK_EVERY.toMillis());
                            unsloth.reapIdle(unslothAgentsByModel(null), System.nanoTime(), UnslothServers.IDLE_STOP_AFTER);
                        } catch (InterruptedException e) {
                            return;
                        } catch (RuntimeException e) {
                            LOG.warning("unsloth idle check failed: " + e.getMessage());
                        }
                    }
                });
    }

    AgentRuntime(Store store, EventBus events) {
        this.store = store;
        this.events = events;
        startUnslothIdleReaper();
        TaskWriteService.failureStreak = this::failureStreak;
    }

    /** The pid of each live agent's provider process. */
    /**
     * Idle local provider processes a remote launch could take back; none
     * while a local spawn waits at the gate.
     */
    int idleLocalCount() {
        if (queuedSpawns.get() > 0) {
            return 0;
        }
        int n = 0;
        for (var e : live.entrySet()) {
            var l = e.getValue();
            if (l.provider != null && l.transcript == null && !isBusy(e.getKey())) {
                n++;
            }
        }
        return n;
    }

    /** Live local provider processes by agent (the memory budget's agent roots). */
    Map<String, Long> localRootPids() {
        var out = new LinkedHashMap<String, Long>();
        live.forEach((id, l) -> {
            if (l.provider != null && l.process != null && l.process.isAlive()) {
                out.put(id, l.process.pid());
            }
        });
        return out;
    }

    Map<String, Long> livePids() {
        var out = new LinkedHashMap<String, Long>();
        live.forEach((id, l) -> {
            if (l.process != null && l.process.isAlive()) {
                out.put(id, l.process.pid());
            }
        });
        return out;
    }

    /** One running provider process. */
    static final class Live {
        Process process;

        /** Steers by a second concurrent {@code session/prompt} (Antigravity). */
        volatile boolean steerConcurrent;

        /** A remote run's configuration at launch (null for a local process). */
        String remoteSelection;

        AcpConnection conn;
        String acpSessionId;
        final ReentrantLock turn = new ReentrantLock();
        volatile Transcript transcript;
        final Activity activity = new Activity();
        Path root;
        Session session;

        /** Removes launch folders and rules files after the tree is reaped. */
        Runnable cleanup = () -> {};

        /** The agent's workspace MCP listener (closed with the process). */
        McpBridge bridge;

        /** PTYs this agent created with {@code terminal/create}. */
        final Set<Long> terminals = ConcurrentHashMap.newKeySet();

        /** A session reopen is replaying history: its updates are dropped. */
        volatile boolean replaying;

        /** The §5.5b worker generation of this outer connection. */
        String workerGeneration;

        /**
         * The provider selection the process started with (null: not tracked,
         * e.g. remote).
         */
        String provider;

        /**
         * An interrupted prompt has not answered yet: its stragglers are not a
         * harness wake (the cancelled prompt's response is the boundary).
         */
        volatile boolean settling;

        /** The adapter advertised {@code _session/steering} at initialize. */
        volatile boolean steerable;

        /** The model the process started with ({@code spawned_model}; null: none). */
        String model;
    }

    static final class Failure extends RuntimeException {
        Failure(String m) {
            super(m, null, false, false);
        }
    }

    // ---- spawn ----------------------------------------------------------------------------------

    /**
     * {@code chief_cwd_root}: the Assistant's provider children spawn in this
     * dedicated, daemon-owned folder ({@code <data-dir>/chief-cwd}, also the
     * Assistant workspace's file root), never the shared temp dir, which
     * indexing providers could ingest whole. Null until configured.
     */
    private static volatile Path chiefCwd;

    /**
     * Configure the chief spawn folder and empty it (startup, before any chief
     * child is live).
     */
    public static void useChiefCwd(Path dir) {
        chiefCwd = dir;
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var entries = Files.list(dir)) {
            for (Path e : entries.toList()) {
                try (var walk = Files.walk(e)) {
                    for (Path q : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(q);
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            System.getLogger("intentd.chief-cwd").log(Level.WARNING, "chief cwd sweep failed: " + e.getMessage());
        }
    }

    private Path cwd(String workspaceId) {
        Path chief = chiefCwd;
        if (chief != null && WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            try {
                if (!Files.isDirectory(chief)) {
                    Files.createDirectories(chief.getParent());
                    Files.createDirectory(chief, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                }
                return chief;
            } catch (IOException e) {
                // falls back below
            }
        }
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
            String running = existing.provider != null ? existing.provider : existing.remoteSelection;
            if (running == null || Objects.equals(running, s.provider)) {
                return existing;
            }
            // The selection changed since the process started (a provider or profile switch, a
            // quota failover): the process read the other configuration's settings and owns its
            // native session, so it is replaced and the new session gets the history replay.
            forceRecreate.add(s.id);
        }
        if (existing != null) {
            McpService.reapProcess(existing.process);
            existing.cleanup.run();
            live.remove(s.id, existing);
        }
        var remote = remoteHost;
        if (remote != null && !remote.placed(s.id) && remote.placeIfImported(s)) {
            // An imported agent marked for a runner walks the machine list again at its start.
            return launchRemote(remote, s);
        }
        if (remote != null && remote.placed(s.id)) {
            return launchRemote(remote, s);
        }
        if (!DaemonMode.maySpawnProviderLocally()) {
            // One gate for every local provider spawn: an orchestrator's agents run only on other machines.
            throw DaemonMode.refusal("starting a local agent");
        }
        if (!"mock".equals(s.provider)) {
            Live started = launchProvider(s);
            started.provider = s.provider;
            return started;
        }
        String script = System.getenv("MOCK_AGENT_SCRIPT_PATH");
        if (script == null) {
            throw new Failure("mock provider requires MOCK_AGENT_SCRIPT_PATH");
        }
        Path cwd = cwd(s.workspaceId);
        assembleSystemPrompt(s, cwd);
        boolean sessionMcp = "1".equals(System.getenv("MOCK_AGENT_SESSION_MCP"));
        Map<String, Object> mockCfg = ProviderService.provider("mock");
        AgentMcp mcp = startMcp(s, mockCfg == null ? Map.of() : mockCfg,
                !sessionMcp, sessionMcp);
        var mockArgv = new ArrayList<String>(List.of("node", script));
        if (mcp.configFile() != null) {
            mockArgv.add("--mcp-config");
            mockArgv.add(mcp.configFile().toString());
        }
        var pb = new ProcessBuilder(Workloads.wrap(Kind.AGENT, mockArgv)).directory(cwd.toFile());
        pb.environment().remove("XPC_FLAGS");
        injectGitCredential(pb.environment(), cwd);
        // The agent's private temp folder (agent_tmp.rs): TMPDIR, TMP and TEMP no other agent shares.
        Held mockTmp = AgentTmp.hold(s.id);
        AgentTmp.apply(pb.environment(), mockTmp);
        Process p;
        try {
            p = pb.start();
        } catch (IOException e) {
            mcp.close();
            if (mockTmp != null) {
                mockTmp.close();
            }
            throw new Failure("failed to spawn provider: " + FileService.ioText(e));
        }
        var l = new Live();
        l.process = p;
        l.conn = new AcpConnection(p.getOutputStream(), p.getInputStream(), p.getErrorStream(),
                List.of());
        l.conn.logTo(AgentLogs.dir(s.id));
        l.conn.onNotification(n -> onNotification(s, l, n));
        l.root = cwd;
        l.session = s;
        l.conn.onRequest(r -> onRequest(l, r));
        l.bridge = mcp.bridge();
        l.cleanup = () -> {
            mcp.close();
            if (mockTmp != null) {
                mockTmp.close();
            }
        };
        beginWorkers(s, l);
        try {
            var init = initialize(l.conn);
            negotiateWorkers(s, l, init, false);
            var auth = new LinkedHashMap<String, Object>();
            auth.put("methodId", "none");
            l.conn.request("authenticate", auth);
            String storedSession = storedAcpSession(s.id);
            if (reopenStored(l, s, init, cwd, mcp.sessionServers()) == null) {
                if (storedSession != null) {
                    recreated.add(s.id);
                }
                var created = AcpSession.newSession(l.conn, cwd.toString(), mcp.sessionServers(), null);
                l.acpSessionId = (String) created.get("sessionId");
                contextUsages.remove(s.id);
                // arm_first_turn_prepend: the mock provider takes the system prompt on its first turn.
                prependPending.add(s.id);
            }
        } catch (AcpConnection.Failure f) {
            McpService.reapProcess(p);
            l.cleanup.run();
            publishWorkers(workers.release(s.id));
            throw new Failure(f.getMessage());
        } catch (RuntimeException | Error e) {
            McpService.reapProcess(p);
            l.cleanup.run();
            publishWorkers(workers.release(s.id));
            throw e;
        }
        store.tx(db -> store.exec(db, "UPDATE agent_session SET acp_session_id = ? WHERE id = ?", l.acpSessionId, s.id));
        live.put(s.id, l);
        bindWorkers(s, l);
        return l;
    }

    /**
     * Agents placed on another machine: their provider runs there (node-link.md
     * "Launch and agent lifecycle").
     */
    interface RemoteHost {
        boolean placed(String agentId);

        /**
         * An imported agent still marked for a runner (nodes.md "Imported
         * workspaces"): place it now; true once it is placed. On an
         * orchestrator a failed placement throws its refusal.
         */
        default boolean placeIfImported(Session s) {
            return false;
        }

        /**
         * Launches the agent on its machine and returns the proxy process
         * speaking ACP for it.
         */
        Process open(Session s);

        /**
         * Whether the launch carried the instructions as the provider session
         * {@code _meta} (nodeProtocol 21): then no first-prompt copy is sent.
         */
        default boolean instructionsInMeta(String agentId) {
            return false;
        }

        /**
         * Whether the agent's live or last launch runs on its machine's own
         * sign-in (sent no account): that account is not this backend's, so
         * its quota never marks or clears this backend's configurations. An
         * unknown launch (none since this daemon started) counts as one.
         */
        default boolean machineSignIn(String agentId) {
            return true;
        }

        /**
         * Whether the agent is placed on a cloud machine (it has no sign-in of
         * its own).
         */
        default boolean cloud(String agentId) {
            return false;
        }

        /** The agent's machine name, for messages. */
        default String machineName(String agentId) {
            return "its machine";
        }

        /**
         * Whether this remote agent works in the workspace home's own checkout
         * (#4160).
         */
        default boolean worksInWorkspaceHome(String workspaceId, String agentId) {
            return false;
        }
    }

    static final String REMOTE_FILES_NOTICE = "## Files on this machine\n\n"
            + "You run on another machine. The user's app reads workspace files from the workspace's "
            + "own checkout, not from yours, and your changes reach it only as git refs. This replaces "
            + "the guidance above on app file links and media embeds for files you create or change: "
            + "`intent://local/file/...` links to them do not open in the app, or open an older "
            + "version, and media shows \"Media could not load.\" To show an image or video, upload it "
            + "with `ws.note.saveAsset({ data, mimeType, originalName? })` and embed the returned `url`. "
            + "Put text the user must read in a note or in chat. The user cannot open other files you "
            + "make, such as PDFs, from the app.";

    volatile RemoteHost remoteHost;

    /**
     * A remote agent's live connection: the proxy process answers {@code
     * initialize} and {@code session/new} itself and relays prompts,
     * cancels and updates over the machine's link. The instructions ride
     * the first prompt (no session meta on protocol 7).
     */
    private Live launchRemote(RemoteHost remote, Session s) {
        Path cwd = cwd(s.workspaceId);
        assembleSystemPrompt(s, cwd);
        Process p;
        try {
            p = remote.open(s);
        } catch (RuntimeException e) {
            throw new Failure(e.getMessage());
        }
        var l = new Live();
        l.process = p;
        // A remote run is replaced when the session's configuration changes (a quota failover).
        l.remoteSelection = s.provider;
        l.conn = new AcpConnection(p.getOutputStream(), p.getInputStream(), p.getErrorStream(),
                List.of());
        l.conn.logTo(AgentLogs.dir(s.id));
        l.conn.onNotification(n -> onNotification(s, l, n));
        l.root = cwd;
        l.session = s;
        l.conn.onRequest(r -> onRequest(l, r));
        try {
            initialize(l.conn);
            var created = AcpSession.newSession(l.conn, cwd.toString(), List.of(), null);
            l.acpSessionId = (String) created.get("sessionId");
            contextUsages.remove(s.id);
            if (!remote.instructionsInMeta(s.id)) {
                prependPending.add(s.id);
            }
        } catch (AcpConnection.Failure f) {
            p.destroy();
            throw new Failure(f.getMessage());
        } catch (RuntimeException | Error e) {
            p.destroy();
            throw e;
        }
        live.put(s.id, l);
        return l;
    }

    /**
     * A real provider's child ({@code ensure_started} for a local agent): the
     * launch from {@link ProviderLaunch}, the system prompt by the provider's
     * injection mechanism (rules file, env config, session meta, or the first
     * turn), {@code initialize}, {@code authenticate} where supported, {@code
     * session/new}, the bypass mode under the allow policy, and the stored
     * model ({@code session/set_model} or {@code session/set_config_option}).
     */
    @SuppressWarnings("unchecked")
    private Live launchProvider(Session s) {
        admitSpawn(s);
        Path cwd = cwd(s.workspaceId);
        String prompt = assembleSystemPrompt(s, cwd);
        Map<String, Object> cfg = ProviderService.provider(s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider);
        if (cfg == null) {
            throw new Failure("agent spawn: provider \"" + s.provider + "\" is no longer available; choose another model to continue");
        }
        String injection = (String) cfg.get("injectionMechanism");
        Path rulesPath = null;
        if (prompt != null && ("RulesFileFlag".equals(injection) || "EnvConfig".equals(injection))) {
            try {
                rulesPath = Files.createTempFile("intentd-rules-", ".md");
                Files.writeString(rulesPath, prompt);
            } catch (IOException e) {
                throw new Failure("write rules file failed: " + FileService.ioText(e));
            }
        }
        String policy = policyFor(s);
        ProfileEnv profile;
        try {
            profile = profileEnv.apply(s.provider);
        } catch (RpcException e) {
            deleteQuietly(rulesPath);
            throw new Failure(e.getMessage());
        }
        if (profile != null) {
            profile = profile.withApiKeyHome(PathUtils.homeDir());
        }
        // The unsloth spawn gate: the managed server for the session's model is running and ready
        // before the child spawns; its endpoint goes into OPENCODE_CONFIG_CONTENT.
        Endpoint unslothEndpoint = null;
        String spawnedModel = ProviderLaunch.bareModel(s.model);
        if ("unsloth".equals(cfg.get("id"))) {
            if (spawnedModel == null) {
                deleteQuietly(rulesPath);
                throw new Failure("invalid params: unsloth provider requires a model (pick one from the unsloth catalog)");
            }
            Map<String, Integer> attached = unslothAgentsByModel(s.id);
            String cliOverride = setting.apply("providers.paths") instanceof Map<?, ?> pm && pm.get("unsloth") instanceof String o && !SkillService.rustTrim(o).isEmpty()
                    ? o
                    : null;
            try {
                unslothEndpoint = unsloth.ensureEndpoint(spawnedModel, cliOverride, attached,
                        (level, message) -> publishStatus(s, "launch", message, level.wire, null));
            } catch (StartError e) {
                deleteQuietly(rulesPath);
                throw new Failure(e.display());
            }
        }
        AgentMcp mcp = startMcp(s, cfg, Boolean.TRUE.equals(cfg.get("supportsMcpConfig")), Boolean.TRUE.equals(cfg.get("supportsSessionMcpServers")));
        Launch launch;
        try {
            Path rulesForLaunch = rulesPath;
            ProfileEnv profileForLaunch = profile;
            launch = ScopedValue.where(ProviderArgs.UNSLOTH_ENDPOINT, unslothEndpoint).call(
                    () -> ProviderLaunch.build(
                            s.provider,
                            s.model,
                            s.reasoningEffort,
                            cwd,
                            policy,
                            setting,
                            rulesForLaunch == null ? null : rulesForLaunch.toString(),
                            mcp.configFile() == null ? null : mcp.configFile().toString(),
                            mcp.envConfig(),
                            profileForLaunch));
        } catch (ProviderLaunch.Failure f) {
            deleteQuietly(rulesPath);
            mcp.close();
            throw new Failure(f.getMessage());
        }
        var argv = new ArrayList<String>();
        if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
            argv.add("/usr/bin/setsid");
        }
        argv.addAll(launch.argv);
        var pb = new ProcessBuilder(Workloads.wrap(Kind.AGENT, argv)).directory(launch.processCwd.toFile());
        pb.environment().clear();
        pb.environment().putAll(launch.env);
        pb.environment().remove("XPC_FLAGS");
        injectGitCredential(pb.environment(), cwd);
        Held tmp = AgentTmp.hold(s.id);
        AgentTmp.apply(pb.environment(), tmp);
        Process p;
        try {
            p = pb.start();
        } catch (IOException e) {
            if (tmp != null) {
                tmp.close();
            }
            launch.release();
            deleteQuietly(rulesPath);
            mcp.close();
            throw new Failure("spawn provider failed: failed to spawn provider: " + launch.argv.getFirst() + ": " + FileService.ioText(e));
        }
        var patterns = new ArrayList<String>();
        if (cfg.get("authErrorPatterns") instanceof List<?> pats) {
            for (Object o : pats) {
                patterns.add(String.valueOf(o));
            }
        }
        var l = new Live();
        l.process = p;
        l.model = spawnedModel;
        l.conn = new AcpConnection(p.getOutputStream(), p.getInputStream(), p.getErrorStream(),
                patterns);
        l.conn.logTo(AgentLogs.dir(s.id));
        l.conn.onNotification(n -> onNotification(s, l, n));
        l.root = cwd;
        l.session = s;
        Path rules = rulesPath;
        l.bridge = mcp.bridge();
        // The child read the profile's saved settings now; tracked until it is torn down. A
        // Default configuration without saved overrides is tracked too (fingerprint "").
        Runnable activationLease;
        try {
            activationLease = profile != null ? profileProcess.register(s.workspaceId, s.id, profile.providerRef(), profile.fingerprint()) : profileProcess.register(s.workspaceId, s.id, s.provider, "");
        } catch (RuntimeException e) {
            activationLease = null;
        }
        Runnable lease = activationLease;
        l.cleanup = () -> {
            launch.release();
            deleteQuietly(rules);
            mcp.close();
            if (tmp != null) {
                tmp.close();
            }
            if (lease != null) {
                lease.run();
            }
        };
        l.conn.onRequest(r -> onRequest(l, r));
        beginWorkers(s, l);
        try {
            boolean requestsWorkers = Boolean.TRUE.equals(cfg.get("requestsAgentWorkers"));
            Map<String, Object> init;
            try {
                init = initialize(l.conn, requestsWorkers);
                negotiateWorkers(s, l, init, requestsWorkers);
                installSteerRoute(s, l, init);
                if (Boolean.TRUE.equals(cfg.get("supportsAuthenticate"))) {
                    var auth = new LinkedHashMap<String, Object>();
                    auth.put("methodId", "none");
                    l.conn.request("authenticate", auth);
                }
            } catch (AcpConnection.Failure f) {
                // intentd's handshake error wrap (and a spawn-retry signal).
                var wrapped = new AcpConnection.Failure(f.kind, "handshake failed: " + f.getMessage(), f.rpcCode);
                wrapped.rpcMessage = f.rpcMessage;
                throw wrapped;
            }
            // resume_acp_session: an existing provider session is reopened; else session/new.
            String storedSession = storedAcpSession(s.id);
            var reopened = reopenStored(l, s, init, cwd, mcp.sessionServers());
            Map<String, Object> created;
            if (reopened != null) {
                created = reopened;
            } else {
                if (storedSession != null) {
                    // The resume-impossible fallback: the next prompt replays the conversation.
                    recreated.add(s.id);
                }
                boolean orchestrator = s.metadata instanceof Map<?, ?> md && Boolean.TRUE.equals(md.get("specialistIsOrchestrator"));
                var meta = ProviderLaunch.sessionMeta(launch.providerId, prompt, s.name, orchestrator);
                created = AcpSession.newSession(l.conn, cwd.toString(), mcp.sessionServers(), meta);
                l.acpSessionId = (String) created.get("sessionId");
                contextUsages.remove(s.id);
            }
            if ("allow".equals(policy) && !"codex".equals(launch.providerId)) {
                String mode = ProviderLaunch.preferredBypassMode(cfg, created.get("modes"));
                if (mode != null) {
                    var req = new LinkedHashMap<String, Object>();
                    req.put("sessionId", l.acpSessionId);
                    req.put("modeId", mode);
                    try {
                        l.conn.request("session/set_mode", req);
                    } catch (AcpConnection.Failure f) {
                        LOG.warning("session/set_mode failed on advertised mode; falling back to local AllowAll auto-approve");
                    }
                }
            }
            applySessionModel(l, cfg, launch.providerId, s.model);
            if (reopened == null && "FirstTurnPrepend".equals(injection)) {
                prependPending.add(s.id);
            }
        } catch (AcpConnection.Failure f) {
            McpService.reapProcess(p);
            l.cleanup.run();
            publishWorkers(workers.release(s.id));
            throw new Failure(f.getMessage());
        } catch (RuntimeException | Error e) {
            McpService.reapProcess(p);
            l.cleanup.run();
            publishWorkers(workers.release(s.id));
            throw e;
        }
        store.tx(db -> store.exec(db, "UPDATE agent_session SET acp_session_id = ? WHERE id = ?", l.acpSessionId, s.id));
        live.put(s.id, l);
        bindWorkers(s, l);
        return l;
    }

    /**
     * The agent's workspace MCP server: its bridge and how the provider
     * receives it.
     */
    record AgentMcp(McpBridge bridge, Path configFile, String envConfig,
                    List<Object> sessionServers) {
        void close() {
            bridge.close();
            deleteQuietly(configFile);
        }
    }

    /**
     * The executable that runs {@code mcp-bridge} (this daemon;
     * INTENTD_MCP_BRIDGE_EXE overrides).
     */
    /**
     * The session's effective agent features: its harness snapshot, else the
     * settings.
     */
    @SuppressWarnings("unchecked")
    Features sessionFeatures(Session s) {
        Map<String, Object> hf = s.harnessFeatures instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        return Features.of(k -> hf != null && hf.containsKey(k)
                ? hf.get(k)
                : setting.apply("agentFeatures." + k));
    }

    /**
     * Whether {@code harnessVersion} gets the harness 3.10 {@code
     * workspace_api} description.
     */
    static boolean v310Docs(String harnessVersion) {
        return List.of(
                "3.10",
                "3.12",
                "3.13",
                "3.14",
                "3.15",
                "3.16",
                "3.17",
                "3.18",
                "3.19",
                "3.20",
                "3.21",
                "3.22",
                "3.23",
                "3.24")
                .contains(harnessVersion);
    }

    /**
     * Harness 3.21+: {@code ws.help("note")} no longer says the spec title
     * cannot change (sessions stamped 3.20 and older keep the old text).
     */
    static boolean renamableSpecHelp(String harnessVersion) {
        return List.of("3.21", "3.22", "3.23", "3.24").contains(harnessVersion);
    }

    static String bridgeExe() {
        String env = System.getenv("INTENTD_MCP_BRIDGE_EXE");
        if (env != null && !env.isEmpty()) {
            return env;
        }
        String prop = System.getProperty("intentd.executable");
        if (prop != null && !prop.isEmpty()) {
            return prop;
        }
        return ProcessHandle.current()
                .info()
                .command()
                .orElse("intentd-java");
    }

    /**
     * {@code create_agent}'s MCP half: serve a {@link
     * dev.intentapp.intentd.mcp.WorkspaceMcpServer} on a loopback bridge and
     * render the server map for the provider: {@code --mcp-config} file,
     * opencode {@code mcp} block, or {@code session/new} servers.
     */
    @SuppressWarnings("unchecked")
    AgentMcp startMcp(Session s, Map<String, Object> cfg, boolean mcpConfigFile,
                      boolean sessionServers) {
        var features = sessionFeatures(s);
        boolean sub = s.parentAgentId != null || s.isBackground;
        boolean chief = SystemPrompt.CHIEF_WORKSPACE_ID.equals(s.workspaceId);
        boolean v310 = v310Docs(s.harnessVersion);
        var bindings = new AgentBindings(this, s).features(features);
        var server = new WorkspaceMcpServer(
                Version.DAEMON,
                chief,
                features,
                sub,
                List.of(),
                bindings.plainFolder(),
                Boolean.TRUE.equals(cfg.get("truncatesToolDescriptions")),
                v310,
                WorkspaceMcpServer.defaultTimeout(),
                () -> bindings)
                .renamableSpecHelp(renamableSpecHelp(s.harnessVersion));
        McpBridge bridge;
        try {
            bridge = McpBridge.serve(server::handle, McpBridge.effectiveDispatchTimeout(server.timeout()));
        } catch (IOException e) {
            throw new Failure("mcp bridge bind failed: " + FileService.ioText(e));
        }
        var servers = McpConfig.workspaceServers(bridgeExe(), bridge.connectAddr(), bridge.authToken());
        Path configFile = null;
        if (mcpConfigFile) {
            try {
                configFile = Files.createTempFile("intentd-mcp-", ".json", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                Files.writeString(configFile, SerdePretty.write(McpConfig.toAuggieConfig(servers)));
            } catch (IOException e) {
                bridge.close();
                throw new Failure("write mcp config failed: " + FileService.ioText(e));
            }
        }
        String envConfig = "EnvConfig".equals(cfg.get("injectionMechanism")) ? Json.write(McpConfig.toOpencodeConfig(servers)) : null;
        List<Object> session = sessionServers ? McpConfig.toAcpSession(servers) : new ArrayList<>();
        return new AgentMcp(bridge, configFile, envConfig, session);
    }

    static void deleteQuietly(Path p) {
        if (p != null) {
            try {
                Files.deleteIfExists(p);
            } catch (IOException ignored) {
                // best effort
            }
        }
    }

    /**
     * {@code apply_session_model}: {@code session/set_model} for set-model
     * providers, {@code session/set_config_option} (model) for config-option
     * providers (a required option fails the start).
     */
    private void applySessionModel(Live l, Map<String, Object> cfg, String providerId,
            String stored)
            throws AcpConnection.Failure {
        String target = ProviderLaunch.localModelTarget(providerId, stored);
        if (target == null) {
            return;
        }
        if (Boolean.TRUE.equals(cfg.get("supportsSetModel"))) {
            var req = new LinkedHashMap<String, Object>();
            req.put("sessionId", l.acpSessionId);
            req.put("modelId", target);
            try {
                l.conn.request("session/set_model", req, AcpSession.setupTimeout());
            } catch (AcpConnection.Failure f) {
                LOG.warning("session/set_model failed; provider keeps its default model");
            }
        }
        if (Boolean.TRUE.equals(cfg.get("supportsConfigOptionModel"))) {
            String value = Boolean.TRUE.equals(cfg.get("configOptionModelStripsEffort")) ? ProviderLaunch.splitCodexModelEffort(target)[0] : target;
            if (value.isEmpty()) {
                return;
            }
            var req = new LinkedHashMap<String, Object>();
            req.put("sessionId", l.acpSessionId);
            req.put("configId", "model");
            req.put("value", value);
            try {
                l.conn.request("session/set_config_option", req, AcpSession.setupTimeout());
            } catch (AcpConnection.Failure f) {
                if (Boolean.TRUE.equals(cfg.get("configOptionModelRequired"))) {
                    if (f.rpcCode != null && f.rpcCode == -32602) {
                        throw new AcpConnection.Failure("rpc", "invalid params: Could not apply "
                                + cfg.get("shortName")
                                + " model '"
                                + value
                                + "': "
                                + f.getMessage()
                                + ". Select a supported model and retry.",
                                f.rpcCode);
                    }
                    throw new AcpConnection.Failure("rpc", "session/set_config_option failed: " + f.getMessage(), f.rpcCode);
                }
                LOG.warning("session/set_config_option failed; provider keeps its default model");
            }
        }
    }

    static Map<String, Object> initialize(AcpConnection conn) throws AcpConnection.Failure {
        return initialize(conn, false);
    }

    /**
     * {@code initialize_with_offers}: with {@code agentWorkers}, the AIR
     * async-tasks extension is requested in {@code clientCapabilities._meta}.
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> initialize(AcpConnection conn, boolean agentWorkers) throws AcpConnection.Failure {
        var fs = new LinkedHashMap<String, Object>();
        fs.put("readTextFile", true);
        fs.put("writeTextFile", true);
        var session = new LinkedHashMap<String, Object>();
        session.put("notices", new LinkedHashMap<String, Object>());
        var caps = new LinkedHashMap<String, Object>();
        caps.put("fs", fs);
        caps.put("terminal", true);
        caps.put("session", session);
        if (agentWorkers) {
            var meta = new LinkedHashMap<String, Object>();
            AgentWorkers.requestAsyncTasks(meta);
            caps.put("_meta", meta);
        }
        var info = new LinkedHashMap<String, Object>();
        info.put("name", "Intent");
        info.put("version", Version.DAEMON);
        var params = new LinkedHashMap<String, Object>();
        params.put("protocolVersion", 1L);
        params.put("clientCapabilities", caps);
        params.put("clientInfo", info);
        Object res = conn.request("initialize", params, INITIALIZE_TIMEOUT);
        return res instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    /**
     * {@code session_reopen}: {@code session/load} when the agent advertises
     * {@code loadSession}, else {@code session/resume} when it advertises
     * {@code sessionCapabilities.resume}, else none.
     */
    static String reopenMethod(Map<String, Object> init) {
        if (!(init.get("agentCapabilities") instanceof Map<?, ?> caps)) {
            return null;
        }
        if (Boolean.TRUE.equals(caps.get("loadSession"))) {
            return "session/load";
        }
        if (caps.get("sessionCapabilities") instanceof Map<?, ?> sc && sc.get("resume") != null) {
            return "session/resume";
        }
        return null;
    }

    /**
     * {@code resume_acp_session}: reopen the agent's stored ACP session when
     * the adapter can; its replayed history is not published (the transcript
     * already has it). Null when there is nothing to reopen or the reopen
     * failed ("session reopen failed; recreating").
     */
    @SuppressWarnings("unchecked")
    /** The agent's stored ACP session id, or null. */
    private String storedAcpSession(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT acp_session_id FROM agent_session WHERE id = ?", agentId));
        return rows.isEmpty() || !(rows.getFirst().get("acp_session_id") instanceof String id) || id.isEmpty()
                ? null
                : id;
    }

    private Map<String, Object> reopenStored(Live l, Session s, Map<String, Object> init,
            Path cwd, List<Object> servers) {
        if (forceRecreate.remove(s.id)) {
            return null;
        }
        String method = reopenMethod(init);
        if (method == null) {
            return null;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT acp_session_id FROM agent_session WHERE id = ?", s.id));
        String stored = rows.isEmpty() ? null : (String) rows.getFirst().get("acp_session_id");
        if (stored == null || stored.isEmpty()) {
            return null;
        }
        l.replaying = true;
        try {
            String base = s.provider == null
                    ? ""
                    : s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
            var loadMeta = ProviderLaunch.sessionLoadMeta(base);
            var res = method.equals("session/load") ? AcpSession.loadSession(l.conn, stored, cwd.toString(), servers, loadMeta) : AcpSession.resumeSession(l.conn, stored, cwd.toString(), servers, loadMeta);
            l.acpSessionId = stored;
            return res;
        } catch (AcpConnection.Failure f) {
            LOG.warning("session reopen failed; recreating: " + f.getMessage());
            return null;
        } finally {
            l.replaying = false;
        }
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
        if (fileTracking != null) {
            fileTracking.recordAsync(l.session.workspaceId, l.session.id, l.session.id, rel,
                    existed ? "modify" : "create");
        }
        l.conn.respondResult(r.id(), new LinkedHashMap<String, Object>());
    }

    // ---- transcript -----------------------------------------------------------------------------

    /** The assistant message being built ({@code Transcript}). */
    static final class Transcript {
        /**
         * The current assistant row's id (a steer split moves the rest of the
         * turn to a new one).
         */
        volatile String messageId;

        final List<Map<String, Object>> blocks = new ArrayList<>();
        final StringBuilder text = new StringBuilder();
        boolean pendingThought;
        final Map<String, Integer> toolUse = new LinkedHashMap<>();
        final Map<String, Integer> toolResult = new LinkedHashMap<>();
        final Map<String, Integer> proposalIndex = new LinkedHashMap<>();
        final Map<String, String> toolContentText = new LinkedHashMap<>();
        final Set<String> openToolCalls = new TreeSet<>();
        final Set<String> identifiedToolCalls = new HashSet<>();
        final Set<String> terminalToolCalls = new HashSet<>();
        final Set<String> succeededToolCalls = new HashSet<>();
        final Map<String, long[]> editLines = new LinkedHashMap<>();

        /** §5.36 tally: total, failed, lines added, lines deleted. */
        final long[] toolTally = new long[4];

        /** The last provider-reported cost ({@code usage_update}, latest wins). */
        volatile Cost usageCost;

        /** The turn's start ({@code System.nanoTime}), for the run duration. */
        long startedNanos = System.nanoTime();

        /**
         * When this turn last sent {@code agent:stream:activity} ({@code
         * System.nanoTime}).
         */
        Long lastActivityEmit;

        /** The turn's start ({@code turnStartedAt}). */
        String startedAt;

        /** STAB-125: the last stream update ({@code lastStreamActivityAt}). */
        volatile String lastActivityAt;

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

        /**
         * Holds the start of each assistant text block until it is known not
         * to be a Codex {@code ::browser-complete{…}} directive
         * (intent#10267).
         */
        final LeadingDirectiveFilter leadingDirective = new LeadingDirectiveFilter();

        int pushChunk(String t, boolean thought) {
            pushVisible(t, thought);
            return blocks.size();
        }

        /**
         * {@code push_chunk}: assistant text first passes the leading-directive
         * filter; the text appended (to stream), or null while the block start
         * is held back.
         */
        String pushVisible(String t, boolean thought) {
            if (thought != pendingThought) {
                flushText();
                pendingThought = thought;
            }
            String visible = thought ? t : leadingDirective.push(t);
            if (visible != null) {
                text.append(visible);
            }
            return visible;
        }

        /**
         * {@code release_held_text}: text the filter still holds (a block
         * boundary or the turn end is next) moves into the pending buffer;
         * returned so the caller can stream it.
         */
        String releaseHeldText() {
            if (pendingThought || !leadingDirective.isHolding()) {
                return null;
            }
            String released = leadingDirective.finish();
            if (released != null) {
                text.append(released);
            }
            return released;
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
            releaseHeldText();
            leadingDirective.reset();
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

        /** {@code RecordedToolBlocks}: the block indices one tool update materialized. */
        record RecordedTool(int useIndex, Integer resultIndex, List<Integer> proposalIndices) {}

        /** {@code tool_status_for}. */
        String toolStatusFor(String toolCallId) {
            Integer i = toolUse.get(toolCallId);
            if (i == null || !(blocks.get(i).get("metadata") instanceof Map<?, ?> md) || !(md.get("status") instanceof String st)) {
                return null;
            }
            return List.of("completed", "error", "started").contains(st) ? st : null;
        }

        String toolNameFor(String toolCallId) {
            Integer i = toolUse.get(toolCallId);
            return i != null && blocks.get(i).get("name") instanceof String n
                    ? n
                    : null;
        }

        Object unidentifiedInputFor(ToolCall tc) {
            if (tc.nameAuthoritative() || identifiedToolCalls.contains(tc.toolCallId())) {
                return null;
            }
            if (tc.input() != null) {
                return tc.input();
            }
            Integer i = toolUse.get(tc.toolCallId());
            return i != null ? blocks.get(i).get("input") : null;
        }

        String contentTextFor(ToolCall tc) {
            if (tc.contentText() != null) {
                return tc.contentText().isEmpty() ? null : tc.contentText();
            }
            String prev = toolContentText.get(tc.toolCallId());
            return prev == null || prev.isEmpty()
                    ? null
                    : prev;
        }

        /**
         * {@code record_tool}: a first sight pushes a {@code tool_use} block (an
         * anonymous first sight is dropped, null); repeats merge the non-empty
         * fields; a terminal status with output appends or patches the
         * {@code tool_result}, and a completed proposal output lifts a
         * resource block.
         */
        @SuppressWarnings("unchecked")
        RecordedTool recordTool(ToolCall tc, List<Object> registered) {
            Integer useIndex = toolUse.get(tc.toolCallId());
            if (useIndex != null) {
                var block = blocks.get(useIndex);
                McpIdentity mcp = tc.mcp() != null
                        ? tc.mcp()
                        : (block.get("metadata") instanceof Map<?, ?> md ? McpIdentity.fromMap(md.get("mcp")) : null);
                String name = mcp != null
                        ? mcp.toolName()
                        : (!tc.title().isEmpty() && !tc.toolName()
                                                       .strip()
                                                       .isEmpty()
                                ? tc.toolName()
                                : null);
                if (name != null) {
                    block.put("name", name);
                }
                if (tc.input() != null) {
                    String title = tc.title();
                    if (title.isEmpty()) {
                        title = block.get("input") instanceof Map<?, ?> in && in.get("_acpTitle") instanceof String at
                                ? at
                                : "";
                    }
                    block.put("input", ToolBlocks.attachAcpTitle(tc.input(), title));
                    CatalogPage.swapRemove(block, "inputTruncated");
                    CatalogPage.swapRemove(block, "inputBytes");
                } else if (!tc.title().isEmpty()) {
                    if (!Boolean.TRUE.equals(block.get("inputTruncated")) && block.get("input") instanceof Map<?, ?> in) {
                        var copy = new LinkedHashMap<>((Map<String, Object>) in);
                        copy.put("_acpTitle", tc.title());
                        block.put("input", copy);
                    }
                }
                if (block.get("metadata") instanceof Map<?, ?> md) {
                    var copy = new LinkedHashMap<>((Map<String, Object>) md);
                    copy.put("status", tc.status());
                    if (tc.mcp() != null) {
                        copy.put("mcp", tc.mcp().toMap());
                    }
                    block.put("metadata", copy);
                }
            } else if (tc.toolName()
                         .strip()
                         .isEmpty()) {
                return null;
            } else {
                flushText();
                useIndex = blocks.size();
                blocks.add(
                        ToolBlocks.toolUseBlock(
                                blockId(useIndex),
                                tc.toolName(),
                                tc.title(),
                                tc.input(),
                                tc.toolCallId(),
                                tc.toolKind(),
                                tc.status(),
                                tc.mcp() != null ? tc.mcp().toMap() : null));
                toolUse.put(tc.toolCallId(), useIndex);
            }
            if (tc.nameAuthoritative()) {
                identifiedToolCalls.add(tc.toolCallId());
            }
            Integer resultIndex = null;
            var proposalIndices = new ArrayList<Integer>();
            boolean completed = tc.status().equals("completed") || tc.status().equals("error");
            if (completed) {
                openToolCalls.remove(tc.toolCallId());
                if (terminalToolCalls.add(tc.toolCallId())) {
                    toolTally[0]++;
                    if (tc.status().equals("error")) {
                        toolTally[1]++;
                    }
                    if (tc.status().equals("completed")) {
                        succeededToolCalls.add(tc.toolCallId());
                    }
                }
            } else {
                openToolCalls.add(tc.toolCallId());
            }
            if (tc.editLines() != null) {
                editLines.put(tc.toolCallId(), tc.editLines());
            }
            if (completed) {
                toolContentText.remove(tc.toolCallId());
            } else if (tc.contentText() != null) {
                if (tc.contentText().isEmpty()) {
                    toolContentText.remove(tc.toolCallId());
                } else {
                    toolContentText.put(tc.toolCallId(), tc.contentText());
                }
            }
            if ((completed || tc.editLines() != null) && succeededToolCalls.contains(tc.toolCallId())) {
                long added = 0;
                long deleted = 0;
                for (String id : succeededToolCalls) {
                    long[] l = editLines.get(id);
                    if (l != null) {
                        added += l[0];
                        deleted += l[1];
                    }
                }
                toolTally[2] = added;
                toolTally[3] = deleted;
            }
            if (completed) {
                if (tc.output() != null) {
                    boolean isError = tc.status().equals("error");
                    Integer ri = toolResult.get(tc.toolCallId());
                    if (ri != null) {
                        resultIndex = ri;
                        var block = blocks.get(ri);
                        block.put("output", tc.output());
                        block.put("is_error", isError);
                        CatalogPage.swapRemove(block, "outputTruncated");
                        CatalogPage.swapRemove(block, "outputBytes");
                    } else {
                        flushText();
                        int rindex = blocks.size();
                        var block = new LinkedHashMap<String, Object>();
                        block.put("type", "tool_result");
                        block.put("id", blockId(rindex));
                        block.put("tool_use_id", tc.toolCallId());
                        block.put("output", tc.output());
                        block.put("is_error", isError);
                        blocks.add(block);
                        toolResult.put(tc.toolCallId(), rindex);
                        resultIndex = rindex;
                    }
                }
                if (tc.status().equals("completed") || !registered.isEmpty()) {
                    List<Object> items;
                    if (registered.isEmpty()) {
                        Object lifted = tc.output() == null ? null : ToolBlocks.liftProposalResource(tc.output());
                        items = lifted == null ? List.of() : List.of(lifted);
                    } else {
                        items = registered;
                    }
                    for (int i = 0; i < items.size(); i++) {
                        Integer pi = i == 0 ? proposalIndex.get(tc.toolCallId()) : null;
                        if (pi != null) {
                            blocks.set(pi,
                                    ToolBlocks.proposalResourceBlock(blockId(pi), items.get(i)));
                            proposalIndices.add(pi);
                        } else {
                            flushText();
                            int pindex = blocks.size();
                            blocks.add(ToolBlocks.proposalResourceBlock(blockId(pindex), items.get(i)));
                            if (i == 0) {
                                proposalIndex.put(tc.toolCallId(), pindex);
                            }
                            proposalIndices.add(pindex);
                        }
                    }
                }
            }
            return new RecordedTool(useIndex, resultIndex, proposalIndices);
        }

        /**
         * {@code snapshot_blocks}: the blocks plus the pending buffer, without
         * consuming it.
         */
        List<Map<String, Object>> snapshotBlocks() {
            var out = new ArrayList<Map<String, Object>>(blocks);
            if (!text.isEmpty()) {
                var block = new LinkedHashMap<String, Object>();
                block.put("type", pendingThought ? "thinking" : "text");
                block.put("id", blockId(out.size()));
                block.put("text", text.toString());
                out.add(block);
            }
            return out;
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

    /**
     * {@code replay_to_messages}: the visible conversation a {@code session/load}
     * replay rebuilds, through the same {@link Transcript} a live turn uses
     * (block ids stripped). Each entry is {@code {role, blocks}}.
     */
    static List<Map<String, Object>> replayToMessages(List<Map<String, Object>> notes) {
        var out = new ArrayList<Map<String, Object>>();
        var userText = new StringBuilder();
        Transcript[] assistant = {null};
        Runnable flushUser = () -> {
            if (!userText.toString()
                         .strip()
                         .isEmpty()) {
                var block = new LinkedHashMap<String, Object>();
                block.put("type", "text");
                block.put("text", userText.toString());
                out.add(replayed("user", new ArrayList<>(List.of(block))));
            }
            userText.setLength(0);
        };
        Runnable flushAssistant = () -> {
            Transcript t = assistant[0];
            if (t != null) {
                assistant[0] = null;
                t.flushText();
                var blocks = new ArrayList<Map<String, Object>>();
                for (var b : t.blocks) {
                    var copy = new LinkedHashMap<>(b);
                    CatalogPage.swapRemove(copy, "id");
                    blocks.add(copy);
                }
                if (!blocks.isEmpty()) {
                    out.add(replayed("assistant", blocks));
                }
            }
        };
        for (var note : notes) {
            if (!"session/update".equals(note.get("method"))) {
                continue;
            }
            Object params = note.get("params");
            Object update = params instanceof Map<?, ?> pm ? pm.get("update") : null;
            if (update instanceof Map<?, ?> u && "user_message_chunk".equals(u.get("sessionUpdate"))) {
                flushAssistant.run();
                if (u.get("content") instanceof Map<?, ?> c && c.get("text") instanceof String text) {
                    userText.append(text);
                }
                continue;
            }
            Mapped mapped = AcpMapping.map("session/update", params);
            if (mapped == null) {
                continue;
            }
            switch (mapped) {
                case Chunk c -> {
                    flushUser.run();
                    if (assistant[0] == null) {
                        assistant[0] = new Transcript("");
                    }
                    if (c.text() != null) {
                        assistant[0].pushChunk(c.text(), c.thought());
                    } else {
                        assistant[0].pushBlock(c.content());
                    }
                }
                case ToolCall call -> {
                    flushUser.run();
                    if (call.output() == null
                            && update instanceof Map<?, ?> u
                            && u.get("content") instanceof List<?> l
                            && !l.isEmpty()) {
                        call = new ToolCall(
                                call.toolCallId(),
                                call.toolName(),
                                call.nameAuthoritative(),
                                call.mcp(),
                                call.title(),
                                call.toolKind(),
                                call.input(),
                                l,
                                call.status(),
                                call.keepsStatus(),
                                call.editLines());
                    }
                    if (assistant[0] == null) {
                        assistant[0] = new Transcript("");
                    }
                    assistant[0].recordTool(call, List.of());
                }
                default -> {}
            }
        }
        flushUser.run();
        flushAssistant.run();
        return out;
    }

    private static Map<String, Object> replayed(String role, Object blocks) {
        var m = new LinkedHashMap<String, Object>();
        m.put("role", role);
        m.put("blocks", blocks);
        return m;
    }

    /** {@code ACTIVITY_THROTTLE}: at most one activity frame per second per turn. */
    static final Duration ACTIVITY_THROTTLE = Duration.ofSeconds(1);

    private void onNotification(Session s, Live l, Map<String, Object> note) {
        if ("session/update".equals(note.get("method")) && note.get("params") instanceof Map<?, ?> params) {
            switch (AgentWorkers.route(params)) {
                case WORKER -> {
                    var frame = new Frame(
                            params.get("sessionId") instanceof String sid ? sid : null,
                            params.get("update") instanceof Map<?, ?> u ? u : Map.of(),
                            AgentWorkers.nowMs());
                    publishWorkers(workers.ingest(s.id, l.workerGeneration, frame));
                    return;
                }
                case MARKER -> {
                    return;
                }
                case FORWARD -> {}
            }
        }
        if (l.replaying) {
            // drain_replay_notifications: a reopen's history replay is not a live turn.
            return;
        }
        l.activity.touch();
        Transcript t = l.transcript;
        if (t == null) {
            harnessWake(s, l, note);
            return;
        }
        synchronized (t) {
            if (!t.aborted) {
                route(s, t, note);
            }
        }
    }

    /**
     * {@code HARNESS_WAKE_SETTLE}: an implicit turn finalizes after this much
     * quiet.
     */
    static final long HARNESS_WAKE_SETTLE_MS = 2000;

    /**
     * Implicit agent-initiated turns (monorepo#855): an out-of-turn {@code
     * session/update} that materializes content (a chunk, or a tool call with a
     * name) while no turn owns the agent opens a harness-wake turn: {@code
     * agent:stream:start} ({@code reason: "harness-wake"}), the burst streams
     * like a prompt turn, and quiescence ({@link #HARNESS_WAKE_SETTLE_MS}, or
     * the open-tool budget while a tool call is open) or a queued send
     * finalizes it: the assistant row, {@code agent:stream:end}, {@code
     * agent:idle} ({@code reason: "harness_wake_complete"}). An empty response
     * (whitespace only) is recovered (monorepo#3262): a delegated in-task
     * agent gets the empty-wake nudge queued, others a blocker. Port
     * difference: a wake racing a starting prompt turn is dropped (intentd
     * streams it with a zero settle window).
     */
    private void harnessWake(Session s, Live l, Map<String, Object> note) {
        if (shuttingDown || live.get(s.id) != l || l.settling) {
            return;
        }
        var mapped = AcpMapping.map((String) note.get("method"), note.get("params"));
        boolean opens = mapped instanceof Chunk
                || (mapped instanceof ToolCall tc && tc.toolName() != null && !tc.toolName().isBlank());
        if (!opens) {
            return;
        }
        Session fresh = loadSession.apply(s.id);
        if (fresh == null || fresh.retiredAt != null) {
            return;
        }
        if (!tryBegin(s.id)) {
            return;
        }
        var t = new Transcript(EventBus.uuidV7());
        String started = Ids.now();
        t.startedAt = started;
        t.lastActivityAt = started;
        synchronized (t) {
            l.transcript = t;
            var start = new LinkedHashMap<String, Object>();
            start.put("agentId", s.id);
            start.put("messageId", t.messageId);
            start.put("reason", "harness-wake");
            events.publishAgent("agent:stream:start", s.workspaceId, s.id, start);
            route(fresh, t, note);
        }
        Thread.ofVirtual()
                .name("harness-wake-" + s.id)
                .start(() -> finishHarnessWake(fresh, l, t));
    }

    private void finishHarnessWake(Session s, Live l, Transcript t) {
        try {
            while (true) {
                Thread.sleep(50);
                if (l.transcript != t || t.aborted) {
                    return; // agent.stop / an interrupt took the turn over
                }
                if (queue.hasReadyToSend(s.id)) {
                    break;
                }
                long quiet = l.activity.idleMs();
                if (quiet >= (t.openToolCalls.isEmpty() ? HARNESS_WAKE_SETTLE_MS : openToolCallTerminalMs())) {
                    break;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        List<Map<String, Object>> blocks;
        var trailing = new ArrayList<Map<String, Object>>();
        synchronized (t) {
            if (l.transcript != t || t.aborted) {
                return;
            }
            l.transcript = null;
            publishHeldText(s, t);
            t.flushText();
            // §7.1 turn-end attachment drain on harness-wake turns (#4230).
            if (pending != null) {
                for (var a : pending.attachments.finishTurn(s.id)) {
                    trailing.add(t.blocks.get(t.pushBlock(a.resourceItem())));
                }
            }
            blocks = new ArrayList<>(t.blocks);
        }
        var end = new LinkedHashMap<String, Object>();
        end.put("agentId", s.id);
        if (!blocks.isEmpty()) {
            String ended = Ids.now();
            var meta = new LinkedHashMap<String, Object>();
            meta.put("turnStartedAt", t.startedAt);
            meta.put("turnEndedAt", ended);
            try {
                var message = appendMessage(s.id, t.messageId, "assistant", blocks, meta, ended);
                publishMessageEvents(s.workspaceId, s.id, message, null);
                end.put("messageId", t.messageId);
                if (!trailing.isEmpty()) {
                    end.put("trailingBlocks", trailing);
                }
                if (pending != null) {
                    pending.afterTurnPersisted(s.workspaceId, s.id, t.messageId, blocks);
                }
            } catch (RuntimeException e) {
                LOG.warning("harness-wake turn persist failed: " + s.id + ": " + e.getMessage());
            }
        }
        events.publishAgent("agent:stream:end", s.workspaceId, s.id, end);
        boolean empty = blocks.stream().allMatch(b ->
                ("text".equals(b.get("type")) || "thinking".equals(b.get("type")))
                        && (!(b.get("text") instanceof String tx) || tx.isBlank()));
        if (empty) {
            recoverEmptyHarnessWake(s);
        }
        busy.remove(s.id);
        if (!queue.hasReadyToSend(s.id)) {
            var svc = service;
            if (svc != null) {
                svc.flushDeferredAttention(s.id);
            }
            var idle = new LinkedHashMap<String, Object>();
            idle.put("agentId", s.id);
            idle.put("reason", "harness_wake_complete");
            idle.put("status", "idle");
            if (empty) {
                idle.put("emptyWakeResponse", true);
            }
            stampSessionSummary(s.id, idle);
            idle.put("isWaitingForOtherAgents", watches != null && !watches.waitingForParent(s.id).isEmpty());
            if (hooks != null) {
                var waitingOnHooks = hooks.waitingOnHooks(s.id);
                if (!waitingOnHooks.isEmpty()) {
                    idle.put("waitingOnHooks", waitingOnHooks);
                }
            }
            // A monitor-wake turn has no worker to inject a reminder: it only stamps.
            takeBackgroundJobReminderTurn(s.id);
            annotateUnwatchedBackgroundJobs(s.id, idle);
            stampIdleWaits(s.id, s.workspaceId, idle);
            events.publishAgent("agent:idle", s.workspaceId, s.id, idle);
        } else {
            drain(s);
        }
    }

    /**
     * {@code recover_empty_harness_wake}: skipped with a queued send or a
     * pending attention request; a delegated in-task agent gets the empty-wake
     * nudge queued (shared streak with the truncation redrive, 3 in a row);
     * otherwise a blocker is raised.
     */
    private void recoverEmptyHarnessWake(Session s) {
        if (queue.hasReadyToSend(s.id)) {
            return;
        }
        Session fresh = loadSession.apply(s.id);
        if (fresh != null && fresh.attentionRequestKind != null) {
            return;
        }
        var svc = service;
        if (svc == null) {
            return;
        }
        if (svc.truncationRedriveEligible(s.id)) {
            int streak = truncationStreak.merge(s.id, 1, Integer::sum);
            if (streak <= MAX_CONSECUTIVE_TRUNCATION_REDRIVES) {
                LOG.warning("empty harness-wake response on a delegated in-task agent — enqueueing recovery nudge: " + s.id);
                var md = new LinkedHashMap<String, Object>();
                md.put("type", "empty_wake_redrive");
                queue.nextSubmissionOrder();
                queue.enqueue(
                        s.id,
                        "user-msg-" + UUID.randomUUID(),
                        Harness.latest().emptyWakeRedriveNudge(),
                        null,
                        null,
                        md,
                        false,
                        false);
                queue.persistAndPublish(s.id, s.workspaceId);
                return;
            }
        }
        try {
            CallerAgent.runAs(
                    s.id,
                    () -> svc.requestAttention(s.workspaceId, "blocker",
                            Harness.latest().emptyWakeAttentionReason(), s.id));
        } catch (RuntimeException e) {
            LOG.warning("empty harness-wake recovery: attention request failed: " + e.getMessage());
        }
    }

    /**
     * One streamed chunk: the internal {@code chat:stream:delta} (§7.1) and
     * the throttled external {@code agent:stream:activity} (§7).
     */
    private void publishChunk(Session s, Transcript t, Object content,
            String text, int index, String blockType) {
        var delta = new LinkedHashMap<String, Object>();
        delta.put("agentId", s.id);
        delta.put("content", content);
        delta.put("messageId", t.messageId);
        delta.put("blockIndex", (long) index);
        delta.put("blockId", t.blockId(index));
        delta.put("blockType", blockType);
        if (text != null) {
            delta.put("textOffset", (long) (t.text.toString().getBytes(StandardCharsets.UTF_8).length - text.getBytes(StandardCharsets.UTF_8).length));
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

    /**
     * {@code publish_held_text}: streams the text block start the
     * leading-directive filter held back before a block boundary or the
     * turn end persists it.
     */
    void publishHeldText(Session s, Transcript t) {
        String released = t.releaseHeldText();
        if (released != null) {
            publishChunk(s, t, released, released, t.blocks.size(),
                    "text");
        }
    }

    private void route(Session s, Transcript t, Map<String, Object> note) {
        var mapped = AcpMapping.map((String) note.get("method"), note.get("params"));
        if (mapped instanceof Chunk || mapped instanceof ToolCall) {
            t.lastActivityAt = Ids.now();
        }
        switch (mapped) {
            case null -> {
                // unmapped (plan, modes, …)
            }
            case Chunk c -> {
                int index;
                String blockType;
                Object content = c.content();
                String visible = null;
                if (c.text() != null) {
                    if (c.thought()) {
                        publishHeldText(s, t);
                    }
                    visible = t.pushVisible(c.text(), c.thought());
                    if (visible == null) {
                        // Held back: the block start may be a Codex control directive (intent#10267);
                        // it streams once decided.
                        return;
                    }
                    if (!visible.equals(c.text())) {
                        content = visible;
                    }
                    index = t.blocks.size();
                    blockType = c.thought() ? "thinking" : "text";
                } else {
                    publishHeldText(s, t);
                    blockType = c.content() instanceof Map<?, ?> m && m.get("type") instanceof String ty
                            ? ty
                            : "unknown";
                    index = t.pushBlock(c.content());
                }
                publishChunk(s, t, content, visible, index, blockType);
            }
            case ToolCall tc -> {
                publishHeldText(s, t);
                recordTool(s, t, tc);
            }
            case Usage u -> {
                // Context-window occupancy (intent#3797): latest wins, in memory only.
                recordContextUsage(s.id, u.used(), u.size());
                // §5.23: cumulative per ACP session, so the latest cost report wins.
                if (u.costAmount() != null && u.costCurrency() != null) {
                    t.usageCost = new Cost(u.costAmount(), u.costCurrency());
                }
            }
            case AvailableCommands ac -> recordCompactable(s.workspaceId, s.id, ac.compactable());
            case Notice n -> {
                // diagnostics only
            }
        }
    }

    private void recordTool(Session s, Transcript t, ToolCall tc) {
        if (tc.keepsStatus()) {
            String recorded = t.toolStatusFor(tc.toolCallId());
            if (recorded != null) {
                tc = new ToolCall(
                        tc.toolCallId(),
                        tc.toolName(),
                        tc.nameAuthoritative(),
                        tc.mcp(),
                        tc.title(),
                        tc.toolKind(),
                        tc.input(),
                        tc.output(),
                        recorded,
                        tc.keepsStatus(),
                        tc.editLines());
            }
        }
        boolean known = t.toolUse.containsKey(tc.toolCallId());
        List<Object> registered = List.of();
        if ((tc.status().equals("completed") || tc.status().equals("error"))
                && (known || !tc.toolName()
                                .strip()
                                .isEmpty())) {
            String claimName = t.toolNameFor(tc.toolCallId());
            if (claimName == null) {
                claimName = tc.toolName();
            }
            registered = pending.attachments.claimAtToolResultWithContent(s.id, tc.output(), t.contentTextFor(tc), claimName, t.unidentifiedInputFor(tc))
                                .stream()
                                .<Object>map(Attachment::resourceItem)
                                .toList();
        }
        var recorded = t.recordTool(tc, registered);
        if (recorded == null) {
            return;
        }
        int use = recorded.useIndex();
        String toolName = tc.toolName();
        String title = tc.title();
        String toolKind = tc.toolKind();
        Object input = tc.input();
        Object mcp = tc.mcp() != null ? tc.mcp().toMap() : null;
        if (known) {
            var block = t.blocks.get(use);
            if (block.get("name") instanceof String n) {
                toolName = n;
            }
            if (block.get("input") instanceof Map<?, ?> in && in.get("_acpTitle") instanceof String at) {
                title = at;
            }
            if (block.get("metadata") instanceof Map<?, ?> md) {
                if (md.get("toolKind") instanceof String k) {
                    toolKind = k;
                }
                mcp = md.get("mcp");
            }
            input = block.get("input");
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("toolName", toolName);
        data.put("title", title);
        data.put("toolKind", toolKind);
        data.put("toolCallId", tc.toolCallId());
        data.put("input", input);
        data.put("status", tc.status());
        data.put("messageId", t.messageId);
        data.put("blockIndex", (long) use);
        data.put("blockId", t.blockId(use));
        if (mcp != null) {
            data.put("mcp", mcp);
        }
        if (tc.output() != null) {
            data.put("output", tc.output());
        }
        if (recorded.resultIndex() != null) {
            data.put("resultBlockIndex", (long) (int) recorded.resultIndex());
            data.put("resultBlockId", t.blockId(recorded.resultIndex()));
        }
        if (!recorded.proposalIndices().isEmpty()) {
            data.put("proposalBlockIds",
                    recorded.proposalIndices()
                            .stream()
                            .map(t::blockId)
                            .toList());
        }
        events.publishAgent("agent:tool:call", s.workspaceId, s.id, data);
    }

    // ---- messages -------------------------------------------------------------------------------

    /**
     * Appends a message row and refreshes the session's preview columns; the
     * stored row id.
     */
    Map<String, Object> appendMessage(String agentId, String id, String role,
            Object content, Map<String, Object> metadata, String createdAt) {
        List<Row> payloads = List.of();
        String json;
        if (content instanceof List<?> list && MessagePayloads.needsExtraction(list)) {
            @SuppressWarnings("unchecked")
            var stored = (List<Object>) Json.parse(Json.write(content));
            payloads = MessagePayloads.extract(stored);
            json = Json.write(stored);
        } else {
            json = Json.write(content);
        }
        var rows = payloads;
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
            for (var r : rows) {
                store.exec(
                        db,
                        "INSERT INTO agent_message_payload (message_id, agent_id, block_ordinal, kind, encoding, body) VALUES (?,?,?,?,?,?) " + "ON CONFLICT(message_id, block_ordinal, kind) DO UPDATE SET encoding = excluded.encoding, body = excluded.body",
                        id,
                        agentId,
                        r.blockOrdinal(),
                        r.kind(),
                        r.encoding(),
                        r.body());
            }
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
        publishMessageEventsOnly(workspaceId, agentId, message, turnId);
        // Answer intake (§5.5): a question_answers row naming the marked message clears the marker.
        if (pending != null && "user".equals(message.get("role")) && message.get("metadata") != null) {
            pending.resolveForAnswer(workspaceId, agentId, message.get("metadata"));
        }
    }

    private void publishMessageEventsOnly(String workspaceId, String agentId, Map<String, Object> message,
            String turnId) {
        if (Conversation.isQualifiedMonitor(message.get("content"), message.get("metadata"))) {
            return;
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("agentId", agentId);
        payload.put("messageId", message.get("id"));
        payload.put("role", message.get("role"));
        if (message.get("metadata") instanceof Map<?, ?> md && md.get("userAppMessageId") instanceof String app && !SkillService.rustTrim(app).isEmpty()) {
            payload.put("appMessageId", SkillService.rustTrim(app));
        }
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
    void setStatus(Session s, String status, boolean active,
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
    /** The discussion service (discussion turns report their activity). */
    volatile Discussions discussions;

    /** The turn each agent is running ({@code track_discussion_turn}). */
    private final Map<String, String> currentTurns = new ConcurrentHashMap<>();

    String currentTurnId(String agentId) {
        return currentTurns.get(agentId);
    }

    private void runTurn(Session s, String text, String turnId) {
        String outcome = "failed";
        var d = discussions;
        boolean discussion = d != null && turnId != null && turnId.startsWith("discussion:");
        if (discussion) {
            if (!d.invocationAllowed(turnId, s.id)) {
                // A stopped or superseded invocation: the turn does not run.
                busy.remove(s.id);
                queue.persist(s.id);
                drain(s);
                return;
            }
            d.setActivity(turnId, "working", null);
        }
        if (turnId != null) {
            currentTurns.put(s.id, turnId);
        }
        failoverChains.put(s.id, new ArrayList<>());
        failoverReplays.remove(s.id);
        silentRedrives.remove(s.id);
        idleTimeoutStreak.remove(s.id);
        try {
            // Timed return to the home provider at the start of every new turn (never on a redrive).
            try {
                providerReturn.begin(s.id);
                Session fresh = loadSession.apply(s.id);
                if (fresh != null) {
                    s = fresh;
                }
            } catch (RuntimeException e) {
                LOG.warning("provider return check failed: " + e.getMessage());
            }
            outcome = turnBody(s, text, turnId);
            // A quota failover swallowed the failed attempt: the same message runs again on the
            // backup (bounded: every reference tried is never picked again for this turn).
            while (outcome.equals("failover")
                    || outcome.equals("redrive")
                    || outcome.equals("idle-warn")
                    || outcome.equals("trunc-redrive")
                    || outcome.equals("spurious-redrive")) {
                Session next = loadSession.apply(s.id);
                if (next == null) {
                    outcome = "failed";
                    break;
                }
                s = next;
                if (outcome.equals("idle-warn") || outcome.equals("trunc-redrive")) {
                    // The warning is a new user turn with its own id.
                    String[] warning = idleWarnings.remove(s.id);
                    text = warning[0];
                    if (turnId != null) {
                        currentTurns.remove(s.id, turnId);
                    }
                    turnId = warning[1];
                    currentTurns.put(s.id, turnId);
                    failoverChains.put(s.id, new ArrayList<>());
                    failoverReplays.remove(s.id);
                    silentRedrives.remove(s.id);
                }
                outcome = turnBody(s, text, turnId);
            }
        } finally {
            failoverChains.remove(s.id);
            failoverReplays.remove(s.id);
            silentRedrives.remove(s.id);
            if (turnId != null) {
                currentTurns.remove(s.id, turnId);
            }
            if (discussion) {
                String stop = lastStopReason.remove(s.id);
                switch (outcome) {
                    case "done" -> d.setActivity(turnId, "cancelled".equals(stop) ? "stopped" : "completed", null);
                    case "failed" -> d.setActivity(turnId, "failed", lastFailure.getOrDefault(s.id, "Turn failed."));
                    default -> d.setActivity(turnId, "stopped", null);
                }
            }
            if (outcome.equals("done")) {
                clearFailureStreak(s.id);
                var svc = service;
                if (svc != null) {
                    svc.clearDaemonStallBlocker(s.workspaceId, s.id);
                }
                setStatus(s, "idle", false, false);
                busy.remove(s.id);
                if (service != null) {
                    service.flushDeferredAttention(s.id);
                }
                queue.persist(s.id);
                drain(s);
            } else if (outcome.equals("failed")) {
                // publish_error_status_and_requeue: the failed message goes back to the queue front
                // (its user row is already stored) so agent.retry redrives it. A discussion turn settles.
                if (!discussion) {
                    var m = new QueuedMessage();
                    m.id = "user-msg-" + UUID.randomUUID();
                    m.turnId = turnId != null && !turnId.isEmpty()
                            ? turnId
                            : m.id;
                    m.content = text;
                    m.queuedAt = Ids.now();
                    m.persisted = true;
                    m.requeuedAfterFailure = true;
                    m.userOrigin = true;
                    queue.requeueFront(s.id, m);
                    queue.persistAndPublish(s.id, s.workspaceId);
                }
                busy.remove(s.id);
                if (service != null) {
                    service.flushDeferredAttention(s.id);
                }
            }
        }
    }

    /**
     * {@code try_quota_failover} at a failed step: true when the agent moved
     * onto a backup (the attempt is swallowed and redriven).
     */
    private boolean failover(Session s, String error) {
        List<String> tried = failoverChains.get(s.id);
        // A remote failover that could not move the agent is never failed over again.
        if (tried == null || !QuotaErrors.messageIsQuotaExceeded(error) || failoverRefusals.containsKey(s.id)) {
            return false;
        }
        try {
            if (quotaFailover.trySwitch(s, tried, error) == null) {
                return false;
            }
            if (attemptDidWork(s.id)) {
                failoverReplays.add(s.id);
            }
            return true;
        } catch (RemoteFailoverRefused e) {
            failoverRefusals.put(s.id, e.getMessage());
            return false;
        } catch (RuntimeException e) {
            LOG.warning("quota failover failed: " + e.getMessage());
            return false;
        }
    }

    private String turnBody(Session s, String text, String turnId) {
        // A failover redrive sends the same message with the same attachments and hints.
        var hintsBefore = pendingTurnOptions.get(s.id);
        Instant attemptStarted = Instant.now();
        long turnStartNanos = System.nanoTime();
        var attachedBefore = pendingAttachments.get(s.id);
        Live l = null;
        for (int attempt = 1; l == null; attempt++) {
            try {
                l = ensureLive(s);
            } catch (Failure f) {
                String msg = f.getMessage();
                List<String> tried = failoverChains.get(s.id);
                // A quota-rejected setup with a backup left fails over at once (a spent quota stays spent).
                boolean willRetry = retryableSpawn(msg) && attempt < MAX_SPAWN_ATTEMPTS && !(QuotaErrors.messageIsQuotaExceeded(msg) && tried != null && quotaFailover.hasCandidate(s, tried));
                LOG.warning("agent spawn attempt "
                        + attempt
                        + "/"
                        + MAX_SPAWN_ATTEMPTS
                        + " failed: "
                        + s.id
                        + ": "
                        + msg);
                if (!willRetry) {
                    if (failover(s, msg)) {
                        return "failover";
                    }
                    failed(s, msg, turnId);
                    return "failed";
                }
                String kind = msg.contains("timed out")
                        ? "timed out"
                        : msg.contains("agent stdout closed") ? "stdout closed" : "failed";
                var status = new LinkedHashMap<String, Object>();
                status.put("agentId", s.id);
                status.put("workspaceId", s.workspaceId);
                status.put("phase", "spawn-retry");
                status.put("message", "Agent spawn "
                        + kind
                        + " — retrying (attempt "
                        + (attempt + 1)
                        + "/"
                        + MAX_SPAWN_ATTEMPTS
                        + ")\u2026");
                status.put("level", "warning");
                status.put("timestamp", System.currentTimeMillis());
                events.publishAgent("agent:stream:status", s.workspaceId, s.id, status);
                try {
                    Thread.sleep(spawnBackoffMs(attempt));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failed(s, msg, turnId);
                    return "failed";
                }
            }
        }
        l.turn.lock();
        try {
            // auto-unarchive on agent activity: a real turn starting in an archived workspace flips it Active
            // before the turn's own events, with a system transcript row and a prompt notice.
            boolean unarchivedNow = false;
            var archivedRows = store.tx(db -> store.rows(db, "SELECT archived FROM workspace WHERE id = ?", s.workspaceId));
            if (!archivedRows.isEmpty() && archivedRows.getFirst().get("archived") instanceof Number a && a.longValue() != 0) {
                try {
                    unarchivedNow = Boolean.TRUE.equals(autoUnarchive.apply(s.workspaceId, s));
                } catch (RuntimeException e) {
                    LOG.warning("auto-unarchive failed: " + e.getMessage());
                }
                if (unarchivedNow) {
                    var meta = new LinkedHashMap<String, Object>();
                    meta.put("type", "auto_unarchived");
                    meta.put("reason", "agent_activity");
                    var row = new ArrayList<Object>();
                    row.add(new LinkedHashMap<>(Map.of("type", "text", "text", "Workspace was automatically unarchived because a message was sent to this agent.")));
                    try {
                        var message = appendMessage(s.id, "msg-" + UUID.randomUUID(), "system", row, meta,
                                Ids.now());
                        publishMessageEvents(s.workspaceId, s.id, message, null);
                    } catch (RuntimeException e) {
                        LOG.warning("failed to persist auto-unarchive notice");
                    }
                }
            }
            setStatus(s, "active", true, true);
            var t = new Transcript(EventBus.uuidV7());
            String started = Ids.now();
            t.startedAt = started;
            t.lastActivityAt = started;
            l.transcript = t;
            l.activity.touch();
            var prompt = new ArrayList<Object>();
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", buildTurnPrompt(s, text));
            prompt.add(block);
            var attached = pendingAttachments.remove(s.id);
            if (attached != null) {
                prompt.addAll(attached);
            }
            if (unarchivedNow) {
                // The one-shot prompt notice of the turn that unarchived its workspace.
                var notice = new LinkedHashMap<String, Object>();
                notice.put("type", "text");
                notice.put("text", "[SYSTEM NOTICE] This workspace was archived; it has been automatically unarchived because this message was sent.");
                prompt.add(notice);
            }
            // The home-moved notice left by the start that gave this agent a checkout of its own.
            var pendingMoved = store.tx(db -> store.rows(db, "SELECT json_extract(metadata, '$.pendingHomeMovedNotice') AS n FROM agent_session WHERE id = ?", s.id));
            if (!pendingMoved.isEmpty() && pendingMoved.getFirst().get("n") instanceof String moved && !moved.isEmpty()) {
                store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_remove(metadata, '$.pendingHomeMovedNotice') WHERE id = ?", s.id));
                var notice = new LinkedHashMap<String, Object>();
                notice.put("type", "text");
                notice.put("text", moved);
                prompt.add(notice);
            }
            var status = new LinkedHashMap<String, Object>();
            status.put("agentId", s.id);
            status.put("workspaceId", s.workspaceId);
            status.put("phase", "prompt");
            status.put("message", "Sent prompt\u2026");
            status.put("level", "info");
            status.put("timestamp", System.currentTimeMillis());
            events.publishAgent("agent:stream:status", s.workspaceId, s.id, status);
            PromptOutcome outcome;
            boolean spuriousCancelArmed = takeStaleCancel(s.id);
            // The attempt's post-output transient fetch failure [attempts, cause] (monorepo#5419).
            Object[][] postOutputFetchRef = {null};
            try {
                // In-place retries after a transient provider fetch failure (monorepo#3007): only
                // output-free attempts are retried, at most twice, 1 s then 2 s apart.
                int fetchRetry = 0;
                while (true) {
                    try {
                        outcome = AcpSession.prompt(l.conn, l.acpSessionId, prompt, l.activity, stallWatchdog(s, t),
                                stallCheckMs());
                        outcome = followSteerHandoffs(s.id, outcome);
                        break;
                    } catch (AcpConnection.Failure retryable) {
                        boolean noOutput = t.blocks.isEmpty()
                                && t.text.length() == 0
                                && !l.conn.stdoutClosed()
                                && l.transcript == t;
                        boolean transientFetch = QuotaErrors.isTransientProviderFetchFailure(retryable.kind, retryable.rpcCode, retryable.rpcMessage, retryable.getMessage());
                        if (transientFetch && !noOutput && l.transcript == t) {
                            // After output: not retried in place; the terminal path raises a blocker (monorepo#5419).
                            postOutputFetchRef[0] = new Object[] {fetchRetry + 1, "streamed output"};
                        }
                        if (fetchRetry >= MAX_TRANSIENT_PROMPT_FETCH_RETRIES || !noOutput || !transientFetch) {
                            throw retryable;
                        }
                        fetchRetry++;
                        long delay = transientPromptRetryBaseMs() << (fetchRetry - 1);
                        LOG.warning("transient provider fetch failure — retrying session/prompt (attempt "
                                + fetchRetry
                                + ", "
                                + delay
                                + " ms): "
                                + s.id
                                + ": "
                                + retryable.getMessage());
                        try {
                            Thread.sleep(delay);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw retryable;
                        }
                        if (!t.blocks.isEmpty() || t.text.length() > 0 || l.transcript != t) {
                            if (l.transcript == t) {
                                postOutputFetchRef[0] = new Object[] {fetchRetry, "streamed output"};
                            }
                            throw retryable; // output arrived during the backoff: the retry is abandoned
                        }
                    }
                }
            } catch (AcpConnection.Failure f) {
                if (!release(l, t)) {
                    return "aborted";
                }
                if (shuttingDown) {
                    // Cut by a graceful shutdown: left in flight for the next start's heal.
                    return "aborted";
                }
                // A sleep-induced failure (Task C): a transient upstream disconnect or provider-fetch
                // failure whose window overlapped a host suspend is enrolled for wake-resume instead of
                // failing. It takes precedence over the silent redrive: a resume keeps the partial turn.
                var tracker = suspend;
                if (tracker != null && transientUpstreamDisconnect(f) && tracker.didSuspendOverlap(turnStartNanos, System.nanoTime()) >= 0) {
                    t.flushText();
                    enrollSuspendInterrupted(s, l, t, turnId);
                    return "interrupted";
                }
                // Silent redrive (monorepo#764): the transport closed before the turn streamed
                // anything, so the prompt provably produced nothing; it is redriven once on a fresh
                // child with nothing user-visible. Once the budget is spent the failure is terminal.
                t.flushText();
                boolean transportClosed = "transport".equals(f.kind)
                        || (f.rpcCode != null && f.rpcCode == 0 && "agent stdout closed".equals(f.rpcMessage));
                boolean preOutput = transportClosed && t.blocks.isEmpty();
                if (preOutput && silentRedrives.add(s.id)) {
                    LOG.warning("transport closed before output — redriving the prompt once on a fresh child: " + s.id + ": " + f.getMessage());
                    if (hintsBefore != null) {
                        pendingTurnOptions.put(s.id, hintsBefore);
                    }
                    if (attachedBefore != null) {
                        pendingAttachments.put(s.id, attachedBefore);
                    }
                    turnBookkeeping(s, t, null, false);
                    return "redrive";
                }
                String failureText = preOutput ? "session/prompt transport closed before output: " + f.getMessage() : f.getMessage();
                // The failed attempt's partial output is persisted like any turn end (each failed
                // hop leaves its own row).
                if (!t.blocks.isEmpty()) {
                    String ended = Ids.now();
                    var meta = new LinkedHashMap<String, Object>();
                    meta.put("turnStartedAt", t.startedAt);
                    meta.put("turnEndedAt", ended);
                    try {
                        var message = appendMessage(s.id, t.messageId, "assistant", t.blocks, meta, ended);
                        publishMessageEvents(s.workspaceId, s.id, message, turnId);
                    } catch (RuntimeException e) {
                        LOG.warning("persisting the failed turn's partial output failed: " + e.getMessage());
                    }
                }
                // Prompt idle timeout, warn-and-continue: the turn went the whole idle window silent.
                // Up to 3 back-to-back timeouts each get a persisted warning turn on a fresh child
                // (output in between restarts the count); the 4th is terminal.
                if ("idle".equals(f.kind) && (turnId == null || !turnId.startsWith("discussion:"))) {
                    int streak = t.blocks.isEmpty() ? idleTimeoutStreak.merge(s.id, 1, Integer::sum) : 1;
                    idleTimeoutStreak.put(s.id, streak);
                    if (streak <= MAX_CONSECUTIVE_IDLE_TIMEOUT_REDRIVES) {
                        try {
                            AcpSession.cancel(l.conn, l.acpSessionId);
                        } catch (RuntimeException e) {
                            // the transport already closed
                        }
                        McpService.reapProcess(l.process);
                        Duration window = AcpSession.promptIdleTimeout();
                        double secs = window.toMillis() / 1000.0;
                        String rendered = secs == Math.rint(secs) ? Long.toString(window.toSeconds()) : Double.toString(secs);
                        String warning = Harness.latest().idleTimeoutWarning(rendered);
                        String warningTurn = "user-msg-" + UUID.randomUUID();
                        LOG.warning("prompt idle timeout — injecting a warning turn and continuing: " + s.id + " streak " + streak);
                        var warningBlock = new LinkedHashMap<String, Object>();
                        warningBlock.put("type", "text");
                        warningBlock.put("text", warning);
                        var warningBlocks = new ArrayList<Map<String, Object>>();
                        warningBlocks.add(warningBlock);
                        var row = appendMessage(s.id, warningTurn, "user", warningBlocks, null,
                                Ids.now());
                        publishMessageEvents(s.workspaceId, s.id, row, warningTurn);
                        idleWarnings.put(s.id, new String[] {warning, warningTurn});
                        turnBookkeeping(s, t, null, false);
                        return "idle-warn";
                    }
                }
                boolean quotaClassifiable = "rpc".equals(f.kind) || "auth".equals(f.kind);
                if (quotaClassifiable && failover(s, f.getMessage())) {
                    if (hintsBefore != null) {
                        pendingTurnOptions.put(s.id, hintsBefore);
                    }
                    if (attachedBefore != null) {
                        pendingAttachments.put(s.id, attachedBefore);
                    }
                    turnBookkeeping(s, t, null, false);
                    return "failover";
                }
                // The Error status (with stop_reason) is persisted by failed(), before its events.
                if (pending != null) {
                    pending.attachments.finishTurn(s.id);
                }
                turnBookkeeping(s, t, null, false);
                Object[] postOutputFetch = postOutputFetchRef[0];
                if (postOutputFetch != null) {
                    String reason = "Turn failed with a transient provider fetch failure after "
                            + postOutputFetch[1]
                            + " (attempt "
                            + postOutputFetch[0]
                            + " of "
                            + (MAX_TRANSIENT_PROMPT_FETCH_RETRIES + 1)
                            + "; error class: transient provider fetch failure). The in-place retry only applies to attempts with no streamed output and no side-effecting client request, so the turn was not retried and the agent is stopping with status error. Provider error: "
                            + f.getMessage();
                    LOG.warning("transient provider fetch failure after output — not retrying in place; attention raised: " + s.id);
                    var svc = service;
                    if (svc != null) {
                        try {
                            CallerAgent.runAs(s.id, () -> svc.requestAttention(s.workspaceId, "blocker", reason, s.id));
                        } catch (RuntimeException e) {
                            LOG.warning("failed to raise attention for the post-output transient fetch failure: " + e.getMessage());
                        }
                    }
                }
                if ("stall".equals(f.kind)) {
                    // Raised before the terminal agent:failed, as intentd does.
                    raiseStallBlocker(s, t, l.activity.idleMs());
                }
                // A turn error ends the turn: a mid-turn attention raise surfaces now, before agent:failed.
                if (service != null) {
                    service.flushDeferredAttention(s.id);
                }
                failed(s, failureText, turnId, quotaClassifiable);
                return "failed";
            }
            if (!release(l, t)) {
                return "aborted";
            }
            // Stale daemon cancel: a prompt resolved "cancelled" before any output shortly after the
            // daemon cancelled this agent's previous turn (an adapter applies cancels late). Nothing
            // is persisted and no terminal event fires: the worker redrives the prompt once.
            if (spuriousCancelArmed
                    && "cancelled".equals(outcome.stopReason())
                    && t.blocks.isEmpty()
                    && t.text.length() == 0) {
                LOG.warning("session/prompt cancelled before output without a daemon cancel — redriving once: " + s.id);
                if (hintsBefore != null) {
                    pendingTurnOptions.put(s.id, hintsBefore);
                }
                if (attachedBefore != null) {
                    pendingAttachments.put(s.id, attachedBefore);
                }
                return "spurious-redrive";
            }
            clearImportHandoff(s.id);
            // The silent tail: how long the provider was quiet before the prompt resolved.
            long silentTailMs = l.activity.idleMs();
            // A turn that went back to the home provider and completed there is home (§5.54): the
            // provider_returned notice lands before the reply.
            try {
                if (!t.blocks.isEmpty() || t.text.length() > 0) {
                    providerReturn.working(s.id, s.provider, attemptStarted);
                }
                providerReturn.announce(s.workspaceId, s.id);
            } catch (RuntimeException e) {
                LOG.warning("provider return announcement failed: " + e.getMessage());
            }
            publishHeldText(s, t);
            t.flushText();
            // Turn-end attachment drain (§7.1): registered question cards become trailing blocks.
            var trailing = new ArrayList<Map<String, Object>>();
            if (pending != null) {
                for (var a : pending.attachments.finishTurn(s.id)) {
                    trailing.add(t.blocks.get(t.pushBlock(a.resourceItem())));
                }
            }
            boolean persisted = false;
            String stop = outcome.stopReason();
            lastStopReason.put(s.id, stop);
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
                if (pending != null) {
                    pending.afterTurnPersisted(s.workspaceId, s.id, t.messageId, t.blocks);
                }
            }
            var end = new LinkedHashMap<String, Object>();
            end.put("agentId", s.id);
            if (persisted) {
                end.put("messageId", t.messageId);
            }
            if (persisted && !trailing.isEmpty()) {
                end.put("trailingBlocks", trailing);
            }
            if (turnId != null) {
                end.put("turnId", turnId);
            }
            if (abnormal) {
                end.put("finishReason", stop);
            }
            AgentPreview.stamp(end, AgentPreview.lastResponseAndDigest(t.textBlocks()));
            turnBookkeeping(s, t, outcome, true);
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
            idle.put("isWaitingForOtherAgents", watches != null && !watches.waitingForParent(s.id).isEmpty());
            if (hooks != null) {
                var waitingOnHooks = hooks.waitingOnHooks(s.id);
                if (!waitingOnHooks.isEmpty()) {
                    idle.put("waitingOnHooks", waitingOnHooks);
                }
            }
            // Suspicious bare normal ending (monorepo#2669): a normal stop after a sustained silent
            // tail is the signature of a silently truncated turn. Advisory fields on agent:idle; a
            // delegated agent whose task is still in progress is redriven with a nudge instead
            // (monorepo#2863), at most 3 times in a row.
            boolean suspected = silentTailMs >= silentTailSuspectMs() && (stop.equals("end_turn") || stop.equals("stream_complete"));
            if (suspected) {
                LOG.warning("turn resolved normally after a sustained silent tail — suspected truncation: " + s.id + " " + silentTailMs + " ms");
                idle.put("silentTailMs", silentTailMs);
                idle.put("suspectedTruncated", true);
                var svc = service;
                if (trailing.isEmpty()
                        && !queue.hasReadyToSend(s.id)
                        && svc != null
                        && svc.truncationRedriveEligible(s.id)) {
                    if (!t.blocks.isEmpty()) {
                        truncationStreak.remove(s.id);
                    }
                    int streak = truncationStreak.merge(s.id, 1, Integer::sum);
                    if (streak <= MAX_CONSECUTIVE_TRUNCATION_REDRIVES) {
                        LOG.warning("suspected-truncated turn — injecting the auto-redrive nudge: " + s.id + " streak " + streak);
                        String nudge = Harness.latest().truncationRedriveNudge();
                        String nudgeTurn = "user-msg-" + UUID.randomUUID();
                        var nudgeBlock = new LinkedHashMap<String, Object>();
                        nudgeBlock.put("type", "text");
                        nudgeBlock.put("text", nudge);
                        var nudgeBlocks = new ArrayList<Map<String, Object>>();
                        nudgeBlocks.add(nudgeBlock);
                        var nudgeMeta = new LinkedHashMap<String, Object>();
                        nudgeMeta.put("type", "auto_redrive");
                        var row = appendMessage(s.id, nudgeTurn, "user", nudgeBlocks, nudgeMeta,
                                Ids.now());
                        publishMessageEvents(s.workspaceId, s.id, row, nudgeTurn);
                        idleWarnings.put(s.id, new String[] {nudge, nudgeTurn});
                        return "trunc-redrive";
                    }
                }
            } else {
                truncationStreak.remove(s.id);
            }
            // Unwatched background jobs (intentd ae404826d): a delegated agent that ends its turn while a
            // provider background job runs, with nothing set to wake it, sits idle until someone notices.
            // The first time for each job the idle is held back and a reminder turn is injected; once
            // every job was reminded, the idle carries unwatchedBackgroundJobs so the parent's wake flags
            // the stall. The reminder-turn marker is consumed on every turn end.
            boolean reminderTurn = takeBackgroundJobReminderTurn(s.id);
            if (!stop.equals("cancelled") && !queue.hasReadyToSend(s.id)) {
                var unwatched = unwatchedBackgroundJobs(s.id);
                if (unwatched != null) {
                    String reminder = armBackgroundJobReminder(s.id, unwatched.getKey(), unwatched.getValue(), reminderTurn);
                    if (reminder != null) {
                        LOG.info("agent:idle suppressed — reminding the agent of its unwatched background jobs: " + s.id);
                        String reminderTurnId = "user-msg-" + UUID.randomUUID();
                        var reminderBlock = new LinkedHashMap<String, Object>();
                        reminderBlock.put("type", "text");
                        reminderBlock.put("text", reminder);
                        var reminderBlocks = new ArrayList<Map<String, Object>>();
                        reminderBlocks.add(reminderBlock);
                        var reminderMeta = new LinkedHashMap<String, Object>();
                        reminderMeta.put("type", "background_job_reminder");
                        var reminderRow = appendMessage(s.id, reminderTurnId, "user", reminderBlocks, reminderMeta,
                                Ids.now());
                        publishMessageEvents(s.workspaceId, s.id, reminderRow, reminderTurnId);
                        idleWarnings.put(s.id, new String[] {reminder, reminderTurnId});
                        markBackgroundJobReminderTurn(s.id);
                        return "trunc-redrive";
                    }
                    idle.put("unwatchedBackgroundJobs", unwatchedJobsWire(unwatched.getValue()));
                }
            }
            if (!queue.hasReadyToSend(s.id)) {
                stampIdleWaits(s.id, s.workspaceId, idle);
                events.publishAgent("agent:idle", s.workspaceId, s.id, idle);
            }
            return "done";
        } finally {
            l.settling = false;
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
        failed(s, error, turnId, true);
    }

    /**
     * {@code QuotaFailoverOutcome::Refused}: the actionable text a remote agent
     * fails with.
     */
    final Map<String, String> failoverRefusals = new ConcurrentHashMap<>();

    /**
     * Thrown by a quota failover that cannot move a remote agent ({@code
     * remote-failover-unavailable:}).
     */
    static final class RemoteFailoverRefused extends RuntimeException {
        RemoteFailoverRefused(String message) {
            super(message);
        }
    }

    /**
     * {@code agent:failed}; a failure whose text classifies as a provider
     * quota rejection ({@code quotaClassifiable}: a spawn failure's text, or a
     * prompt failure that is an RPC or auth error) carries the additive {@code
     * errorCode: "quota-exceeded"} and the {@code providerId} whose allowance
     * ran out (omitted when unresolved).
     */
    private void failed(Session s, String errorText, String turnId,
                        boolean quotaClassifiable) {
        // A remote agent's quota failover that could not move it fails with what to do instead.
        String refusal = failoverRefusals.remove(s.id);
        String error = refusal != null ? refusal : errorText;
        lastFailure.put(s.id, error);
        // persist_terminal_error_status (monorepo#840, #2009): the identical-failure streak, then the
        // Error status with stop_reason, durable before any terminal event.
        int streak = recordTerminalFailure(s.id, error);
        boolean corrupted = streak >= POISONED_FAILURE_STREAK_THRESHOLD || TaskWriteService.sessionFatal(error);
        if (corrupted) {
            LOG.warning("session classified as poisoned; deliveries will park in the queue until agent.retry or a fresh agent: " + s.id + " streak " + streak);
        }
        String ts = Ids.now();
        boolean persistedError;
        try {
            store.tx(db -> store.exec(db, "UPDATE agent_session SET status = 'error', is_active = 0, updated_at = ?, stop_reason = ?, stop_reason_timestamp = ? WHERE id = ?",
                    ts, error, ts, s.id));
            persistedError = true;
        } catch (RuntimeException e) {
            LOG.warning("failed to persist error status + stop_reason: " + e.getMessage());
            persistedError = false;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", s.id);
        data.put("error", error);
        if (turnId != null) {
            data.put("turnId", turnId);
        }
        if (quotaClassifiable && QuotaErrors.messageIsQuotaExceeded(error)) {
            data.put("errorCode", QuotaErrors.QUOTA_EXCEEDED_ERROR_CODE);
            String provider = s.provider != null && !s.provider.isEmpty()
                    ? s.provider
                    : setting.apply("model.defaultProvider") instanceof String d && !d.isEmpty()
                            ? d
                            : null;
            if (provider != null) {
                data.put("providerId", provider);
            }
        }
        events.publishAgent("agent:failed", s.workspaceId, s.id, data);
        if (persistedError) {
            var status = new LinkedHashMap<String, Object>();
            status.put("agentId", s.id);
            status.put("status", "error");
            status.put("isActive", false);
            status.put("stopReason", error);
            status.put("stopReasonTimestamp", ts);
            if (corrupted) {
                status.put("sessionCorrupted", true);
            }
            events.publishAgent("agent:status-changed", s.workspaceId, s.id, status);
        }
        // One transcript card per distinct failure (a repeat of the same text is not stacked).
        if (streak == 1) {
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", error);
            block.put("meta", new LinkedHashMap<>(Map.of("kind", "turn-failure")));
            var blocks = new ArrayList<Map<String, Object>>();
            blocks.add(block);
            try {
                var row = appendMessage(s.id, "msg-" + UUID.randomUUID(), "system", blocks, null,
                        ts);
                publishMessageEvents(s.workspaceId, s.id, row, null);
            } catch (RuntimeException e) {
                LOG.warning("failed to append turn-failure transcript notice: " + e.getMessage());
            }
        }
    }

    /** {@code POISONED_FAILURE_STREAK_THRESHOLD}. */
    static final int POISONED_FAILURE_STREAK_THRESHOLD = 3;

    /**
     * Consecutive identical terminal failures per agent: normalized text and
     * count.
     */
    private final Map<String, Object[]> failureStreaks = new ConcurrentHashMap<>();

    /**
     * {@code record_terminal_failure}: the same normalized error back to back
     * increments the streak; a different one restarts it at 1.
     */
    int recordTerminalFailure(String agentId, String error) {
        String normalized = normalizeFailureText(error);
        Object[] next = failureStreaks.compute(agentId,
                (k, prev) ->
                        prev != null && prev[0].equals(normalized)
                                ? new Object[] {normalized, (Integer) prev[1] + 1}
                                : new Object[] {normalized, 1});
        return (Integer) next[1];
    }

    /** {@code failure_streak_count}. */
    int failureStreak(String agentId) {
        Object[] e = failureStreaks.get(agentId);
        return e == null ? 0 : (Integer) e[1];
    }

    /** {@code clear_failure_streak}: a successful turn, agent.retry, delete. */
    void clearFailureStreak(String agentId) {
        failureStreaks.remove(agentId);
    }

    private static final Pattern UUID_TOKEN = Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    /**
     * {@code normalize_failure_text}: {@code "requestId":"…"} values (any case)
     * as {@code <redacted>}, UUIDs as {@code <uuid>}.
     */
    static String normalizeFailureText(String text) {
        String key = "\"requestid\":\"";
        String lower = text.toLowerCase(Locale.ROOT);
        var out = new StringBuilder();
        int pos = 0;
        while (true) {
            int rel = lower.indexOf(key, pos);
            if (rel < 0) {
                break;
            }
            int valueStart = rel + key.length();
            out.append(text, pos, valueStart);
            int end = text.indexOf('"', valueStart);
            if (end < 0) {
                pos = valueStart;
                break;
            }
            out.append("<redacted>");
            pos = end;
        }
        out.append(text.substring(pos));
        return UUID_TOKEN.matcher(out).replaceAll("<uuid>");
    }

    /**
     * {@code session_poisoned}: Error with a session-fatal stop reason, or a
     * 3-failure streak.
     */
    boolean sessionPoisoned(String agentId, String status, String stopReason) {
        if (!"error".equals(status)) {
            return false;
        }
        if (stopReason != null && TaskWriteService.sessionFatal(stopReason)) {
            return true;
        }
        return failureStreak(agentId) >= POISONED_FAILURE_STREAK_THRESHOLD;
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
        if (blocks != null) {
            l.settling = true;
        }
        armStaleCancel(agentId);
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
            stampIdleWaits(s.id, s.workspaceId, idle);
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
    /**
     * The idle-visibility stamps after {@code waitingOnHooks}: {@code
     * waitingOnScriptMonitors} and {@code waitingOnPrMonitors} (the agent's
     * active monitors, omitted when none) and {@code workspaceArchived} (only
     * when the workspace is archived).
     */
    void stampIdleWaits(String agentId, String workspaceId, Map<String, Object> idle) {
        try {
            var scripts = store.tx(db -> store.rows(db, "SELECT json_object('monitorId',id,'scriptId',script_id,'runId',run_id,'scriptName',json_extract(row_json,'$.scriptName'),'expiresAt',json_extract(row_json,'$.expiresAt')) AS j FROM script_monitor WHERE state='active' AND agent_id = ? ORDER BY created_at, id",
                    agentId));
            if (!scripts.isEmpty()) {
                var rows = new ArrayList<Object>();
                for (var r : scripts) {
                    rows.add(Json.parse((String) r.get("j")));
                }
                idle.put("waitingOnScriptMonitors", rows);
            }
            var prs = store.tx(db -> store.rows(db, "SELECT monitor_id, repo_owner, repo_name, pr_number, last_snapshot FROM pr_monitor WHERE agent_id = ? AND state = 'active' ORDER BY created_at, monitor_id",
                    agentId));
            if (!prs.isEmpty()) {
                var rows = new ArrayList<Object>();
                for (var r : prs) {
                    var e = new LinkedHashMap<String, Object>();
                    e.put("monitorId", r.get("monitor_id"));
                    e.put("repo", r.get("repo_owner") + "/" + r.get("repo_name"));
                    e.put("prNumber", r.get("pr_number"));
                    if (r.get("last_snapshot") instanceof String snap && Json.parse(snap) instanceof Map<?, ?> m && m.get("title") instanceof String title) {
                        e.put("title", title);
                    }
                    rows.add(e);
                }
                idle.put("waitingOnPrMonitors", rows);
            }
            var archived = store.tx(db -> store.rows(db, "SELECT archived FROM workspace WHERE id = ?", workspaceId));
            if (!archived.isEmpty() && archived.getFirst().get("archived") instanceof Number a && a.longValue() != 0) {
                idle.put("workspaceArchived", true);
            }
        } catch (RuntimeException e) {
            LOG.fine("idle wait stamps unavailable: " + e.getMessage());
        }
    }

    /**
     * {@code BackgroundJobReminderState}: the jobs ({@code
     * generation/asyncTaskId}) already reminded, and whether the turn now
     * ending is a reminder turn (it never arms another, so reminders cannot
     * loop). In memory only: after a restart the provider and its jobs are
     * gone.
     */
    private static final class ReminderState {
        final Set<String> reminded = new HashSet<>();
        boolean reminderTurn;
    }

    private final Map<String, ReminderState> backgroundJobReminders = new ConcurrentHashMap<>();

    /**
     * {@code unwatched_background_jobs}: the provider background jobs the
     * agent leaves running at turn end with nothing set to wake it, with
     * their worker generation; null unless the agent is delegated, has not
     * reported, its task is still open and no wait wakes it.
     */
    Entry<String, List<RunningWorker>> unwatchedBackgroundJobs(String agentId) {
        var running = workers == null ? null : workers.runningWorkers(agentId);
        if (running == null || running.getValue().isEmpty()) {
            return null;
        }
        var svc = service;
        if (svc == null || !svc.backgroundJobReminderEligible(agentId)) {
            return null;
        }
        if (watches != null && watches.waitingForBackgroundJobReminder(agentId)) {
            return null;
        }
        return running;
    }

    /**
     * {@code arm_background_job_reminder}: the reminder turn's text when a job
     * was not reminded before; null when every job already was, or the turn
     * ending is itself a reminder turn. Jobs that stopped are forgotten.
     */
    private String armBackgroundJobReminder(String agentId, String generation, List<RunningWorker> jobs,
            boolean reminderTurn) {
        var keys = new HashSet<String>();
        for (var j : jobs) {
            keys.add(generation + "/" + j.asyncTaskId());
        }
        var state = backgroundJobReminders.computeIfAbsent(agentId, k -> new ReminderState());
        synchronized (state) {
            state.reminded.retainAll(keys);
            if (reminderTurn || state.reminded.containsAll(keys)) {
                state.reminded.addAll(keys);
                return null;
            }
            String reminder = Harness.latest().backgroundJobReminder(jobs);
            if (reminder == null) {
                return null;
            }
            state.reminded.addAll(keys);
            return reminder;
        }
    }

    private boolean takeBackgroundJobReminderTurn(String agentId) {
        var state = backgroundJobReminders.get(agentId);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            boolean was = state.reminderTurn;
            state.reminderTurn = false;
            return was;
        }
    }

    private void markBackgroundJobReminderTurn(String agentId) {
        var state = backgroundJobReminders.computeIfAbsent(agentId, k -> new ReminderState());
        synchronized (state) {
            state.reminderTurn = true;
        }
    }

    /**
     * The {@code agent:idle} {@code unwatchedBackgroundJobs} stamp: {@code
     * [{asyncTaskId, name?}]}.
     */
    static List<Object> unwatchedJobsWire(List<RunningWorker> jobs) {
        var out = new ArrayList<Object>();
        for (var j : jobs) {
            var m = new LinkedHashMap<String, Object>();
            m.put("asyncTaskId", j.asyncTaskId());
            if (j.name() != null) {
                m.put("name", j.name());
            }
            out.add(m);
        }
        return out;
    }

    /**
     * {@code annotate_unwatched_background_jobs}: a monitor-wake or
     * queue-retraction idle cannot inject a reminder turn, so it stamps every
     * unwatched job (omitted when none).
     */
    void annotateUnwatchedBackgroundJobs(String agentId, Map<String, Object> idle) {
        var unwatched = unwatchedBackgroundJobs(agentId);
        if (unwatched != null) {
            idle.put("unwatchedBackgroundJobs", unwatchedJobsWire(unwatched.getValue()));
        }
    }

    /**
     * {@code IdleTurnFields}: the fields only a turn end knows, kept with a
     * skipped idle so the queue-retraction rebuild can stamp them back.
     */
    static final List<String> IDLE_TURN_FIELDS = List.of("finishReason", "lastResponseSummary", "silentTailMs", "suspectedTruncated", "emptyWakeResponse");

    /**
     * {@code idle_payload} for {@code reason: "queue_retraction"} (intentd
     * bb43d11ce): the rebuilt idle carries the skipped idle's turn fields,
     * the session's name, flags and report, and the same wait stamps as a
     * live idle.
     */
    Map<String, Object> rebuiltIdle(String agentId, String workspaceId, Map<String, Object> turn) {
        var idle = new LinkedHashMap<String, Object>();
        idle.put("agentId", agentId);
        idle.put("reason", "queue_retraction");
        idle.put("status", "idle");
        for (String k : IDLE_TURN_FIELDS) {
            if (turn != null && turn.get(k) != null && !Boolean.FALSE.equals(turn.get(k))) {
                idle.put(k, turn.get(k));
            }
        }
        stampSessionSummary(agentId, idle);
        idle.put("isWaitingForOtherAgents", watches != null && !watches.waitingForParent(agentId).isEmpty());
        if (hooks != null) {
            var waitingOnHooks = hooks.waitingOnHooks(agentId);
            if (!waitingOnHooks.isEmpty()) {
                idle.put("waitingOnHooks", waitingOnHooks);
            }
        }
        annotateUnwatchedBackgroundJobs(agentId, idle);
        stampIdleWaits(agentId, workspaceId, idle);
        return idle;
    }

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
        // The archived gate: queued entries of an archived workspace's agent wait for the unarchive kick.
        var archivedRows = store.tx(db -> store.rows(db, "SELECT archived FROM workspace WHERE id = ?", s.workspaceId));
        if (!archivedRows.isEmpty() && archivedRows.getFirst().get("archived") instanceof Number a && a.longValue() != 0) {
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
        refreshDesktopWake(s.id, next);
        annotateDequeueWait(next);
        stampQueuedMessageId(next);
        queue.publishProcessing(s.id, s.workspaceId, List.of(next));
        if (!next.persisted) {
            persistUser(s, next, next.turnId);
        }
        queue.finishDraining(s.id);
        queue.publishUpdated(s.id, s.workspaceId);
        queueAttachments(s.id, List.of(next));
        startTurn(s, next.content, next.turnId);
    }

    /**
     * {@code prepare_flush_turn_claimed}: one combined turn, one stored row per
     * entry.
     */
    void flush(Session s, List<QueuedMessage> entries) {
        queue.persist(s.id);
        for (var e : entries) {
            refreshDesktopWake(s.id, e);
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
        queueAttachments(s.id, entries);
        startTurn(s, combinedPrompt(entries), combinedTurn);
    }

    /**
     * The drained entries' attachments for the turn's prompt; an unreadable one
     * is dropped with a warning.
     */
    private void queueAttachments(String agentId, List<QueuedMessage> entries) {
        var all = new ArrayList<Object>();
        for (var e : entries) {
            try {
                all.addAll(Attachments.promptBlocks(store, e.imageBlocks, e.fileBlocks));
            } catch (RuntimeException ex) {
                LOG.warning("a queued message's attachment could not be read: " + ex.getMessage());
            }
        }
        if (!all.isEmpty()) {
            pendingAttachments.put(agentId, all);
        }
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
     * {@code desktop_refresh_wake}: a desktop wake says what is true when it is
     * delivered.
     */
    @SuppressWarnings("unchecked")
    private void refreshDesktopWake(String agentId, QueuedMessage m) {
        DesktopControl d = desktop;
        if (d != null && m.messageMetadata instanceof Map<?, ?> md && "desktop_control".equals(md.get("type"))) {
            m.content = d.refreshWake(agentId, (Map<String, Object>) md, m.content);
        }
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
        // The queued attachments stay on the stored row.
        var attachmentBlocks = Attachments.userBlocks(m.content, m.imageBlocks, m.fileBlocks);
        blocks.addAll(attachmentBlocks.subList(1, attachmentBlocks.size()));
        String now = Ids.now();
        var message = appendMessage(s.id, "user-msg-" + UUID.randomUUID(), "user", blocks,
                m.messageMetadata instanceof Map<?, ?> md ? (Map<String, Object>) md : null, now);
        publishMessageEvents(s.workspaceId, s.id, message, turnId);
    }

    /**
     * Set once a graceful shutdown starts: a turn cut by it is interrupted, not
     * failed.
     */
    /** Questions and proposals ({@code ws.app.question.ask}, pending markers). */
    PendingInput pending;

    /** Agent change attribution (file-tracking.*), fed by agent file writes. */
    volatile FileTracking fileTracking;

    /** The usage-stats recorder (set once wiring completes). */
    volatile UsageStats usageStats;

    /**
     * The detached turn-end usage bookkeeping (monorepo#738): stats delta,
     * then the token snapshot, chained per agent.
     */
    private void turnBookkeeping(Session s, Transcript t, PromptOutcome outcome,
            boolean runCompleted) {
        var stats = usageStats;
        if (stats == null) {
            return;
        }
        long durationMs = (System.nanoTime() - t.startedNanos) / 1_000_000;
        stats.turnEnd(
                s.workspaceId,
                s.id,
                outcome == null ? null : outcome.usage(),
                t.usageCost,
                outcome == null ? null : outcome.meta(),
                durationMs,
                Instant.now(),
                runCompleted,
                t.toolTally);
    }

    volatile boolean shuttingDown;

    /**
     * Stops every live process (shutdown). Agents mid-turn are recorded in
     * {@code interrupted_agent} first (intentd's graceful-shutdown capture)
     * and keep their in-flight status for the next start's heal.
     */
    void shutdown() {
        shuttingDown = true;
        try {
            unsloth.shutdown();
        } catch (RuntimeException e) {
            LOG.warning("unsloth server shutdown failed: " + e.getMessage());
        }
        String now = Ids.now();
        // §5.5b: the teardown kills each provider and its workers, so their
        // completion reports never arrive; the restart resume tells the agent.
        List<String[]> withWorkers = workers.runningWorkerAgents();
        var workerIds = new HashSet<String>();
        withWorkers.forEach(w -> workerIds.add(w[0]));
        var capturedMidTurn = new HashSet<String>();
        for (String id : List.copyOf(busy)) {
            capturedMidTurn.add(id);
            String reason = workerIds.contains(id) ? AgentWorkers.INTERRUPTED_WITH_WORKERS_REASON : null;
            try {
                store.tx(db -> {
                    var rows = store.rows(db, "SELECT workspace_id, status FROM agent_session WHERE id = ?", id);
                    if (!rows.isEmpty()) {
                        Object st = rows.getFirst().get("status");
                        String prev = List.of("pending", "idle", "Idle", "error", "deleted").contains(st) ? "active" : String.valueOf(st);
                        store.exec(
                                db,
                                "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) VALUES (?, ?, ?, ?, ?) " + "ON CONFLICT(agent_id) DO UPDATE SET prev_status = excluded.prev_status, interrupted_at = excluded.interrupted_at, reason = excluded.reason, resolution = 'pending', resolved_at = NULL",
                                id,
                                rows.getFirst().get("workspace_id"),
                                prev,
                                now,
                                reason);
                    }
                    return null;
                });
            } catch (RuntimeException e) {
                LOG.warning("graceful shutdown: failed to record interrupted agent " + id + ": " + e.getMessage());
            }
        }
        // Idle agents whose provider still ran a worker: recorded with the
        // background_workers reason; finished agents are left alone.
        for (String[] w : withWorkers) {
            if (capturedMidTurn.contains(w[0])) {
                continue;
            }
            try {
                store.tx(
                        db -> {
                            var rows = store.rows(db, "SELECT status, retired_at, parent_agent_id, completion_report FROM agent_session WHERE id = ?", w[0]);
                            if (rows.isEmpty()) {
                                return null;
                            }
                            var r = rows.getFirst();
                            Object st = r.get("status");
                            boolean finished = "deleted".equals(st)
                                    || "Completed".equals(st)
                                    || r.get("retired_at") != null
                                    || (r.get("parent_agent_id") != null && r.get("completion_report") != null);
                            if (finished) {
                                return null;
                            }
                            String prev = List.of("active", "Processing", "Waiting").contains(st) ? "idle" : String.valueOf(st);
                            store.exec(db, "INSERT INTO interrupted_agent (agent_id, workspace_id, prev_status, interrupted_at, reason) VALUES (?, ?, ?, ?, ?) " + "ON CONFLICT(agent_id) DO UPDATE SET prev_status = excluded.prev_status, interrupted_at = excluded.interrupted_at, reason = excluded.reason, resolution = 'pending', resolved_at = NULL",
                                    w[0], w[1], prev, now, AgentWorkers.INTERRUPTED_WITH_WORKERS_REASON);
                            return null;
                        });
            } catch (RuntimeException e) {
                LOG.warning("graceful shutdown: failed to record interrupted agent " + w[0] + ": " + e.getMessage());
            }
        }
        for (var l : live.values()) {
            l.conn.close();
            McpService.reapProcess(l.process);
            AgentTerminals.release(pty, l);
            l.cleanup.run();
        }
        live.clear();
    }

    /**
     * {@code inject_git_credential_env}: the daemon-backed helper, unless the
     * spawn already sets its own {@code GIT_CONFIG_PARAMETERS} (the daemon's
     * inherited value is folded into the injected one).
     */
    static void injectGitCredential(Map<String, String> env, Path cwd) {
        String current = env.get(GitCredential.GIT_CONFIG_PARAMETERS);
        if (current != null && !current.equals(System.getenv(GitCredential.GIT_CONFIG_PARAMETERS))) {
            return;
        }
        env.putAll(GitCredential.childEnv(cwd));
    }

    /** The §5.5b worker projections of this daemon's live generations. */
    final AgentWorkers workers = new AgentWorkers();

    /**
     * {@code publish_workers_snapshot}: the transient {@code
     * agent:workers-changed} event and the {@code backgroundTasksRunning}
     * roll-up.
     */
    void publishWorkers(Map<String, Object> snapshot) {
        if (snapshot == null || !(snapshot.get("workspaceId") instanceof String ws)) {
            return;
        }
        if (events != null) {
            events.publishTransient("agent:workers-changed", ws, snapshot);
        }
        refreshBackgroundTasks(ws);
    }

    private final Map<String, Boolean> backgroundBaseline = new ConcurrentHashMap<>();

    /** The served {@code Workspace.backgroundTasksRunning}; seeds the baseline. */
    boolean seedBackgroundTasks(String ws) {
        boolean running = workers.workspaceHasRunningWorkers(ws);
        backgroundBaseline.put(ws, running);
        return running;
    }

    /** {@code maybe_emit_background_tasks_running_changed}. */
    private void refreshBackgroundTasks(String ws) {
        if (ws.equals(WorkspaceService.CHIEF_ID)) {
            return;
        }
        synchronized (backgroundBaseline) {
            boolean running = workers.workspaceHasRunningWorkers(ws);
            if (backgroundBaseline.getOrDefault(ws, false) == running) {
                return;
            }
            if (store.tx(db -> store.findWorkspace(db, ws)).isEmpty()) {
                return;
            }
            backgroundBaseline.put(ws, running);
            if (events != null) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", ws);
                data.put("backgroundTasksRunning", running);
                events.publish("workspace:backgroundTasksRunning-changed", ws, data);
            }
        }
    }

    /**
     * {@code begin_worker_generation}: a new generation for a freshly spawned
     * outer connection; its close marks the generation disconnected.
     */
    private void beginWorkers(Session s, Live l) {
        String generation = UUID.randomUUID().toString();
        l.workerGeneration = generation;
        publishWorkers(workers.begin(new Scope(s.workspaceId, s.id, s.provider, null, generation), l.conn));
        l.conn.closedFuture().thenRun(() -> publishWorkers(workers.disconnect(s.id, generation)));
    }

    /** {@code negotiate}: the adapter identity from {@code initialize}. */
    private void negotiateWorkers(Session s, Live l, Map<String, Object> init,
            boolean requested) {
        String name = null;
        String version = null;
        if (init.get("agentInfo") instanceof Map<?, ?> info) {
            name = info.get("name") instanceof String n ? n : null;
            version = info.get("version") instanceof String v ? v : null;
        }
        publishWorkers(workers.negotiate(s.id, l.workerGeneration, name, version, requested));
    }

    private void bindWorkers(Session s, Live l) {
        if (l.acpSessionId != null) {
            publishWorkers(workers.bindSession(s.id, l.workerGeneration, l.acpSessionId));
        }
    }

    /**
     * {@code context_usages}: the latest ACP {@code usage_update} {@code
     * used} / {@code size} per agent, persisted in {@code agent_context_usage}
     * (migration 0214, #4151/#4191) so it survives daemon restarts.
     */
    private final Map<String, Map<String, Object>> contextUsages = new ConcurrentHashMap<>();

    private final Map<String, Boolean> compactables = new ConcurrentHashMap<>();

    void recordCompactable(String workspaceId, String agentId, boolean compactable) {
        Boolean prev = compactables.put(agentId, compactable);
        try {
            store.tx(db -> store.exec(db, "INSERT INTO agent_context_usage (agent_id, compactable) VALUES (?, ?) " + "ON CONFLICT(agent_id) DO UPDATE SET compactable = excluded.compactable", agentId,
                    compactable ? 1 : 0));
        } catch (RuntimeException ignored) {
            // Best-effort persistence.
        }
        if (prev == null || prev != compactable) {
            var data = new LinkedHashMap<String, Object>();
            data.put("agentId", agentId);
            data.put("compactable", compactable);
            events.publishAgent("agent:updated", workspaceId, agentId, data);
        }
    }

    boolean compactableFor(String agentId) {
        Boolean cached = compactables.get(agentId);
        if (cached != null) {
            return cached;
        }
        try {
            var rows = store.tx(db -> store.rows(db, "SELECT compactable FROM agent_context_usage WHERE agent_id = ?", agentId));
            if (!rows.isEmpty() && rows.getFirst().get("compactable") instanceof Number n) {
                boolean v = n.intValue() != 0;
                compactables.put(agentId, v);
                return v;
            }
        } catch (RuntimeException ignored) {
            // Fall through.
        }
        return false;
    }

    /** Exact known prompt-cache TTL in ms, or null when unknown (#4151, #4191). */
    static Long promptCacheLifetimeMs(String provider) {
        if (provider == null) {
            return null;
        }
        String base = provider.contains("@") ? provider.substring(0, provider.indexOf('@')) : provider;
        if ("claude-code".equals(base)) {
            return 60L * 60_000L;
        }
        return null;
    }

    Map<String, Object> contextUsageFor(String agentId, String provider) {
        Map<String, Object> raw = contextUsageFor(agentId);
        if (raw == null) {
            return null;
        }
        Long ttlMs = promptCacheLifetimeMs(provider);
        if (ttlMs == null) {
            return raw;
        }
        var out = new LinkedHashMap<String, Object>(raw);
        out.put("cacheLifetimeMs", ttlMs);
        if (raw.get("updatedAt") instanceof String ts) {
            try {
                out.put("cacheExpiresAt",
                        Instant.parse(ts)
                                .plusMillis(ttlMs)
                                .toString());
            } catch (RuntimeException ignored) {
                // Omit expiresAt if timestamp unparseable.
            }
        }
        return out;
    }

    void recordContextUsage(String agentId, long used, long size) {
        String now = Ids.now();
        var m = new LinkedHashMap<String, Object>();
        m.put("used", used);
        m.put("size", size);
        m.put("updatedAt", now);
        contextUsages.put(agentId, m);
        try {
            store.tx(db -> store.exec(db, "INSERT INTO agent_context_usage (agent_id, used, size, updated_at, compactable) VALUES (?, ?, ?, ?, 0) " + "ON CONFLICT(agent_id) DO UPDATE SET used = excluded.used, size = excluded.size, updated_at = excluded.updated_at",
                    agentId, used, size, now));
        } catch (RuntimeException ignored) {
            // Best-effort persistence (e.g. if agent row was deleted concurrently).
        }
    }

    Map<String, Object> contextUsageFor(String agentId) {
        Map<String, Object> cached = contextUsages.get(agentId);
        if (cached != null) {
            return cached;
        }
        try {
            var rows = store.tx(db -> store.rows(db, "SELECT used, size, updated_at FROM agent_context_usage WHERE agent_id = ?", agentId));
            if (!rows.isEmpty()) {
                var r = rows.getFirst();
                if (r.get("used") instanceof Number u && r.get("size") instanceof Number sz) {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("used", u.longValue());
                    m.put("size", sz.longValue());
                    if (r.get("updated_at") instanceof String ts) {
                        m.put("updatedAt", ts);
                    }
                    contextUsages.put(agentId, m);
                    return m;
                }
            }
        } catch (RuntimeException ignored) {
            // Fall through to null.
        }
        return null;
    }

    /** Stops one agent's process (delete / retire). */
    void stop(String agentId) {
        contextUsages.remove(agentId);
        Live l = live.remove(agentId);
        publishWorkers(workers.release(agentId));
        if (l != null) {
            l.conn.close();
            McpService.reapProcess(l.process);
            AgentTerminals.release(pty, l);
            l.cleanup.run();
        }
    }
}
