package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.logging.Logger;

/**
 * The daemon's descendant-tree memory sampler (intentd {@code
 * TreeMemoryProbe}, PROTOCOL {@code system.status} child-process tree fields)
 * and the aggregate agent memory budget's state (monorepo#2063). Every 5 s it
 * sums the resident memory of every descendant process, credits each one to
 * its nearest live agent root, keeps the peak, and reads the host's {@code
 * MemAvailable}. The budget denies a spawn only when the charged bytes (the
 * last sample plus a provisional 660 MB per spawn admitted since) are at or
 * over the budget, an agent is already live, and the host is short of memory.
 */
final class TreeMemory {
    private static final Logger LOG = Logger.getLogger(TreeMemory.class.getName());
    static final long MIB = 1024L * 1024;
    static final long GIB = 1024 * MIB;

    /** {@code PROVISIONAL_AGENT_BYTES}: the measured median idle agent subtree. */
    static final long PROVISIONAL_AGENT_BYTES = 660 * MIB;

    /** {@code HOST_MEMORY_RESERVE_BYTES}. */
    static final long HOST_MEMORY_RESERVE_BYTES = 8 * GIB + PROVISIONAL_AGENT_BYTES;

    /** One sweep. {@code available} is null when the host's headroom is unknown. */
    record Sample(
            long memoryBytes,
            long processes,
            long seq,
            Long available,
            long agentBytes,
            long agentCount,
            Map<String, Long> perAgent) {}

    private final Supplier<Map<String, Long>> agentRoots;
    private volatile Sample last;
    private volatile long peak = -1;
    private long seq;

    /** The installed budget in bytes, or 0 when off. */
    final long budgetBytes;

    final long hostReserveBytes;
    private long pendingBytes;
    private long pendingSeq = -1;

    TreeMemory(Supplier<Map<String, Long>> agentRoots, long budgetBytes) {
        this.agentRoots = agentRoots;
        this.budgetBytes = budgetBytes;
        this.hostReserveBytes = hostReserveBytes(SettingsService.totalMemoryBytes());
    }

    /**
     * {@code host_memory_reserve_bytes}: the fixed reserve, or on a small host
     * (under 12 GiB) its own reserve plus one provisional agent when lower.
     */
    static long hostReserveBytes(long total) {
        if (total > 0 && total < 12 * GIB) {
            long small = Math.clamp(total / 2, GIB, 8 * GIB);
            return Math.min(HOST_MEMORY_RESERVE_BYTES, small + PROVISIONAL_AGENT_BYTES);
        }
        return HOST_MEMORY_RESERVE_BYTES;
    }

    /**
     * The budget {@code agents.memoryBudgetMb} resolves to: absent = the
     * recommended auto value, 0 = off, else the value in MB.
     */
    static long resolveBudget(Object setting) {
        if (setting instanceof Number n) {
            return n.longValue() <= 0 ? 0 : n.longValue() * MIB;
        }
        return SettingsService.recommendedBudgetBytes(SettingsService.totalMemoryBytes());
    }

    /**
     * Starts the 5 s sweep ({@code INTENTD_TREE_SAMPLE_MS} shortens it for
     * tests).
     */
    void start() {
        long every = 5_000;
        String env = System.getenv("INTENTD_TREE_SAMPLE_MS");
        if (env != null) {
            try {
                every = Math.max(50, Long.parseLong(env.strip()));
            } catch (NumberFormatException ignored) {
                // The default.
            }
        }
        long period = every;
        Thread.ofVirtual()
                .name("tree-memory")
                .start(() -> {
                    while (true) {
                        try {
                            Thread.sleep(period);
                            sweep();
                        } catch (InterruptedException e) {
                            return;
                        } catch (RuntimeException e) {
                            LOG.warning("tree memory sweep failed: " + e.getMessage());
                        }
                    }
                });
    }

    Sample last() {
        return last;
    }

    long peak() {
        return peak;
    }

    /** One sweep of the descendant tree. */
    synchronized Sample sweep() {
        var rss = new HashMap<Long, Long>();
        var parent = new HashMap<Long, Long>();
        long self = ProcessHandle.current().pid();
        ProcessHandle.current()
                .descendants()
                .forEach(h -> {
                    Long bytes = AgentMemory.rssBytes(h.pid());
                    if (bytes != null) {
                        rss.put(h.pid(), bytes);
                        parent.put(h.pid(), h.parent()
                                             .map(ProcessHandle::pid)
                                             .orElse(0L));
                    }
                });
        var roots = new HashMap<Long, String>();
        agentRoots.get().forEach((agent, pid) -> roots.put(pid, agent));
        var perAgent = new HashMap<String, Long>();
        long total = 0;
        for (var e : rss.entrySet()) {
            total += e.getValue();
            long p = e.getKey();
            for (int depth = 0;
                 depth < 64 && p != 0 && p != self;
                 depth++) {
                String agent = roots.get(p);
                if (agent != null) {
                    perAgent.merge(agent, e.getValue(), Long::sum);
                    break;
                }
                p = parent.getOrDefault(p, 0L);
            }
        }
        long agentBytes = perAgent.values()
                .stream()
                .mapToLong(Long::longValue)
                .sum();
        long agentCount = roots.keySet()
                               .stream()
                               .filter(rss::containsKey)
                               .count();
        var s = new Sample(total, rss.size(), ++seq,
                available(), agentBytes, agentCount, Map.copyOf(perAgent));
        peak = Math.max(peak, total);
        last = s;
        return s;
    }

    /**
     * Linux {@code MemAvailable}; {@code INTENTD_TEST_HOST_AVAILABLE_BYTES} is a
     * Java test seam standing in for a host short of memory.
     */
    static Long available() {
        String seam = System.getenv("INTENTD_TEST_HOST_AVAILABLE_BYTES");
        if (seam != null) {
            try {
                return Long.parseLong(seam.strip());
            } catch (NumberFormatException ignored) {
                // The host's value.
            }
        }
        try {
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                if (line.startsWith("MemAvailable:")) {
                    return Long.parseLong(line.substring(13)
                            .strip()
                            .replace("kB", "")
                            .strip())
                            * 1024;
                }
            }
        } catch (IOException | NumberFormatException e) {
            // Unknown: the tree-only criterion.
        }
        return null;
    }

    /** {@code charged_bytes}. */
    static long charged(long sampled, long pending) {
        return Math.max(0, sampled + pending);
    }

    /**
     * {@code budget_denies}: the charged bytes when the budget refuses one more
     * spawn with {@code live} processes registered, else -1 (no budget, no
     * sample yet, or admitted).
     */
    synchronized long denies(int live) {
        Sample s = last;
        if (budgetBytes <= 0 || s == null) {
            return -1;
        }
        if (pendingSeq != s.seq()) {
            pendingSeq = s.seq();
            pendingBytes = 0;
        }
        long charged = charged(s.memoryBytes(), pendingBytes);
        boolean admits = live == 0
                || charged < budgetBytes
                || (s.available() != null && s.available() >= hostReserveBytes);
        return admits ? -1 : charged;
    }

    /** {@code budget_adjust}: +1 per admission, -1 per release. */
    synchronized void adjust(int agents) {
        if (budgetBytes > 0) {
            pendingBytes += agents * PROVISIONAL_AGENT_BYTES;
        }
    }

    /**
     * {@code budget_credit_extra_bytes}: an evicted agent's attributed size
     * beyond the provisional credit.
     */
    synchronized void creditExtra(long bytes) {
        if (budgetBytes > 0 && bytes > 0) {
            pendingBytes -= bytes;
        }
    }

    /**
     * {@code budget_status}'s charged bytes without perturbing the correction,
     * or null before the first sample.
     */
    synchronized Long chargedNow() {
        Sample s = last;
        if (s == null) {
            return null;
        }
        return pendingSeq == s.seq() ? charged(s.memoryBytes(), pendingBytes) : s.memoryBytes();
    }

    long attributed(String agentId) {
        Sample s = last;
        return s == null ? 0 : s.perAgent().getOrDefault(agentId, 0L);
    }
}
