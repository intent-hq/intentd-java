package dev.intentapp.intentd.service;

import java.lang.Thread.State;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.atomic.AtomicBoolean;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * {@code debug.sampleStacks} ({@code stack_sample.rs}): a point-in-time
 * sample of the daemon's own thread stacks. Port difference: the JVM has no
 * SIGPROF CPU-time profiler here, so each tick records the stacks of the
 * runnable platform threads (blocked, waiting and parked threads accumulate
 * no samples, as idle threads do in the original).
 */
final class DebugStacks {
    static final long MIN_DURATION_MS = 100;
    static final long MAX_DURATION_MS = 10_000;
    static final long DEFAULT_DURATION_MS = 1_000;
    static final long MIN_FREQUENCY_HZ = 1;
    static final long MAX_FREQUENCY_HZ = 250;
    static final long DEFAULT_FREQUENCY_HZ = 99;

    private static final AtomicBoolean SAMPLING = new AtomicBoolean();

    void register(Router router) {
        router.register("debug.sampleStacks", (p, c) -> {
            for (String name : List.of("durationMs", "frequencyHz")) {
                Object v = p.raw().get(name);
                if (v != null && !(v instanceof Number)) {
                    throw RpcException.invalidParams("invalid params: " + name + " must be a number");
                }
            }
            return sample(CatalogPage.optInt(p.raw(), "durationMs"), CatalogPage.optInt(p.raw(), "frequencyHz"));
        });
    }

    record Key(String threadName, long threadId, List<String> frames) {}

    Map<String, Object> sample(Long durationMs, Long frequencyHz) {
        long duration = Math.clamp(durationMs == null ? DEFAULT_DURATION_MS : durationMs, MIN_DURATION_MS, MAX_DURATION_MS);
        long frequency = Math.clamp(frequencyHz == null ? DEFAULT_FREQUENCY_HZ : frequencyHz, MIN_FREQUENCY_HZ, MAX_FREQUENCY_HZ);
        if (!SAMPLING.compareAndSet(false, true)) {
            throw RpcException.internal("a stack sampling session is already in progress");
        }
        try {
            var counts = new HashMap<Key, Long>();
            long interval = Math.max(1, 1000 / frequency);
            long end = System.currentTimeMillis() + duration;
            Thread self = Thread.currentThread();
            while (System.currentTimeMillis() < end) {
                for (var e : Thread.getAllStackTraces().entrySet()) {
                    Thread t = e.getKey();
                    if (t == self || t.getState() != State.RUNNABLE || e.getValue().length == 0) {
                        continue;
                    }
                    var frames = new ArrayList<String>();
                    for (var f : e.getValue()) {
                        frames.add(f.getClassName()
                                + "."
                                + f.getMethodName()
                                + (f.getFileName() != null && f.getLineNumber() >= 0
                                        ? " ("
                                                + f.getFileName()
                                                + ":"
                                                + f.getLineNumber()
                                                + ")"
                                        : ""));
                    }
                    counts.merge(new Key(t.getName(), t.threadId(), frames),
                            1L, Long::sum);
                }
                try {
                    Thread.sleep(interval);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            var entries = new ArrayList<>(counts.entrySet());
            entries.sort((a, b) -> {
                int c = Long.compare(b.getValue(), a.getValue());
                return c != 0 ? c : Long.compare(a.getKey().threadId(),
                        b.getKey().threadId());
            });
            long total = entries.stream()
                                .mapToLong(Entry::getValue)
                                .sum();
            var out = new StringBuilder("intentd stack sample — "
                    + total
                    + " samples, "
                    + entries.size()
                    + " distinct stacks ("
                    + duration
                    + " ms at "
                    + frequency
                    + " Hz, CPU-time sampling: idle/blocked threads accumulate no samples)\n");
            if (entries.isEmpty()) {
                out.append("\nNo samples were captured — the daemon consumed no measurable CPU time during the sampling window.\n");
            }
            for (var e : entries) {
                out.append("\n")
                   .append(e.getValue())
                   .append(" samples — thread \"")
                   .append(e.getKey().threadName())
                   .append("\" (id ")
                   .append(e.getKey().threadId())
                   .append("):\n");
                int depth = 0;
                for (String frame : e.getKey().frames()) {
                    out.append(String.format("  %3d: %s%n", depth++, frame));
                }
            }
            var result = new LinkedHashMap<String, Object>();
            result.put("report", out.toString());
            result.put("durationMs", duration);
            result.put("frequencyHz", frequency);
            result.put("sampleCount", total);
            result.put("distinctStacks", (long) entries.size());
            return result;
        } finally {
            SAMPLING.set(false);
        }
    }
}
