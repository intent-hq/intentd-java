package dev.intentapp.intentd.service;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.logging.Logger;

/**
 * Host suspend and resume detection by clock skew (intentd suspend.rs): a 1 s
 * sampler compares the monotonic clock with the wall clock between ticks.
 * Awake, the two advance together; across a suspend the wall clock jumps far
 * more than the monotonic one, and {@code wall - mono} is the suspend length.
 * A skew at or over the threshold records a suspend interval and notifies the
 * resume listeners (a wake). The turn driver asks whether a suspend overlapped
 * a turn's window ({@link #didSuspendOverlap}).
 */
public final class SuspendTracker {
    private static final Logger LOG = Logger.getLogger(SuspendTracker.class.getName());

    /** {@code MAX_SUSPEND_INTERVALS}. */
    static final int MAX_SUSPEND_INTERVALS = 64;

    /**
     * One recorded suspend: monotonic start and end of the tick that saw it,
     * and its length.
     */
    private record Interval(long monoStart, long monoEnd, long suspendNanos) {}

    private final ArrayDeque<Interval> intervals = new ArrayDeque<>();
    private final List<Consumer<Long>> listeners = new CopyOnWriteArrayList<>();

    /**
     * {@code INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS}: an e2e seam; every
     * window counts as overlapping a suspend of that length.
     */
    private final long forcedOverlapSecs;

    private SuspendTracker(long forcedOverlapSecs) {
        this.forcedOverlapSecs = forcedOverlapSecs;
    }

    /**
     * {@code spawn_suspend_detector}: starts the sampler with a threshold of at
     * least 1 s.
     */
    public static SuspendTracker start(long thresholdSeconds) {
        long forced = 0;
        String seam = System.getenv("INTENTD_TEST_FORCE_SUSPEND_OVERLAP_SECS");
        if (seam != null) {
            try {
                forced = Math.max(0, Long.parseLong(seam.strip()));
            } catch (NumberFormatException ignored) {
                // No seam.
            }
        }
        var tracker = new SuspendTracker(forced);
        long threshold = Math.max(1, thresholdSeconds) * 1_000_000_000L;
        LOG.info("suspend/wake detector started (threshold " + Math.max(1, thresholdSeconds) + " s)");
        Thread.ofVirtual()
                .name("suspend-detector")
                .start(() -> {
                    long lastMono = System.nanoTime();
                    long lastWall = System.currentTimeMillis();
                    while (true) {
                        try {
                            Thread.sleep(1000);
                        } catch (InterruptedException e) {
                            return;
                        }
                        long mono = System.nanoTime();
                        long wall = System.currentTimeMillis();
                        long monoDelta = Math.max(0, mono - lastMono);
                        // A backwards wall step (an NTP correction) is a zero delta, so no skew.
                        long wallDelta = Math.max(0, wall - lastWall) * 1_000_000L;
                        long skew = Math.max(0, wallDelta - monoDelta);
                        if (skew >= threshold) {
                            tracker.recordSuspend(lastMono, mono, skew);
                        }
                        lastMono = mono;
                        lastWall = wall;
                    }
                });
        return tracker;
    }

    /** {@code record_suspend}: keeps the interval and notifies a wake. */
    void recordSuspend(long monoStart, long monoEnd, long suspendNanos) {
        synchronized (intervals) {
            intervals.addLast(new Interval(monoStart, monoEnd, suspendNanos));
            while (intervals.size() > MAX_SUSPEND_INTERVALS) {
                intervals.removeFirst();
            }
        }
        LOG.info("host wake detected after a suspend of about " + suspendNanos / 1_000_000_000L + " s");
        for (var l : listeners) {
            try {
                l.accept(suspendNanos);
            } catch (RuntimeException e) {
                LOG.warning("resume listener failed: " + e.getMessage());
            }
        }
    }

    /** Subscribes to wakes (the suspend length in nanoseconds). */
    public void onResume(Consumer<Long> listener) {
        listeners.add(listener);
    }

    /**
     * {@code did_suspend_overlap}: the length of a suspend whose tick overlaps
     * the monotonic window {@code [startNanos, endNanos]}, else -1.
     */
    long didSuspendOverlap(long startNanos, long endNanos) {
        if (forcedOverlapSecs > 0) {
            return forcedOverlapSecs * 1_000_000_000L;
        }
        synchronized (intervals) {
            for (var i : intervals) {
                if (i.monoEnd() >= startNanos && i.monoStart() <= endNanos) {
                    return i.suspendNanos();
                }
            }
        }
        return -1;
    }
}
