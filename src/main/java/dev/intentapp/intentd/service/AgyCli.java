package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Logger;

import dev.intentapp.intentd.service.AdapterProbe.CliOutput;

/**
 * intentd's {@code agy_cli}: {@code agy acp} needs agy 1.5.6 or newer; an
 * older agy is updated once ({@code agy update}, 5 min), single-flight per
 * binary, and a failed update is remembered for 10 minutes.
 */
final class AgyCli {
    private AgyCli() {}

    private static final Logger LOG = Logger.getLogger(AgyCli.class.getName());

    static final String MIN_VERSION = "1.5.6";
    static final long[] MIN_VERSION_TRIPLE = {1, 5, 6};
    static final Duration VERSION_TIMEOUT = Duration.ofSeconds(10);
    static final Duration UPDATE_TIMEOUT = Duration.ofSeconds(300);
    static final long FAILURE_TTL_MS = 600_000;
    static final int OUTPUT_TAIL = 400;

    private record Failure(long atMs, String reason) {}

    private static final Map<Path, ReentrantLock> LOCKS = new ConcurrentHashMap<>();
    private static final Map<Path, Failure> FAILURES = new HashMap<>();

    private static boolean atLeastMin(long[] v) {
        for (int i = 0; i < 3; i++) {
            int c = Long.compareUnsigned(v[i], MIN_VERSION_TRIPLE[i]);
            if (c != 0) {
                return c > 0;
            }
        }
        return true;
    }

    private static String fmt(long[] v) {
        return Long.toUnsignedString(v[0])
                + "."
                + Long.toUnsignedString(v[1])
                + "."
                + Long.toUnsignedString(v[2]);
    }

    private static Map<String, String> env(Path binary) {
        return Map.of("PATH", ProviderDiscovery.spawnPath(binary.toAbsolutePath()));
    }

    static long[] version(Path binary) {
        try {
            var out = AdapterProbe.runCli(List.of(binary.toString(), "--version"),
                    env(binary), null, VERSION_TIMEOUT);
            if (out == null || out.status() != 0) {
                return null;
            }
            return ProviderDiscovery.parseCliVersion(out.stdout());
        } catch (IOException e) {
            return null;
        }
    }

    /** {@code ensure_current}: null when usable, else the failure reason. */
    static String ensureCurrent(Path binary) {
        long[] found = version(binary);
        if (found == null || atLeastMin(found)) {
            return null;
        }
        ReentrantLock lock = LOCKS.computeIfAbsent(binary, k -> new ReentrantLock());
        lock.lock();
        try {
            found = version(binary);
            if (found == null || atLeastMin(found)) {
                return null;
            }
            String recent = recentFailure(binary);
            if (recent != null) {
                return recent;
            }
            String foundText = fmt(found);
            LOG.info("updating agy for agy acp: " + binary + " " + foundText);
            String detail;
            String err = update(binary);
            if (err == null) {
                long[] now = version(binary);
                if (now == null) {
                    return null;
                }
                if (atLeastMin(now)) {
                    synchronized (FAILURES) {
                        FAILURES.remove(binary);
                    }
                    return null;
                }
                detail = "agy update finished, but the version is still " + fmt(now);
            } else {
                detail = err;
            }
            String reason = "Antigravity needs agy "
                    + MIN_VERSION
                    + " or newer for `agy acp`; found "
                    + foundText
                    + " at "
                    + binary
                    + ". Automatic update failed ("
                    + detail
                    + "). Run `agy update` on the daemon host, then retry.";
            synchronized (FAILURES) {
                FAILURES.put(binary, new Failure(System.currentTimeMillis(), reason));
            }
            return reason;
        } finally {
            lock.unlock();
        }
    }

    private static String update(Path binary) {
        CliOutput out;
        try {
            out = AdapterProbe.runCli(List.of(binary.toString(), "update"),
                    env(binary), null, UPDATE_TIMEOUT);
        } catch (IOException e) {
            return "could not start agy update: " + FileService.ioText(e);
        }
        if (out == null) {
            return "agy update timed out after " + UPDATE_TIMEOUT.toSeconds() + "s";
        }
        if (out.status() == 0) {
            return null;
        }
        String text = SkillService.rustTrim(out.stdout() + out.stderr());
        int count = text.codePointCount(0, text.length());
        String tail = count > OUTPUT_TAIL ? text.substring(text.offsetByCodePoints(0, count - OUTPUT_TAIL - 1)) : text;
        return "agy update exited with " + AdapterProbe.exitStatusText(out.status()) + ": " + tail;
    }

    private static String recentFailure(Path binary) {
        synchronized (FAILURES) {
            Failure f = FAILURES.get(binary);
            if (f == null) {
                return null;
            }
            if (System.currentTimeMillis() - f.atMs() < FAILURE_TTL_MS) {
                return f.reason();
            }
            FAILURES.remove(binary);
            return null;
        }
    }

    /** {@code last_update_failure}: the newest unexpired failure. */
    static String lastUpdateFailure() {
        synchronized (FAILURES) {
            Failure best = null;
            long now = System.currentTimeMillis();
            for (Failure f : FAILURES.values()) {
                if (now - f.atMs() < FAILURE_TTL_MS && (best == null || f.atMs() > best.atMs())) {
                    best = f;
                }
            }
            return best == null ? null : best.reason();
        }
    }
}
