package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.nio.file.StandardWatchEventKinds.ENTRY_CREATE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_DELETE;
import static java.nio.file.StandardWatchEventKinds.ENTRY_MODIFY;

/**
 * OS file events for a folder-set watcher (intentd's skill and specialist
 * watchers: {@code notify} events with a 500 ms debounce). The folders from
 * {@code dirs} — each with its sub-folders to {@code depth} levels, or, when
 * missing, its nearest existing ancestor so its creation is seen — are watched
 * (inotify on Linux, the JDK service elsewhere); a change wakes {@link #await}
 * {@link #DEBOUNCE_MS} after the last event of a burst. The caller re-checks
 * on each wake and on a slow safety timeout, and calls {@link #refresh} so the
 * watched set follows new and removed folders.
 */
final class DirTrigger {
    static final long DEBOUNCE_MS = 500;

    private final Supplier<Collection<Path>> dirs;
    private final int depth;
    private final Map<Path, WatchKey> keys = new HashMap<>();
    private WatchService service;
    private long dirtyAt;
    private boolean dirty;

    DirTrigger(String name, Supplier<Collection<Path>> dirs, int depth) {
        this.dirs = dirs;
        this.depth = depth;
        try {
            WatchService inotify = InotifyWatchService.open();
            service = inotify != null ? inotify : FileSystems.getDefault().newWatchService();
        } catch (IOException | RuntimeException e) {
            service = null;
            return;
        }
        Thread.ofPlatform()
                .daemon()
                .name(name + "-events")
                .start(this::events);
    }

    private void events() {
        while (true) {
            WatchKey key;
            try {
                key = service.take();
            } catch (InterruptedException | RuntimeException e) {
                return;
            }
            key.pollEvents();
            key.reset();
            synchronized (this) {
                dirty = true;
                dirtyAt = System.nanoTime();
                notifyAll();
            }
        }
    }

    /**
     * Waits for a debounced change, at most {@code timeoutMs}; true when a
     * change woke it.
     */
    synchronized boolean await(long timeoutMs) throws InterruptedException {
        long end = System.nanoTime() + timeoutMs * 1_000_000L;
        while (true) {
            long now = System.nanoTime();
            if (dirty) {
                long quietFor = now - dirtyAt;
                if (quietFor >= DEBOUNCE_MS * 1_000_000L) {
                    dirty = false;
                    return true;
                }
                wait(Math.max(1, DEBOUNCE_MS - quietFor / 1_000_000L));
                continue;
            }
            if (now >= end) {
                return false;
            }
            wait(Math.max(1, (end - now) / 1_000_000L));
        }
    }

    /** Re-registers the watched folders for the current set. */
    void refresh() {
        if (service == null) {
            return;
        }
        var want = new HashSet<Path>();
        for (Path d : dirs.get()) {
            if (d == null) {
                continue;
            }
            Path dir = d.toAbsolutePath().normalize();
            if (Files.isDirectory(dir)) {
                try (Stream<Path> walk = Files.walk(dir, depth)) {
                    walk.filter(Files::isDirectory).forEach(want::add);
                } catch (IOException | RuntimeException e) {
                    want.add(dir);
                }
            } else {
                Path up = dir.getParent();
                while (up != null && !Files.isDirectory(up)) {
                    up = up.getParent();
                }
                if (up != null) {
                    want.add(up);
                }
            }
        }
        synchronized (keys) {
            Set<Path> gone = new HashSet<>(keys.keySet());
            gone.removeAll(want);
            for (Path p : gone) {
                WatchKey k = keys.remove(p);
                if (k != null) {
                    k.cancel();
                }
            }
            for (Path p : want) {
                if (keys.containsKey(p)) {
                    continue;
                }
                try {
                    WatchKey k = service instanceof InotifyWatchService inotify ? inotify.register(p) : p.register(service, ENTRY_CREATE, ENTRY_DELETE, ENTRY_MODIFY);
                    keys.put(p, k);
                } catch (IOException | RuntimeException e) {
                    // an unwatchable folder is still seen by the safety poll
                }
            }
        }
    }

    boolean active() {
        return service != null;
    }

    /** For tests and diagnostics: the watched folder count. */
    int watched() {
        synchronized (keys) {
            return keys.size();
        }
    }

    static long safetyMs(boolean active) {
        return active ? TimeUnit.SECONDS.toMillis(30) : 2000;
    }
}
