package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.stream.Stream;

/**
 * Per-agent stderr logs ({@code agent_logs.rs}, STAB-53): a provider child's
 * stderr is appended to {@code <data-dir>/agent-logs/<agent-id>/<YYYY-MM-DD>.log}
 * (UTC), so a child that dies mid-turn leaves a trace; files older than 7 days
 * are swept hourly, and an emptied agent folder goes.
 */
public final class AgentLogs {
    private AgentLogs() {}

    static final int RETENTION_DAYS = 7;

    private static volatile Path root;

    /** Called once at startup with the data directory; starts the hourly sweep. */
    public static void useDataDir(Path dataDir) {
        root = dataDir.resolve("agent-logs");
        Thread.ofVirtual()
                .name("agent-logs-sweep")
                .start(() -> {
                    while (true) {
                        sweep();
                        try {
                            Thread.sleep(Duration.ofHours(1));
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                });
    }

    /** The agent's log folder, or null before startup. */
    static Path dir(String agentId) {
        Path r = root;
        return r == null
                        || agentId == null
                        || agentId.isEmpty()
                        || agentId.contains("/")
                ? null
                : r.resolve(agentId);
    }

    /** Appends one stderr line to today's file of {@code dir}. */
    static void append(Path dir, byte[] line) {
        if (dir == null) {
            return;
        }
        try {
            Files.createDirectories(dir);
            Path file = dir.resolve(LocalDate.now(ZoneOffset.UTC) + ".log");
            byte[] out = new byte[line.length + 1];
            System.arraycopy(line, 0, out, 0, line.length);
            out[line.length] = '\n';
            Files.write(file, out, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException | RuntimeException e) {
            // Logging is best effort.
        }
    }

    /** {@code sweep_agent_logs}: files past the retention and emptied folders go. */
    static void sweep() {
        Path r = root;
        if (r == null || !Files.isDirectory(r)) {
            return;
        }
        Instant cutoff = Instant.now().minus(Duration.ofDays(RETENTION_DAYS));
        try (Stream<Path> agents = Files.list(r)) {
            for (Path agent : agents.toList()) {
                if (!Files.isDirectory(agent)) {
                    continue;
                }
                try (Stream<Path> files = Files.list(agent)) {
                    for (Path f : files.toList()) {
                        if (f.getFileName()
                             .toString()
                             .endsWith(".log")
                                && Files.getLastModifiedTime(f)
                                .toInstant()
                                .isBefore(cutoff)) {
                            Files.deleteIfExists(f);
                        }
                    }
                }
                try (Stream<Path> left = Files.list(agent)) {
                    if (left.findAny().isEmpty()) {
                        Files.deleteIfExists(agent);
                    }
                }
            }
        } catch (IOException e) {
            // Retried at the next sweep.
        }
    }

    /** The text of an agent's log files, oldest first (for diagnostics). */
    static String read(String agentId) {
        Path d = dir(agentId);
        if (d == null || !Files.isDirectory(d)) {
            return "";
        }
        var sb = new StringBuilder();
        try (Stream<Path> files = Files.list(d)) {
            for (Path f : files.sorted().toList()) {
                sb.append(Files.readString(f, StandardCharsets.UTF_8));
            }
        } catch (IOException e) {
            return sb.toString();
        }
        return sb.toString();
    }
}
