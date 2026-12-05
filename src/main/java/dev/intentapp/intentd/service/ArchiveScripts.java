package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.logging.Logger;

import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The repo config's {@code archiveScript} (intent-hq/intent#8850), ported from
 * intentd's {@code archive_script.rs} and {@code archive_runner.rs}: it runs
 * once when a workspace leaves Active (archive, or delete / retire of an
 * active workspace) with {@code /bin/sh <file>} in the worktree, the setup
 * variables and the enhanced PATH, output to a private log, a 10-minute
 * timeout that kills the process tree. A per-workspace gate makes delete and
 * retire wait for a run in progress; a failure is shown on the workspace card.
 */
final class ArchiveScripts {
    private static final Logger LOG = Logger.getLogger(ArchiveScripts.class.getName());

    static final Duration TIMEOUT = Duration.ofSeconds(600);
    static final int OUTPUT_TAIL_BYTES = 4096;

    enum Trigger {
        ARCHIVE,
        DELETE,
        RETIRE
    }

    /** {@code ArchiveScriptOutcome} as its failure message (null: none). */
    record Outcome(boolean ran, String failure) {}

    record Claim(
            String workspaceId,
            Trigger trigger,
            Path worktree,
            String script,
            String repoPath,
            String branch,
            String sourceBranch,
            Semaphore gate) {}

    private final Map<String, Semaphore> gates = new ConcurrentHashMap<>();
    private final BiConsumer<String, String> statusMessage;

    ArchiveScripts(BiConsumer<String, String> statusMessage) {
        this.statusMessage = statusMessage;
    }

    private Semaphore gate(String ws) {
        return gates.computeIfAbsent(ws, k -> new Semaphore(1));
    }

    /**
     * {@code claim_archive_script}: null when there is nothing to run; the gate
     * is taken now, so a delete right after waits for the run.
     */
    Claim claim(WorkspaceRow w, Trigger trigger) {
        if (w.flag("plain_folder") || w.flag("skip_worktree") || w.flag("is_remote")) {
            return null;
        }
        Path worktree = GitService.worktreePath(w);
        if (worktree == null || !Files.isDirectory(worktree)) {
            return null;
        }
        String script = RepoConfigFile.read(worktree).get("archiveScript") instanceof String s ? SetContentRules.trimUnicode(s) : "";
        if (script.isEmpty()) {
            return null;
        }
        Semaphore gate = gate(w.id());
        gate.acquireUninterruptibly();
        return new Claim(
                w.id(),
                trigger,
                worktree,
                script,
                orEmpty(w.str("repository_path")),
                orEmpty(w.str("branch")),
                orEmpty(w.str("base_ref")),
                gate);
    }

    /** {@code run_claimed_archive_script}: releases the gate when done. */
    Outcome run(Claim c, boolean reportOnCard) {
        try {
            LOG.info("executing archive script: workspace=" + c.workspaceId() + " trigger=" + c.trigger()
                    .name()
                    .toLowerCase());
            Outcome outcome = execute(c);
            if (reportOnCard && outcome.failure() != null) {
                try {
                    statusMessage.accept(c.workspaceId(), outcome.failure());
                } catch (RuntimeException e) {
                    LOG.warning("archive script failure could not be shown on the workspace card: " + e);
                }
            }
            return outcome;
        } finally {
            c.gate().release();
        }
    }

    /** Run in the background (the archive path). */
    void runLater(Claim c) {
        Thread.ofVirtual()
                .name("archive-script-" + c.workspaceId())
                .start(() -> run(c, true));
    }

    /** {@code wait_for_archive_script}. */
    void waitFor(String ws) {
        Semaphore gate = gate(ws);
        gate.acquireUninterruptibly();
        gate.release();
    }

    void forget(String ws) {
        gates.remove(ws);
    }

    private Outcome execute(Claim c) {
        Path dir = c.worktree().resolve(".intent");
        try {
            if (Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                    LOG.warning("archive script skipped: cannot use the .intent directory: not a real directory (symlink or file)");
                    return new Outcome(false, "Archive script could not start.");
                }
            } else {
                Files.createDirectories(dir);
                try {
                    Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
                } catch (IOException | UnsupportedOperationException e) {
                    // best effort
                }
            }
        } catch (IOException e) {
            LOG.warning("archive script skipped: cannot use the .intent directory: " + e);
            return new Outcome(false, "Archive script could not start.");
        }
        String id = UUID.randomUUID()
                        .toString()
                        .replace("-", "");
        Path script = dir.resolve("archive-" + id + ".sh");
        Path log = dir.resolve("archive-" + id + ".log");
        try {
            return spawnAndWait(c, script, log);
        } finally {
            String tail = readTail(log);
            if (!tail.isEmpty()) {
                LOG.info("archive script output: " + tail);
            }
            try {
                Files.deleteIfExists(script);
                Files.deleteIfExists(log);
            } catch (IOException e) {
                // best effort
            }
        }
    }

    private Outcome spawnAndWait(Claim c, Path script, Path log) {
        try {
            Files.createFile(script, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            Files.writeString(script, c.script());
        } catch (IOException e) {
            LOG.warning("failed to write archive script to private file: " + e);
            return new Outcome(false, "Archive script could not start.");
        }
        var pb = new ProcessBuilder(Workloads.wrap(Kind.ARCHIVE, List.of("/bin/sh", script.toString())));
        pb.directory(c.worktree().toFile());
        var env = pb.environment();
        env.put("MAIN_CHECKOUT", c.repoPath());
        env.put("WORKTREE_PATH", c.worktree().toString());
        env.put("BRANCH_NAME", c.branch());
        env.put("SOURCE_BRANCH", c.sourceBranch());
        String path = ScriptRuns.enhancedShellPath();
        if (path != null) {
            env.put("PATH", path);
        }
        pb.redirectInput(Redirect.from(new File("/dev/null")));
        pb.redirectOutput(log.toFile());
        pb.redirectErrorStream(true);
        Process p;
        try {
            p = pb.start();
        } catch (IOException e) {
            LOG.warning("failed to spawn archive script: " + e);
            return new Outcome(false, "Archive script could not start.");
        }
        try {
            if (!p.waitFor(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                p.descendants().forEach(ProcessHandle::destroyForcibly);
                p.destroyForcibly();
                return new Outcome(true, "Archive script timed out after " + TIMEOUT.toMinutes() + " minutes.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            p.descendants().forEach(ProcessHandle::destroyForcibly);
            p.destroyForcibly();
            return new Outcome(true, "Archive script failed.");
        }
        int code = p.exitValue();
        if (code == 0) {
            return new Outcome(true, null);
        }
        return new Outcome(true, "Archive script failed (exit code " + code + ").");
    }

    private static String readTail(Path log) {
        try {
            byte[] bytes = Files.readAllBytes(log);
            int start = Math.max(0, bytes.length - OUTPUT_TAIL_BYTES);
            return SetContentRules.trimUnicode(new String(Arrays.copyOfRange(bytes, start, bytes.length), StandardCharsets.UTF_8));
        } catch (IOException e) {
            return "";
        }
    }

    private static String orEmpty(String s) {
        return s == null ? "" : s;
    }
}
