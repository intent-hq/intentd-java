package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Exit;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * The workspace setup stage (PROTOCOL §5.25, §6.5), ported from intentd's
 * {@code workspace.create} setup block, {@code run_setup_script} and {@code
 * setup_scripts}: after a create, the effective setup script (the create's
 * {@code setupScript}, else the repo config's, else the legacy row) runs in a
 * "Setup Script" terminal through a timing wrapper; {@code
 * workspace:setup:started} / {@code workspace:setup:completed} bracket it, and
 * a successful (or absent) setup starts the workspace's autoStart scripts.
 * Also {@code workspace.getSetupScript / saveSetupScript / detectProjectType /
 * generateSetupScript}.
 */
public final class SetupService {
    private static final Logger LOG = Logger.getLogger(SetupService.class.getName());

    static final String SETUP_TERMINAL_NAME = "Setup Script";
    static final String SETUP_SCRIPT_WRAPPER = "start=$(date +%s); /bin/sh \"$1\"; code=$?; elapsed=$(( $(date +%s) - start )); if [ \"$code\" -eq 0 ]; then printf '\\nSetup script completed in %ss (exit code %s)\\n' \"$elapsed\" \"$code\"; else printf '\\nSetup script failed in %ss (exit code %s)\\n' \"$elapsed\" \"$code\"; fi; exit \"$code\"";

    private final Store store;
    private final EventBus events;
    private final TerminalService terminals;
    private final ScriptService scripts;

    /** {@code WorkspaceSetupStatus} per workspace, for this daemon lifetime. */
    final Map<String, Map<String, Object>> states = new ConcurrentHashMap<>();

    public SetupService(Store store, EventBus events, TerminalService terminals,
                        ScriptService scripts) {
        this.store = store;
        this.events = events;
        this.terminals = terminals;
        this.scripts = scripts;
    }

    public void register(Router router) {
        router.register("workspace.getSetupScript", (p, c) -> Map.of("setupScript", getSetupScript(p)));
        router.register("workspace.saveSetupScript", (p, c) -> Map.of("setupScript", saveSetupScript(p)));
        router.register("workspace.detectProjectType",
                (p, c) -> {
                    var out = new LinkedHashMap<String, Object>();
                    out.put("projectType", detect(repo(workspaceId(p))));
                    return out;
                });
        router.register(
                "workspace.generateSetupScript",
                (p, c) ->
                        Map.of("setupScript", generate(detect(repo(workspaceId(p))))));
    }

    // ---- setupScript methods ------------------------------------------------------------------

    private static String workspaceId(Params p) {
        if (p.raw().get("workspaceId") instanceof String id && !id.isEmpty()) {
            return id;
        }
        throw RpcException.invalidParams("Missing required parameter: workspaceId");
    }

    private WorkspaceRow row(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
    }

    private Path repo(String id) {
        return GitService.worktreePath(row(id));
    }

    static Map<String, Object> setupScript(String script, String projectType, long updatedAt,
            String generatedBy) {
        var m = new LinkedHashMap<String, Object>();
        m.put("script", script);
        if (projectType != null) {
            m.put("projectType", projectType);
        }
        m.put("updatedAt", updatedAt);
        if (generatedBy != null) {
            m.put("generatedBy", generatedBy);
        }
        return m;
    }

    /** The legacy {@code setup_script} row column, or null. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> legacy(WorkspaceRow w) {
        String raw = w.str("setup_script");
        if (raw == null) {
            return null;
        }
        try {
            return Json.parse(raw) instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
        } catch (ParseException e) {
            return null;
        }
    }

    private static String repoSetupScript(Path repo) {
        return repo != null && RepoConfigFile.read(repo).get("setupScript") instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    private Map<String, Object> getSetupScript(Params p) {
        WorkspaceRow w = row(workspaceId(p));
        Path repo = GitService.worktreePath(w);
        String script = repoSetupScript(repo);
        if (script != null) {
            long updatedAt;
            try {
                updatedAt = Files.getLastModifiedTime(RepoConfigFile.file(repo)).toMillis();
            } catch (IOException e) {
                updatedAt = 0;
            }
            return setupScript(script, null, updatedAt, "user");
        }
        Map<String, Object> old = legacy(w);
        return old != null ? old : setupScript("", null, 0, null);
    }

    private Map<String, Object> saveSetupScript(Params p) {
        String id = workspaceId(p);
        if (!(p.raw().get("script") instanceof String script)) {
            throw RpcException.invalidParams("Missing required parameter: script");
        }
        Path repo = repo(id);
        if (repo == null) {
            throw RpcException.invalidParams("invalid params: workspace has no worktreePath or repositoryPath; cannot persist setup script");
        }
        var patch = new LinkedHashMap<String, Object>();
        patch.put("setupScript", script.isEmpty() ? null : script);
        RepoConfigFile.merge(repo, patch);
        return setupScript(script, null, System.currentTimeMillis(), "user");
    }

    /** {@code setup_scripts::detect}: later manifests win. */
    static String detect(Path dir) {
        if (dir == null) {
            return null;
        }
        String detected = null;
        if (Files.exists(dir.resolve("package.json"))) {
            detected = "node";
        }
        if (Files.exists(dir.resolve("requirements.txt")) || Files.exists(dir.resolve("pyproject.toml"))) {
            detected = "python";
        }
        if (Files.exists(dir.resolve("go.mod"))) {
            detected = "go";
        }
        if (Files.exists(dir.resolve("Cargo.toml"))) {
            detected = "rust";
        }
        if (Files.exists(dir.resolve("Gemfile"))) {
            detected = "ruby";
        }
        return detected;
    }

    /** {@code setup_scripts::template_for}. */
    static String template(String projectType) {
        String header = "#!/usr/bin/env bash\nset -euo pipefail\n# Available variables: $MAIN_CHECKOUT, $WORKTREE_PATH, $BRANCH_NAME, $SOURCE_BRANCH\n\n";
        String copyEnv = "# Copy environment files from the main checkout\nfor envfile in .env .env.local .env.development .env.development.local; do\n  if [ -f \"$MAIN_CHECKOUT/$envfile\" ]; then\n    cp \"$MAIN_CHECKOUT/$envfile\" \"./$envfile\"\n    echo \"Copied $envfile\"\n  fi\ndone\n\n";
        String install = projectType == null ? "echo \"Config files copied\"\n" : switch (projectType) {
                    case "node" -> "echo \"Installing dependencies...\"\nnpm install\n";
                    case "python" -> "echo \"Creating virtual environment...\"\npython3 -m venv venv\nsource venv/bin/activate\nif [ -f requirements.txt ]; then\n  pip install -r requirements.txt\nfi\n";
                    case "go" -> "echo \"Downloading Go modules...\"\ngo mod download\n";
                    case "rust" -> "echo \"Fetching Cargo dependencies...\"\ncargo fetch\n";
                    default -> "echo \"Installing gems...\"\nbundle install\n";
                };
        return header + copyEnv + install;
    }

    static Map<String, Object> generate(String projectType) {
        return setupScript(template(projectType), projectType, System.currentTimeMillis(), "agent");
    }

    // ---- the setup stage ----------------------------------------------------------------------

    /**
     * {@code record_setup_skipped} + the completion: an imported workspace runs
     * no setup stage.
     */
    void markSkipped(String ws) {
        var finished = new LinkedHashMap<String, Object>();
        finished.put("finishedAt", Ids.now());
        record(ws, "skipped", finished);
        completed(ws, false, null);
    }

    private void record(String ws, String state, Map<String, Object> extra) {
        var m = new LinkedHashMap<String, Object>();
        m.put("state", state);
        if (extra != null) {
            m.putAll(extra);
        }
        states.put(ws, m);
    }

    private void completed(String ws, boolean ranScript, Integer exitCode) {
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("ranScript", ranScript);
        if (exitCode != null) {
            data.put("exitCode", (long) exitCode);
        }
        events.publish("workspace:setup:completed", ws, data);
    }

    private void kickAutoStart(String ws) {
        // kick_auto_start(after_local_setup): a workspace whose home is on a machine or a cloud entry
        // starts them when the home's own setup finishes.
        var homes = WorkspaceService.homes;
        if (DaemonMode.orchestrator() && homes != null) {
            var h = homes.get(ws);
            if (h != null && (h.nodeId() != null || h.cloudMachineId() != null)) {
                return;
            }
        }
        Thread.ofVirtual()
                .name("autostart-" + ws)
                .start(() -> {
                    try {
                        scripts.startAutoStart(ws);
                    } catch (RuntimeException e) {
                        LOG.warning("could not start the autoStart scripts: " + ws + ": " + e);
                    }
                });
    }

    /**
     * The create's setup stage: called once the workspace row exists and
     * {@code workspace:created} is out. {@code explicit} is the create's
     * {@code setupScript} (execute-only, never persisted).
     */
    /**
     * The setup a remote agent's prepared checkout runs on its machine
     * ({@code launch.checkout.setup}): the workspace's effective script, with
     * its branch and source branch; null when it has none.
     */
    public Map<String, Object> remoteSetup(String ws) {
        WorkspaceRow w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("plain_folder")) {
            return null;
        }
        String script = repoSetupScript(GitService.worktreePath(w));
        if (script == null) {
            Map<String, Object> old = legacy(w);
            if (old != null && old.get("script") instanceof String s && !SetContentRules.trimUnicode(s).isEmpty()) {
                script = SetContentRules.trimUnicode(s);
            }
        }
        if (script == null) {
            return null;
        }
        var setup = new LinkedHashMap<String, Object>();
        setup.put("script", script);
        setup.put("branchName", orEmpty(w.str("branch")));
        setup.put("sourceBranch", orEmpty(w.str("base_ref")));
        return setup;
    }

    public void afterCreate(WorkspaceRow w, String explicit) {
        String ws = w.id();
        Path worktree = w.flag("skip_worktree") || w.flag("plain_folder")
                ? null
                : GitService.worktreePath(w);
        String script = null;
        if (worktree != null) {
            record(ws, "pending", null);
            script = explicit != null && !explicit.isEmpty()
                    ? explicit
                    : repoSetupScript(worktree);
            if (script == null) {
                Map<String, Object> old = legacy(w);
                if (old != null && old.get("script") instanceof String s && !SetContentRules.trimUnicode(s).isEmpty()) {
                    script = SetContentRules.trimUnicode(s);
                }
            }
        }
        if (script == null) {
            var finished = new LinkedHashMap<String, Object>();
            finished.put("finishedAt", Ids.now());
            record(ws, "skipped", finished);
            completed(ws, false, null);
            kickAutoStart(ws);
            return;
        }
        String body = script;
        Thread.ofVirtual()
                .name("setup-" + ws)
                .start(
                        () -> {
                            events.publish("workspace:setup:started", ws, Map.of("workspaceId", ws));
                            Integer[] exit = {null};
                            boolean ran = run(w, worktree, body, exit);
                            var finished = new LinkedHashMap<String, Object>(states.getOrDefault(ws, Map.of()));
                            finished.put("state", ran && Integer.valueOf(0).equals(exit[0]) ? "completed" : "failed");
                            if (exit[0] != null) {
                                finished.put("exitCode", (long) exit[0]);
                            }
                            finished.put("finishedAt", Ids.now());
                            states.put(ws, finished);
                            completed(ws, ran, exit[0]);
                            if (ran && Integer.valueOf(0).equals(exit[0])) {
                                kickAutoStart(ws);
                            }
                        });
    }

    /**
     * {@code run_setup_script}: write the script to a private file under the
     * worktree's {@code .intent/}, run {@code /bin/sh -c WRAPPER sh <file>} in
     * the Setup terminal, and wait for it and its output to end.
     */
    private boolean run(WorkspaceRow w, Path worktree, String script,
                        Integer[] exit) {
        String ws = w.id();
        Path intentDir = worktree.resolve(".intent");
        try {
            if (Files.exists(intentDir, LinkOption.NOFOLLOW_LINKS)) {
                if (!Files.isDirectory(intentDir, LinkOption.NOFOLLOW_LINKS)) {
                    LOG.warning("setup script execution skipped: .intent is not a real directory (symlink or file): " + ws);
                    return false;
                }
            } else {
                Files.createDirectories(intentDir);
                try {
                    Files.setPosixFilePermissions(intentDir, PosixFilePermissions.fromString("rwx------"));
                } catch (IOException | UnsupportedOperationException e) {
                    LOG.warning("failed to set .intent directory permissions: " + e);
                }
            }
        } catch (IOException e) {
            LOG.warning("failed to create .intent directory for setup script: " + e);
            return false;
        }
        Path file = intentDir.resolve("setup-" + UUID.randomUUID()
                .toString()
                .replace("-", "")
                + ".sh");
        try {
            Files.createFile(file, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            Files.write(file, script.getBytes(StandardCharsets.UTF_8), StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        } catch (IOException | UnsupportedOperationException e) {
            LOG.warning("failed to write setup script to private file: " + e);
            return false;
        }
        try {
            var spec = new Spec(ws, "/bin/sh");
            spec.workload = Kind.SCRIPT;
            spec.args = List.of("-c", SETUP_SCRIPT_WRAPPER, "sh", file.toString());
            spec.rows = 24;
            spec.cols = 80;
            spec.name = SETUP_TERMINAL_NAME;
            spec.cwd = worktree.toString();
            var env = new ArrayList<Entry<String, String>>();
            env.add(new SimpleEntry<>("MAIN_CHECKOUT", orEmpty(w.str("repository_path"))));
            env.add(new SimpleEntry<>("WORKTREE_PATH", worktree.toString()));
            env.add(new SimpleEntry<>("BRANCH_NAME", orEmpty(w.str("branch"))));
            env.add(new SimpleEntry<>("SOURCE_BRANCH", orEmpty(w.str("base_ref"))));
            String path = ScriptRuns.enhancedShellPath();
            if (path != null) {
                env.add(new SimpleEntry<>("PATH", path));
            }
            spec.env = env;
            long id;
            try {
                id = terminals.spawnStreamed(spec);
            } catch (RuntimeException e) {
                LOG.warning("failed to spawn setup script terminal: " + ws + ": " + e);
                return false;
            }
            var running = new LinkedHashMap<String, Object>();
            running.put("terminalId", PtyHost.idString(id));
            running.put("startedAt", Ids.now());
            record(ws, "running", running);
            Exit e = terminals.waitExit(id);
            exit[0] = e != null && e.observed()
                    ? e.code()
                    : null;
            return true;
        } finally {
            try {
                Files.deleteIfExists(file);
            } catch (IOException e) {
                // best effort
            }
        }
    }

    private static String orEmpty(String s) {
        return s == null ? "" : s;
    }
}
