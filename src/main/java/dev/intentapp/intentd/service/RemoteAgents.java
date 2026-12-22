package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ProcessBuilder.Redirect;
import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.logging.Logger;
import java.util.stream.Stream;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.service.AgentRuntime.RemoteHost;
import dev.intentapp.intentd.service.CheckoutTransfer.Piece;
import dev.intentapp.intentd.service.CheckoutTransfer.PieceRequest;
import dev.intentapp.intentd.service.CloudStarts.Admitted;
import dev.intentapp.intentd.service.FilePulls.RemoteSource;
import dev.intentapp.intentd.service.Homes.Home;
import dev.intentapp.intentd.service.LinkTraffic.Peer;
import dev.intentapp.intentd.service.MachineScripts.Link;
import dev.intentapp.intentd.service.NodeGit.Access;
import dev.intentapp.intentd.service.NodeGit.ForgeOpen;
import dev.intentapp.intentd.service.NodeGit.Refused;
import dev.intentapp.intentd.service.NodeGit.Remote;
import dev.intentapp.intentd.service.ProviderService.RemotePlan;
import dev.intentapp.intentd.service.RemoteMachines.ConnectFailure;
import dev.intentapp.intentd.service.RemoteMachines.Linked;
import dev.intentapp.intentd.service.RemoteMachines.Live;
import dev.intentapp.intentd.service.RemoteRouting.Route;
import dev.intentapp.intentd.service.ScriptService.HomeRuns;
import dev.intentapp.intentd.service.SecretRequests.MachineAnswer;
import dev.intentapp.intentd.service.SecretRequests.MachineSecrets;
import dev.intentapp.intentd.store.NodeLedger;
import dev.intentapp.intentd.store.RemoteLedger;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.ScriptDef;
import dev.intentapp.intentd.transport.NodeSocket;
import dev.intentapp.intentd.transport.NodeSocket.DialException;
import dev.intentapp.intentd.transport.TailcatSupervisor;

/**
 * Agents placed on exposed machines (nodes.md "Placement subset"; node-link.md
 * "Launch and agent lifecycle", "Journal and acknowledgements"): placement
 * records the agent on the machine's lease and writes its {@code base} ref at
 * the workspace's {@code HEAD}; the machine's connector binds on demand (a
 * new generation per dial, the persisted journal watermark as {@code
 * ackedSeq}), serves {@code /node/git} for the lease's agents, ingests the
 * journal in sequence and acks it. The runtime sees a remote agent as a
 * process ({@link Proxy}) that speaks ACP: {@code session/prompt} becomes a
 * {@code prompt} frame answered by {@code turnEnded}, journal notifications
 * become {@code session/update}, a destroy becomes a {@code stop}.
 */
public final class RemoteAgents implements RemoteHost {
    static final long START_TIMEOUT_MS = Long.getLong("intentd.remote.startTimeoutMs", 300_000);

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;
    private final RemoteMachines machines;
    private final WorkspaceService workspaces;
    private final AgentService agents;
    private final Map<String, Connector> connectors = new ConcurrentHashMap<>();
    private final Map<String, Proxy> proxies = new ConcurrentHashMap<>();

    public RemoteAgents(Store store, EventBus events, SecretStore secrets,
                        RemoteMachines machines, WorkspaceService workspaces, AgentService agents) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
        this.machines = machines;
        this.workspaces = workspaces;
        this.agents = agents;
        CompleteOnce.machines = this::quickComplete;
        this.homes = new Homes(store, events, this, workspaces);
        workspaces.onUnarchive(homes::onUnarchive);
        homes.resumeWarnings();
        homes.resumeMoves();
        TransferImport.placeImported = this::placeImportedWorkspace;
        ScriptService.homeRuns = new HomeRuns() {
            @Override
            public Long open(String ws, ScriptDef def, Spec spec,
                             PtyHost pty) {
                return homes.openScript(ws, def, spec, pty);
            }

            @Override
            public boolean isHomed(String ws) {
                return homes.isHomed(ws);
            }
        };
        WorkspaceService.homes = homes;
        TerminalService.homeTerminals = homes.homeTerminals;
        workspaces.onArchive(ws -> homes.stop(ws, false));
        workspaces.onRetire(ws -> homes.stop(ws, false));
        workspaces.onBeforeDelete(ws -> homes.stop(ws, true));
        agents.pulls.remote = new RemoteSource() {
            @Override
            public boolean isRemote(String agentId) {
                return !store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId)).isEmpty();
            }

            @Override
            public Piece read(String agentId, PieceRequest request) {
                return checkoutRead(agentId, request);
            }
        };
        agents.secrets.machine = new MachineSecrets() {
            @Override
            public boolean isRemote(String agentId) {
                return !store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId)).isEmpty();
            }

            @Override
            public MachineAnswer call(String agentId, String op, String name,
                    String value) {
                return machineSecret(agentId, op, name, value);
            }

            @Override
            public void forgetAll(String workspaceId) {
                for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE workspace_id = ?", workspaceId))) {
                    machineSecret((String) r.get("agent_id"), "forget", null, null);
                }
            }
        };
        // A source-control settings change may change the token the machines hold (nodeProtocol 15).
        events.listen(e -> {
            if ("settings:changed".equals(e.get("type"))) {
                for (var c : connectors.values()) {
                    var l = c.link;
                    if (l != null && !l.isClosed() && l.protocol >= MachineRunner.FORGE_TOKEN_PROTOCOL) {
                        Thread.ofVirtual().start(() -> c.recheckForge(l));
                    }
                }
            }
        });
        machines.live = new Live() {
            @Override
            public boolean connected(String machineId) {
                var c = connectors.get(machineId);
                return c != null && c.link != null && !c.link.isClosed();
            }

            @Override
            public List<String> stopAgents(String machineId) {
                return stopMachineAgents(machineId);
            }

            @Override
            public int liveAgents(String machineId) {
                var c = connectors.get(machineId);
                int n = 0;
                for (var p : proxies.values()) {
                    if (c != null && p.connector == c) {
                        n++;
                    }
                }
                return n;
            }
        };
        agents.runtime.remoteHost = this;
        workspaces.onRetire(ws -> finalStopWorkspace(ws, "workspace-retired"));
        workspaces.usePurgeDrain(this::drainForPurge);
        SkillService.remoteSkills = this::skillsFor;
        workspaces.onBeforeDelete(ws -> finalStopWorkspace(ws, "workspace-deleted"));
        agents.remoteAgents = this;
    }

    /**
     * Installs the backend's receive hook for machine pushes; until then every
     * push is refused.
     */
    public static void configureGitHooks(Path dataDir) {
        try {
            NodeGit.configureHooks(dataDir);
        } catch (IOException e) {
            System.getLogger("intentd.remote").log(Level.WARNING, "node git hooks: " + e.getMessage());
        }
    }

    RemoteMachines machines() {
        return machines;
    }

    /**
     * {@code skill.list} with a remote agent's {@code agentId} (agent-aux.md
     * "Skills of a remote agent"): the catalog the machine last reported once
     * its provider started; before that, the machine's user skills asked over
     * the link merged under the backend checkout's project skills; offline, the
     * last report marked stale (or the project skills, machine-offline); a
     * machine below protocol 12 offers none. Null for an agent not on a machine.
     */
    Map<String, Object> skillsFor(String agentId, List<Object> projectSkills) {
        var rows = store.tx(db -> store.rows(db, "SELECT node_id, skills_json, effective_isolation FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var out = new LinkedHashMap<String, Object>();
        Object reported = r.get("skills_json") instanceof String sj ? Json.parse(sj) : null;
        var c = connectors.computeIfAbsent((String) r.get("node_id"), Connector::new);
        NodeLink l = null;
        try {
            var connected = CompletableFuture.runAsync(c::ensure,
                    task -> Thread.ofVirtual().start(task));
            connected.get(10, TimeUnit.SECONDS);
            l = c.link;
        } catch (Exception e) {
            l = null;
        }
        if (l == null) {
            if (reported != null) {
                out.put("skills", reported);
                out.put("stale", true);
            } else {
                out.put("skills", projectSkills);
                out.put("unavailable", "machine-offline");
            }
            return out;
        }
        if (l.protocol < MachineRunner.SKILLS_PROTOCOL) {
            out.put("skills", new ArrayList<>());
            out.put("unavailable", "machine-update-required");
            return out;
        }
        if (reported != null) {
            out.put("skills", reported);
            return out;
        }
        String queryId = UUID.randomUUID().toString();
        var answer = new CompletableFuture<List<?>>();
        c.skillQueries.put(queryId, answer);
        var query = new LinkedHashMap<String, Object>();
        query.put("type", "skills");
        query.put("queryId", queryId);
        List<?> user;
        try {
            if (!l.send(query)) {
                throw new IllegalStateException("link closed");
            }
            user = answer.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            c.skillQueries.remove(queryId);
            out.put("skills", projectSkills);
            out.put("unavailable", "machine-offline");
            return out;
        }
        var merged = new TreeMap<String, Object>();
        for (Object o : user) {
            if (o instanceof Map<?, ?> m && m.get("name") instanceof String n) {
                merged.put(n, o);
            }
        }
        for (Object o : projectSkills) {
            if (o instanceof Map<?, ?> m && m.get("name") instanceof String n) {
                merged.put(n, o);
            }
        }
        out.put("skills", new ArrayList<>(merged.values()));
        return out;
    }

    /**
     * The workspace's setup for a remote agent's prepared checkout ({@code
     * script, branchName, sourceBranch}), or null.
     */
    volatile Function<String, Map<String, Object>> setupSource;

    public void useSetup(Function<String, Map<String, Object>> source) {
        this.setupSource = source;
    }

    /**
     * The workspace's warm command for a new remote checkout ({@code script,
     * refreshHours}), or null.
     */
    volatile Function<String, Map<String, Object>> warmSource;

    public void useWarm(Function<String, Map<String, Object>> source) {
        this.warmSource = source;
    }

    /**
     * {@code remote_warm_command} (intentd 91e4b736d): the non-blank
     * {@code cacheWarmScript} of the workspace worktree's
     * {@code .intent/config.json}, with {@code workspace.repoCacheRefreshHours};
     * null when the setting is 0 (off) or the workspace has no worktree.
     */
    public static Map<String, Object> warmCommand(Store store, SettingsService settings, String ws) {
        long hours = settings != null && settings.effective("workspace.repoCacheRefreshHours") instanceof Number n
                ? n.longValue()
                : 24;
        if (hours <= 0) {
            return null;
        }
        var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
        if (w == null || w.flag("skip_worktree") || w.flag("plain_folder")) {
            return null;
        }
        Path worktree = GitService.worktreePath(w);
        if (worktree == null || !(RepoConfigFile.read(worktree).get("cacheWarmScript") instanceof String raw)) {
            return null;
        }
        String script = SkillService.rustTrim(raw);
        if (script.isEmpty()) {
            return null;
        }
        var warm = new LinkedHashMap<String, Object>();
        warm.put("script", script);
        warm.put("refreshHours", hours);
        return warm;
    }

    private void setSetup(String ws, String agentId, Map<String, Object> setup) {
        store.tx(db -> {
            RemoteLedger.setJson(db, agentId, "setup_json", Json.write(setup));
            return null;
        });
        agentUpdated(ws, agentId);
    }

    /**
     * nodeProtocol 10: prepared checkouts (submodule pins, the setup script on
     * the machine).
     */
    static final int PREPARED_CHECKOUT_PROTOCOL = 10;

    // ---- final stop (node-link.md "Final stop (nodeProtocol 9)") ------------------------------------

    /** Reasons after whose ack the {@code remote_agent} row goes too. */
    private static final List<String> FORGETTING = List.of("agent-deleted", "workspace-deleted", "machine-removed");

    /**
     * Ends a remote agent for good: writes its durable {@code remote_final_stop}
     * row, then sends the final stop (resent on every new link until
     * acknowledged). A machine below protocol 9 gets a plain stop.
     */
    public void finalStop(String agentId, String reason) {
        setupTails.remove(agentId);
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        if (rows.isEmpty()) {
            return;
        }
        var r = rows.getFirst();
        // The workspace row may already be gone (a workspace delete); the placement recorded the repository.
        Path worktree = r.get("repo_path") instanceof String recorded ? Path.of(recorded) : workspaces.repositoryPath((String) r.get("workspace_id"));
        // The push targets the repository's common git dir: the agent refs live there, and a retired or
        // deleted workspace's worktree may be gone by the time the machine pushes.
        String common = worktree == null ? null : git(worktree, "rev-parse", "--path-format=absolute", "--git-common-dir");
        Path repo = common != null && !common.isBlank()
                ? Path.of(common.strip())
                : worktree;
        store.tx(
                db -> store.exec(
                        db,
                        "INSERT INTO remote_final_stop (agent_id, workspace_id, machine_id, lease_id, stop_id, reason, repo_path, requested_at) " + "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(agent_id) DO NOTHING",
                        agentId,
                        r.get("workspace_id"),
                        r.get("node_id"),
                        r.get("lease_id"),
                        UUID.randomUUID().toString(),
                        reason,
                        repo == null ? "" : repo.toString(),
                        Ids.now()));
        var row = store.tx(db -> store.rows(db, "SELECT * FROM remote_final_stop WHERE agent_id = ?", agentId)).getFirst();
        Thread.ofVirtual()
                .name("final-stop-" + agentId)
                .start(() -> sendFinal(row));
    }

    /**
     * Agents a purge drain already stopped: the retire hook that follows does
     * not stop them again.
     */
    private final Set<String> drainedForRetire = ConcurrentHashMap.newKeySet();

    /** A retired or deleted workspace ends every remote agent in it for good. */
    void finalStopWorkspace(String ws, String reason) {
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE workspace_id = ?", ws))) {
            String id = (String) r.get("agent_id");
            if ("workspace-retired".equals(reason) && drainedForRetire.remove(id)) {
                continue;
            }
            finalStop(id, reason);
        }
    }

    /**
     * {@code RemoteDrainHold}: an agent whose machine has not confirmed its
     * final stop.
     */
    record DrainHold(String agentId, String machineId, String machineName,
                     boolean online) {}

    /** {@code RemoteDrain}. */
    record Drain(List<String> stopped, List<DrainHold> holds) {}

    /**
     * {@code purge_drain::drain}: before a standalone ({@code cow} / {@code
     * direct}) folder is purged, every remote agent of the workspace (except
     * {@code caller}) gets a {@code workspace-retired} final stop, and the
     * purge waits, within the machine removal budget, for the machines'
     * acknowledgements (sent after the last push into the folder). Only agents
     * and final stops on a machine's current lease count: a removed machine
     * or an ended lease can no longer push. What is still pending is a hold.
     */
    Drain drainForPurge(String ws, String caller) {
        var stopped = new ArrayList<String>();
        var waits = new LinkedHashMap<String, List<String>>();
        var machines = new HashMap<String, Map<String, Object>>();
        Function<String, Map<String, Object>> machine = id -> machines.computeIfAbsent(id,
                k -> {
                    var rows = store.tx(db -> store.rows(db, "SELECT id, name, lease_id FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", k));
                    return rows.isEmpty() ? Map.of() : rows.getFirst();
                });
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id, node_id, lease_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE workspace_id = ?", ws))) {
            String agent = (String) r.get("agent_id");
            if (agent.equals(caller)) {
                continue;
            }
            String machineId = (String) r.get("node_id");
            var m = machine.apply(machineId);
            if (m.isEmpty() || !Objects.equals(m.get("lease_id"), r.get("lease_id"))) {
                continue;
            }
            finalStop(agent, "workspace-retired");
            stopped.add(agent);
            waits.computeIfAbsent(machineId, k -> new ArrayList<>()).add(agent);
        }
        for (var f : store.tx(db -> store.rows(db, "SELECT agent_id, machine_id, lease_id FROM remote_final_stop WHERE workspace_id = ?", ws))) {
            String machineId = (String) f.get("machine_id");
            var m = machine.apply(machineId);
            if (m.isEmpty() || !Objects.equals(m.get("lease_id"), f.get("lease_id"))) {
                continue;
            }
            var agents = waits.computeIfAbsent(machineId, k -> new ArrayList<>());
            if (!agents.contains((String) f.get("agent_id"))) {
                agents.add((String) f.get("agent_id"));
            }
        }
        long cap = purgeDrainCapMs();
        long connectBudget = Math.min(30_000, cap);
        var unconfirmed = new ConcurrentHashMap<String, String>();
        var online = new ConcurrentHashMap<String, Boolean>();
        var threads = new ArrayList<Thread>();
        for (var e : waits.entrySet()) {
            String machineId = e.getKey();
            var agents = e.getValue();
            threads.add(Thread.ofVirtual()
                    .name("purge-drain-" + machineId)
                    .start(
                            () -> {
                                long started = System.nanoTime();
                                var c = connectors.computeIfAbsent(machineId, Connector::new);
                                boolean connected;
                                try {
                                    connected = c.linkWithin(connectBudget);
                                } catch (RuntimeException ex) {
                                    connected = false;
                                }
                                var pending = new ArrayList<>(agents);
                                if (connected) {
                                    var l = c.link;
                                    long budget = Math.min(cap, l != null && l.protocol >= MachineRunner.FINAL_STOP_PROTOCOL
                                            ? 90_000
                                            : 30_000);
                                    long deadline = started + budget * 1_000_000L;
                                    while (!pending.isEmpty() && System.nanoTime() < deadline) {
                                        pending.removeIf(a -> !finalPending(a));
                                        if (!pending.isEmpty()) {
                                            try {
                                                Thread.sleep(100);
                                            } catch (InterruptedException ex) {
                                                Thread.currentThread().interrupt();
                                                break;
                                            }
                                        }
                                    }
                                }
                                var link = c.link;
                                online.put(machineId, link != null && !link.isClosed());
                                for (String a : pending) {
                                    unconfirmed.put(a, machineId);
                                }
                            }));
        }
        for (var t : threads) {
            try {
                t.join();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
        var holds = new ArrayList<DrainHold>();
        for (var e : waits.entrySet()) {
            for (String a : e.getValue()) {
                String machineId = unconfirmed.get(a);
                if (machineId != null) {
                    String name = machine.apply(machineId).get("name") instanceof String n && !n.isEmpty()
                            ? n
                            : machineId;
                    holds.add(new DrainHold(a, machineId, name, online.getOrDefault(machineId, false)));
                }
            }
        }
        for (String a : stopped) {
            if (holds.stream().noneMatch(h -> h.agentId().equals(a))) {
                drainedForRetire.add(a);
            }
        }
        return new Drain(stopped, holds);
    }

    /**
     * {@code INTENTD_TEST_PURGE_DRAIN_MS}: a Java test seam capping the purge
     * drain's connect and acknowledgement budgets (30 s and 90 s).
     */
    private static long purgeDrainCapMs() {
        String v = System.getenv("INTENTD_TEST_PURGE_DRAIN_MS");
        if (v != null) {
            try {
                return Math.max(100, Long.parseLong(v.strip()));
            } catch (NumberFormatException ignored) {
                // The default.
            }
        }
        return Long.MAX_VALUE;
    }

    /**
     * {@code remoteMachines.remove} with {@code stopAgents}: final stops for
     * every agent there, at most 90 s.
     */
    List<String> stopMachineAgents(String machineId) {
        var ids = new ArrayList<String>();
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE node_id = ?", machineId))) {
            String id = (String) r.get("agent_id");
            ids.add(id);
            finalStop(id, "machine-removed");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        var pending = new ArrayList<String>(ids);
        while (!pending.isEmpty() && System.nanoTime() < deadline) {
            pending.removeIf(id -> !finalPending(id));
            if (!pending.isEmpty()) {
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        return pending;
    }

    boolean finalPending(String agentId) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM remote_final_stop WHERE agent_id = ?", agentId)).isEmpty();
    }

    private void sendFinal(Map<String, Object> row) {
        String machineId = (String) row.get("machine_id");
        var c = connectors.computeIfAbsent(machineId, Connector::new);
        try {
            c.ensure();
        } catch (RuntimeException e) {
            return;
        }
        var l = c.link;
        if (l == null) {
            return;
        }
        var stop = new LinkedHashMap<String, Object>();
        stop.put("type", "stop");
        stop.put("agentId", row.get("agent_id"));
        stop.put("stopId", row.get("stop_id"));
        if (l.protocol >= MachineRunner.FINAL_STOP_PROTOCOL) {
            stop.put("final", true);
        }
        l.send(stop);
    }

    /** A stop ack that answers a final stop settles it. */
    private void finalAcked(String agentId, String stopId) {
        var rows = store.tx(db -> store.rows(db, "SELECT reason FROM remote_final_stop WHERE agent_id = ? AND stop_id = ?",
                agentId, stopId));
        if (rows.isEmpty()) {
            return;
        }
        String reason = (String) rows.getFirst().get("reason");
        store.tx(db -> {
            store.exec(db, "DELETE FROM remote_final_stop WHERE agent_id = ?", agentId);
            if (FORGETTING.contains(reason)) {
                // A cloud agent whose sandbox was removed stays a cloud agent without a machine: its next
                // message starts a new sandbox (never a local provider on this backend).
                // finish_final_stop: the row goes (the placement stays on the session).
                boolean cloud = !store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ? AND cloud_json IS NOT NULL", agentId).isEmpty();
                if (!("machine-removed".equals(reason) && cloud)) {
                    RemoteLedger.forget(db, agentId);
                }
            }
            return null;
        });
        var ms = machineScripts;
        if (ms != null) {
            ms.agentGone(agentId);
        }
    }

    private volatile LinkTraffic traffic;

    /** Remote agents' machine runs of saved scripts (nodeProtocol 8). */
    private volatile MachineScripts machineScripts;

    public void useScripts(ScriptService scripts) {
        homes.autoStart = scripts::startAutoStart;
        this.machineScripts = newMachineScripts(scripts);
        this.machineScripts.waker = (ws, agentId, text, metadata) -> {
            try {
                // Name the machine for the agent; the metadata keeps its id.
                var named = store.tx(db -> store.rows(db, "SELECT name FROM exposed_machine WHERE id = ?", metadata.get("nodeId")));
                if (!named.isEmpty()) {
                    text = text.replace("on machine " + metadata.get("nodeId") + " ", "on machine " + named.getFirst().get("name") + " ");
                }
                agents.deliverWake(ws, agentId, text, metadata, null);
            } catch (RuntimeException e) {
                System.getLogger("intentd.remote").log(Level.WARNING, "machine-run monitor wake failed: " + e.getMessage());
            }
        };
    }

    private MachineScripts newMachineScripts(ScriptService scripts) {
        return new MachineScripts(scripts, events, new Link() {
            @Override
            public int protocol(String nodeId) {
                var c = connectors.computeIfAbsent(nodeId, Connector::new);
                c.ensure();
                var l = c.link;
                if (l == null) {
                    throw new IllegalStateException("the link to the machine is down");
                }
                return l.protocol;
            }

            @Override
            public boolean send(String nodeId, Map<String, Object> frame) {
                var c = connectors.get(nodeId);
                return c != null && c.send(frame);
            }
        });
    }

    /**
     * The owner's link-traffic capture, which records the links this backend
     * dials.
     */
    public void useTraffic(LinkTraffic traffic) {
        this.traffic = traffic;
    }

    // ---- placement ----------------------------------------------------------------------------------

    /**
     * The closed remote {@code placement}: null for a local run, else the
     * machine row it goes to. Checked before anything is created, including
     * the workspace's commit to start from.
     */
    /**
     * #4165/#4192/#4231: isolated sub-agent placement never returns "local"
     * (This computer); it walks eligible remote/cloud machines and returns
     * null if none can host an isolated checkout.
     */
    Map<String, Object> admitIsolated(String ws, Object raw) {
        if (raw == null) {
            return walk(ws, null, null, true);
        }
        return admit(ws, raw);
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> admit(String ws, Object raw) {
        if (raw == null) {
            // An open placement without constraints walks the ordered list too.
            return walk(ws, null, null, false);
        }
        if (!(raw instanceof Map<?, ?> m)) {
            throw RpcException.invalidParams("invalid params: placement must be an object");
        }
        for (Object k : m.keySet()) {
            if (!List.of("target", "os", "arch", "nodeId", "checkout", "exclusive").contains(k)) {
                throw RpcException.invalidParams("invalid params: placement: unknown field `" + k + "`");
            }
        }
        Object target = m.get("target");
        if ("local".equals(target)) {
            if (m.size() != 1) {
                throw RpcException.invalidParams("invalid params: placement: target \"local\" takes no other fields");
            }
            return null;
        }
        if (target != null && !"remote".equals(target)) {
            throw RpcException.invalidParams("invalid params: placement: unsupported target");
        }
        if (m.get("checkout") != null && !"isolated".equals(m.get("checkout"))) {
            throw RpcException.invalidParams("invalid params: placement: checkout must be \"isolated\"");
        }
        if (Boolean.TRUE.equals(m.get("exclusive"))) {
            throw RpcException.invalidParams("invalid params: placement: exclusive is not supported for remote agents");
        }
        String nodeId = m.get("nodeId") instanceof String n ? n : null;
        String os = m.get("os") instanceof String o ? o : null;
        String arch = m.get("arch") instanceof String a ? a : null;
        if (nodeId == null) {
            return walk(ws, os, arch, "remote".equals(target));
        }
        requireRepository(ws);
        // A cloud machine is its agents' own: not placeable by its id (machine-unknown).
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND cloud_json IS NULL AND state NOT IN ('revoked', 'update-required')",
                nodeId));
        if (!rows.isEmpty() && platformMatches(rows.getFirst(), os, arch)) {
            return rows.getFirst();
        }
        boolean known = !store.tx(db -> store.rows(db, "SELECT 1 FROM exposed_machine WHERE id = ? AND cloud_json IS NULL", nodeId)).isEmpty();
        if (!known) {
            throw machineUnknown(m, nodeId);
        }
        throw unavailable(true);
    }

    /**
     * {@code machine_error} with {@code MachineUnknown} (machine_selection.rs):
     * {@code placement.nodeId} names no machine exposed to this backend (a
     * cloud machine counts as none).
     */
    static RpcException machineUnknown(Map<?, ?> placement, String nodeId) {
        var requested = new LinkedHashMap<String, Object>();
        for (String k : List.of("target", "checkout", "os", "arch", "nodeId", "exclusive",
                "cloudMachineId")) {
            if (placement.get(k) != null) {
                requested.put(k, placement.get(k));
            }
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "placement-unavailable");
        data.put("requested", requested);
        data.put("reason", "machine-unknown");
        data.put("retryable", false);
        data.put("availablePlatforms", List.of());
        data.put("supportedPlatforms", List.of());
        data.put("availableOs", List.of());
        data.put("observedAt", Ids.now());
        data.put("nodeId", nodeId);
        return new RpcException(RpcException.INVALID_PARAMS, "No machine " + nodeId + " is exposed to this backend", data);
    }

    private void requireRepository(String ws) {
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no git repository to start a remote agent from");
        }
        if (git(repo, "rev-parse", "--verify", "HEAD") == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no commit to start a remote agent from");
        }
    }

    private static RpcException unavailable(boolean explicitNode) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "placement-unavailable");
        data.put("reason", explicitNode ? "unknown-node" : "no-capacity");
        data.put("retryable", !explicitNode);
        return new RpcException(RpcException.INVALID_PARAMS, "placement-unavailable: no exposed machine can run this agent", data);
    }

    @SuppressWarnings("unchecked")
    private static boolean platformMatches(Map<String, Object> row, String os, String arch) {
        Map<String, Object> platform = row.get("platform_json") instanceof String pj && Json.parse(pj) instanceof Map<?, ?> pm
                ? (Map<String, Object>) pm
                : Map.of();
        return (os == null || os.equals(platform.get("os")))
                && (arch == null || arch.equals(platform.get("arch")));
    }

    /**
     * An open placement (none, or only {@code os}, {@code arch} and {@code
     * target: "remote"}) walks the ordered machine list in the strategy's
     * order and takes the first row that can run the agent: null for "This
     * computer", else the machine row. When no row passes, the first refusal
     * met is the error (nodes.md "Placement walks the list").
     */
    /**
     * nodes.md "Sub-agents of remote agents": a child created by a remote agent
     * with an open placement (none, or only os / arch / target remote) is
     * admitted on its parent's machine first, as {@code { target: remote,
     * nodeId: <parent's>, os?, arch? }}; a refusal there walks the ordered list
     * with the same constraints. When nothing passes, the parent's machine's
     * error names the default and how to run the child on the backend.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> admitChild(String ws, Object raw, String parentId) {
        Map<?, ?> m = raw instanceof Map<?, ?> rm ? rm : Map.of();
        boolean open = raw == null
                || (m.get("nodeId") == null
                        && (m.get("target") == null || "remote".equals(m.get("target")))
                        && m.keySet()
                            .stream()
                            .allMatch(k -> List.of("target", "os", "arch").contains(k)));
        if (!open) {
            return admit(ws, raw);
        }
        var parent = store.tx(db -> store.rows(db, "SELECT r.node_id, m.name FROM " + RemoteLedger.AGENTS + " r LEFT JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?", parentId));
        String os = m.get("os") instanceof String o ? o : null;
        String arch = m.get("arch") instanceof String a ? a : null;
        RpcException first;
        try {
            var onParent = new LinkedHashMap<String, Object>();
            onParent.put("target", "remote");
            onParent.put("nodeId", parent.getFirst().get("node_id"));
            if (os != null) {
                onParent.put("os", os);
            }
            if (arch != null) {
                onParent.put("arch", arch);
            }
            return admit(ws, onParent);
        } catch (RpcException e) {
            first = e;
        }
        try {
            return walk(ws, os, arch, "remote".equals(m.get("target")));
        } catch (RpcException e) {
            String name = parent.getFirst().get("name") instanceof String n ? n : String.valueOf(parent.getFirst().get("node_id"));
            throw new RpcException(first.code(), first.getMessage() + " The sub-agent defaults to its parent's machine (" + name + "); placement: { target: \"local\" } runs it on the backend instead.",
                    first.data() instanceof Map<?, ?> d ? (Map<String, Object>) d : null);
        }
    }

    private Map<String, Object> walk(String ws, String os, String arch,
            boolean remoteOnly) {
        RpcException first = null;
        boolean sawMachine = false;
        var localPlatform = Executor.platform();
        for (var key : walkOrder()) {
            if ("local".equals(key.get("kind"))) {
                if (remoteOnly
                        || os != null && !os.equals(localPlatform.get("os"))
                        || arch != null && !arch.equals(localPlatform.get("arch"))) {
                    continue;
                }
                return null;
            }
            if ("cloud".equals(key.get("kind"))) {
                // A cloud entry row admits a new sandbox there (target cloud); a sandbox reports its
                // platform only once it starts, so a platform constraint passes it over.
                var c = cloudStarts;
                String provider = WALK_PROVIDER.get();
                if (c == null
                        || provider == null
                        || os != null
                        || arch != null) {
                    continue;
                }
                try {
                    requireRepository(ws);
                    var placement = new LinkedHashMap<String, Object>();
                    placement.put("target", "cloud");
                    placement.put("cloudMachineId", key.get("cloudMachineId"));
                    return Map.of("cloudAdmitted", c.admit(placement, provider, agents.providers));
                } catch (RpcException e) {
                    if (first == null) {
                        first = e;
                    }
                    continue;
                }
            }
            if (!"machine".equals(key.get("kind"))) {
                continue;
            }
            sawMachine = true;
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND state NOT IN ('revoked', 'update-required')",
                    key.get("nodeId")));
            if (rows.isEmpty() || !platformMatches(rows.getFirst(), os, arch)) {
                continue;
            }
            try {
                requireRepository(ws);
            } catch (RpcException e) {
                if (first == null) {
                    first = e;
                }
                continue;
            }
            return rows.getFirst();
        }
        if (first == null
                && (!sawMachine || DaemonMode.orchestrator() && walkOrder()
                        .stream()
                        .noneMatch(k -> "machine".equals(k.get("kind")) || "cloud".equals(k.get("kind"))))) {
            // No row refused and no machine to run on (a constrained walk passes cloud rows over).
            // An orchestrator with no machine added: nowhere to run an agent.
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "placement-unavailable");
            data.put("reason", "no-agent-machine");
            data.put("retryable", false);
            throw new RpcException(RpcException.INVALID_PARAMS, "placement-unavailable: Add a machine under Settings \u2192 Machines; agents on this backend only run on other machines.",
                    data);
        }
        throw first != null ? first : unavailable(false);
    }

    /**
     * The list's keys in the saved strategy's order (nodes.md "Machine
     * strategy").
     */
    List<Map<String, Object>> walkOrder() {
        var keys = new ArrayList<Map<String, Object>>();
        for (var row : machines.currentOrder()) {
            var key = new LinkedHashMap<String, Object>(row);
            key.remove("name");
            keys.add(key);
        }
        if (!"leastBusy".equals(machines.strategy())) {
            return keys;
        }
        record Ranked(int group, long a, long b,
                      int index, Map<String, Object> key) {}
        var ranked = new ArrayList<Ranked>();
        for (int i = 0; i < keys.size(); i++) {
            var key = keys.get(i);
            long[] load = "cloud".equals(key.get("kind")) ? null : load(key);
            if ("cloud".equals(key.get("kind"))) {
                ranked.add(new Ranked(2, 0, 0, i, key));
            } else if (load == null) {
                ranked.add(new Ranked(1, 0, 0, i, key));
            } else if (load[2] != 0) {
                ranked.add(new Ranked(3, load[0], load[1], i, key));
            } else {
                ranked.add(new Ranked(0, load[0] / 10, load[1], i, key));
            }
        }
        ranked.sort(Comparator.comparingInt(Ranked::group)
                .thenComparingLong(Ranked::a)
                .thenComparingLong(Ranked::b)
                .thenComparingInt(Ranked::index));
        return ranked.stream()
                     .map(Ranked::key)
                     .toList();
    }

    /**
     * A row's {@code [pressure, slotsPercent, busy ? 1 : 0]}, or null when its
     * load is unknown: "This computer" from its own registry and host sample,
     * a machine from its cached report while it is connected and the report
     * has {@code resources}.
     */
    @SuppressWarnings("unchecked")
    private long[] load(Map<String, Object> key) {
        Map<String, Object> caps;
        long attached = 0;
        if ("local".equals(key.get("kind"))) {
            caps = machines.localCapabilities();
        } else {
            String id = (String) key.get("nodeId");
            var c = connectors.get(id);
            if (c == null || c.link == null || c.link.isClosed()) {
                return null;
            }
            for (var p : proxies.values()) {
                if (p.connector == c) {
                    attached++;
                }
            }
            var rows = store.tx(db -> store.rows(db, "SELECT capabilities_json FROM exposed_machine WHERE id = ?", id));
            caps = !rows.isEmpty() && rows.getFirst().get("capabilities_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> cm
                    ? (Map<String, Object>) cm
                    : null;
            if (caps == null || !(caps.get("resources") instanceof Map<?, ?>)) {
                return null;
            }
        }
        var capacity = caps.get("capacity") instanceof Map<?, ?> cp ? (Map<String, Object>) cp : Map.<String, Object>of();
        long running = Math.max(num(capacity.get("runningAgents")), attached);
        long reclaimable = num(capacity.get("reclaimableAgents"));
        long cap = num(capacity.get("agentCap"));
        long slots = cap == 0 ? 100 : Math.max(0, running - reclaimable) * 100 / cap;
        long pressure = slots;
        boolean memoryLow = false;
        if (caps.get("resources") instanceof Map<?, ?> r) {
            long total = num(r.get("memoryTotalBytes"));
            long used = num(r.get("memoryUsedBytes"));
            if (total > 0) {
                pressure = Math.max(pressure, Math.min(100, Math.min(used, total) * 100 / total));
                memoryLow = total - Math.min(used, total) < Math.min(total / 10, 2L * 1024 * 1024 * 1024);
            }
            Object cpu = r.get("loadAveragePercent") != null ? r.get("loadAveragePercent") : r.get("cpuPercent");
            if (cpu != null) {
                pressure = Math.max(pressure, num(cpu));
            }
        }
        return new long[] {pressure, slots,
                pressure >= 90 || memoryLow ? 1 : 0};
    }

    private static long num(Object o) {
        return o instanceof Number n ? n.longValue() : 0;
    }

    /**
     * Records the placed agent and writes its {@code base} ref at the
     * workspace's {@code HEAD}.
     */
    Map<String, Object> place(String ws, String agentId, Map<String, Object> machine,
            Object placement) {
        return place(ws, agentId, machine, placement, null);
    }

    /**
     * nodeProtocol 13: sub-agents of remote agents share or copy their parent's
     * (owner's) checkout.
     */
    static final int SUB_AGENT_CHECKOUT_PROTOCOL = 13;

    /**
     * Places the agent; for a remote parent's child (node-link.md "Sub-agent
     * checkouts (nodeProtocol 13)"): on the owner's machine over a 13+ link it
     * works in the owner's checkout; elsewhere it starts from the owner's work,
     * pushed first on a 13+ link, else from the owner's last pushed head.
     */
    Map<String, Object> place(String ws, String agentId, Map<String, Object> machine,
            Object placement, String parentId) {
        String sharedHome = homes.shareFor(ws, String.valueOf(machine.get("id")), placement);
        if (sharedHome != null) {
            return placeHome(ws, agentId, machine, sharedHome);
        }
        String owner = null;
        String ownerNode = null;
        int ownerProtocol = 0;
        if (parentId != null) {
            var pr = store.tx(db -> store.rows(db, "SELECT agent_id, node_id, checkout_of FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", parentId));
            if (!pr.isEmpty()) {
                owner = pr.getFirst().get("checkout_of") instanceof String co ? co : parentId;
                String o = owner;
                var or = store.tx(db -> store.rows(db, "SELECT node_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", o));
                ownerNode = or.isEmpty() ? null : (String) or.getFirst().get("node_id");
                var c = ownerNode == null ? null : connectors.get(ownerNode);
                if (c != null) {
                    try {
                        c.ensure();
                    } catch (RuntimeException e) {
                        // Below: the owner's last pushed work.
                    }
                    var l = c.link;
                    ownerProtocol = l == null ? 0 : l.protocol;
                }
            }
        }
        if (owner != null && machine.get("id").equals(ownerNode) && ownerProtocol >= SUB_AGENT_CHECKOUT_PROTOCOL) {
            return placeSharing(ws, agentId, machine, owner);
        }
        String startFrom = null;
        if (owner != null) {
            if (ownerProtocol >= SUB_AGENT_CHECKOUT_PROTOCOL) {
                pushWip(ownerNode, owner);
            }
            Path repo = workspaces.repositoryPath(ws);
            String ownerHead = repo == null ? null : git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/agents/" + owner + "/head");
            if (ownerHead != null && !ownerHead.isBlank()) {
                startFrom = ownerHead.strip();
                String ownerWip = git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/agents/" + owner + "/wip");
                if (ownerWip != null && !ownerWip.isBlank()) {
                    git(repo, "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/wip",
                            ownerWip.strip());
                }
            }
        }
        return placeFrom(ws, agentId, machine, startFrom);
    }

    /**
     * A child that works in its owner's checkout on the same machine: the
     * owner's base, pins and repository.
     */
    private Map<String, Object> placeSharing(String ws, String agentId, Map<String, Object> machine,
            String owner) {
        var or = store.tx(db -> store.rows(db, "SELECT * FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", owner)).getFirst();
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("target", "remote");
        resolved.put("checkout", "isolated");
        resolved.put("nodeId", machine.get("id"));
        store.tx(
                db -> RemoteLedger.placeTx(
                        db,
                        agentId,
                        ws,
                        (String) machine.get("id"),
                        (String) machine.get("lease_id"),
                        (String) machine.get("name"),
                        (String) or.get("base_commit"),
                        Json.write(resolved),
                        (String) or.get("pins_json"),
                        owner,
                        null));
        return fields(agentId);
    }

    /** {@code pushWip}: the owner's machine pushes its checkout now; at most 75 s. */
    private void pushWip(String nodeId, String owner) {
        var c = connectors.get(nodeId);
        if (c == null) {
            return;
        }
        String requestId = UUID.randomUUID().toString();
        var answer = new CompletableFuture<String>();
        c.pushWipReplies.put(requestId, answer);
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "pushWip");
        frame.put("requestId", requestId);
        frame.put("agentId", owner);
        try {
            if (c.send(frame)) {
                answer.get(75, TimeUnit.SECONDS);
            }
        } catch (Exception e) {
            // The owner's last pushed work is used.
        } finally {
            c.pushWipReplies.remove(requestId);
        }
    }

    private Map<String, Object> placeFrom(String ws, String agentId, Map<String, Object> machine,
            String startFrom) {
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no git repository to start a remote agent from");
        }
        String head = startFrom != null ? startFrom : git(repo, "rev-parse", "HEAD");
        if (head == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no commit to start a remote agent from");
        }
        String base = head.strip();
        if (git(repo, "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/base", base) == null) {
            throw RpcException.internal("remote-launch-failed: could not write the agent's base ref");
        }
        String common = git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir");
        String repoPath = common != null && !common.isBlank()
                ? common.strip()
                : repo.toString();
        String pins = Json.write(capturePins(repo, ws, agentId));
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("target", "remote");
        resolved.put("checkout", "isolated");
        resolved.put("nodeId", machine.get("id"));
        store.tx(
                db -> RemoteLedger.placeTx(
                        db,
                        agentId,
                        ws,
                        (String) machine.get("id"),
                        (String) machine.get("lease_id"),
                        (String) machine.get("name"),
                        base,
                        Json.write(resolved),
                        pins,
                        null,
                        null));
        return fields(agentId);
    }

    static String git(Path cwd, String... args) {
        try {
            var argv = new ArrayList<String>(List.of("git"));
            argv.addAll(List.of(args));
            var pb = new ProcessBuilder(argv)
                    .directory(cwd.toFile())
                    .redirectError(Redirect.DISCARD);
            Process p = pb.start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            return p.waitFor() == 0 ? out : null;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    @Override
    public boolean placed(String agentId) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId)).isEmpty();
    }

    /**
     * #4477: Returns true once a startup resume for {@code agentId} can proceed
     * (either not a remote agent, its machine is revoked/update_required/stopped,
     * its lease changed, or the node-link has reconnected and completed journal
     * replay).
     */
    boolean isRemoteResumeReady(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT node_id, lease_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        if (rows.isEmpty()) {
            return true;
        }
        String nodeId = (String) rows.getFirst().get("node_id");
        String recordLease = (String) rows.getFirst().get("lease_id");
        var mRows = store.tx(db -> store.rows(db, "SELECT state, cloud_json FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", nodeId));
        if (mRows.isEmpty()) {
            return true;
        }
        var mRow = mRows.getFirst();
        String state = (String) mRow.get("state");
        if ("revoked".equals(state) || "update_required".equals(state)) {
            return true;
        }
        if (mRow.get("cloud_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> cm) {
            if (!"running".equals(cm.get("state"))) {
                return true;
            }
        }
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        if (c.lease != null && recordLease != null && !c.lease.equals(recordLease)) {
            return true;
        }
        if (c.linkReplayed) {
            return true;
        }
        if (c.link == null || c.link.isClosed()) {
            c.startRedial();
        }
        return false;
    }

    @Override
    public boolean worksInWorkspaceHome(String workspaceId, String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT r.node_id, r.checkout_of, h.home_id, h.node_id AS home_node_id, h.state AS home_state " + "FROM " + RemoteLedger.AGENTS + " r " + "LEFT JOIN workspace_home h ON h.workspace_id = r.workspace_id " + "WHERE r.agent_id = ? AND r.workspace_id = ?",
                agentId, workspaceId));
        if (rows.isEmpty()) {
            return false;
        }
        var row = rows.getFirst();
        if (!(row.get("checkout_of") instanceof String co) || !co.startsWith("home:")) {
            return false;
        }
        String homeId = co.substring("home:".length());
        return homeId.equals(row.get("home_id"))
                && row.get("node_id") instanceof String nid
                && nid.equals(row.get("home_node_id"))
                && !"moving".equals(row.get("home_state"));
    }

    /**
     * The placed agent's {@code nodeId}, {@code nodeName}, {@code placement},
     * {@code effectiveIsolation}, {@code placementError}; null when local.
     */
    Map<String, Object> fields(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT r.*, m.name AS node_name FROM " + RemoteLedger.AGENTS + " r LEFT JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?", agentId));
        if (rows.isEmpty()) {
            return null;
        }
        var r = rows.getFirst();
        var out = new LinkedHashMap<String, Object>();
        var cloud = r.get("cloud_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> cm
                ? cm
                : null;
        out.put("nodeId", r.get("node_id"));
        // A cloud agent's view names its E2B entry (the machine row's name is "<entry> · <agent>").
        out.put("nodeName",
                cloud != null && cloud.get("entryName") != null
                        ? cloud.get("entryName")
                        : r.get("node_name"));
        out.put("placement", Json.parse((String) r.get("placement_json")));
        out.put("effectiveIsolation", r.get("effective_isolation"));
        if (r.get("placement_error_json") instanceof String pe) {
            out.put("placementError", Json.parse(pe));
        }
        if (r.get("setup_json") instanceof String sj) {
            out.put("setup", Json.parse(sj));
        }
        if (cloud != null && cloud.get("step") instanceof String step) {
            out.put("cloudStart", Map.of("step", step));
        }
        return out;
    }

    /**
     * The output a remote agent's setup is kept with ({@code
     * SETUP_OUTPUT_TAIL_BYTES}).
     */
    static final int SETUP_OUTPUT_TAIL_CHARS = 256 * 1024;

    /** While output arrives, {@code agent:updated} goes out at most this often. */
    static final long SETUP_OUTPUT_PUBLISH_EVERY_MS = 2_000;

    /** One agent's kept setup output ({@code SetupTail}). */
    private static final class SetupTail {
        final StringBuilder text = new StringBuilder();
        boolean truncated;
        long publishedAt = -1;
    }

    private final Map<String, SetupTail> setupTails = new ConcurrentHashMap<>();

    /**
     * {@code Shared::setup_output}: keep a {@code setupOutput} of an agent
     * placed on {@code machineId} (seq 0 starts the output over), cut to the
     * newest 256 KiB, and announce it with {@code agent:updated} at most every
     * 2 s. Output for an agent not placed there is dropped.
     */
    void setupOutput(String machineId, String agentId, long seq,
                     String data) {
        var rows = store.tx(db -> store.rows(db, "SELECT workspace_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ? AND node_id = ?",
                agentId, machineId));
        if (rows.isEmpty()) {
            return;
        }
        boolean publish;
        var tail = setupTails.computeIfAbsent(agentId, k -> new SetupTail());
        synchronized (tail) {
            if (seq == 0) {
                tail.text.setLength(0);
                tail.truncated = false;
            }
            tail.text.append(data);
            byte[] bytes = tail.text.toString().getBytes(StandardCharsets.UTF_8);
            if (bytes.length > SETUP_OUTPUT_TAIL_CHARS) {
                int cut = bytes.length - SETUP_OUTPUT_TAIL_CHARS;
                while (cut < bytes.length && (bytes[cut] & 0xC0) == 0x80) {
                    cut++;
                }
                String kept = new String(bytes, cut, bytes.length - cut, StandardCharsets.UTF_8);
                tail.text.setLength(0);
                tail.text.append(kept);
                tail.truncated = true;
            }
            long now = System.nanoTime() / 1_000_000;
            publish = tail.publishedAt < 0 || now - tail.publishedAt >= SETUP_OUTPUT_PUBLISH_EVERY_MS;
            if (publish) {
                tail.publishedAt = now;
            }
        }
        if (publish) {
            agentUpdated((String) rows.getFirst().get("workspace_id"), agentId);
        }
    }

    /**
     * The detail-read overlay of {@code agent.get}: the kept setup output on
     * {@code setup} ({@code output}, {@code outputTruncated}).
     */
    @SuppressWarnings("unchecked")
    void overlaySetupOutput(Map<String, Object> lite, String agentId) {
        var tail = setupTails.get(agentId);
        if (tail == null || !(lite.get("setup") instanceof Map<?, ?> setup)) {
            return;
        }
        var copy = new LinkedHashMap<>((Map<String, Object>) setup);
        synchronized (tail) {
            copy.put("output", tail.text.toString());
            copy.put("outputTruncated", tail.truncated);
        }
        lite.put("setup", copy);
    }

    private void agentUpdated(String ws, String agentId) {
        var data = new LinkedHashMap<String, Object>();
        data.put("agentId", agentId);
        var f = fields(agentId);
        if (f != null) {
            data.putAll(f);
        }
        events.publish("agent:updated", ws, data);
    }

    // ---- launch -------------------------------------------------------------------------------------

    @Override
    public Process open(Session s) {
        var rows = store.tx(db -> store.rows(db, "SELECT r.*, w.title AS ws_title FROM " + RemoteLedger.AGENTS + " r LEFT JOIN workspace w ON w.id = r.workspace_id WHERE r.agent_id = ?", s.id));
        if (rows.isEmpty()) {
            throw new IllegalStateException("node-agent-unplaced: the agent has no lease on a machine");
        }
        var r = rows.getFirst();
        if ("".equals(r.get("node_id")) && cloudStarts != null && r.get("cloud_json") != null) {
            // wait_linked: a cloud agent starts on its sandbox once it runs (a new one when it has none).
            try {
                cloudStarts.waitLinked(s.workspaceId, s.id);
            } catch (RpcException e) {
                throw new IllegalStateException(e.getMessage());
            }
            rows = store.tx(db -> store.rows(db, "SELECT r.*, w.title AS ws_title FROM " + RemoteLedger.AGENTS + " r LEFT JOIN workspace w ON w.id = r.workspace_id WHERE r.agent_id = ?", s.id));
            r = rows.getFirst();
        }
        var connector = connectors.computeIfAbsent((String) r.get("node_id"), Connector::new);
        try {
            connector.ensure();
        } catch (RpcException e) {
            fail(s.workspaceId, s.id, "node-unavailable", e.getMessage());
            throw new IllegalStateException("node-unavailable: " + e.getMessage());
        }
        if (r.get("placement_error_json") != null) {
            store.tx(db -> {
                RemoteLedger.setJson(db, s.id, "placement_error_json", null);
                return null;
            });
            agentUpdated(s.workspaceId, s.id);
        }
        var proxy = new Proxy(s.id, s.workspaceId, connector);
        var old = proxies.put(s.id, proxy);
        if (old != null) {
            old.exited(null);
        }
        var launch = new LinkedHashMap<String, Object>();
        launch.put("type", "launch");
        launch.put("agentId", s.id);
        launch.put("workspaceId", s.workspaceId);
        String provider = s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
        launch.put("provider", provider);
        if (s.model != null) {
            launch.put("model", s.model);
        }
        if (s.reasoningEffort != null) {
            launch.put("reasoningEffort", s.reasoningEffort);
        }
        launch.put("baseCommit", r.get("base_commit"));
        launch.put("repoKey", repoKey(s.workspaceId));
        launch.put("agentFeatures", agents.runtime.sessionFeatures(s)
                .toMap());
        if (s.harnessVersion != null) {
            launch.put("harnessVersion", s.harnessVersion);
        }
        launch.put("isSubAgent", s.parentAgentId != null || s.isBackground);
        // node-link.md "New machine notice" and "Cloud machines": a launch on another machine than the
        // last journaled start names this one; a machine that kept only its disk says so once.
        String nodeId = (String) r.get("node_id");
        if (r.get("launched_on") instanceof String last && !last.isEmpty() && !last.equals(nodeId)) {
            launch.put("newMachine", nodeName(nodeId));
        }
        boolean resumedFromDisk = diskResumed.remove(s.id) && !launch.containsKey("newMachine");
        if (resumedFromDisk) {
            launch.put("resumedFromDisk", true);
            launch.put("reloadSession", true);
        }
        var providers = agents.providers;
        if (providers != null) {
            // Resolved at every start, so the machine runs with the configuration's current values;
            // a configuration unmarked since placement is refused, and an unmarked Default sends nothing.
            RemotePlan plan;
            try {
                plan = providers.remoteLaunchPlan(s.provider, r.get("cloud_json") != null);
            } catch (RpcException e) {
                proxies.remove(s.id, proxy);
                fail(s.workspaceId, s.id, "node-profile-unavailable", e.getMessage());
                throw new IllegalStateException(e.getMessage());
            }
            if (plan.env() != null) {
                launch.put("profileEnv", plan.env().toNodeWire());
            }
            // A run kept on the machine keeps the account it launched with: only a launch records it.
            launchedSignIn.put(s.id, plan.machineSignIn());
        }
        if (connector.link != null && connector.link.protocol >= SESSION_META_PROTOCOL) {
            // nodeProtocol 21: the instructions travel as the provider session _meta, not a first-prompt copy.
            String base = s.provider == null
                    ? ""
                    : s.provider.contains("@") ? s.provider.substring(0, s.provider.indexOf('@')) : s.provider;
            boolean orchestrator = s.metadata instanceof Map<?, ?> md && Boolean.TRUE.equals(md.get("specialistIsOrchestrator"));
            var meta = ProviderLaunch.sessionMeta(base, s.systemPrompt, s.name, orchestrator);
            if (meta != null && s.systemPrompt != null) {
                // The machine loads a recorded session only after a disk resume, so load rides only then.
                launch.put("sessionMeta", resumedFromDisk ? Map.of("new", meta, "load", meta) : Map.of("new", meta));
                metaLaunches.add(s.id);
            } else {
                metaLaunches.remove(s.id);
            }
        } else {
            metaLaunches.remove(s.id);
        }
        var identity = gitIdentity(workspaces.repositoryPath(s.workspaceId));
        if (identity != null) {
            // node-link.md "Commit identity": every launch, resolved again each time.
            launch.put("gitIdentity", identity);
        }
        launch.put("agentName", label(s.name));
        if (r.get("ws_title") instanceof String t && label(t) != null) {
            launch.put("workspaceTitle", label(t));
        }
        var l = connector.link;
        if (r.get("checkout_of") instanceof String sharedHome && sharedHome.startsWith("home:")) {
            // A home-sharing agent works in the workspace's home checkout (nodeProtocol 19).
            if (l == null || l.protocol < Homes.HOMES_PROTOCOL) {
                throw new IllegalStateException("machine-update-required: the machine's link is below nodeProtocol 19");
            }
            launch.put("checkoutOf", Map.of("workspaceId", s.workspaceId, "homeId", sharedHome.substring("home:".length())));
        } else if (r.get("checkout_of") instanceof String sharedOwner && l != null && l.protocol >= SUB_AGENT_CHECKOUT_PROTOCOL) {
            // A sharing agent works in its owner's checkout: no checkout of its own.
            launch.put("checkoutOf", sharedOwner);
        } else if (l != null && l.protocol >= PREPARED_CHECKOUT_PROTOCOL && r.get("pins_json") instanceof String pj) {
            // A prepared agent (pins captured at creation) gets its checkout on every protocol 10 launch.
            var checkout = new LinkedHashMap<String, Object>();
            checkout.put("submodules", Json.parse(pj));
            var setupFn = setupSource;
            var setup = setupFn == null ? null : setupFn.apply(s.workspaceId);
            if (setup != null) {
                checkout.put("setup", setup);
            }
            launch.put("checkout", checkout);
            // Only with a checkout of the agent's own: a home or a shared checkout is never new.
            var warmFn = warmSource;
            var warm = warmFn == null ? null : warmFn.apply(s.workspaceId);
            if (warm != null) {
                launch.put("warm", warm);
            }
            if (r.get("setup_json") == null) {
                setSetup(s.workspaceId, s.id, Map.of("state", "pending"));
            }
        }
        if (l != null
                && l.protocol >= SUB_AGENT_FETCH_PROTOCOL
                && (s.parentAgentId != null || s.isBackground)) {
            // A sub-agent fetches the workspace's GitHub repository through this backend.
            Path wsRepo = workspaces.repositoryPath(s.workspaceId);
            String remoteUrl = wsRepo == null ? null : githubRemoteUrl(wsRepo);
            if (remoteUrl != null) {
                launch.put("forgeFetch", Map.of("remoteUrl", remoteUrl));
            }
        }
        if (l != null
                && l.protocol >= MachineRunner.FORGE_TOKEN_PROTOCOL
                && s.parentAgentId == null
                && !s.isBackground
                && (r.get("checkout_of") == null
                        // nodeProtocol 23: a top-level agent in a home checkout gets forge too.
                        || r.get("checkout_of") instanceof String co && co.startsWith("home:") && l.protocol >= FORGE_IN_HOME_PROTOCOL)) {
            // A top-level agent pushes to the workspace branch on GitHub when the machine holds a token.
            try {
                connector.forgeBind.get(FORGE_WAIT_MS, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                // Goes without forge.
            }
            String confirmed = connector.forgeConfirmed;
            if (confirmed != null && !confirmed.isEmpty()) {
                var forge = forgeLaunch(s.workspaceId, connector.protocol());
                if (forge != null) {
                    launch.put("forge", forge);
                }
            }
        }
        var hub = agents.runtime.mcp;
        if (l != null && l.protocol >= MachineRunner.MCP_PROXY_PROTOCOL && hub != null) {
            var proxiesList = hub.proxiesFor(s.workspaceId);
            if (!proxiesList.isEmpty()) {
                launch.put("mcpProxies", proxiesList);
            }
        }
        launch.values().removeIf(v -> v == null);
        if (!connector.send(launch)) {
            proxies.remove(s.id, proxy);
            throw new IllegalStateException("node-unavailable: the link to the machine closed");
        }
        try {
            String error = proxy.started.get(START_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (error != null) {
                proxies.remove(s.id, proxy);
                throw new IllegalStateException(error);
            }
        } catch (TimeoutException e) {
            proxies.remove(s.id, proxy);
            throw new IllegalStateException("remote-launch-failed: the machine did not start the agent in time");
        } catch (InterruptedException | ExecutionException e) {
            proxies.remove(s.id, proxy);
            throw new IllegalStateException("remote-launch-failed: " + e.getMessage());
        }
        return proxy;
    }

    static String label(String value) {
        if (value == null || value.strip().isEmpty()) {
            return null;
        }
        String v = value.strip();
        byte[] b = v.getBytes(StandardCharsets.UTF_8);
        if (b.length <= 256) {
            return v;
        }
        int cut = 256;
        while (cut > 0 && (b[cut] & 0xC0) == 0x80) {
            cut--;
        }
        return new String(b, 0, cut, StandardCharsets.UTF_8);
    }

    String repoKey(String ws) {
        Path repo = workspaces.repositoryPath(ws);
        // From the common git dir, so every workspace of one repository shares one cache on the machine.
        String common = repo == null ? null : git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir");
        return "r" + shortHash(common != null && !common.isBlank()
                ? common.strip()
                : String.valueOf(repo));
    }

    private static String shortHash(String text) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 12);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Submodule pins (node-link.md "Submodule pins"): every populated submodule
     * of the worktree, recursively and parents first, at its {@code HEAD}, with
     * the agent's {@code base} ref written in the submodule's own repository.
     * {@code moduleKey} comes from the submodule's common git dir.
     */
    List<Map<String, Object>> capturePins(Path worktree, String ws, String agentId) {
        var pins = new ArrayList<Map<String, Object>>();
        String out = git(worktree, "submodule", "foreach", "--recursive", "--quiet", "printf '%s\\t%s\\t%s\\t%s\\n' \"$displaypath\" \"$name\" \"$(git rev-parse HEAD)\" \"$(git rev-parse --path-format=absolute --git-common-dir)\"");
        if (out == null) {
            return pins;
        }
        for (String line : out.split("\n")) {
            String[] f = line.split("\t");
            if (f.length != 4 || !f[2].matches("[0-9a-f]{40}|[0-9a-f]{64}")) {
                continue;
            }
            if (git(worktree.resolve(f[0]), "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/base", f[2]) == null) {
                throw RpcException.internal("remote-launch-failed: could not write the base ref of submodule " + f[0]);
            }
            var pin = new LinkedHashMap<String, Object>();
            pin.put("path", f[0]);
            pin.put("name", f[1]);
            pin.put("commit", f[2]);
            pin.put("moduleKey", "m" + shortHash(f[3]));
            pins.add(pin);
        }
        return pins;
    }

    private void fail(String ws, String agentId, String code,
                      String detail) {
        var err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("detail", detail);
        store.tx(db -> {
            RemoteLedger.setJson(db, agentId, "placement_error_json", Json.write(err));
            return null;
        });
        agentUpdated(ws, agentId);
    }

    // ---- forwarded calls --------------------------------------------------------------------------

    static final long METHOD_NOT_FOUND = -32601;
    static final long INVALID_PARAMS = -32602;

    /** The frame was refused: not this lease's agent, or not forwarded. */
    static final long FORBIDDEN = -32003;

    /** The frame ran and failed; the message is the {@code ws.*} error. */
    static final long CALL_FAILED = -32000;

    static Map<String, Object> refusal(long code, String message) {
        var err = new LinkedHashMap<String, Object>();
        err.put("code", code);
        err.put("message", message);
        return Map.of("err", err);
    }

    // ---- forge token on the machine (nodeProtocol 15) ------------------------------------------------

    static final long FORGE_RECHECK_MS = 5 * 60_000;
    static final long FORGE_WAIT_MS = 10_000;

    /**
     * {@code Backoff::default}: a lost, wanted link is redialed after 500 ms,
     * doubling to 30 s.
     */
    static final long REDIAL_MIN_MS = 500;

    static final long REDIAL_MAX_MS = 30_000;

    /**
     * nodeProtocol 25: ask a remote machine for a delegated single-use node
     * invite.
     */
    Map<String, Object> nodeInvite(String machineId, String label, long timeoutMs) {
        return connectors.computeIfAbsent(machineId, Connector::new).requestNodeInvite(label, timeoutMs);
    }

    /** Negotiated node protocol of a connected machine, or 0 if not connected. */
    int negotiatedProtocol(String machineId) {
        var c = connectors.get(machineId);
        return c == null ? 0 : c.protocol();
    }

    /**
     * The GitHub token this backend resolves for its own git (by {@code
     * sourceControl.github.tokenSource}), or null when none resolves or {@code
     * exposeGitCredentialToChildren} is off.
     */
    private String forgeTokenNow() {
        var settings = GitCredential.settings;
        if (!GitCredential.expose(settings)) {
            return null;
        }
        String source = settings != null && settings.effective("sourceControl.github.tokenSource") instanceof String x
                ? x
                : "auto";
        String token = GitHub.usableToken(GitHub.resolve(source, secrets, new ArrayList<>()));
        return token != null && MachineRunner.usableForgeToken(token)
                ? token
                : null;
    }

    static String forgeHash(String token) {
        if (token == null) {
            return "";
        }
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(token.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * nodeProtocol 24 (#4087): the backend's bound GitLab instance root and
     * token as {@code [root, token]} when {@code sourceControl.gitlab.shareTokenWithRemoteMachines}
     * is enabled (default true), or {@code [root, null]} / null when off or unset.
     */
    private String[] gitlabForgeNow() {
        var settings = GitCredential.settings;
        Object share = settings == null ? null : settings.effective("sourceControl.gitlab.shareTokenWithRemoteMachines");
        boolean enabled = !(share instanceof Boolean b) || b;
        String rawHost = settings != null && settings.effective("sourceControl.gitlab.host") instanceof String h && !h.isBlank()
                ? h.strip()
                : settings != null && settings.effective("sourceControl.gitlab.instanceBaseUrl") instanceof String u && !u.isBlank()
                        ? u.strip()
                        : null;
        if (rawHost == null) {
            return null;
        }
        String root = normalizeGitlabRoot(rawHost);
        if (root == null) {
            return null;
        }
        if (!enabled) {
            return new String[] {root, null};
        }
        String token = secrets.load(GitLabAuth.TOKEN_ACCOUNT);
        if (token == null || !MachineRunner.usableForgeToken(token)) {
            return new String[] {root, null};
        }
        return new String[] {root, token};
    }

    static String normalizeGitlabRoot(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String s = raw.strip();
        if (s.startsWith("https://")) {
            s = s.substring("https://".length());
        } else if (s.startsWith("http://")) {
            s = s.substring("http://".length());
        }
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        s = s.toLowerCase(Locale.ROOT);
        return MachineRunner.gitlabRootValid(s) ? s : null;
    }

    static String gitlabRemoteUrl(String origin, String root) {
        if (origin == null || root == null || !MachineRunner.gitlabRootValid(root)) {
            return null;
        }
        String s = origin.strip();
        String lowerRoot = root.toLowerCase(Locale.ROOT);
        int slash = lowerRoot.indexOf('/');
        String rootHost = slash < 0 ? lowerRoot : lowerRoot.substring(0, slash);
        String rootHostNoPort = rootHost.contains(":") && !rootHost.endsWith("]")
                ? rootHost.substring(0, rootHost.lastIndexOf(':'))
                : rootHost;
        String projectPath = null;
        if (s.startsWith("https://") || s.startsWith("http://")) {
            String rest = s.substring(s.indexOf("://") + 3);
            int pSlash = rest.indexOf('/');
            if (pSlash <= 0) {
                return null;
            }
            String auth = rest.substring(0, pSlash);
            int at = auth.lastIndexOf('@');
            if (at >= 0) {
                auth = auth.substring(at + 1);
            }
            String path = rest.substring(pSlash + 1);
            if (!MachineRunner.gitlabRootMatches(lowerRoot, auth, path)) {
                return null;
            }
            String rootPrefix = slash < 0 ? "" : lowerRoot.substring(slash + 1) + "/";
            projectPath = rootPrefix.isEmpty() ? path : path.substring(rootPrefix.length());
        } else if (s.startsWith("git@") && s.contains(":")) {
            int colon = s.indexOf(':');
            String host = s.substring("git@".length(), colon);
            if (!host.equalsIgnoreCase(rootHostNoPort)) {
                return null;
            }
            projectPath = s.substring(colon + 1);
        }
        if (projectPath == null || projectPath.isBlank() || !projectPath.contains("/")) {
            return null;
        }
        while (projectPath.startsWith("/")) {
            projectPath = projectPath.substring(1);
        }
        if (!projectPath.endsWith(".git")) {
            projectPath = projectPath + ".git";
        }
        return "https://" + lowerRoot + "/" + projectPath;
    }

    /**
     * {@code launch.forge} for a top-level agent of a workspace whose origin is
     * on GitHub or (nodeProtocol 24) the bound GitLab instance: the HTTPS remote
     * and the workspace branch; null otherwise.
     */
    private Map<String, Object> forgeLaunch(String ws, int protocol) {
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            return null;
        }
        String origin = git(repo, "config", "--get", "remote.origin.url");
        if (origin == null || origin.isBlank()) {
            return null;
        }
        String branch = store.tx(db -> store.findWorkspace(db, ws))
                             .map(w -> w.str("branch"))
                             .orElse(null);
        if (branch == null || branch.isBlank()) {
            String head = git(repo, "symbolic-ref", "--quiet", "--short", "HEAD");
            branch = head == null ? null : head.strip();
        }
        if (branch == null || branch.isBlank()) {
            return null;
        }
        var ref = GitRemoteUrl.github(origin.strip());
        if (ref != null) {
            var forge = new LinkedHashMap<String, Object>();
            forge.put("remoteUrl", "https://github.com/"
                    + ref.owner()
                    + "/"
                    + ref.name()
                    + ".git");
            forge.put("branch", branch);
            return forge;
        }
        if (protocol >= Executor.GITLAB_FORGE_PROTOCOL) {
            String[] gl = gitlabForgeNow();
            if (gl != null && gl[0] != null) {
                String remoteUrl = gitlabRemoteUrl(origin, gl[0]);
                if (remoteUrl != null) {
                    var forge = new LinkedHashMap<String, Object>();
                    forge.put("remoteUrl", remoteUrl);
                    forge.put("branch", branch);
                    forge.put("gitlab", gl[0]);
                    return forge;
                }
            }
        }
        return null;
    }

    // ---- workspace homes (nodeProtocol 19) -------------------------------------------------------------

    /** The orchestrator's workspace homes. */
    final Homes homes;

    /**
     * {@code GitIdentity}: the workspace checkout's {@code user.name} and
     * {@code user.email} by git's config chain; null when either does not
     * resolve.
     */
    static Map<String, Object> gitIdentity(Path repo) {
        if (repo == null) {
            return null;
        }
        String name = git(repo, "config", "--get", "user.name");
        String email = git(repo, "config", "--get", "user.email");
        if (name == null
                || email == null
                || name.isBlank()
                || email.isBlank()) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("name", name.strip());
        m.put("email", email.strip());
        return m;
    }

    /**
     * Sends one home frame without a reply (pty frames); false without a 19+
     * link.
     */
    boolean homeSend(String nodeId, Map<String, Object> frame) {
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        try {
            c.ensure();
        } catch (RuntimeException e) {
            return false;
        }
        var l = c.link;
        return l != null && l.protocol >= Homes.HOMES_PROTOCOL && l.send(frame);
    }

    static final int SESSION_META_PROTOCOL = 21;
    static final int FORGE_IN_HOME_PROTOCOL = 23;
    static final int SETUP_RETRY_PROTOCOL = 22;

    private static RpcException retryRefusal(String code, String message) {
        return new RpcException(RpcException.INVALID_PARAMS, message, new LinkedHashMap<String, Object>(Map.of("code", code)));
    }

    /**
     * {@code agent.retrySetup} (nodes.md "Retrying a remote agent's setup"):
     * the checks in order (not remote, shared, state, the turn rule, the link,
     * the script), then one {@code setupRetry} and its reply within 10 s.
     */
    @SuppressWarnings("unchecked")
    Map<String, Object> retrySetup(String ws, String agentId, boolean byAgent) {
        var rows = store.tx(db -> store.rows(db, "SELECT r.*, m.name AS machine_name FROM " + RemoteLedger.AGENTS + " r LEFT JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?", agentId));
        if (rows.isEmpty() || !(rows.getFirst().get("setup_json") instanceof String sj) || !(Json.parse(sj) instanceof Map<?, ?> setupNow)) {
            throw retryRefusal("setup-retry-not-remote", "Retry setup is for a remote agent's checkout on its machine; this agent has no setup there.");
        }
        var r = rows.getFirst();
        if (r.get("checkout_of") != null) {
            throw retryRefusal("setup-retry-shared-checkout", "setup-retry-shared-checkout: this agent works in another agent's checkout or in a home; retry the setup of the checkout's owner");
        }
        String state = String.valueOf(setupNow.get("state"));
        if (!state.equals("failed") && !state.equals("running")) {
            throw retryRefusal("setup-retry-not-failed", "setup-retry-not-failed: the agent's setup is " + state);
        }
        if (!byAgent && agents.runtime.isBusy(agentId)) {
            throw retryRefusal("agent-busy", "agent-busy: the agent is running a turn; retry when the turn ends");
        }
        String nodeId = (String) r.get("node_id");
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        NodeLink l;
        try {
            c.ensure();
            l = c.link;
        } catch (RuntimeException e) {
            l = null;
        }
        if (l == null) {
            throw new RpcException(RpcException.INTERNAL, "machine-unreachable: " + r.get("machine_name") + " could not be reached",
                    new LinkedHashMap<String, Object>(Map.of("code", "machine-unreachable")));
        }
        if (l.protocol < SETUP_RETRY_PROTOCOL) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "machine-update-required");
            data.put("update", "machine");
            data.put("reason", "setup-retry");
            throw new RpcException(RpcException.INVALID_PARAMS, "machine-update-required: update Intent on " + r.get("machine_name") + " to retry its setup", data);
        }
        var setupFn = setupSource;
        var setup = setupFn == null ? null : setupFn.apply(ws);
        if (setup == null) {
            throw retryRefusal("setup-retry-no-script", "setup-retry-no-script: the workspace has no setup script now");
        }
        String requestId = UUID.randomUUID().toString();
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "setupRetry");
        frame.put("requestId", requestId);
        frame.put("agentId", agentId);
        frame.put("setup", setup);
        var reply = new CompletableFuture<Map<String, Object>>();
        c.homeReplies.put(requestId, reply);
        Map<String, Object> got;
        try {
            got = l.send(frame) ? reply.get(10, TimeUnit.SECONDS) : null;
        } catch (Exception e) {
            got = null;
        } finally {
            c.homeReplies.remove(requestId);
        }
        if (got == null) {
            throw new RpcException(RpcException.INTERNAL, "machine-unreachable: " + r.get("machine_name") + " did not answer the setup retry",
                    new LinkedHashMap<String, Object>(Map.of("code", "machine-unreachable")));
        }
        if (!"started".equals(got.get("outcome"))) {
            String error = got.get("error") instanceof String e ? e : "node-setup-retry-not-running";
            String code = error.startsWith("node-setup-retry-shared")
                    ? "setup-retry-shared-checkout"
                    : error.startsWith("node-setup-retry-not-failed") ? "setup-retry-not-failed" : "agent-not-running";
            throw retryRefusal(code, code + ": " + error);
        }
        var running = new LinkedHashMap<String, Object>();
        running.put("state", "running");
        if (got.get("startedAt") instanceof String at) {
            running.put("startedAt", at);
        }
        setSetup(ws, agentId, running);
        var out = new LinkedHashMap<String, Object>();
        out.put("agentId", agentId);
        out.put("setup", running);
        return out;
    }

    /** Agents whose last launch carried the instructions in sessionMeta. */
    private final Set<String> metaLaunches = ConcurrentHashMap.newKeySet();

    @Override
    public boolean instructionsInMeta(String agentId) {
        return metaLaunches.contains(agentId);
    }

    /**
     * Startup wiring: route the HomeMethod calls of homed workspaces to their
     * homes.
     */
    public void routeHomes(Router router) {
        homes.route(router);
    }

    /** Startup wiring: the owner's cloud machine entries (E2B). */
    public void useCloudMachines(Router router) {
        var cloud = new CloudMachines(store, events, secrets);
        cloud.register(router);
        this.cloudStarts = new CloudStarts(store, cloud, machines, this);
        cloud.starts = cloudStarts;
        cloud.machines = machines;
        cloudStarts.startSupervisor();
    }

    /**
     * The provider selection a placement walk admits on a cloud row with (set
     * around agent.create's admission).
     */
    static final ThreadLocal<String> WALK_PROVIDER = new ThreadLocal<>();

    /** E2B sandbox starts (set by {@link #useCloudMachines}). */
    volatile CloudStarts cloudStarts;

    /**
     * {@code admit} for {@code placement.target: "e2b"}: null when the
     * placement is not about a cloud machine.
     */
    Admitted admitCloud(Object placement, String providerRef) {
        var c = cloudStarts;
        if (c == null || !CloudStarts.isCloud(placement)) {
            return null;
        }
        return c.admit(placement, providerRef, agents.providers);
    }

    /**
     * Places an agent on a new sandbox of {@code entry}: its base ref at the
     * workspace's HEAD, no machine yet ({@code cloudStart} creating-sandbox),
     * then the start in the background.
     */
    Map<String, Object> placeCloud(String ws, String agentId, Admitted entry) {
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no git repository to start a remote agent from");
        }
        String head = git(repo, "rev-parse", "HEAD");
        if (head == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no commit to start a remote agent from");
        }
        String base = head.strip();
        if (git(repo, "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/base", base) == null) {
            throw RpcException.internal("remote-launch-failed: could not write the agent's base ref");
        }
        String common = git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir");
        String repoPath = common != null && !common.isBlank()
                ? common.strip()
                : repo.toString();
        String pins = Json.write(capturePins(repo, ws, agentId));
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("target", "e2b");
        resolved.put("checkout", "isolated");
        resolved.put("cloudMachineId", entry.entryId());
        var cloud = new LinkedHashMap<String, Object>();
        cloud.put("entryName", entry.entryName());
        cloud.put("step", "creating-sandbox");
        store.tx(
                db -> RemoteLedger.placeTx(
                        db,
                        agentId,
                        ws,
                        "",
                        "",
                        "",
                        base,
                        Json.write(resolved),
                        pins,
                        null,
                        Json.write(cloud)));
        cloudStarts.begin(ws, agentId);
        return fields(agentId);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> cloudOf(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT cloud_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        return !rows.isEmpty() && rows.getFirst().get("cloud_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> m
                ? new LinkedHashMap<>((Map<String, Object>) m)
                : new LinkedHashMap<>();
    }

    /**
     * Whether the agent is a cloud agent (it runs, or waits to run, on an E2B
     * sandbox).
     */
    boolean cloudAgent(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT cloud_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        return !rows.isEmpty() && rows.getFirst().get("cloud_json") != null;
    }

    /**
     * {@code admit} step 1: the sub-agent of a cloud agent with no placement
     * goes to its parent's sandbox once it runs; the launch must send a profile
     * environment (a sandbox has no sign-in).
     */
    Map<String, Object> admitCloudChild(String ws, String parentId, String providerRef) {
        var c = cloudStarts;
        if (c == null) {
            throw unavailable(true);
        }
        var plan = agents.providers == null ? null : agents.providers.remoteLaunchPlan(providerRef, true);
        if (plan == null || plan.env() == null || plan.env()
                .entries()
                .stream()
                .noneMatch(e -> e.value() != null)) {
            throw CloudStarts.cloudProfileRequired(providerRef);
        }
        var parentWs = store.tx(db -> store.rows(db, "SELECT workspace_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", parentId));
        c.waitLinked(parentWs.isEmpty() ? ws : (String) parentWs.getFirst().get("workspace_id"),
                parentId);
        var rows = store.tx(db -> store.rows(db, "SELECT m.* FROM " + RemoteLedger.AGENTS + " r JOIN " + NodeLedger.MACHINES + " m ON m.id = r.node_id WHERE r.agent_id = ?", parentId));
        if (rows.isEmpty()) {
            throw unavailable(true);
        }
        return rows.getFirst();
    }

    /**
     * A cloud parent's sub-agent shares its sandbox: it is a cloud agent too
     * (its record names the entry).
     */
    void markCloudChild(String childId, String parentId) {
        var parent = cloudOf(parentId);
        var cloud = new LinkedHashMap<String, Object>();
        cloud.put("entryName", parent.get("entryName"));
        // Its view is the parent's: placement target e2b with the parent's entry (on_machine).
        var placement = new LinkedHashMap<String, Object>();
        placement.put("target", "e2b");
        placement.put("checkout", "isolated");
        placement.put("cloudMachineId", cloudEntry(parentId));
        store.tx(db -> {
            RemoteLedger.setJson(db, childId, "cloud_json", Json.write(cloud));
            RemoteLedger.setJson(db, childId, "placement_json", Json.write(placement));
            return null;
        });
    }

    /** Whether the cloud agent runs on its sandbox's machine row. */
    boolean cloudLinked(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT node_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        return !rows.isEmpty() && rows.getFirst().get("node_id") instanceof String n && !n.isEmpty();
    }

    /** The E2B entry a cloud agent's sandbox starts with. */
    String cloudEntry(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT placement_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        if (!rows.isEmpty() && Json.parse((String) rows.getFirst().get("placement_json")) instanceof Map<?, ?> p && p.get("cloudMachineId") instanceof String id) {
            return id;
        }
        return null;
    }

    /**
     * Clear {@code placement.cloudMachineId} on every agent still on entry
     * {@code id}.
     */
    void forgetCloudEntry(String id) {
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id, workspace_id, placement_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE cloud_json IS NOT NULL"))) {
            if (Json.parse((String) r.get("placement_json")) instanceof Map<?, ?> p && id.equals(p.get("cloudMachineId"))) {
                var next = new LinkedHashMap<String, Object>();
                p.forEach((k, v) -> next.put(String.valueOf(k), v));
                next.remove("cloudMachineId");
                store.tx(db -> {
                    RemoteLedger.setJson(db, (String) r.get("agent_id"), "placement_json",
                            Json.write(next));
                    return null;
                });
                agentUpdated((String) r.get("workspace_id"), (String) r.get("agent_id"));
            }
        }
    }

    /** Keep the entry picked again for a cloud agent (its view names it). */
    void setCloudEntry(String ws, String agentId, String entryId,
                       String entryName) {
        var rows = store.tx(db -> store.rows(db, "SELECT placement_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        if (rows.isEmpty() || !(Json.parse((String) rows.getFirst().get("placement_json")) instanceof Map<?, ?> p)) {
            return;
        }
        var next = new LinkedHashMap<String, Object>();
        p.forEach((k, v) -> next.put(String.valueOf(k), v));
        next.put("cloudMachineId", entryId);
        var cloud = cloudOf(agentId);
        cloud.put("entryName", entryName);
        store.tx(db -> {
            RemoteLedger.setJson(db, agentId, "placement_json", Json.write(next));
            RemoteLedger.setJson(db, agentId, "cloud_json", Json.write(cloud));
            return null;
        });
        agentUpdated(ws, agentId);
    }

    String agentName(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT name FROM agent_session WHERE id = ?", agentId));
        return rows.isEmpty() ? "" : String.valueOf(rows.getFirst().get("name"));
    }

    String backendName() {
        return machines.backendName();
    }

    /**
     * {@code step}: the agent's start step, announced; clears an earlier
     * placement error.
     */
    void cloudStep(String ws, String agentId, String step) {
        var cloud = cloudOf(agentId);
        cloud.put("step", step);
        store.tx(db -> {
            RemoteLedger.setJson(db, agentId, "cloud_json", Json.write(cloud));
            RemoteLedger.setJson(db, agentId, "placement_error_json", null);
            return null;
        });
        agentUpdated(ws, agentId);
    }

    /** The link: the agent runs on the sandbox's machine row, with its lease. */
    void cloudLink(String ws, String agentId, String machineId,
                   String entryName) {
        var rows = store.tx(db -> store.rows(db, "SELECT lease_id FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId));
        if (rows.isEmpty()) {
            throw CloudMachines.unavailable("api-error", true, null, "the cloud machine's row is gone", null);
        }
        var cloud = new LinkedHashMap<String, Object>();
        cloud.put("entryName", entryName);
        store.tx(db -> {
            RemoteLedger.link(
                    db,
                    agentId,
                    ws,
                    machineId,
                    (String) rows.getFirst().get("lease_id"),
                    entryName,
                    Ids.now());
            RemoteLedger.setJson(db, agentId, "cloud_json", Json.write(cloud));
            RemoteLedger.setJson(db, agentId, "placement_error_json", null);
            return null;
        });
        agentUpdated(ws, agentId);
    }

    /**
     * {@code record_failure}: the placement error; no {@code cloudStart};
     * unlinked again.
     */
    void cloudFailed(String ws, String agentId, Map<String, Object> error) {
        var cloud = cloudOf(agentId);
        cloud.remove("step");
        store.tx(db -> {
            RemoteLedger.link(db, agentId, ws, "", "", "",
                    Ids.now());
            RemoteLedger.setJson(db, agentId, "cloud_json", Json.write(cloud));
            RemoteLedger.setJson(db, agentId, "placement_error_json", Json.write(error));
            return null;
        });
        agentUpdated(ws, agentId);
    }

    // ---- imported workspaces (nodes.md "Imported workspaces") -----------------------------------------

    private static final Logger LOG = Logger.getLogger(RemoteAgents.class.getName());

    static final String NO_RUNNER_REASON = "No runner can take this transferred agent yet; it tries again at your next message.";

    private final Map<String, Object> placementLocks = new ConcurrentHashMap<>();

    /**
     * {@code place_imported_workspace}: the workspace's home (on an
     * orchestrator, when it has none and a repository), then each marked
     * agent's runner. Best-effort.
     */
    void placeImportedWorkspace(String ws) {
        if (DaemonMode.orchestrator() && homes.get(ws) == null && workspaces.repositoryPath(ws) != null) {
            try {
                homes.record(ws, homes.choose());
            } catch (RuntimeException e) {
                LOG.warning("import: no home for the workspace; move it with workspace.setHome: " + e.getMessage());
            }
        }
        for (var r : store.tx(db -> store.rows(db, "SELECT id FROM agent_session WHERE workspace_id = ? AND metadata LIKE '%importPlacementPending%'", ws))) {
            try {
                placeImported((String) r.get("id"));
            } catch (RuntimeException e) {
                LOG.info("import: agent not placed; it tries again at its next start: " + e.getMessage());
            }
        }
    }

    @Override
    public boolean placeIfImported(Session s) {
        if (!importMarked(s.id)) {
            return false;
        }
        placeImported(s.id);
        return placed(s.id);
    }

    @SuppressWarnings("unchecked")
    private boolean importMarked(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT metadata FROM agent_session WHERE id = ?", agentId));
        return !rows.isEmpty()
                && rows.getFirst().get("metadata") instanceof String m
                && Json.parse(m) instanceof Map<?, ?> md
                && md.containsKey("importPlacementPending");
    }

    @SuppressWarnings("unchecked")
    private void clearImportMark(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT metadata FROM agent_session WHERE id = ?", agentId));
        if (!rows.isEmpty() && rows.getFirst().get("metadata") instanceof String m && Json.parse(m) instanceof Map<?, ?> md) {
            var next = new LinkedHashMap<String, Object>((Map<String, Object>) md);
            next.remove("importPlacementPending");
            store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = ? WHERE id = ?",
                    Json.write(next), agentId));
        }
    }

    /**
     * {@code place_imported_agent}: walk the ordered machine list with the
     * agent's provider, as an unplaced {@code agent.create} does. On a daemon
     * that runs providers itself a refusal keeps the agent here; on an
     * orchestrator it keeps its mark, gets a blocker naming the refusal, and
     * the refusal is thrown.
     */
    void placeImported(String agentId) {
        synchronized (placementLocks.computeIfAbsent(agentId, k -> new Object())) {
            var rows = store.tx(db -> store.rows(db, "SELECT workspace_id, provider, retired_at, attention_request_kind, attention_request_reason FROM agent_session WHERE id = ?", agentId));
            if (rows.isEmpty() || !importMarked(agentId)) {
                return;
            }
            var row = rows.getFirst();
            String ws = (String) row.get("workspace_id");
            if (row.get("retired_at") != null || placed(agentId)) {
                clearImportMark(agentId);
                return;
            }
            String provider = row.get("provider") instanceof String p && !p.isBlank()
                    ? p
                    : agents.settingValue("model.defaultProvider") instanceof String d && !d.isBlank()
                            ? d.strip()
                            : null;
            try {
                if (provider == null) {
                    throw RpcException.invalidParams("the imported agent has no provider and no default is set");
                }
                Map<String, Object> machine;
                WALK_PROVIDER.set(provider);
                try {
                    machine = admit(ws, null);
                } finally {
                    WALK_PROVIDER.remove();
                }
                if (machine != null && machine.get("cloudAdmitted") instanceof Admitted cloud) {
                    placeCloud(ws, agentId, cloud);
                } else if (machine != null) {
                    place(ws, agentId, machine, null, null);
                } else if (!DaemonMode.maySpawnProviderLocally()) {
                    throw unavailable(false);
                }
                clearImportMark(agentId);
                if ("blocker".equals(row.get("attention_request_kind")) && row.get("attention_request_reason") instanceof String reason && reason.startsWith(NO_RUNNER_REASON)) {
                    store.tx(db -> store.exec(db, "UPDATE agent_session SET attention_request_kind = NULL, attention_request_reason = NULL, attention_request_timestamp = NULL WHERE id = ?", agentId));
                    var cached = agents.load(agentId);
                    if (cached != null) {
                        cached.attentionRequestKind = null;
                        cached.attentionRequestReason = null;
                        cached.attentionRequestTimestamp = null;
                    }
                }
            } catch (RpcException e) {
                if (DaemonMode.maySpawnProviderLocally()) {
                    // A daemon that runs providers itself keeps the agent here.
                    clearImportMark(agentId);
                } else {
                    String reason = NO_RUNNER_REASON + " " + e.getMessage();
                    String now = Ids.now();
                    store.tx(db -> store.exec(db, "UPDATE agent_session SET attention_request_kind = 'blocker', attention_request_reason = ?, attention_request_timestamp = ?, updated_at = ? WHERE id = ?",
                            reason, now, now, agentId));
                    var cached = agents.load(agentId);
                    if (cached != null) {
                        cached.attentionRequestKind = "blocker";
                        cached.attentionRequestReason = reason;
                        cached.attentionRequestTimestamp = now;
                    }
                    agentUpdated(ws, agentId);
                    throw e;
                }
            }
            agentUpdated(ws, agentId);
        }
    }

    /** The backend's git service (resolves a workspace's registered git roots). */
    GitService gitService() {
        return agents.git;
    }

    Homes homesOf() {
        return homes;
    }

    /** A cloud entry's name (its id when it is gone). */
    String cloudEntryName(String id) {
        var rows = store.tx(db -> store.rows(db, "SELECT config_json AS json FROM cloud_machine_provider WHERE id = ?", id));
        return !rows.isEmpty() && Json.parse((String) rows.getFirst().get("json")) instanceof Map<?, ?> m && m.get("name") instanceof String n
                ? n
                : id;
    }

    List<Home> homesOn(String machineId) {
        return homes.onMachine(machineId);
    }

    boolean pushHome(Home h) {
        return homes.push(h);
    }

    /** The turns running on agents placed on {@code machineId}. */
    int turnsOn(String machineId) {
        int n = 0;
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE node_id = ?", machineId))) {
            if (agents.runtime.isBusy((String) r.get("agent_id"))) {
                n++;
            }
        }
        return n;
    }

    /**
     * Close the machine's link (a paused sandbox is dialed again at its next
     * use).
     */
    void closeLink(String machineId) {
        var c = connectors.get(machineId);
        if (c == null) {
            return;
        }
        // A paused sandbox never answers the close: its agents are parked here. The next message
        // dials again (resuming the sandbox); a machine that kept its memory still runs them and they
        // stay attached, one that kept only its disk does not, and they launch again.
        c.pausedClose = true;
        for (var p : proxies.values()) {
            if (p.connector == c) {
                p.parked = true;
            }
        }
        NodeLink l;
        synchronized (c) {
            l = c.link;
            c.link = null;
        }
        if (l != null) {
            l.close(1000, "");
        }
    }

    /**
     * The agents on a removed cloud machine are left without one (their next
     * message starts a new sandbox).
     */
    void unlinkAgentsOf(String machineId, Map<String, Object> error) {
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id, workspace_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE node_id = ?", machineId))) {
            String id = (String) r.get("agent_id");
            var proxy = proxies.remove(id);
            if (proxy != null) {
                proxy.exited(null);
            }
            store.tx(db -> {
                RemoteLedger.link(db, id, (String) r.get("workspace_id"), "",
                        "", "", Ids.now());
                RemoteLedger.setJson(db, id, "placement_error_json",
                        error == null ? null : Json.write(error));
                return null;
            });
            agentUpdated((String) r.get("workspace_id"), id);
        }
    }

    /**
     * Remove a failed start's machine row and its token (no event: it was never
     * linked).
     */
    void dropCloudRow(String machineId) {
        var c = connectors.remove(machineId);
        if (c != null && c.link != null) {
            c.link.close(1000, "");
        }
        try {
            secrets.delete(RemoteMachines.account(machineId));
        } catch (IOException | RuntimeException e) {
            // Best effort: the row goes either way.
        }
        store.tx(db -> {
            // remove_machine: its live leases end (end_machine_leases) and the row goes.
            NodeLedger.endLeases(db, machineId);
            return store.exec(db, "DELETE FROM exposed_machine WHERE id = ?", machineId);
        });
    }

    /**
     * The machine's negotiated protocol after connecting (on demand), or -1
     * when it cannot be reached.
     */
    int connectedProtocol(String nodeId) {
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        try {
            c.ensure();
        } catch (RuntimeException e) {
            return -1;
        }
        var l = c.link;
        return l == null ? -1 : l.protocol;
    }

    /**
     * One home frame and its reply (homeOpenReply, homePushReply), or null
     * without a 19+ link or an answer in time.
     */
    Map<String, Object> homeRequest(String nodeId, Map<String, Object> frame, long timeoutMs) {
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        try {
            c.ensure();
        } catch (RuntimeException e) {
            return null;
        }
        var l = c.link;
        if (l == null || l.protocol < Homes.HOMES_PROTOCOL) {
            return null;
        }
        String requestId = String.valueOf(frame.get("requestId"));
        var reply = new CompletableFuture<Map<String, Object>>();
        c.homeReplies.put(requestId, reply);
        try {
            if (!l.send(frame)) {
                return null;
            }
            return reply.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            return null;
        } finally {
            c.homeReplies.remove(requestId);
        }
    }

    /**
     * An agent placed on the home's machine works in the home checkout
     * (nodes.md "The home checkout" 1).
     */
    private Map<String, Object> placeHome(String ws, String agentId, Map<String, Object> machine,
            String homeId) {
        Path repo = workspaces.repositoryPath(ws);
        String head = repo == null ? null : git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/home/head");
        if (head == null && repo != null) {
            head = git(repo, "rev-parse", "HEAD");
        }
        if (head == null) {
            throw RpcException.invalidParams("invalid params: placement: the workspace has no commit to start a remote agent from");
        }
        String common = git(repo, "rev-parse", "--path-format=absolute", "--git-common-dir");
        String repoPath = common != null && !common.isBlank()
                ? common.strip()
                : repo.toString();
        var resolved = new LinkedHashMap<String, Object>();
        resolved.put("target", "remote");
        resolved.put("nodeId", machine.get("id"));
        String base = head.strip();
        store.tx(
                db -> RemoteLedger.placeTx(
                        db,
                        agentId,
                        ws,
                        (String) machine.get("id"),
                        (String) machine.get("lease_id"),
                        (String) machine.get("name"),
                        base,
                        Json.write(resolved),
                        null,
                        "home:" + homeId,
                        null));
        return fields(agentId);
    }

    /**
     * {@code leave_moved_home}: agents that shared a moved-away home stay on
     * their machine; at their next start each runs in a checkout of its own
     * made from the last home refs (its base and wip are written from home/head
     * and home/wip). No agent moves between machines.
     */
    void leaveMovedHome(String ws, String oldHomeId) {
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            return;
        }
        String head = git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/home/head");
        String wip = git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/home/wip");
        for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE workspace_id = ? AND checkout_of = ?",
                ws, "home:" + oldHomeId))) {
            String agentId = (String) r.get("agent_id");
            if (head != null) {
                git(repo, "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/base",
                        head.strip());
            }
            if (wip != null) {
                git(repo, "update-ref", "refs/intent/ws/" + ws + "/agents/" + agentId + "/wip",
                        wip.strip());
            }
            store.tx(db -> {
                RemoteLedger.setCheckout(db, agentId, null);
                RemoteLedger.setJson(db, agentId, "pins_json", "[]");
                if (head != null) {
                    RemoteLedger.setText(db, agentId, "base_commit", head.strip());
                }
                return null;
            });
            agentUpdated(ws, agentId);
            // home_moved_notice: the agent learns at its next prompt (and in its transcript) that it now
            // works on its own copy.
            var names = store.tx(db -> store.rows(db, "SELECT m.name FROM " + RemoteLedger.AGENTS + " r JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?", agentId));
            String machineName = names.isEmpty() ? "" : String.valueOf(names.getFirst().get("name"));
            String notice = "The workspace's home moved. This agent stays on \"" + machineName + "\" with its own copy of the home's last saved work. Changes here and in the home no longer reach each other.";
            store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(COALESCE(metadata, '{}'), '$.pendingHomeMovedNotice', ?) WHERE id = ?",
                    notice, agentId));
            try {
                agents.appendSystemMessage(agentId, notice, null);
            } catch (RuntimeException e) {
                LOG.warning("could not add the home-moved notice to the transcript");
            }
        }
    }

    // ---- quick actions on a machine (nodeProtocol 18) ------------------------------------------------

    static final int QUICK_ACTIONS_PROTOCOL = 18;

    /**
     * {@code agent.completeOnce} on an orchestrator: the first listed machine
     * that is online, on protocol 18 or later and lists the provider runs it
     * with one {@code oneShot}; never a second machine, never here.
     */
    Map<String, Object> quickComplete(String selection, String model, String prompt,
            String system, String requestedEffort, long timeoutMs) {
        String providerId = CompleteOnce.base(selection);
        // The launch rules: a profile's overlay travels with the one-shot; an unmarked Default sends nothing.
        var providerSvc = agents.providers;
        ProfileEnv profile = providerSvc == null ? null : providerSvc.remoteLaunchPlan(selection, false).env();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        boolean anyMachine = false;
        String older = null;
        Connector chosen = null;
        NodeLink link = null;
        String name = null;
        for (var key : walkOrder()) {
            if (!"machine".equals(key.get("kind"))) {
                continue;
            }
            String nodeId = String.valueOf(key.get("nodeId"));
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND state NOT IN ('revoked', 'update-required')", nodeId));
            if (rows.isEmpty()) {
                continue;
            }
            anyMachine = true;
            var c = connectors.computeIfAbsent(nodeId, Connector::new);
            try {
                c.ensure();
            } catch (RuntimeException e) {
                continue;
            }
            var l = c.link;
            if (l == null) {
                continue;
            }
            String machineName = String.valueOf(rows.getFirst().get("name"));
            if (l.protocol < QUICK_ACTIONS_PROTOCOL) {
                if (older == null) {
                    older = machineName;
                }
                continue;
            }
            boolean lists = false;
            if (rows.getFirst().get("capabilities_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> caps && caps.get("providers") instanceof List<?> ps) {
                lists = ps.stream().anyMatch(p -> p instanceof Map<?, ?> pm && providerId.equals(pm.get("id")));
            }
            if (!lists) {
                continue;
            }
            chosen = c;
            link = l;
            name = machineName;
            break;
        }
        if (chosen == null) {
            return CompleteOnce.unavailable(!anyMachine
                    ? CompleteOnce.NO_MACHINE
                    : older != null ? "update Intent on " + older + " to run quick actions there" : "no machine for quick actions is online");
        }
        String requestId = UUID.randomUUID().toString();
        var input = new LinkedHashMap<String, Object>();
        input.put("providerId", providerId);
        input.put("prompt", prompt);
        if (system != null) {
            input.put("systemPrompt", system);
        }
        if (model != null) {
            input.put("model", model);
        }
        var effort = new LinkedHashMap<String, Object>();
        if (requestedEffort != null) {
            effort.put("requested", requestedEffort);
        }
        effort.put("saved", List.of());
        input.put("effort", effort);
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "oneShot");
        frame.put("requestId", requestId);
        frame.put("operation", "complete");
        frame.put("input", input);
        if (profile != null) {
            frame.put("profileEnv", profile.toNodeWire());
        }
        frame.put("timeoutMs", Math.max(1, timeoutMs));
        var reply = new CompletableFuture<Map<String, Object>>();
        chosen.oneShotReplies.put(requestId, reply);
        Map<String, Object> got = null;
        boolean timedOut = false;
        try {
            if (link.send(frame)) {
                got = reply.get(Math.max(1, deadline - System.nanoTime()) + TimeUnit.SECONDS.toNanos(5), TimeUnit.NANOSECONDS);
            }
        } catch (TimeoutException e) {
            timedOut = true;
        } catch (Exception e) {
            got = null;
        } finally {
            chosen.oneShotReplies.remove(requestId);
        }
        if (timedOut) {
            var cancel = new LinkedHashMap<String, Object>();
            cancel.put("type", "oneShotCancel");
            cancel.put("requestId", requestId);
            link.send(cancel);
            throw RpcException.internal(providerId + ": timed out after " + timeoutMs + "ms");
        }
        if (got == null) {
            return CompleteOnce.unavailable(name + ": the link to the machine closed before it answered");
        }
        String outcome = String.valueOf(got.get("outcome"));
        String code = got.get("error") instanceof Map<?, ?> em && em.get("code") instanceof String x
                ? x
                : "";
        String message = got.get("error") instanceof Map<?, ?> em && em.get("message") instanceof String x
                ? x
                : "";
        return switch (outcome) {
            case "ok" -> {
                var out = new LinkedHashMap<String, Object>();
                out.put("text", got.get("text") instanceof String t ? t : "");
                yield out;
            }
            case "unavailable" -> CompleteOnce.unavailable(name + ": " + message);
            case "failed" -> {
                if (code.equals("effort-unsupported")) {
                    throw RpcException.invalidParams(message);
                }
                throw RpcException.internal(providerId + ": " + message);
            }
            default -> CompleteOnce.unavailable(name + ": the quick action was cancelled");
        };
    }

    // ---- sub-agent fetch through the backend (nodeProtocol 17) ----------------------------------------

    static final int SUB_AGENT_FETCH_PROTOCOL = 17;
    static final long FORGE_FETCH_TIMEOUT_MS = 30_000;
    static final long FORGE_REUSE_MS = 5_000;
    static final String FORGE_NS = "refs/namespaces/" + NodeGit.FORGE_NAMESPACE + "/";

    /**
     * One workspace repository's refresh: the one running, and when the last
     * good one ended.
     */
    private static final class ForgeRefresh {
        CompletableFuture<Boolean> running;
        long okAt;
    }

    private final Map<String, ForgeRefresh> forgeRefreshes = new ConcurrentHashMap<>();

    /**
     * The workspace origin as {@code https://github.com/<owner>/<repo>.git}, or
     * null.
     */
    static String githubRemoteUrl(Path repo) {
        String origin = git(repo, "config", "--get", "remote.origin.url");
        var ref = origin == null ? null : GitRemoteUrl.github(origin.strip());
        return ref == null ? null : "https://github.com/"
                + ref.owner()
                + "/"
                + ref.name()
                + ".git";
    }

    /**
     * Refreshes the {@code intent-forge} namespace from GitHub with this
     * backend's token; OPENs close together share one fetch, and one within
     * 5 s after a good fetch reuses it. True when the fetch succeeded.
     */
    boolean refreshForge(Path repo, String remoteUrl) {
        String key = repo.toAbsolutePath()
                         .normalize()
                         .toString();
        var state = forgeRefreshes.computeIfAbsent(key, k -> new ForgeRefresh());
        CompletableFuture<Boolean> run;
        boolean mine = false;
        synchronized (state) {
            if (state.running != null) {
                run = state.running;
            } else if (state.okAt != 0 && System.nanoTime() - state.okAt < TimeUnit.MILLISECONDS.toNanos(FORGE_REUSE_MS)) {
                return true;
            } else {
                run = state.running = new CompletableFuture<>();
                mine = true;
            }
        }
        if (mine) {
            boolean ok = false;
            try {
                ok = fetchForge(repo, remoteUrl);
            } finally {
                synchronized (state) {
                    if (ok) {
                        state.okAt = System.nanoTime();
                    }
                    state.running = null;
                }
                run.complete(ok);
            }
            return ok;
        }
        try {
            return run.get(FORGE_FETCH_TIMEOUT_MS + 5_000, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * {@code git fetch --prune --no-tags} into the namespace, then the default
     * branch as its HEAD.
     */
    private boolean fetchForge(Path repo, String remoteUrl) {
        var settings = GitCredential.settings;
        String source = settings != null && settings.effective("sourceControl.github.tokenSource") instanceof String x
                ? x
                : "auto";
        String token = GitHub.usableToken(GitHub.resolve(source, secrets, new ArrayList<>()));
        var base = new ArrayList<String>(List.of("git", "-c", "core.hooksPath=/dev/null", "-c", "credential.helper="));
        if (token != null) {
            // The token reaches git only through this process's environment, read by the helper.
            base.addAll(List.of("-c", "credential.https://github.com.helper=!f() { test \"$1\" = get && echo username=x-access-token && echo \"password=$INTENT_FORGE_TOKEN\"; }; f"));
        }
        var fetch = new ArrayList<String>(base);
        fetch.addAll(List.of("fetch", "--prune", "--no-tags", remoteUrl, "+refs/heads/*:" + FORGE_NS + "refs/heads/*",
                "+refs/tags/*:" + FORGE_NS + "refs/tags/*"));
        if (forgeGit(repo, fetch, token) == null) {
            return false;
        }
        var lsRemote = new ArrayList<String>(base);
        lsRemote.addAll(List.of("ls-remote", "--symref", remoteUrl, "HEAD"));
        String head = forgeGit(repo, lsRemote, token);
        if (head != null) {
            for (String line : head.split("\n")) {
                if (line.startsWith("ref: refs/heads/") && line.endsWith("\tHEAD")) {
                    String branch = line.substring("ref: ".length(), line.length() - "\tHEAD".length());
                    git(repo, "symbolic-ref", FORGE_NS + "HEAD", FORGE_NS + branch);
                }
            }
        }
        return true;
    }

    private static String forgeGit(Path repo, List<String> argv, String token) {
        try {
            var pb = new ProcessBuilder(argv)
                    .directory(repo.toFile())
                    .redirectError(Redirect.DISCARD);
            pb.environment().put("GIT_CONFIG_NOSYSTEM", "1");
            pb.environment().put("GIT_CONFIG_GLOBAL", "/dev/null");
            pb.environment().put("GIT_TERMINAL_PROMPT", "0");
            pb.environment().remove("INTENT_FORGE_TOKEN");
            if (token != null) {
                pb.environment().put("INTENT_FORGE_TOKEN", token);
            }
            Process p = pb.start();
            var out = CompletableFuture.supplyAsync(() -> {
                try {
                    return new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                } catch (IOException e) {
                    return "";
                }
            });
            if (!p.waitFor(FORGE_FETCH_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                p.destroyForcibly();
                return null;
            }
            return p.exitValue() == 0 ? out.get(5, TimeUnit.SECONDS) : null;
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean hasForgeRefs(Path repo) {
        String refs = git(repo, "for-each-ref", "--count=1", "--format=%(refname)", FORGE_NS + "refs/");
        return refs != null && !refs.isBlank();
    }

    /**
     * Before the first good fetch: the workspace's origin branches, origin/HEAD
     * and tags.
     */
    private static void seedForgeRefs(Path repo) {
        String refs = git(repo, "for-each-ref", "--format=%(objectname) %(refname)", "refs/remotes/origin/", "refs/tags/");
        if (refs == null) {
            return;
        }
        for (String line : refs.split("\n")) {
            int sp = line.indexOf(' ');
            if (sp < 0) {
                continue;
            }
            String sha = line.substring(0, sp);
            String ref = line.substring(sp + 1);
            if (ref.equals("refs/remotes/origin/HEAD")) {
                continue;
            }
            String target = ref.startsWith("refs/tags/") ? FORGE_NS + ref : FORGE_NS + "refs/heads/" + ref.substring("refs/remotes/origin/".length());
            git(repo, "update-ref", target, sha);
        }
        String head = git(repo, "symbolic-ref", "-q", "refs/remotes/origin/HEAD");
        if (head != null && head.strip().startsWith("refs/remotes/origin/")) {
            git(repo, "symbolic-ref", FORGE_NS + "HEAD",
                    FORGE_NS + "refs/heads/" + head.strip().substring("refs/remotes/origin/".length()));
        }
    }

    // ---- checkout files (nodeProtocol 16) -------------------------------------------------------------

    static final int CHECKOUT_FILES_PROTOCOL = 16;
    static final long CHECKOUT_READ_WAIT_MS = 60_000;

    /**
     * One piece of a remote agent's checkout, read on its machine ({@code
     * checkoutRead}); below protocol 16 {@code file-pull-unsupported}.
     */
    Piece checkoutRead(String agentId, PieceRequest read) {
        var rows = store.tx(db -> store.rows(db, "SELECT r.node_id, m.name FROM " + RemoteLedger.AGENTS + " r JOIN node_lease ml ON ml.node_id = r.node_id AND ml.id = r.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?",
                agentId));
        if (rows.isEmpty()) {
            throw CheckoutTransfer.refused("source-unavailable", "the agent's machine no longer serves it");
        }
        String nodeId = (String) rows.getFirst().get("node_id");
        String name = String.valueOf(rows.getFirst().get("name"));
        var c = connectors.computeIfAbsent(nodeId, Connector::new);
        NodeLink l;
        try {
            c.ensure();
            l = c.link;
        } catch (RuntimeException e) {
            throw CheckoutTransfer.refused("source-unavailable", "the machine " + name + " is offline; retry later");
        }
        if (l == null) {
            throw CheckoutTransfer.refused("source-unavailable", "the machine " + name + " is offline; retry later");
        }
        if (l.protocol < CHECKOUT_FILES_PROTOCOL) {
            throw CheckoutTransfer.refused("unsupported", "the machine "
                    + name
                    + " runs node-link protocol "
                    + l.protocol
                    + "; update Intent on it to pull files from its agents (protocol "
                    + CHECKOUT_FILES_PROTOCOL
                    + ")");
        }
        String requestId = UUID.randomUUID().toString();
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "checkoutRead");
        frame.put("requestId", requestId);
        frame.put("agentId", agentId);
        frame.put("path", read.path());
        if (read.transferId() != null) {
            frame.put("transferId", read.transferId());
        }
        frame.put("offset", read.offset());
        frame.put("length", Math.min(read.length(), CheckoutTransfer.MAX_PIECE_BYTES));
        var reply = new CompletableFuture<Map<String, Object>>();
        c.checkoutReplies.put(requestId, reply);
        Map<String, Object> got;
        try {
            if (!l.send(frame)) {
                throw new IllegalStateException("link closed");
            }
            got = reply.get(CHECKOUT_READ_WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw CheckoutTransfer.refused("source-unavailable", "the machine " + name + " did not answer; retry later");
        } finally {
            c.checkoutReplies.remove(requestId);
        }
        if (got == null) {
            throw CheckoutTransfer.refused("source-unavailable", "the link to the machine " + name + " closed; retry later");
        }
        if (!"ok".equals(got.get("outcome"))) {
            String error = got.get("error") instanceof String e ? e : "file-pull-source-unavailable: the machine refused";
            throw RpcException.invalidParams(error);
        }
        var piece = Piece.of(got.get("piece"));
        if (piece == null) {
            l.close(1008, "node-link-protocol");
            throw CheckoutTransfer.refused("source-unavailable", "the machine sent a malformed piece");
        }
        return piece;
    }

    // ---- secrets on the machine (nodeProtocol 14) ----------------------------------------------------

    static final long MACHINE_SECRET_WAIT_MS = 10_000;

    /**
     * Every secret operation of one agent, and the bind's flush of its queued
     * forgets, one at a time.
     */
    private final Map<String, Object> secretLocks = new ConcurrentHashMap<>();

    /**
     * Forgets that got no answer, per agent (a null name: all), sent after the
     * next protocol 14 bind.
     */
    private final Map<String, List<String>> secretForgets = new ConcurrentHashMap<>();

    /**
     * One secret frame for {@code agentId} (node-link.md "Secrets on the
     * machine"), connecting on demand, with one 10 s deadline for both. A
     * forget that gets no answer is queued for the next bind.
     */
    MachineAnswer machineSecret(String agentId, String op, String name,
            String value) {
        boolean forget = op.equals("forget");
        var rows = store.tx(db -> store.rows(db, "SELECT r.node_id FROM " + RemoteLedger.AGENTS + " r JOIN node_lease ml ON ml.node_id = r.node_id AND ml.id = r.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ?",
                agentId));
        if (rows.isEmpty()) {
            // No machine to reach: a forget has nothing left to drop.
            return new MachineAnswer(forget ? "forgotten" : "offline", null, false);
        }
        var c = connectors.computeIfAbsent((String) rows.getFirst().get("node_id"),
                Connector::new);
        synchronized (secretLocks.computeIfAbsent(agentId, k -> new Object())) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MACHINE_SECRET_WAIT_MS);
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", switch (op) {
                case "put" -> "secretPut";
                case "forget" -> "secretForget";
                default -> "secretList";
            });
            frame.put("requestId", requestId);
            frame.put("agentId", agentId);
            if (name != null) {
                frame.put("name", name);
            }
            if (value != null) {
                frame.put("value", value);
            }
            var reply = new CompletableFuture<Map<String, Object>>();
            c.secretReplies.put(requestId, reply);
            var attempt = new CompletableFuture<Map<String, Object>>();
            Thread.ofVirtual().start(() -> {
                try {
                    c.ensure();
                    var l = c.link;
                    if (l == null
                            || l.protocol < RemoteRouting.SECRETS_PROTOCOL
                            || !flushForgets(c, l, agentId,
                                    op.equals("put") ? name : null, deadline)
                            || !l.send(frame)) {
                        attempt.complete(null);
                        return;
                    }
                    reply.whenComplete((r, e) -> attempt.complete(r));
                } catch (RuntimeException e) {
                    attempt.complete(null);
                }
            });
            Map<String, Object> got;
            try {
                got = attempt.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (Exception e) {
                got = null;
            }
            c.secretReplies.remove(requestId);
            // The value's only copy on this side.
            frame.remove("value");
            if (got == null) {
                if (forget) {
                    secretForgets.computeIfAbsent(agentId, k -> Collections.synchronizedList(new ArrayList<>())).add(name);
                    return new MachineAnswer("queued", null, false);
                }
                return new MachineAnswer("offline", null, false);
            }
            if (!"ok".equals(got.get("outcome"))) {
                return new MachineAnswer("failed", null, false);
            }
            if (forget) {
                return new MachineAnswer("forgotten", null, Boolean.TRUE.equals(got.get("forgotten")));
            }
            if (op.equals("list")) {
                var names = new ArrayList<String>();
                if (got.get("names") instanceof List<?> l) {
                    l.forEach(n -> names.add(String.valueOf(n)));
                }
                return new MachineAnswer("names", names, false);
            }
            return new MachineAnswer("stored", null, false);
        }
    }

    /**
     * Sends the agent's queued forgets first (those of {@code putName} are
     * dropped), so a queued forget never wipes a newer value; false when one
     * gets no answer in time.
     */
    private boolean flushForgets(Connector c, NodeLink l, String agentId,
            String putName, long deadline) {
        var queued = secretForgets.get(agentId);
        if (queued == null) {
            return true;
        }
        if (putName != null) {
            queued.removeIf(putName::equals);
        }
        while (!queued.isEmpty()) {
            String n = queued.getFirst();
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "secretForget");
            frame.put("requestId", requestId);
            frame.put("agentId", agentId);
            if (n != null) {
                frame.put("name", n);
            }
            var reply = new CompletableFuture<Map<String, Object>>();
            c.secretReplies.put(requestId, reply);
            try {
                if (!l.send(frame)) {
                    return false;
                }
                reply.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (Exception e) {
                return false;
            } finally {
                c.secretReplies.remove(requestId);
            }
            queued.removeFirst();
        }
        secretForgets.remove(agentId, queued);
        return true;
    }

    /**
     * After a protocol 14 bind: the queued forgets of this machine's agents go
     * out.
     */
    private void flushBound(Connector c, NodeLink l) {
        for (String agentId : List.copyOf(secretForgets.keySet())) {
            var rows = store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ? AND node_id = ?",
                    agentId, c.machineId));
            if (rows.isEmpty()) {
                continue;
            }
            synchronized (secretLocks.computeIfAbsent(agentId, k -> new Object())) {
                flushForgets(c, l, agentId, null, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MACHINE_SECRET_WAIT_MS));
            }
        }
    }

    // ---- connector ----------------------------------------------------------------------------------

    /** One machine's link: bound on demand, journal ingested in sequence. */
    final class Connector {
        final String machineId;
        private volatile NodeLink link;

        /** The lease of the current link's binding. */
        private volatile String lease;

        private final Map<String, CompletableFuture<String>> pushWipReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> secretReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> forgeReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> checkoutReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> oneShotReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> homeReplies = new ConcurrentHashMap<>();

        /**
         * The SHA-256 of the token the machine last confirmed ("" for none), or
         * null before a confirmation on this bind.
         */
        private volatile String forgeConfirmed;

        private volatile String gitlabForgeConfirmed;
        private volatile String gitlabForgeHostConfirmed;

        /** Done when the bind's forgeTokenReply came (or timed out). */
        private volatile CompletableFuture<Void> forgeBind = CompletableFuture.completedFuture(null);

        private final Map<String, CompletableFuture<Map<String, Object>>> nodeInviteReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> workerStopReplies = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<Map<String, Object>>> steerReplies = new ConcurrentHashMap<>();
        private final Map<String, Map<String, Object>> pendingSteers = new ConcurrentHashMap<>();

        int protocol() {
            var l = link;
            return l == null ? 0 : l.protocol;
        }

        /**
         * Sends the current token (or null) on {@code l}; the reply future, or
         * null when the send failed.
         */
        private CompletableFuture<Map<String, Object>> sendForge(NodeLink l, String[] hash) {
            String token = forgeTokenNow();
            hash[0] = forgeHash(token);
            return sendForgeForHost(l, "github.com", token);
        }

        private CompletableFuture<Map<String, Object>> sendForgeForHost(NodeLink l, String host, String token) {
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "forgeToken");
            frame.put("requestId", requestId);
            frame.put("host", host);
            frame.put("token", token);
            var reply = new CompletableFuture<Map<String, Object>>();
            forgeReplies.put(requestId, reply);
            if (!l.send(frame)) {
                forgeReplies.remove(requestId);
                return null;
            }
            return reply.whenComplete((r, e) -> forgeReplies.remove(requestId));
        }

        private void confirmForge(CompletableFuture<Map<String, Object>> reply, String hash) {
            if (reply == null) {
                return;
            }
            try {
                var r = reply.get(FORGE_WAIT_MS, TimeUnit.MILLISECONDS);
                if ("ok".equals(r.get("outcome"))) {
                    forgeConfirmed = hash;
                }
            } catch (Exception e) {
                // Unconfirmed: the next check sends again.
            }
        }

        private void syncGitlabForge(NodeLink l) {
            if (l.isClosed() || l.protocol < Executor.GITLAB_FORGE_PROTOCOL) {
                return;
            }
            String[] gl = gitlabForgeNow();
            String host = gl != null ? gl[0] : gitlabForgeHostConfirmed;
            String token = gl != null ? gl[1] : null;
            if (host == null) {
                return;
            }
            String now = forgeHash(token);
            if (host.equals(gitlabForgeHostConfirmed) && now.equals(gitlabForgeConfirmed)) {
                return;
            }
            var reply = sendForgeForHost(l, host, token);
            if (reply == null) {
                return;
            }
            try {
                var r = reply.get(FORGE_WAIT_MS, TimeUnit.MILLISECONDS);
                if ("ok".equals(r.get("outcome"))) {
                    gitlabForgeHostConfirmed = token == null ? null : host;
                    gitlabForgeConfirmed = now;
                }
            } catch (Exception e) {
                // Unconfirmed: next recheck retries.
            }
        }

        /** Sends the token again when it differs from the confirmed one. */
        synchronized void recheckForge(NodeLink l) {
            if (l.isClosed()) {
                return;
            }
            String now = forgeHash(forgeTokenNow());
            if (!now.equals(forgeConfirmed)) {
                String[] hash = new String[1];
                confirmForge(sendForge(l, hash), hash[0]);
            }
            syncGitlabForge(l);
        }

        /** nodeProtocol 25: ask the runner for a delegated single-use node invite. */
        Map<String, Object> requestNodeInvite(String label, long timeoutMs) {
            ensure();
            var l = link;
            if (l == null || l.isClosed()) {
                throw new RpcException(RpcException.INTERNAL, "runner link is not connected", Map.of("code", "unreachable"));
            }
            if (l.protocol < Executor.NODE_INVITE_PROTOCOL) {
                throw new RpcException(RpcException.INTERNAL, "runner requires update for machine transfer", Map.of("code", "machine-update-required"));
            }
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "nodeInvite");
            frame.put("requestId", requestId);
            if (label != null && !label.isBlank()) {
                frame.put("label", label);
            }
            var reply = new CompletableFuture<Map<String, Object>>();
            nodeInviteReplies.put(requestId, reply);
            if (!l.send(frame)) {
                nodeInviteReplies.remove(requestId);
                throw new RpcException(RpcException.INTERNAL, "failed to send nodeInvite", Map.of("code", "unreachable"));
            }
            try {
                return reply.get(timeoutMs, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                throw new RpcException(RpcException.INTERNAL, "nodeInvite timed out: " + e.getMessage(), Map.of("code", "unreachable"));
            } finally {
                nodeInviteReplies.remove(requestId);
            }
        }

        /** nodeProtocol 26: ask the runner to stop a provider background worker. */
        Map<String, Object> requestWorkerStop(String agentId, String connectionGeneration, String sessionId,
                String asyncTaskId) {
            var l = link;
            if (l == null || l.isClosed() || l.protocol < Executor.AGENT_WORKERS_PROTOCOL) {
                return Map.of("stopped", false, "error", "remote workerStop unsupported");
            }
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "workerStop");
            frame.put("requestId", requestId);
            frame.put("agentId", agentId);
            frame.put("connectionGeneration", connectionGeneration);
            frame.put("sessionId", sessionId);
            frame.put("asyncTaskId", asyncTaskId);
            var reply = new CompletableFuture<Map<String, Object>>();
            workerStopReplies.put(requestId, reply);
            if (!l.send(frame)) {
                workerStopReplies.remove(requestId);
                return Map.of("stopped", false, "error", "link closed");
            }
            try {
                return reply.get(15_000, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                return Map.of("stopped", false, "error", "workerStop timed out");
            } finally {
                workerStopReplies.remove(requestId);
            }
        }

        /** nodeProtocol 27: forward a steer prompt to a remote agent's running turn. */
        boolean requestSteer(String agentId, List<Object> prompt) {
            var l = link;
            if (l == null || l.isClosed() || l.protocol < Executor.STEERING_PROTOCOL) {
                return false;
            }
            String requestId = UUID.randomUUID().toString();
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "steer");
            frame.put("requestId", requestId);
            frame.put("agentId", agentId);
            frame.put("prompt", prompt);
            var reply = new CompletableFuture<Map<String, Object>>();
            steerReplies.put(requestId, reply);
            boolean canResend = l.protocol >= Executor.STEER_RESEND_PROTOCOL;
            if (canResend) {
                pendingSteers.put(requestId, frame);
            }
            if (!l.send(frame) && !canResend) {
                steerReplies.remove(requestId);
                return false;
            }
            try {
                var r = reply.get(15_000, TimeUnit.MILLISECONDS);
                return Boolean.TRUE.equals(r.get("injected"));
            } catch (Exception e) {
                return false;
            } finally {
                steerReplies.remove(requestId);
                pendingSteers.remove(requestId);
            }
        }

        private final Map<String, CompletableFuture<List<?>>> skillQueries = new ConcurrentHashMap<>();
        private final Map<String, CompletableFuture<String>> stopAcks = new ConcurrentHashMap<>();
        private volatile boolean linkReplayed;

        Connector(String machineId) {
            this.machineId = machineId;
        }

        synchronized void ensure() {
            if (link != null && !link.isClosed()) {
                return;
            }
            // A use of the machine: a paused sandbox is wanted again.
            pausedClose = false;
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId));
            if (rows.isEmpty()) {
                throw RpcException.invalidParams("node-agent-unplaced: the machine was removed");
            }
            var row = rows.getFirst();
            if (row.get("cloud_json") != null && cloudStarts != null) {
                // A paused cloud machine resumes at its next use.
                cloudStarts.resumeIfPaused(machineId);
            }
            String name = (String) row.get("name");
            String token = secrets.load(RemoteMachines.account(machineId));
            byte[] pin = NodeSocket.parsePin((String) row.get("fingerprint"));
            if (token == null || pin == null) {
                throw RpcException.internal("node-link-config: the machine's token or pin is missing");
            }
            @SuppressWarnings("unchecked")
            var hosts = (List<String>) Json.parse((String) row.get("hosts_json"));
            long[] generation = {Long.parseLong((String) row.get("generation"))};
            long acked = Long.parseLong((String) row.get("acked_seq"));
            String leaseId = (String) row.get("lease_id");
            Linked linked;
            @SuppressWarnings("unchecked")
            Map<String, Object>[] sentHello = new Map[1];
            try {
                linked = machines.connect(
                        machineId,
                        hosts,
                        row.get("tc_address") instanceof String tc ? tc : null,
                        (int) (long) (Long) row.get("port"),
                        pin,
                        token,
                        () -> {
                            generation[0]++;
                            store.tx(db -> store.exec(db, NodeLedger.SET_GENERATION, Long.toString(generation[0]), machineId));
                            var hello = machines.hello(machineId, leaseId, generation[0]);
                            hello.put("ackedSeq", Long.toString(acked));
                            var lease = new ArrayList<Object>();
                            for (var r : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE node_id = ? AND lease_id = ? ORDER BY agent_id", machineId, leaseId))) {
                                lease.add(r.get("agent_id"));
                            }
                            hello.put("leaseAgents", lease);
                            hello.put("leaseHomes", homes.leaseHomes(machineId));
                            sentHello[0] = hello;
                            return hello;
                        });
            } catch (ConnectFailure f) {
                throw f.error(name);
            }
            var welcome = linked.welcome();
            var l = new NodeLink(linked.socket(), (int) (long) (Long) welcome.get("protocol"));
            var t = traffic;
            if (t != null) {
                var peer = new Peer("machine", machineId, name);
                if (sentHello[0] != null) {
                    t.observe(peer, "out", sentHello[0], NodeLink.encode(sentHello[0]).length);
                }
                t.observe(peer, "in", welcome, NodeLink.encode(welcome).length);
                l.tap(t, peer);
            }
            l.onFrame(frame -> onFrame(l, frame));
            l.onClose(
                    () -> {
                        synchronized (Connector.this) {
                            if (link == l) {
                                link = null;
                                linkReplayed = false;
                            }
                        }
                        homes.scriptsLinkLost(machineId);
                        // Its homes are detached if the link stays down for the grace.
                        homes.linkLost(machineId, () -> {
                            var now = connectors.get(machineId);
                            return now != null && now.link != null && !now.link.isClosed();
                        });
                        // node-link.md "At bind": the agents stay attached over a link drop. A turn in
                        // flight waits for a new link up to the grace; at the next bind each agent the
                        // machine still runs (welcome.runningAgents) is kept, the others end.
                        boolean turnInFlight = false;
                        for (var p : proxies.values()) {
                            if (p.connector == this) {
                                p.parked = true;
                                turnInFlight |= p.pendingPrompt != null;
                            }
                        }
                        var capturedSteer = agents.runtime.captureRemoteSteerRoutes(machineId);
                        if (!capturedSteer.isEmpty()) {
                            for (var entry : capturedSteer.entrySet()) {
                                var p = proxies.get(entry.getKey());
                                if (p != null && p.parked) {
                                    agents.runtime.clearRemoteSteerRoute(p.workspaceId, entry.getKey(), machineId, entry.getValue());
                                }
                            }
                        }
                        if (turnInFlight) {
                            Thread.ofVirtual()
                                    .name("node-relink-" + machineId)
                                    .start(this::relinkForTurns);
                        } else if (!pausedClose) {
                            // A link lost while it is wanted (a live agent) is redialed with backoff.
                            startRedial();
                        }
                        for (var f : checkoutReplies.values()) {
                            f.complete(null);
                        }
                        for (var f : oneShotReplies.values()) {
                            f.complete(null);
                        }
                        var ms = machineScripts;
                        if (ms != null) {
                            Thread.ofVirtual().start(() -> ms.lost(machineId));
                        }
                    });
            link = l;
            lease = leaseId;
            linkReplayed = false;
            l.start();
            var runningNow = welcome.get("runningAgents") instanceof List<?> ra ? ra : List.of();
            for (var p : List.copyOf(proxies.values())) {
                if (p.connector == this && p.parked) {
                    if (runningNow.contains(p.agentId)) {
                        // Kept: the journal replays whatever the turn did meanwhile.
                        p.parked = false;
                    } else {
                        // The machine no longer runs it (a restart): its process ends, so a turn
                        // that streamed nothing is redriven on a new launch.
                        p.end();
                    }
                }
            }
            if (l.protocol >= Homes.HOMES_PROTOCOL) {
                // A machine's homes are opened again after each bind (it answers ready at once for one it holds).
                Thread.ofVirtual().start(() -> homes.afterBind(machineId));
            }
            if (l.protocol >= MachineRunner.FORGE_TOKEN_PROTOCOL) {
                // Right after every bind, before any launch on it: the current token or null.
                forgeConfirmed = null;
                gitlabForgeConfirmed = null;
                gitlabForgeHostConfirmed = null;
                var bound = new CompletableFuture<Void>();
                forgeBind = bound;
                String[] hash = new String[1];
                var reply = sendForge(l, hash);
                Thread.ofVirtual()
                        .name("forge-token-" + machineId)
                        .start(() -> {
                            confirmForge(reply, hash[0]);
                            syncGitlabForge(l);
                            bound.complete(null);
                            while (!l.isClosed()) {
                                try {
                                    Thread.sleep(FORGE_RECHECK_MS);
                                } catch (InterruptedException e) {
                                    return;
                                }
                                recheckForge(l);
                            }
                        });
            }
            if (l.protocol >= RemoteRouting.SECRETS_PROTOCOL && !secretForgets.isEmpty()) {
                Thread.ofVirtual().start(() -> flushBound(this, l));
            }
            // Final stops not yet acknowledged go out again on every new link.
            for (var pendingStop : store.tx(db -> store.rows(db, "SELECT * FROM remote_final_stop WHERE machine_id = ?", machineId))) {
                Thread.ofVirtual().start(() -> sendFinal(pendingStop));
            }
            store.tx(db -> store.exec(db, "UPDATE exposed_machine SET last_connected_at = ? WHERE id = ?",
                    Ids.now(), machineId));
            // The git connection of this binding: the machine fetches and pushes agent refs over it.
            var binding = new LinkedHashMap<String, String>();
            binding.put("x-intent-head-id", store.daemonId());
            binding.put("x-intent-node-id", machineId);
            binding.put("x-intent-lease-id", leaseId);
            binding.put("x-intent-generation", Long.toString(generation[0]));
            String route = linked.route();
            int linkPort = (int) (long) (Long) row.get("port");
            try {
                NodeSocket git;
                if (route.startsWith("tailcat:")) {
                    // The git connection takes the link's route: a tailcat pipe of its own.
                    git = NodeSocket.dialTailcat(TailcatSupervisor.resolveBin(), route.substring("tailcat:".length()), linkPort, pin,
                            "/node/git", token, binding, RemoteMachines.TOTAL_MS, NodeLink.MAX_FRAME_BYTES);
                } else {
                    int colon = route.lastIndexOf(':');
                    String host = route.substring(0, colon)
                                       .replace("[", "")
                                       .replace("]", "");
                    git = NodeSocket.dial(host, Integer.parseInt(route.substring(colon + 1)), pin, "/node/git",
                            token, binding, RemoteMachines.ATTEMPT_MS, NodeLink.MAX_FRAME_BYTES);
                }
                var gitSocket = git;
                Thread.ofVirtual()
                        .name("node-git-" + machineId)
                        .start(() -> NodeGit.serve(gitSocket, new Access() {
                            @Override
                            public Path repository(Remote remote, String service) throws Refused {
                                return Connector.this.repository(remote, service);
                            }

                            @Override
                            public ForgeOpen forge(Remote remote, String service) throws Refused {
                                return Connector.this.forge(remote, service);
                            }

                            @Override
                            public String orphaned(Remote remote) {
                                return remote.home() ? homes.orphanedAt(remote.workspaceId(), remote.agentId(), machineId) : null;
                            }
                        }));
            } catch (DialException e) {
                // The link works without it until a launch needs git; the next bind retries.
            }
        }

        /**
         * {@code NodeGitAccess::repository}: only this lease's agents, in their
         * workspace repository.
         */
        Path repository(Remote remote, String service) throws Refused {
            if (remote.home()) {
                // A home's session: only the workspace's current home, on this machine.
                if (remote.moduleKey() != null) {
                    throw new Refused("node-git-invalid");
                }
                var h = homes.get(remote.workspaceId());
                boolean current = h != null && h.homeId().equals(remote.agentId()) && machineId.equals(h.nodeId());
                // A move's new home fetches home/head and home/wip before the switch (it writes only after it).
                if (!current && !String.valueOf(service).contains("receive-pack") && homes.isMoveTarget(remote.workspaceId(), remote.agentId(), machineId)) {
                    current = true;
                }
                // A pending home stop authorizes the home's last push, also after the workspace was archived.
                if (!current && !(String.valueOf(service).contains("receive-pack") && homes.stopPending(remote.workspaceId(), remote.agentId(), machineId))) {
                    throw new Refused("node-git-denied");
                }
                Path repo = workspaces.repositoryPath(remote.workspaceId());
                if (repo == null) {
                    throw new Refused("node-git-unavailable");
                }
                return repo;
            }
            // A final stop's push: receive-pack only, into the repository recorded with the stop.
            var finals = store.tx(db -> store.rows(db, "SELECT f.repo_path FROM remote_final_stop f JOIN node_lease ml ON ml.node_id = f.machine_id AND ml.id = f.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = f.machine_id " + "WHERE f.agent_id = ? AND f.workspace_id = ? AND f.machine_id = ?",
                    remote.agentId(), remote.workspaceId(), machineId));
            if (!finals.isEmpty()) {
                if (!String.valueOf(service).contains("receive-pack")) {
                    throw new Refused("node-git-denied");
                }
                Path repo = Path.of((String) finals.getFirst().get("repo_path"));
                if (!Files.isDirectory(repo)) {
                    throw new Refused("node-git-unavailable");
                }
                return repo;
            }
            if (remote.moduleKey() != null) {
                return moduleRepository(remote);
            }
            var rows = store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " r JOIN node_lease ml ON ml.node_id = r.node_id AND ml.id = r.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = r.node_id " + "WHERE r.agent_id = ? AND r.workspace_id = ? AND r.node_id = ?",
                    remote.agentId(), remote.workspaceId(), machineId));
            if (rows.isEmpty()) {
                throw new Refused("node-git-denied");
            }
            Path repo = workspaces.repositoryPath(remote.workspaceId());
            if (repo == null) {
                throw new Refused("node-git-unavailable");
            }
            return repo;
        }

        /**
         * A sub-agent's forge session (nodeProtocol 17): the agent on this
         * lease, a sub-agent, in a workspace whose origin is on GitHub; the
         * repository refreshed from GitHub, or its last fetched refs with a
         * warning.
         */
        ForgeOpen forge(Remote remote, String service) throws Refused {
            var l = link;
            if (l == null || l.protocol < SUB_AGENT_FETCH_PROTOCOL) {
                throw new Refused("node-git-invalid");
            }
            var rows = store.tx(db -> store.rows(db, "SELECT r.checkout_of FROM " + RemoteLedger.AGENTS + " r JOIN node_lease ml ON ml.node_id = r.node_id AND ml.id = r.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = r.node_id " + "WHERE r.agent_id = ? AND r.workspace_id = ? AND r.node_id = ?",
                    remote.agentId(), remote.workspaceId(), machineId));
            if (rows.isEmpty()) {
                throw new Refused("node-git-denied");
            }
            var session = agents.load(remote.agentId());
            boolean sub = session != null
                    && (session.parentAgentId != null || session.isBackground || rows.getFirst().get("checkout_of") != null);
            Path repo = workspaces.repositoryPath(remote.workspaceId());
            String remoteUrl = repo == null ? null : githubRemoteUrl(repo);
            if (!sub || remoteUrl == null) {
                throw new Refused("node-git-denied");
            }
            boolean refreshed = refreshForge(repo, remoteUrl);
            if (!refreshed && !hasForgeRefs(repo)) {
                seedForgeRefs(repo);
            }
            if (!hasForgeRefs(repo)) {
                throw new Refused("node-git-unavailable");
            }
            return new ForgeOpen(repo, refreshed ? null : "forge-refresh-failed");
        }

        /**
         * A module session (node-link.md "Module repositories and git
         * sessions"): the key must name one of the agent's stored pins, the
         * pinned path must still be that submodule of the worktree with no
         * symlinked step, and the repository there must still be the pinned one.
         */
        @SuppressWarnings("unchecked")
        Path moduleRepository(Remote remote) throws Refused {
            var l = link;
            if (l == null || l.protocol < PREPARED_CHECKOUT_PROTOCOL) {
                throw new Refused("node-git-invalid");
            }
            var rows = store.tx(db -> store.rows(db, "SELECT r.pins_json FROM " + RemoteLedger.AGENTS + " r JOIN node_lease ml ON ml.node_id = r.node_id AND ml.id = r.lease_id AND ml.terminal = 0 JOIN exposed_machine m ON m.id = r.node_id " + "WHERE r.agent_id = ? AND r.workspace_id = ? AND r.node_id = ?",
                    remote.agentId(), remote.workspaceId(), machineId));
            if (rows.isEmpty() || !(rows.getFirst().get("pins_json") instanceof String pj) || !(Json.parse(pj) instanceof List<?> pins)) {
                throw new Refused("node-git-denied");
            }
            Map<String, Object> pin = null;
            for (Object p : pins) {
                if (p instanceof Map<?, ?> m && remote.moduleKey().equals(m.get("moduleKey"))) {
                    pin = (Map<String, Object>) m;
                }
            }
            if (pin == null) {
                throw new Refused("node-git-denied");
            }
            Path worktree = workspaces.repositoryPath(remote.workspaceId());
            if (worktree == null) {
                throw new Refused("node-git-unavailable");
            }
            Path at = worktree;
            for (String step : ((String) pin.get("path")).split("/")) {
                at = at.resolve(step);
                if (Files.isSymbolicLink(at)) {
                    throw new Refused("node-git-denied");
                }
            }
            if (!Files.exists(at.resolve(".git"))) {
                throw new Refused("node-git-unavailable");
            }
            String common = git(at, "rev-parse", "--path-format=absolute", "--git-common-dir");
            String top = git(at, "rev-parse", "--show-toplevel");
            if (common == null
                    || top == null
                    || !Path.of(top.strip()).equals(at)
                    || !("m" + shortHash(common.strip())).equals(remote.moduleKey())) {
                throw new Refused("node-git-denied");
            }
            return at;
        }

        boolean send(Map<String, Object> frame) {
            var l = link;
            return l != null && l.send(frame);
        }

        /**
         * {@code link_within}: the current link, dialing for one until the
         * link-loss grace ends; false when none came up.
         */
        boolean linkWithin(long graceMs) {
            long deadline = System.nanoTime() + graceMs * 1_000_000L;
            long backoff = 250;
            while (true) {
                var l = link;
                if (l != null && !l.isClosed()) {
                    return true;
                }
                try {
                    ensure();
                    continue;
                } catch (RuntimeException e) {
                    // Down still: retry until the grace ends.
                }
                long left = (deadline - System.nanoTime()) / 1_000_000L;
                if (left <= 0) {
                    return false;
                }
                try {
                    Thread.sleep(Math.min(backoff, left));
                } catch (InterruptedException e) {
                    return false;
                }
                backoff = Math.min(backoff * 2, 5_000);
            }
        }

        /**
         * Set by {@link #closeLink} for a paused sandbox: it is dialed again
         * only at its next use. Cleared at the next dial.
         */
        volatile boolean pausedClose;

        private final AtomicBoolean redialing = new AtomicBoolean();

        /** Whether an agent on this machine is still live (parked or not). */
        private boolean wantsLink() {
            for (var p : proxies.values()) {
                if (p.connector == this && p.isAlive()) {
                    return true;
                }
            }
            return false;
        }

        /**
         * {@code run}'s retry: a link lost while it is wanted is redialed with
         * backoff (500 ms doubling to 30 s) until a bind comes up, the machine
         * pauses or is removed, or no live agent wants it.
         */
        private void startRedial() {
            if (!redialing.compareAndSet(false, true)) {
                return;
            }
            Thread.ofVirtual()
                    .name("node-redial-" + machineId)
                    .start(() -> {
                        long backoff = REDIAL_MIN_MS;
                        try {
                            while (!pausedClose && wantsLink() && connectors.get(machineId) == this) {
                                var l = link;
                                if (l != null && !l.isClosed()) {
                                    return;
                                }
                                try {
                                    Thread.sleep(backoff);
                                } catch (InterruptedException e) {
                                    return;
                                }
                                backoff = Math.min(backoff * 2, REDIAL_MAX_MS);
                                if (pausedClose) {
                                    return;
                                }
                                try {
                                    ensure();
                                } catch (RpcException e) {
                                    if (String.valueOf(e.getMessage()).startsWith("node-agent-unplaced")) {
                                        return;
                                    }
                                } catch (RuntimeException e) {
                                    // Down still: retry after the backoff.
                                }
                            }
                        } finally {
                            redialing.set(false);
                        }
                    });
        }

        /**
         * A link dropped during a turn: dial again within the grace; a turn
         * whose link stays down past it ends ({@code node-link-unavailable}).
         */
        private void relinkForTurns() {
            if (linkWithin(Homes.linkLossGraceMs())) {
                return;
            }
            for (var p : List.copyOf(proxies.values())) {
                if (p.connector == this && p.parked) {
                    LOG.warning("node-link-unavailable: the link to the node was lost during the turn: " + p.agentId);
                    p.end();
                }
            }
        }

        private void onFrame(NodeLink l, Map<String, Object> frame) {
            switch ((String) frame.get("type")) {
                case "journal" -> ingest(l, frame);
                case "replayComplete" -> {
                    linkReplayed = true;
                    // nodeProtocol 28: resend any in-flight steer whose answer a link drop lost.
                    if (l.protocol >= Executor.STEER_RESEND_PROTOCOL) {
                        for (var steerFrame : pendingSteers.values()) {
                            l.send(steerFrame);
                        }
                    }
                }
                case "capabilitiesReply" -> {
                    // Nothing to do on protocol 7.
                }
                case "stopAck" -> {
                    if (frame.containsKey("finalPush") && l.protocol < MachineRunner.FINAL_STOP_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = stopAcks.remove(String.valueOf(frame.get("stopId")));
                    if (f != null) {
                        f.complete(String.valueOf(frame.get("outcome")));
                    }
                    finalAcked(String.valueOf(frame.get("agentId")), String.valueOf(frame.get("stopId")));
                }
                case "pushWipReply" -> {
                    if (l.protocol < SUB_AGENT_CHECKOUT_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = pushWipReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(String.valueOf(frame.get("outcome")));
                    }
                }
                case "homeStopAck" -> {
                    if (l.protocol < Homes.HOMES_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    homes.stopAcked(machineId, frame);
                }
                case "homeEvents" -> {
                    if (l.protocol < Homes.HOMES_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    homes.onEvents(machineId, frame);
                }
                case "ptyOutput", "ptyExited" -> {
                    if (l.protocol < Homes.HOMES_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    homes.onPty(machineId, frame);
                }
                case "setupRetryReply" -> {
                    if (l.protocol < SETUP_RETRY_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = homeReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "homeOpenReply", "homePushReply", "homeCallReply" -> {
                    if (l.protocol < Homes.HOMES_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = homeReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "oneShotReply" -> {
                    if (l.protocol < QUICK_ACTIONS_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = oneShotReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "checkoutReadReply" -> {
                    if (l.protocol < CHECKOUT_FILES_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = checkoutReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "forgeTokenReply" -> {
                    if (l.protocol < MachineRunner.FORGE_TOKEN_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = forgeReplies.get(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "nodeInviteReply" -> {
                    if (l.protocol < Executor.NODE_INVITE_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = nodeInviteReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "workerStopReply" -> {
                    if (l.protocol < Executor.AGENT_WORKERS_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = workerStopReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "steerReply" -> {
                    if (l.protocol < Executor.STEERING_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    String reqId = String.valueOf(frame.get("requestId"));
                    pendingSteers.remove(reqId);
                    var f = steerReplies.remove(reqId);
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "secretReply" -> {
                    if (l.protocol < RemoteRouting.SECRETS_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var f = secretReplies.remove(String.valueOf(frame.get("requestId")));
                    if (f != null) {
                        f.complete(frame);
                    }
                }
                case "skillsReply" -> {
                    if (l.protocol < MachineRunner.SKILLS_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                        return;
                    }
                    var q = skillQueries.remove(String.valueOf(frame.get("queryId")));
                    if (q != null) {
                        q.complete(frame.get("skills") instanceof List<?> rows ? rows : List.of());
                    }
                }
                case "setupOutput" -> {
                    if (l.protocol < PREPARED_CHECKOUT_PROTOCOL) {
                        l.close(1008, "node-link-protocol");
                    }
                    if (frame.get("agentId") instanceof String agentId) {
                        setupOutput(
                                machineId,
                                agentId,
                                frame.get("seq") instanceof Number n ? n.longValue() : 0L,
                                frame.get("data") instanceof String d ? d : "");
                    }
                    if (!(frame.get("agentId") instanceof String) && frame.get("workspaceId") instanceof String ws && frame.get("homeId") instanceof String homeId) {
                        homes.setupOutput(
                                machineId,
                                ws,
                                homeId,
                                frame.get("seq") instanceof Number n ? n.longValue() : 0L,
                                frame.get("data") instanceof String d ? d : "");
                    }
                }
                case "scriptStarted", "scriptOutput", "scriptExited" -> {
                    var ms = machineScripts;
                    if (l.protocol < RemoteRouting.SCRIPT_PROTOCOL || ms == null) {
                        l.close(1008, "node-link-protocol");
                    } else if (frame.containsKey("homeId")) {
                        // A home run's frames (nodeProtocol 19).
                        homes.onScript(machineId, frame);
                    } else {
                        ms.onFrame(machineId, frame);
                    }
                }
                case "request" -> Thread.ofVirtual()
                        .name("node-call-" + machineId)
                        .start(() -> answer(l, frame));
                case "cancelRequest" -> {
                    // A forwarded call runs to its end; its late answer is dropped by the machine.
                }
                default -> l.close(1008, "node-link-protocol");
            }
        }

        /**
         * A remote agent's proxied MCP request (nodeProtocol 11), run in this
         * hub as the agent.
         */
        private Map<String, Object> mcpProxy(NodeLink l, Session session, String method,
                Object args) {
            if (l.protocol < MachineRunner.MCP_PROXY_PROTOCOL) {
                return refusal(FORBIDDEN, RemoteRouting.forwardRefusal(method));
            }
            var hub = agents.runtime.mcp;
            if (hub == null || !(args instanceof Map<?, ?> a) || !(a.get("serverId") instanceof String serverId)) {
                return refusal(INVALID_PARAMS, method + " needs a string `serverId`");
            }
            try {
                String name = hub.requireProxyServer(session.workspaceId, serverId);
                Object result;
                if (method.equals(RemoteRouting.MCP_PROXY_LIST_TOOLS_METHOD)) {
                    result = hub.listTools(serverId);
                } else {
                    if (!(a.get("name") instanceof String tool)) {
                        return refusal(INVALID_PARAMS, method + " needs a string `name`");
                    }
                    result = hub.callTool(serverId, tool, a.get("arguments"), McpService.PROXY_TOOL_TIMEOUT);
                    if (Json.write(result).getBytes(StandardCharsets.UTF_8).length > NodeLink.MAX_FRAME_BYTES - 4096) {
                        return refusal(CALL_FAILED, "mcp-proxy-result-too-large: " + name + "." + tool + " returned more than 8 MiB; the backend could not send it to this machine.");
                    }
                }
                var ok = new LinkedHashMap<String, Object>();
                ok.put("ok", result);
                return ok;
            } catch (RuntimeException e) {
                return refusal(CALL_FAILED, AgentBindings.errorText(McpService.asRpc(e)));
            }
        }

        /** Answers one of the machine's forwarded {@code workspace_api} calls. */
        private void answer(NodeLink l, Map<String, Object> frame) {
            if (!(frame.get("requestId") instanceof String requestId)) {
                return;
            }
            Map<String, Object> outcome;
            try {
                outcome = outcome(l, frame);
            } catch (RuntimeException e) {
                outcome = refusal(CALL_FAILED, "internal error: " + e.getMessage());
            }
            var response = new LinkedHashMap<String, Object>();
            response.put("type", "response");
            response.put("requestId", requestId);
            response.put("outcome", outcome);
            if (!l.send(response) && !l.isClosed()) {
                response.put("outcome", refusal(CALL_FAILED, "node-link-frame-too-large: the call's result does not fit one link frame"));
                l.send(response);
            }
        }

        private Map<String, Object> outcome(NodeLink l, Map<String, Object> frame) {
            if (!RemoteRouting.CALL_METHOD.equals(frame.get("method"))) {
                return refusal(METHOD_NOT_FOUND, "remote-request-unsupported: head does not serve `" + frame.get("method") + "`");
            }
            if (l != link) {
                return refusal(FORBIDDEN, "node-link-stale: the link was replaced");
            }
            if (!(frame.get("params") instanceof Map<?, ?> params) || !(params.get("method") instanceof String method)) {
                return refusal(INVALID_PARAMS, "workspace.call needs a string `method`");
            }
            boolean internal = RemoteRouting.INTERNAL_METHODS.contains(method);
            if (!internal && RemoteRouting.route(method) != Route.FORWARD) {
                return refusal(FORBIDDEN, RemoteRouting.unsupportedMessage(method));
            }
            if (!internal && l.protocol < RemoteRouting.forwardMinProtocol(method)) {
                return refusal(FORBIDDEN, RemoteRouting.forwardRefusal(method));
            }
            String agentId = frame.get("agentId") instanceof String a ? a : "";
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
            if (rows.isEmpty() || !machineId.equals(rows.getFirst().get("node_id")) || !String.valueOf(lease).equals(rows.getFirst()
                    .get("lease_id"))) {
                return refusal(FORBIDDEN, "node-agent-denied: the agent is not running on this node's lease");
            }
            Session session = agents.load(agentId);
            if (session == null) {
                return refusal(FORBIDDEN, "node-agent-denied: the agent no longer exists");
            }
            Object args = params.get("args");
            switch (method) {
                case RemoteRouting.COMMIT_POLICY_METHOD -> {
                    return Map.of("ok", Map.of("autoCommit", agents.git == null || agents.git.effectiveAutoCommit(session.workspaceId)));
                }
                case RemoteRouting.PLACEMENT_HELP_METHOD -> {
                    var help = new LinkedHashMap<String, Object>();
                    help.put("help", null);
                    return Map.of("ok", help);
                }
                case RemoteRouting.MCP_PROXY_LIST_TOOLS_METHOD, RemoteRouting.MCP_PROXY_CALL_TOOL_METHOD -> {
                    return mcpProxy(l, session, method, args);
                }
                case RemoteRouting.PULL_DATA_METHOD -> {
                    try {
                        Map<?, ?> am = args instanceof Map<?, ?> m ? m : Map.of();
                        var read = FilePulls.pullDataRequest(am);
                        var piece = agents.pulls.piece(session.workspaceId, session.id, (String) am.get("fromAgentId"), read);
                        return Map.of("ok", piece.toMap());
                    } catch (RpcException e) {
                        return refusal(INVALID_PARAMS, e.getMessage());
                    }
                }
                case RemoteRouting.ATTACHMENT_DATA_METHOD -> {
                    // ws.file.getAttachment on the machine: the bytes of an attachment of the agent's workspace.
                    Map<?, ?> am = args instanceof Map<?, ?> m ? m : Map.of();
                    if (!(am.get("attachmentId") instanceof String id) || id.isBlank()) {
                        return refusal(INVALID_PARAMS, RemoteRouting.ATTACHMENT_DATA_METHOD + " needs a string `attachmentId`");
                    }
                    try {
                        return Map.of("ok", RemoteAttachments.data(store, session.workspaceId, id, RemoteAttachments.range(am)));
                    } catch (RpcException e) {
                        if (e.code() == RpcException.INVALID_PARAMS && !(e.data() instanceof Map<?, ?> d && "not-found".equals(d.get("code")))) {
                            return refusal(INVALID_PARAMS, e.getMessage());
                        }
                        boolean notFound = e.data() instanceof Map<?, ?> d && "not-found".equals(d.get("code"));
                        return refusal(CALL_FAILED, notFound ? "not found: " + e.getMessage() : AgentBindings.errorText(e));
                    }
                }
                case RemoteRouting.ATTACHMENTS_METHOD -> {
                    // Forwarded calls register their cards here already (the bindings run on this daemon).
                    return Map.of("ok", new LinkedHashMap<String, Object>());
                }
                default -> {
                    if (internal) {
                        return refusal(METHOD_NOT_FOUND, "remote-request-unsupported: head does not serve `" + method + "` yet");
                    }
                }
            }
            var ms = machineScripts;
            if (ms != null && method.startsWith("script.")) {
                try {
                    var sf = agents.runtime.sessionFeatures(session);
                    boolean secretsEffective = sf != null
                            && sf.secretRequests()
                            && sf.hostExec()
                            && session.parentAgentId == null
                            && !session.isBackground
                            && !WorkspaceService.CHIEF_ID.equals(session.workspaceId);
                    Object value = ms.call(session.workspaceId, session.id, machineId, secretsEffective, method,
                            args instanceof Map<?, ?> am ? am : Map.of());
                    if (value != null) {
                        var ok = new LinkedHashMap<String, Object>();
                        ok.put("ok", value);
                        return ok;
                    }
                } catch (HostError e) {
                    return refusal(CALL_FAILED, e.getMessage());
                }
            }
            var bindings = new AgentBindings(agents.runtime, session).features(agents.runtime.sessionFeatures(session));
            try {
                Object value = CallerAgent.runAs(session.id, () -> bindings.dispatch(method, args));
                if (method.equals(RemoteRouting.GIT_ROOTS_METHOD) && value instanceof List<?> rootRows) {
                    value = machineRoots(session.id, session.workspaceId, rootRows);
                }
                var ok = new LinkedHashMap<String, Object>();
                ok.put("ok", value);
                return ok;
            } catch (HostError e) {
                return refusal(CALL_FAILED, e.getMessage());
            } catch (RpcException e) {
                return refusal(CALL_FAILED, AgentBindings.errorText(e));
            }
        }

        /**
         * {@code machine_roots}: head's {@code git.listRoots} rows as the
         * agent's machine has them: only the submodules carried in the agent's
         * pins, each with its path relative to the checkout and without head's
         * branch (the machine resolves both). Every other root is on the
         * backend only (intent-hq/intent#8692).
         */
        private List<Object> machineRoots(String agentId, String workspaceId, List<?> rows) {
            var pins = new HashSet<String>();
            var rec = store.tx(db -> store.rows(db, "SELECT pins_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
            if (!rec.isEmpty() && rec.getFirst().get("pins_json") instanceof String pj && Json.parse(pj) instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> pin && pin.get("path") instanceof String path) {
                        pins.add(path);
                    }
                }
            }
            var w = store.tx(db -> store.findWorkspace(db, workspaceId)).orElse(null);
            Path checkout = w == null ? null : GitService.worktreePath(w);
            var out = new ArrayList<Object>();
            if (checkout == null) {
                return out;
            }
            Path canonical;
            try {
                canonical = checkout.toRealPath();
            } catch (IOException e) {
                canonical = null;
            }
            for (Object row : rows) {
                if (!(row instanceof Map<?, ?> r) || !(r.get("path") instanceof String raw)) {
                    continue;
                }
                Path path = Path.of(raw);
                Path rel = null;
                for (Path base : Arrays.asList(checkout, canonical)) {
                    if (base != null && path.startsWith(base)) {
                        rel = base.relativize(path);
                        break;
                    }
                }
                if (rel == null) {
                    continue;
                }
                String relText = rel.toString().replace(File.separatorChar, '/');
                if (!pins.contains(relText)) {
                    continue;
                }
                var fields = new LinkedHashMap<String, Object>();
                r.forEach((k, v) -> fields.put(String.valueOf(k), v));
                fields.put("path", relText);
                fields.remove("branch");
                out.add(fields);
            }
            return out;
        }

        private synchronized void ingest(NodeLink l, Map<String, Object> record) {
            long seq = Executor.counter(record.get("seq"));
            var rows = store.tx(db -> store.rows(db, "SELECT acked_seq FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", machineId));
            if (rows.isEmpty() || seq < 0) {
                return;
            }
            long watermark = Long.parseLong((String) rows.getFirst().get("acked_seq"));
            if (seq > watermark) {
                if (record.get("agentId") == null && record.get("homeId") != null) {
                    homes.ingest(machineId, record);
                } else {
                    deliver(machineId, record);
                }
                store.tx(db -> store.exec(db, NodeLedger.SET_ACKED, Long.toString(seq), machineId));
            }
            var ack = new LinkedHashMap<String, Object>();
            ack.put("type", "ack");
            ack.put("seq", Long.toString(Math.max(seq, watermark)));
            l.send(ack);
        }

        static final long STOP_WAIT_SECS = 90;

        String stop(String agentId) {
            String stopId = UUID.randomUUID().toString();
            var f = new CompletableFuture<String>();
            stopAcks.put(stopId, f);
            var stop = new LinkedHashMap<String, Object>();
            stop.put("type", "stop");
            stop.put("agentId", agentId);
            stop.put("stopId", stopId);
            if (!send(stop)) {
                stopAcks.remove(stopId);
                return null;
            }
            try {
                return f.get(STOP_WAIT_SECS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                stopAcks.remove(stopId);
                var l = link;
                if (l != null && !l.isClosed()) {
                    LOG.warning("node-stop-timeout: stopAck timed out after " + STOP_WAIT_SECS + "s while connected for " + agentId);
                }
                return null;
            } catch (Exception e) {
                stopAcks.remove(stopId);
                return null;
            }
        }
    }

    /**
     * Whether each agent's last launch from this daemon ran on its machine's
     * own sign-in.
     */
    private final Map<String, Boolean> launchedSignIn = new ConcurrentHashMap<>();

    @Override
    public boolean machineSignIn(String agentId) {
        return launchedSignIn.getOrDefault(agentId, true);
    }

    @Override
    public boolean cloud(String agentId) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM " + RemoteLedger.AGENTS + " r LEFT JOIN exposed_machine m ON m.id = r.node_id WHERE r.agent_id = ? AND (r.cloud_json IS NOT NULL OR m.cloud_json IS NOT NULL)",
                agentId))
                     .isEmpty();
    }

    @Override
    public String machineName(String agentId) {
        var rows = store.tx(db -> store.rows(db, "SELECT node_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
        return rows.isEmpty() || !(rows.getFirst().get("node_id") instanceof String n) || n.isEmpty()
                ? "its machine"
                : nodeName(n);
    }

    /** Agents whose machine started again from its disk since they last ran there. */
    private final Set<String> diskResumed = ConcurrentHashMap.newKeySet();

    /**
     * {@code disk_resumed}: machine {@code machineId} started again from its
     * disk, so each agent placed on it gets {@code resumedFromDisk} at its next
     * launch there.
     */
    void markDiskResumed(String machineId) {
        for (var row : store.tx(db -> store.rows(db, "SELECT agent_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE node_id = ?", machineId))) {
            diskResumed.add((String) row.get("agent_id"));
        }
    }

    /** The machine's display name for {@code newMachine}, or its id. */
    private String nodeName(String nodeId) {
        var rows = store.tx(db -> store.rows(db, "SELECT name FROM exposed_machine WHERE id = ?", nodeId));
        return !rows.isEmpty() && rows.getFirst().get("name") instanceof String n && !n.isBlank()
                ? n
                : nodeId;
    }

    @SuppressWarnings("unchecked")
    private void deliver(String machineId, Map<String, Object> record) {
        String agentId = String.valueOf(record.get("agentId"));
        String ws = String.valueOf(record.get("workspaceId"));
        if (!(record.get("body") instanceof Map<?, ?> b)) {
            return;
        }
        var body = (Map<String, Object>) b;
        var proxy = proxies.get(agentId);
        switch (String.valueOf(body.get("kind"))) {
            case "skills" -> {
                Object skills = body.get("skills") instanceof List<?> l ? l : List.of();
                String json = Json.write(skills);
                var rows = store.tx(db -> store.rows(db, "SELECT skills_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
                boolean changed = rows.isEmpty() || !json.equals(rows.getFirst().get("skills_json"));
                store.tx(db -> {
                    RemoteLedger.setJson(db, agentId, "skills_json", json);
                    return null;
                });
                if (changed) {
                    var data = new LinkedHashMap<String, Object>();
                    data.put("workspaceId", ws);
                    data.put("agentId", agentId);
                    events.publish("skills:changed", ws, data);
                }
            }
            case "setupStarted" -> {
                var setup = new LinkedHashMap<String, Object>();
                setup.put("state", "running");
                setup.put("startedAt", body.get("startedAt"));
                setSetup(ws, agentId, setup);
            }
            case "setupFinished" -> {
                var setup = new LinkedHashMap<String, Object>();
                setup.put("state", body.get("state"));
                for (String k : List.of("exitCode", "error")) {
                    if (body.get(k) != null) {
                        setup.put(k, body.get(k));
                    }
                }
                var rows = store.tx(db -> store.rows(db, "SELECT setup_json FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId));
                if (!rows.isEmpty()
                        && rows.getFirst().get("setup_json") instanceof String sj
                        && Json.parse(sj) instanceof Map<?, ?> prev
                        && prev.get("startedAt") != null) {
                    setup.put("startedAt", prev.get("startedAt"));
                }
                setup.put("finishedAt", body.get("finishedAt"));
                setSetup(ws, agentId, setup);
            }
            case "started" -> {
                // The machine of the last start, only for the one the agent is placed on now: a record
                // replayed by a machine it left never points back (node-link.md "New machine notice").
                store.tx(db -> {
                    RemoteLedger.setText(db, agentId, "effective_isolation", "isolated");
                    RemoteLedger.setJson(db, agentId, "placement_error_json", null);
                    var placed = store.rows(db, "SELECT node_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ?", agentId);
                    if (!placed.isEmpty()
                            && machineId != null
                            && !machineId.isEmpty()
                            && machineId.equals(placed.getFirst().get("node_id"))) {
                        RemoteLedger.setText(db, agentId, "launched_on", machineId);
                    }
                    return null;
                });
                agentUpdated(ws, agentId);
                if (proxy != null) {
                    proxy.started.complete(null);
                }
                // A pending quota failover onto this run is announced now.
                agents.remoteStartOutcome(agentId, null);
            }
            case "notification" -> {
                if (proxy != null && body.get("notification") != null) {
                    proxy.emit(Map.of("jsonrpc", "2.0", "method", "session/update", "params",
                            body.get("notification")));
                }
            }
            case "turnEnded" -> {
                if (proxy != null) {
                    proxy.turnEnded(String.valueOf(body.get("stopReason")), body.get("error") instanceof String e ? e : null,
                            body.get("usage"), body.get("meta"));
                }
            }
            case "steering" -> {
                boolean supported = Boolean.TRUE.equals(body.get("supported"));
                var connector = connectors.get(machineId);
                if (connector != null) {
                    agents.runtime.setRemoteSteerRoute(ws, agentId, machineId, supported,
                            supported ? prompt -> connector.requestSteer(agentId, prompt) : null);
                }
            }
            case "workerSession", "workerEvent" -> {
                // nodeProtocol 26: remote background-worker observations are acknowledged;
                // agent-level worker projections stay consistent with live session updates.
            }
            case "exited" -> {
                agents.runtime.clearRemoteSteerRoute(ws, agentId, machineId, 0L);
                String error = body.get("error") instanceof String e ? e : null;
                if (error != null) {
                    int colon = error.indexOf(':');
                    String code = colon > 0 ? error.substring(0, colon) : "remote-launch-failed";
                    String detail = colon > 0 ? error.substring(colon + 1).strip() : error;
                    // node-link.md "Capacity refusal on the wire": a node-capacity failure carries its limit;
                    // the agent stays unstarted and its next prompt retries the launch.
                    if ("node-capacity".equals(code)
                            && body.get("failure") instanceof Map<?, ?> failure
                            && "node-capacity".equals(failure.get("code"))
                            && failure.get("data") instanceof Map<?, ?> data) {
                        var err = new LinkedHashMap<String, Object>();
                        err.put("code", code);
                        err.put("detail", detail);
                        err.put("data", data);
                        err.put("retryable", true);
                        store.tx(db -> {
                            RemoteLedger.setJson(db, agentId, "placement_error_json", Json.write(err));
                            return null;
                        });
                        agentUpdated(ws, agentId);
                    } else {
                        fail(ws, agentId, code, detail);
                    }
                }
                if (proxy != null) {
                    if (!proxy.started.isDone()) {
                        // The run never started: a pending quota failover onto it is undone.
                        agents.remoteStartOutcome(agentId, error != null ? error : "the agent has exited");
                    }
                    proxy.started.complete(error != null ? error : "remote-launch-failed: the agent exited before it started");
                    proxy.exited(error);
                }
            }
            default -> {
                // Unknown kinds are ignored on protocol 7.
            }
        }
    }

    // ---- proxy process ------------------------------------------------------------------------------

    /** A remote agent as an ACP process for the runtime. */
    final class Proxy extends Process {
        final String agentId;
        final String workspaceId;
        final Connector connector;
        final CompletableFuture<String> started = new CompletableFuture<>();
        private final LinkedBlockingQueue<byte[]> stdout = new LinkedBlockingQueue<>();
        private final CompletableFuture<Integer> exit = new CompletableFuture<>();
        private volatile Object pendingPrompt;

        /** The link dropped and no bind has confirmed the agent since. */
        volatile boolean parked;

        Proxy(String agentId, String workspaceId, Connector connector) {
            this.agentId = agentId;
            this.workspaceId = workspaceId;
            this.connector = connector;
        }

        void emit(Map<String, Object> message) {
            if (!exit.isDone()) {
                stdout.offer((Json.write(message) + "\n").getBytes(StandardCharsets.UTF_8));
            }
        }

        private void respond(Object id, Object result) {
            var m = new LinkedHashMap<String, Object>();
            m.put("jsonrpc", "2.0");
            m.put("id", id);
            m.put("result", result);
            emit(m);
        }

        private void error(Object id, long code, String message) {
            var m = new LinkedHashMap<String, Object>();
            m.put("jsonrpc", "2.0");
            m.put("id", id);
            m.put("error", Map.of("code", code, "message", message));
            emit(m);
        }

        /** One JSON-RPC message from the runtime. */
        private void handle(Map<String, Object> msg) {
            Object id = msg.get("id");
            String method = msg.get("method") instanceof String m ? m : "";
            @SuppressWarnings("unchecked")
            Map<String, Object> params = msg.get("params") instanceof Map<?, ?> p ? (Map<String, Object>) p : Map.of();
            switch (method) {
                case "initialize" -> {
                    var caps = new LinkedHashMap<String, Object>();
                    caps.put("loadSession", false);
                    caps.put("promptCapabilities", Map.of("image", true, "embeddedContext", true));
                    var result = new LinkedHashMap<String, Object>();
                    result.put("protocolVersion", 1L);
                    result.put("agentCapabilities", caps);
                    result.put("authMethods", List.of());
                    respond(id, result);
                }
                case "authenticate", "session/set_mode", "session/set_model", "session/set_config_option" -> respond(id, new LinkedHashMap<String, Object>());
                case "session/new" -> respond(id, Map.of("sessionId", agentId));
                case "session/prompt" -> {
                    pendingPrompt = id;
                    var prompt = new LinkedHashMap<String, Object>();
                    prompt.put("type", "prompt");
                    prompt.put("agentId", agentId);
                    prompt.put("turnId", UUID.randomUUID().toString());
                    prompt.put("prompt", params.get("prompt") instanceof List<?> l ? l : List.of());
                    if (!connector.send(prompt)) {
                        // A prompt during a reconnect waits for the link, up to the grace.
                        Thread.ofVirtual()
                                .name("node-prompt-" + agentId)
                                .start(() -> {
                                    if (connector.linkWithin(Homes.linkLossGraceMs()) && !exit.isDone() && connector.send(prompt)) {
                                        return;
                                    }
                                    if (!exit.isDone()) {
                                        LOG.warning("node-link-unavailable: the prompt was not delivered to the node: " + agentId);
                                        end();
                                    }
                                });
                    }
                }
                case "session/cancel" -> {
                    var cancel = new LinkedHashMap<String, Object>();
                    cancel.put("type", "cancel");
                    cancel.put("agentId", agentId);
                    connector.send(cancel);
                }
                default -> {
                    if (id != null) {
                        error(id, -32601, "method not found: " + method);
                    }
                }
            }
        }

        void turnEnded(String stopReason, String error, Object usage,
                       Object meta) {
            Object id = pendingPrompt;
            pendingPrompt = null;
            if (id == null) {
                return;
            }
            if (error != null) {
                error(id, -32603, error);
            } else {
                var result = new LinkedHashMap<String, Object>();
                result.put("stopReason", stopReason);
                if (usage != null) {
                    result.put("usage", usage);
                }
                if (meta != null) {
                    result.put("_meta", meta);
                }
                respond(id, result);
            }
        }

        /**
         * The link dropped: a running turn fails (the journal replays on the
         * next bind).
         */
        /**
         * The link dropped: the running turn fails and this process ends, so the
         * next prompt launches the agent again over a new link (the machine may
         * have restarted and no longer runs it; its checkout is reused).
         */
        /**
         * The machine no longer runs the agent, or its link stayed down past the
         * grace: the process ends with no reply to a pending prompt, which the
         * runtime sees as a closed transport (a turn with no output is redriven
         * on a new launch).
         */
        void end() {
            pendingPrompt = null;
            proxies.remove(agentId, this);
            exit.complete(0);
            stdout.offer(new byte[0]);
        }

        void lost() {
            Object id = pendingPrompt;
            pendingPrompt = null;
            if (id != null) {
                error(id, -32603, "node-link-closed: the link to the machine closed during the turn");
            }
            proxies.remove(agentId, this);
            exit.complete(0);
            stdout.offer(new byte[0]);
        }

        void exited(String error) {
            Object id = pendingPrompt;
            pendingPrompt = null;
            if (id != null) {
                error(id, -32603, error != null ? error : "node-agent-not-running: the agent exited");
            }
            proxies.remove(agentId, this);
            exit.complete(error == null ? 0 : 1);
            stdout.offer(new byte[0]);
        }

        @Override
        public OutputStream getOutputStream() {
            return new OutputStream() {
                private final ByteArrayOutputStream line = new ByteArrayOutputStream();

                @Override
                public synchronized void write(int b) {
                    if (b == '\n') {
                        flushLine();
                    } else {
                        line.write(b);
                    }
                }

                @Override
                public synchronized void write(byte[] b, int off, int len) {
                    for (int i = off; i < off + len; i++) {
                        write(b[i]);
                    }
                }

                private void flushLine() {
                    String text = line.toString(StandardCharsets.UTF_8);
                    line.reset();
                    if (text.isBlank()) {
                        return;
                    }
                    try {
                        if (Json.parse(text) instanceof Map<?, ?> m) {
                            @SuppressWarnings("unchecked")
                            var msg = (Map<String, Object>) m;
                            Thread.ofVirtual().start(() -> handle(msg));
                        }
                    } catch (RuntimeException ignored) {
                        // Not JSON.
                    }
                }
            };
        }

        @Override
        public InputStream getInputStream() {
            return new InputStream() {
                private byte[] current = new byte[0];
                private int pos;

                @Override
                public int read() throws IOException {
                    byte[] one = new byte[1];
                    return read(one, 0, 1) < 0 ? -1 : one[0] & 0xFF;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    while (pos >= current.length) {
                        try {
                            current = stdout.take();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return -1;
                        }
                        pos = 0;
                        if (current.length == 0) {
                            stdout.offer(current);
                            return -1;
                        }
                    }
                    int n = Math.min(len, current.length - pos);
                    System.arraycopy(current, pos, b, off, n);
                    pos += n;
                    return n;
                }
            };
        }

        @Override
        public InputStream getErrorStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public int waitFor() throws InterruptedException {
            try {
                return exit.get();
            } catch (ExecutionException e) {
                return 1;
            }
        }

        @Override
        public boolean waitFor(long timeout, TimeUnit unit) throws InterruptedException {
            try {
                exit.get(timeout, unit);
                return true;
            } catch (TimeoutException e) {
                return false;
            } catch (ExecutionException e) {
                return true;
            }
        }

        @Override
        public int exitValue() {
            if (!exit.isDone()) {
                throw new IllegalThreadStateException("running");
            }
            return exit.join();
        }

        @Override
        public boolean isAlive() {
            return !exit.isDone();
        }

        @Override
        public void destroy() {
            if (exit.isDone()) {
                return;
            }
            Thread.ofVirtual().start(() -> {
                if (!finalPending(agentId)) {
                    connector.stop(agentId);
                }
                exited(null);
            });
        }

        @Override
        public Process destroyForcibly() {
            destroy();
            return this;
        }

        @Override
        public long pid() {
            return -1;
        }

        @Override
        public Stream<ProcessHandle> descendants() {
            return Stream.empty();
        }

        @Override
        public Stream<ProcessHandle> children() {
            return Stream.empty();
        }

        @Override
        public CompletableFuture<Process> onExit() {
            return exit.thenApply(x -> this);
        }

        @Override
        public String toString() {
            return "remote agent " + agentId + " (intentd " + Version.DAEMON + ")";
        }
    }
}
