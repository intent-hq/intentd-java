package dev.intentapp.intentd.service;

import java.lang.System.Logger.Level;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Logger;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.pty.PtyHost;
import dev.intentapp.intentd.pty.PtyHost.RemoteIo;
import dev.intentapp.intentd.pty.PtyHost.Spec;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.TerminalService.HomeTerminals;
import dev.intentapp.intentd.store.NodeLedger;
import dev.intentapp.intentd.store.RemoteLedger;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.NoteRow;
import dev.intentapp.intentd.store.Store.ScriptDef;
import dev.intentapp.intentd.store.Store.VersionAuthor;

/**
 * Workspace homes on an orchestrator (nodes.md "Workspace homes"; intentd
 * {@code intent-svc-remote/src/homes.rs}): each workspace has one home, an
 * exposed machine that holds the workspace's home checkout. The backend
 * chooses it at {@code workspace.create} (the first listed machine online on
 * nodeProtocol 19 whose report does not say {@code homes: false}), records it
 * with a new {@code homeId}, seeds {@code home/head} and opens it with {@code
 * homeOpen}; the machine's setup journal moves {@code home.setup} (in memory)
 * and its {@code homePushed} records move {@code lastBackupAt}. Agents placed
 * on the home's machine without an explicit checkout work in the home
 * checkout.
 *
 * <p>Port differences: the initial agent's machine is not preferred (the list
 * is walked); no cloud homes, moves, detach, imports, home calls, terminals or
 * home runs yet; the home checkout gets no submodules.
 */
final class Homes {
    static final int HOMES_PROTOCOL = 19;
    static final long OPEN_WAIT_MS = 5 * 60_000L + 30_000L;

    /** One workspace's home. */
    record Home(
            String workspaceId,
            String homeId,
            String nodeId,
            String name,
            String state,
            String since,
            String lastBackupAt,
            boolean backupWarning,
            String cloudMachineId) {}

    private static final Logger LOG = Logger.getLogger(Homes.class.getName());

    private final Store store;
    private final EventBus events;
    private final RemoteAgents remote;
    private final WorkspaceService workspaces;

    /** {@code home.setup} by homeId, in memory (not persisted). */
    private final Map<String, Map<String, Object>> setups = new ConcurrentHashMap<>();

    /**
     * The kept setup output of a home that is still setting up ({@code
     * HomeSetups}' entry output).
     */
    private static final class Output {
        final StringBuilder text = new StringBuilder();
        boolean truncated;
        long publishedAt = -1;
        boolean trailing;
    }

    static final int OUTPUT_TAIL_BYTES = 256 * 1024;
    static final long OUTPUT_PUBLISH_EVERY_MS = 2_000;
    private final Map<String, Output> outputs = new ConcurrentHashMap<>();

    /**
     * {@code HomeSetups::output}: keep a {@code setupOutput} chunk of the
     * workspace's current home ({@code seq} 0 starts over, the newest 256 KiB
     * kept) and announce it at most every 2 s, with one trailing announcement.
     * A ready home keeps no output; a chunk for another home is dropped.
     */
    void setupOutput(String nodeId, String ws, String homeId,
                     long seq, String data) {
        var h = get(ws);
        boolean moveTarget = homeId.equals(moveTarget(ws));
        if (h == null
                || !moveTarget && (!h.homeId().equals(homeId) || !nodeId.equals(h.nodeId()))) {
            return;
        }
        var setup = setups.get(homeId);
        if (setup != null && List.of("completed", "skipped").contains(setup.get("state"))) {
            return;
        }
        var out = outputs.computeIfAbsent(homeId, k -> new Output());
        long delay;
        synchronized (out) {
            if (seq == 0) {
                out.text.setLength(0);
                out.truncated = false;
            }
            out.text.append(data);
            byte[] bytes = out.text.toString().getBytes(StandardCharsets.UTF_8);
            if (bytes.length > OUTPUT_TAIL_BYTES) {
                int cut = bytes.length - OUTPUT_TAIL_BYTES;
                while (cut < bytes.length && (bytes[cut] & 0xC0) == 0x80) {
                    cut++;
                }
                String kept = new String(bytes, cut, bytes.length - cut, StandardCharsets.UTF_8);
                out.text.setLength(0);
                out.text.append(kept);
                out.truncated = true;
            }
            if (out.trailing) {
                return;
            }
            long now = System.nanoTime() / 1_000_000;
            long since = out.publishedAt < 0 ? Long.MAX_VALUE : now - out.publishedAt;
            if (since >= OUTPUT_PUBLISH_EVERY_MS) {
                out.publishedAt = now;
                delay = 0;
            } else {
                out.trailing = true;
                delay = OUTPUT_PUBLISH_EVERY_MS - since;
            }
        }
        if (delay == 0) {
            changed(ws);
            return;
        }
        Thread.ofVirtual()
                .name("home-setup-output-" + ws)
                .start(() -> {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException e) {
                        return;
                    }
                    synchronized (out) {
                        if (!out.trailing || outputs.get(homeId) != out) {
                            return;
                        }
                        out.trailing = false;
                        out.publishedAt = System.nanoTime() / 1_000_000;
                    }
                    changed(ws);
                });
    }

    /**
     * The detail-read overlay of {@code workspace.get} ({@code
     * HomeSetups::attach(.., true)}): {@code home.setup.output} and, when
     * earlier output was cut, {@code outputTruncated}.
     */
    @SuppressWarnings("unchecked")
    void attachSetupOutput(Map<String, Object> workspaceRow) {
        if (!(workspaceRow.get("home") instanceof Map<?, ?> home) || !(home.get("setup") instanceof Map<?, ?> setup) || !(home.get("homeId") instanceof String homeId)) {
            return;
        }
        var detail = new LinkedHashMap<String, Object>((Map<String, Object>) setup);
        var out = outputs.get(homeId);
        String text = "";
        boolean truncated = false;
        if (out != null && !List.of("completed", "skipped").contains(setup.get("state"))) {
            synchronized (out) {
                text = out.text.toString();
                truncated = out.truncated;
            }
        }
        detail.put("output", text);
        if (truncated) {
            detail.put("outputTruncated", true);
        }
        var h = new LinkedHashMap<String, Object>((Map<String, Object>) home);
        h.put("setup", detail);
        workspaceRow.put("home", h);
    }

    Homes(Store store, EventBus events, RemoteAgents remote,
          WorkspaceService workspaces) {
        this.store = store;
        this.events = events;
        this.remote = remote;
        this.workspaces = workspaces;
    }

    private static Home of(Map<String, Object> r) {
        return new Home(
                (String) r.get("workspace_id"),
                (String) r.get("home_id"),
                (String) r.get("node_id"),
                (String) r.get("name"),
                (String) r.get("state"),
                (String) r.get("since"),
                (String) r.get("last_backup_at"),
                warning((String) r.get("backup_failing_since")),
                (String) r.get("cloud_machine_id"));
    }

    // ---- continuous backup ----------------------------------------------------------------------------

    /**
     * {@code BACKUP_WARNING_AFTER}: 15 minutes of failing backups
     * (INTENTD_BACKUP_WARNING_MS).
     */
    static long warningAfterMs() {
        try {
            String v = System.getenv("INTENTD_BACKUP_WARNING_MS");
            return v == null ? 15 * 60_000L : Long.parseLong(v.strip());
        } catch (NumberFormatException e) {
            return 15 * 60_000L;
        }
    }

    /**
     * {@code backup_warning_in}: how long until a streak begun at {@code since}
     * raises the warning.
     */
    static Long warningInMs(String since) {
        if (since == null) {
            return null;
        }
        try {
            long elapsed = Duration.between(Instant.parse(since), Instant.now()).toMillis();
            return Math.max(0, warningAfterMs() - elapsed);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    static boolean warning(String failingSince) {
        Long left = warningInMs(failingSince);
        return left != null && left == 0;
    }

    /**
     * {@code record_failure}: a failed backup at {@code at} starts (or
     * continues) the home's failing streak; its {@code backupWarning} is
     * announced once the streak is 15 minutes old.
     */
    void recordFailure(String ws, String homeId, String at) {
        store.tx(db -> store.exec(db, "UPDATE workspace_home SET backup_failing_since = COALESCE(backup_failing_since, ?) WHERE workspace_id = ? AND home_id = ?",
                at, ws, homeId));
        var rows = store.tx(db -> store.rows(db, "SELECT backup_failing_since FROM workspace_home WHERE workspace_id = ? AND home_id = ?",
                ws, homeId));
        if (!rows.isEmpty()) {
            watchWarning(ws, homeId,
                    (String) rows.getFirst().get("backup_failing_since"));
        }
    }

    /**
     * {@code warning_wait}: announce the home once its streak raises {@code
     * backupWarning}.
     */
    void watchWarning(String ws, String homeId, String since) {
        Long left = warningInMs(since);
        if (left == null) {
            return;
        }
        Thread.ofVirtual()
                .name("home-backup-warning-" + ws)
                .start(() -> {
                    try {
                        Thread.sleep(left);
                    } catch (InterruptedException e) {
                        return;
                    }
                    var h = get(ws);
                    if (h != null && h.homeId().equals(homeId) && h.backupWarning()) {
                        changed(ws);
                    }
                });
    }

    /**
     * {@code redial}: a call found the home detached; dial its machine now,
     * without waiting.
     */
    void redialIfDetached(Home h) {
        if (h != null && "detached".equals(h.state()) && h.nodeId() != null) {
            String nodeId = h.nodeId();
            Thread.ofVirtual().start(() -> remote.connectedProtocol(nodeId));
        }
    }

    /** A backup arrived: lastBackupAt moves and a failing streak ends. */
    void backupSucceeded(String ws, String homeId) {
        store.tx(db -> store.exec(db, "UPDATE workspace_home SET last_backup_at = ?, backup_failing_since = NULL WHERE workspace_id = ? AND home_id = ?",
                Ids.now(), ws, homeId));
        changed(ws);
    }

    /**
     * {@code resume_warnings}: at start, wait for the warning of each failing
     * streak.
     */
    void resumeWarnings() {
        for (var r : store.tx(db -> store.rows(db, "SELECT workspace_id, home_id, backup_failing_since FROM workspace_home WHERE backup_failing_since IS NOT NULL"))) {
            watchWarning((String) r.get("workspace_id"), (String) r.get("home_id"),
                    (String) r.get("backup_failing_since"));
        }
    }

    /**
     * {@code INTENTD_LINK_LOSS_GRACE_MS}: how long a machine's link may stay
     * down before its homes are detached.
     */
    static long linkLossGraceMs() {
        try {
            String v = System.getenv("INTENTD_LINK_LOSS_GRACE_MS");
            return v == null ? 60_000L : Long.parseLong(v.strip());
        } catch (NumberFormatException e) {
            return 60_000L;
        }
    }

    /**
     * {@code link_lost} / {@code detach_homes}: when the machine's link stays
     * down for the grace, its attached homes are detached and their failing
     * streak starts at the loss. A cloud home is resumed on demand and never
     * detached.
     */
    void linkLost(String nodeId, BooleanSupplier linkUp) {
        if (onMachine(nodeId).isEmpty()) {
            return;
        }
        String lostAt = Ids.now();
        Thread.ofVirtual()
                .name("home-detach-" + nodeId)
                .start(() -> {
                    try {
                        Thread.sleep(linkLossGraceMs());
                    } catch (InterruptedException e) {
                        return;
                    }
                    if (linkUp.getAsBoolean()) {
                        return;
                    }
                    var cloud = store.tx(db -> store.rows(db, "SELECT 1 FROM exposed_machine WHERE id = ? AND cloud_json IS NOT NULL", nodeId));
                    if (!cloud.isEmpty()) {
                        return;
                    }
                    for (var h : onMachine(nodeId)) {
                        int moved = store.tx(db -> store.exec(db, "UPDATE workspace_home SET state = 'detached', since = ? WHERE workspace_id = ? AND home_id = ? AND state = 'attached'", Ids.now(), h.workspaceId(), h.homeId()));
                        if (moved > 0) {
                            LOG.info("remote machine: the workspace's home is detached");
                            recordFailure(h.workspaceId(), h.homeId(), lostAt);
                            changed(h.workspaceId());
                        }
                    }
                });
    }

    Home get(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM workspace_home WHERE workspace_id = ?", ws));
        return rows.isEmpty() ? null : of(rows.getFirst());
    }

    List<Home> onMachine(String nodeId) {
        var out = new ArrayList<Home>();
        for (var r : store.tx(db -> store.rows(db, "SELECT * FROM workspace_home WHERE node_id = ? ORDER BY workspace_id", nodeId))) {
            out.add(of(r));
        }
        return out;
    }

    static final long PUSH_WAIT_MS = 120_000L;

    /**
     * {@code push_home}: one synchronous push of the home's {@code home/head}
     * and {@code home/wip}; a success moves {@code lastBackupAt}. Returns
     * whether it pushed.
     */
    boolean push(Home h) {
        if (h.nodeId() == null || h.nodeId().isEmpty()) {
            return true;
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "homePush");
        frame.put("requestId", UUID.randomUUID().toString());
        frame.put("workspaceId", h.workspaceId());
        frame.put("homeId", h.homeId());
        Map<String, Object> reply;
        try {
            reply = remote.homeRequest(h.nodeId(), frame, PUSH_WAIT_MS);
        } catch (RuntimeException e) {
            reply = null;
        }
        boolean pushed = reply != null && "pushed".equals(reply.get("outcome"));
        if (pushed) {
            backupSucceeded(h.workspaceId(), h.homeId());
        } else {
            recordFailure(h.workspaceId(), h.homeId(), Ids.now());
        }
        return pushed;
    }

    /** {@code WorkspaceHome} for the workspace rows; null without a home. */
    Map<String, Object> wire(String ws) {
        var h = get(ws);
        if (h == null) {
            return null;
        }
        var m = new LinkedHashMap<String, Object>();
        // HomeMove::shown: once the old home's last backup landed, a move to a cloud home shows its new home
        // starting until the switch; the store keeps the old home moving, so calls stay refused.
        Map<?, ?> shownTarget = null;
        if ("moving".equals(h.state())) {
            var mv = store.tx(db -> store.rows(db, "SELECT json_patch('{}', json_object('homeId', home_id, 'nodeId', node_id, 'name', name, 'cloudMachineId', cloud_machine_id)) AS target_json, from_home_id, pushed FROM home_move WHERE workspace_id = ?",
                    ws));
            if (!mv.isEmpty()
                    && h.homeId().equals(mv.getFirst().get("from_home_id"))
                    && mv.getFirst().get("pushed") instanceof Number pushed
                    && pushed.longValue() != 0
                    && Json.parse((String) mv.getFirst().get("target_json")) instanceof Map<?, ?> t
                    && t.get("cloudMachineId") != null) {
                shownTarget = t;
            }
        }
        if (shownTarget != null) {
            m.put("homeId", shownTarget.get("homeId"));
            if (shownTarget.get("nodeId") != null) {
                m.put("nodeId", shownTarget.get("nodeId"));
            }
            m.put("cloudMachineId", shownTarget.get("cloudMachineId"));
            m.put("name", shownTarget.get("name"));
            m.put("state", "starting");
            m.put("since", h.since());
            if (h.lastBackupAt() != null) {
                m.put("lastBackupAt", h.lastBackupAt());
            }
            if (h.backupWarning()) {
                m.put("backupWarning", true);
            }
            return m;
        }
        m.put("homeId", h.homeId());
        if (h.nodeId() != null) {
            m.put("nodeId", h.nodeId());
        }
        if (h.cloudMachineId() != null) {
            m.put("cloudMachineId", h.cloudMachineId());
        }
        m.put("name", h.name());
        m.put("state", h.state());
        m.put("since", h.since());
        if (h.lastBackupAt() != null) {
            m.put("lastBackupAt", h.lastBackupAt());
        }
        if (h.backupWarning()) {
            m.put("backupWarning", true);
        }
        var setup = setups.get(h.homeId());
        if (setup != null) {
            m.put("setup", new LinkedHashMap<>(setup));
        }
        return m;
    }

    private void changed(String ws) {
        var home = wire(ws);
        if (home == null) {
            return;
        }
        var changes = new LinkedHashMap<String, Object>();
        changes.put("home", home);
        var data = new LinkedHashMap<String, Object>();
        data.put("workspaceId", ws);
        data.put("changes", changes);
        events.publish("workspace:updated", ws, data);
    }

    // ---- choosing ------------------------------------------------------------------------------------

    /**
     * {@code choose_home}: the first listed machine that can be a home now;
     * {@code machine-update-required} when only older ones are online, else
     * {@code placement-unavailable} {@code no-agent-machine}. Before any write.
     */
    Map<String, Object> choose() {
        String tooOld = null;
        for (var key : remote.walkOrder()) {
            if ("cloud".equals(key.get("kind"))) {
                // A cloud entry as home: recorded with no machine; its sandbox starts on first use.
                var home = new LinkedHashMap<String, Object>();
                home.put("homeId", UUID.randomUUID().toString());
                home.put("cloudMachineId", key.get("cloudMachineId"));
                home.put("name", remote.cloudEntryName((String) key.get("cloudMachineId")));
                return home;
            }
            if (!"machine".equals(key.get("kind"))) {
                continue;
            }
            String nodeId = String.valueOf(key.get("nodeId"));
            var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND state != 'revoked'", nodeId));
            if (rows.isEmpty() || !allowsHomes(rows.getFirst())) {
                continue;
            }
            int protocol = remote.connectedProtocol(nodeId);
            if (protocol < 0) {
                continue;
            }
            if (protocol < HOMES_PROTOCOL) {
                if (tooOld == null) {
                    tooOld = String.valueOf(rows.getFirst().get("name"));
                }
                continue;
            }
            var fresh = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ?", nodeId));
            if (fresh.isEmpty() || !allowsHomes(fresh.getFirst())) {
                continue;
            }
            var home = new LinkedHashMap<String, Object>();
            home.put("homeId", UUID.randomUUID().toString());
            home.put("nodeId", nodeId);
            home.put("name", fresh.getFirst().get("name"));
            return home;
        }
        if (tooOld != null) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "machine-update-required");
            data.put("machineName", tooOld);
            data.put("update", "machine");
            throw new RpcException(RpcException.INVALID_PARAMS, "machine-update-required: update Intent on " + tooOld + " to keep a workspace's files there", data);
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "placement-unavailable");
        data.put("reason", "no-agent-machine");
        data.put("retryable", false);
        throw new RpcException(RpcException.INVALID_PARAMS, "placement-unavailable: Add a machine under Settings → Machines; agents on this backend only run on other machines.",
                data);
    }

    static boolean allowsHomes(Map<String, Object> row) {
        return !(row.get("capabilities_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> caps && Boolean.FALSE.equals(caps.get("homes")));
    }

    /**
     * Records the chosen home of a new workspace, seeds {@code home/head} and
     * opens it in the background.
     */
    void record(String ws, Map<String, Object> chosen) {
        String homeId = (String) chosen.get("homeId");
        String now = Ids.now();
        store.tx(db -> store.exec(db, "INSERT OR REPLACE INTO workspace_home (workspace_id, home_id, node_id, name, state, since, cloud_machine_id) VALUES (?, ?, ?, ?, 'attached', ?, ?)",
                ws, homeId, chosen.get("nodeId"), chosen.get("name"), now, chosen.get("cloudMachineId")));
        if (chosen.get("nodeId") == null) {
            // A cloud home: its sandbox starts lazily (home calls, terminals, or the first agent's sandbox).
            seedHead(ws);
            return;
        }
        var setup = new LinkedHashMap<String, Object>();
        setup.put("state", "pending");
        setups.put(homeId, setup);
        outputs.remove(homeId);
        Thread.ofVirtual()
                .name("home-open-" + ws)
                .start(() -> open(ws));
    }

    // ---- cloud homes ------------------------------------------------------------------------------

    /** How long a call waits for a starting cloud home. */
    static final long START_WAIT_MS = 10_000;

    /**
     * Seed the hub's {@code home/head} at the workspace checkout's HEAD unless
     * it has one.
     */
    void seedHead(String ws) {
        Path repo = workspaces.repositoryPath(ws);
        String base = base(ws);
        if (repo == null || base == null) {
            return;
        }
        String headRef = "refs/intent/ws/" + ws + "/home/head";
        if (RemoteAgents.git(repo, "rev-parse", "--verify", "-q", headRef) == null) {
            RemoteAgents.git(repo, "update-ref", headRef, base);
        }
    }

    private void setState(String ws, String homeId, String state) {
        store.tx(db -> store.exec(db, "UPDATE workspace_home SET state = ?, since = ? WHERE workspace_id = ? AND home_id = ? AND state != ?",
                state, Ids.now(), ws, homeId, state));
        changed(ws);
    }

    /**
     * {@code ready}: the workspace's home once it can take a call. A cloud home
     * that runs nowhere starts a home-only sandbox ("starting"); the call waits
     * up to 10 s, then fails home-unavailable with {@code starting: true}.
     */
    Home ready(String ws) {
        var h = get(ws);
        if (h == null
                || h.cloudMachineId() == null
                || h.nodeId() != null && "attached".equals(h.state())) {
            return h;
        }
        if ("detached".equals(h.state()) || "moving".equals(h.state())) {
            return h;
        }
        var c = remote.cloudStarts;
        if (c == null) {
            return h;
        }
        try {
            if ("starting".equals(h.state()) && !c.homeStartInFlight(ws)) {
                // An agent's new sandbox is becoming the home: wait for it, start nothing.
                long deadline = System.currentTimeMillis() + START_WAIT_MS;
                while (System.currentTimeMillis() < deadline) {
                    var now = get(ws);
                    if (now == null || !"starting".equals(now.state())) {
                        return now;
                    }
                    Thread.sleep(200);
                }
                throw new TimeoutException();
            }
            var started = c.startHome(ws, h.homeId(), h.cloudMachineId());
            started.get(START_WAIT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            var err = homeUnavailable("the workspace's home on " + h.name() + " is starting; try again in a moment");
            if (err.data() instanceof Map<?, ?> d) {
                @SuppressWarnings("unchecked")
                var data = (Map<String, Object>) d;
                data.put("starting", true);
                data.put("retryable", true);
            }
            throw err;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            // The home is detached now; the caller reports it.
        }
        return get(ws);
    }

    /**
     * {@code claimable}: a cloud home of {@code entryId} that runs nowhere and
     * is not moving.
     */
    Home claimable(String ws, String entryId) {
        var h = get(ws);
        return h != null
                        && entryId.equals(h.cloudMachineId())
                        && h.nodeId() == null
                        && List.of("attached", "starting").contains(h.state())
                ? h
                : null;
    }

    /** {@code mark_starting}. */
    void markStarting(String ws, String homeId) {
        setState(ws, homeId, "starting");
    }

    /**
     * {@code take}: the new sandbox {@code machineId} becomes the cloud home
     * {@code homeId} (if it still runs nowhere); its checkout is opened (and
     * its setup run), then the home is attached. Returns whether it took it.
     */
    boolean take(String ws, String homeId, String machineId) {
        var name = store.tx(db -> store.rows(db, "SELECT name FROM exposed_machine WHERE id = ?", machineId));
        boolean took = store.tx(db -> store.exec(db, "UPDATE workspace_home SET node_id = ?, state = 'starting', since = ? WHERE workspace_id = ? AND home_id = ? AND node_id IS NULL",
                machineId, Ids.now(), ws, homeId))
                > 0;
        if (!took) {
            return false;
        }
        setups.put(homeId, new LinkedHashMap<>(Map.of("state", "pending")));
        changed(ws);
        open(ws);
        var setup = setups.get(homeId);
        if (setup != null && "failed".equals(setup.get("state"))) {
            startFailed(ws, homeId);
            return true;
        }
        setState(ws, homeId, "attached");
        return true;
    }

    /**
     * {@code start_failed}: a start, resume or rebuild that fails makes the
     * home detached at once.
     */
    void startFailed(String ws, String homeId) {
        setState(ws, homeId, "detached");
    }

    /**
     * {@code sandbox_removed}: the sandbox of a cloud home was deleted; the
     * home is rebuilt (a new homeId with no sandbox), so its next use starts a
     * new sandbox of the same entry from the hub's home/head and home/wip.
     * Never detached for the loss.
     */
    void sandboxRemoved(String machineId) {
        for (var h : onMachine(machineId)) {
            if (h.cloudMachineId() == null) {
                continue;
            }
            String fresh = UUID.randomUUID().toString();
            String ws = h.workspaceId();
            String headRef = "refs/intent/ws/" + ws + "/home/head";
            Path repo = workspaces.repositoryPath(ws);
            if (repo != null) {
                // The new homeId's refs start from the old home's backup.
                for (String ref : List.of("head", "wip")) {
                    String at = RemoteAgents.git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/home/" + ref);
                    if (at != null && ref.equals("head")) {
                        RemoteAgents.git(repo, "update-ref", headRef, at.strip());
                    }
                }
            }
            setups.remove(h.homeId());
            outputs.remove(h.homeId());
            store.tx(db -> {
                store.exec(db, "UPDATE workspace_home SET home_id = ?, node_id = NULL, state = 'attached', since = ? WHERE workspace_id = ? AND home_id = ?",
                        fresh, Ids.now(), ws, h.homeId());
                // The rebuilt home's notice is posted at its first open.
                store.exec(db, "INSERT OR IGNORE INTO home_rebuild (workspace_id, home_id, from_home_id, recorded_at) VALUES (?, ?, ?, ?)",
                        ws, fresh, h.homeId(), Ids.now());
                return null;
            });
            LOG.info("cloud home: its sandbox is gone; the home is rebuilt at its next use");
            changed(ws);
        }
    }

    /** The commit a home starts from: the workspace checkout's HEAD. */
    private String base(String ws) {
        Path repo = workspaces.repositoryPath(ws);
        String head = repo == null ? null : RemoteAgents.git(repo, "rev-parse", "--verify", "HEAD");
        return head == null ? null : head.strip();
    }

    /** {@code open_home}: send {@code homeOpen} and record how it ended. */
    private final Map<String, Object> openLocks = new ConcurrentHashMap<>();

    void open(String ws) {
        // One open of a workspace's home at a time (a take and a bind's reopen can race).
        synchronized (openLocks.computeIfAbsent(ws, k -> new Object())) {
            openOnce(ws);
        }
    }

    private void openOnce(String ws) {
        var h = get(ws);
        if (h == null || h.nodeId() == null || "moving".equals(h.state())) {
            return;
        }
        var setup = setups.get(h.homeId());
        if (setup != null && "failed".equals(setup.get("state"))) {
            // A home whose open failed reports again.
            setups.put(h.homeId(), new LinkedHashMap<>(Map.of("state", "pending")));
            changed(ws);
        }
        String error = openOn(ws, h.homeId(), h.nodeId());
        if (error == null) {
            return;
        }
        var failed = new LinkedHashMap<String, Object>();
        failed.put("state", "failed");
        failed.put("error", error);
        setups.put(h.homeId(), failed);
        changed(ws);
        System.getLogger("intentd.homes").log(Level.WARNING, "the home of " + ws + " did not open: " + error);
    }

    /**
     * {@code send_open}: the {@code homeOpen} of {@code homeId} on {@code
     * nodeId}, from the hub's home/head (and home/wip as {@code restore}); null
     * once it is ready, else why it did not open.
     */
    String openOn(String ws, String homeId, String nodeId) {
        try {
            Path repo = workspaces.repositoryPath(ws);
            String base = base(ws);
            if (repo == null || base == null) {
                throw new IllegalStateException("a workspace home needs a workspace with a git repository");
            }
            String headRef = "refs/intent/ws/" + ws + "/home/head";
            if (RemoteAgents.git(repo, "rev-parse", "--verify", "-q", headRef) == null) {
                RemoteAgents.git(repo, "update-ref", headRef, base);
            }
            String startFrom = RemoteAgents.git(repo, "rev-parse", "--verify", "-q", headRef);
            String wip = RemoteAgents.git(repo, "rev-parse", "--verify", "-q", "refs/intent/ws/" + ws + "/home/wip");
            var checkout = new LinkedHashMap<String, Object>();
            checkout.put("submodules", List.of());
            var setupFn = remote.setupSource;
            var script = setupFn == null ? null : setupFn.apply(ws);
            if (script != null) {
                checkout.put("setup", script);
            }
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "homeOpen");
            frame.put("requestId", UUID.randomUUID().toString());
            frame.put("workspaceId", ws);
            frame.put("homeId", homeId);
            frame.put("baseCommit", startFrom == null ? base : startFrom.strip());
            frame.put("repoKey", remote.repoKey(ws));
            frame.put("checkout", checkout);
            if (startFrom != null && wip != null) {
                // home_restore: the home's last backup, its commits and its uncommitted work.
                var restore = new LinkedHashMap<String, Object>();
                restore.put("head", startFrom.strip());
                restore.put("wip", wip.strip());
                frame.put("restore", restore);
            }
            var reply = remote.homeRequest(nodeId, frame, OPEN_WAIT_MS);
            if (reply == null) {
                return "the machine could not be reached";
            }
            if ("ready".equals(reply.get("outcome"))) {
                var now = setups.get(homeId);
                if (now == null || "pending".equals(now.get("state"))) {
                    // Ready with nothing reported: the machine already held the checkout.
                    setups.put(homeId, new LinkedHashMap<>(Map.of("state", "completed")));
                    outputs.remove(homeId);
                    changed(ws);
                }
                rebuilt(ws, homeId);
                return null;
            }
            return reply.get("error") instanceof String e ? e : "node-checkout-failed: the home did not open";
        } catch (RuntimeException e) {
            return String.valueOf(e.getMessage());
        }
    }

    private final Set<String> postingRebuilds = ConcurrentHashMap.newKeySet();

    /**
     * {@code cloud::home::rebuilt}: home {@code homeId} opened; when it rebuilt
     * a cloud home whose sandbox was deleted, the workspace gets its notice,
     * once (the note's id is the home's, and the rebuild is recorded as done
     * only after the notice is posted).
     */
    void rebuilt(String ws, String homeId) {
        if (!postingRebuilds.add(homeId)) {
            return;
        }
        try {
            if (store.tx(db -> store.rows(db, "SELECT 1 FROM home_rebuild WHERE workspace_id = ? AND home_id = ?", ws, homeId)).isEmpty()) {
                return;
            }
            var h = get(ws);
            if (h == null || !h.homeId().equals(homeId)) {
                return;
            }
            String backup = h.lastBackupAt() == null ? "the workspace's last saved work" : "its last backup (" + h.lastBackupAt() + ")";
            if (store.tx(db -> store.rows(db, "SELECT 1 FROM note WHERE workspace_id = ? AND id = ?", ws, homeId)).isEmpty()) {
                postNotice(ws, homeId, "The home was rebuilt", "The cloud sandbox that held this workspace's home on " + h.name() + " was deleted. A new sandbox now holds the home, restored from " + backup + ".\n\nChanges made after that backup are not on the new home.\n");
                if (store.tx(db -> store.rows(db, "SELECT 1 FROM note WHERE workspace_id = ? AND id = ?", ws, homeId)).isEmpty()) {
                    return;
                }
            }
            LOG.info("cloud home: rebuilt from its backup");
            store.tx(db -> store.exec(db, "DELETE FROM home_rebuild WHERE workspace_id = ? AND home_id = ?", ws, homeId));
        } finally {
            postingRebuilds.remove(homeId);
        }
    }

    /** {@code after_bind}: a 19+ bind opens each of the machine's homes again. */
    void afterBind(String nodeId) {
        sendStops(nodeId);
        // Each terminal it still holds: an ack of its highest received seq (a resize to its size before any
        // output), so the machine resends the rest, or ends a terminal it lost with node-pty-unknown.
        for (var e : terminals.entrySet()) {
            Terminal t = e.getValue();
            if (!t.nodeId.equals(nodeId)) {
                continue;
            }
            long next;
            synchronized (t) {
                next = t.next;
            }
            var frame = new LinkedHashMap<String, Object>();
            frame.put("terminalId", e.getKey());
            if (next > 0) {
                frame.put("type", "ptyAck");
                frame.put("seq", next - 1);
            } else {
                frame.put("type", "ptyResize");
                frame.put("cols", (long) t.cols);
                frame.put("rows", (long) t.rows);
            }
            remote.homeSend(nodeId, frame);
        }
        for (var h : onMachine(nodeId)) {
            // attach_homes: a detached home is attached again; its failing streak goes on until a backup.
            int attached = store.tx(db -> store.exec(db, "UPDATE workspace_home SET state = 'attached', since = ? WHERE workspace_id = ? AND home_id = ? AND state = 'detached'",
                    Ids.now(), h.workspaceId(), h.homeId()));
            if (attached > 0) {
                LOG.info("remote machine: the workspace's home is attached again");
                changed(h.workspaceId());
            }
            Thread.ofVirtual().start(() -> {
                open(h.workspaceId());
                // push_failing: a home whose backups have been failing backs up now.
                var now = get(h.workspaceId());
                var rows = store.tx(db -> store.rows(db, "SELECT backup_failing_since FROM workspace_home WHERE workspace_id = ? AND backup_failing_since IS NOT NULL",
                        h.workspaceId()));
                if (now != null && !rows.isEmpty()) {
                    push(now);
                }
            });
        }
    }

    /** {@code hello.leaseHomes}: the homes this backend expects on the machine. */
    List<Object> leaseHomes(String nodeId) {
        var out = new ArrayList<Object>();
        // Every home with a pending stop stays on the lease until its ack.
        for (var r : store.tx(db -> store.rows(db, "SELECT workspace_id, home_id FROM home_stop WHERE node_id = ?", nodeId))) {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", r.get("workspace_id"));
            m.put("homeId", r.get("home_id"));
            out.add(m);
        }
        for (var h : onMachine(nodeId)) {
            var m = new LinkedHashMap<String, Object>();
            m.put("workspaceId", h.workspaceId());
            m.put("homeId", h.homeId());
            out.add(m);
        }
        return out;
    }

    /**
     * A home's journal record: setup moves {@code home.setup}, {@code
     * homePushed} moves {@code lastBackupAt}; a record for a home that is not
     * the workspace's current one is dropped.
     */
    @SuppressWarnings("unchecked")
    void ingest(String nodeId, Map<String, Object> record) {
        String ws = String.valueOf(record.get("workspaceId"));
        String homeId = String.valueOf(record.get("homeId"));
        var h = get(ws);
        // A move's new home reports its setup before the switch.
        boolean moveTarget = homeId.equals(moveTarget(ws));
        if (h == null
                || !(record.get("body") instanceof Map<?, ?> b)
                || !moveTarget && (!h.homeId().equals(homeId) || !nodeId.equals(h.nodeId()))) {
            return;
        }
        var body = (Map<String, Object>) b;
        switch (String.valueOf(body.get("kind"))) {
            case "setupStarted" -> {
                var s = new LinkedHashMap<String, Object>();
                s.put("state", "running");
                s.put("startedAt", body.get("startedAt") instanceof String t ? t : Ids.now());
                setups.put(homeId, s);
                changed(ws);
            }
            case "setupFinished" -> {
                var s = new LinkedHashMap<String, Object>();
                Object state = body.get("state");
                s.put("state", state instanceof String st ? st : "completed");
                var before = setups.get(homeId);
                if (body.get("startedAt") == null && before != null && before.get("startedAt") != null) {
                    s.put("startedAt", before.get("startedAt"));
                }
                for (String k : List.of("startedAt", "finishedAt", "exitCode", "error")) {
                    if (body.get(k) != null) {
                        s.put(k, body.get(k));
                    }
                }
                setups.put(homeId, s);
                if (List.of("completed", "skipped").contains(s.get("state"))) {
                    outputs.remove(homeId);
                }
                changed(ws);
                // autoStart scripts start once a new checkout's setup completed or was skipped (once per homeId).
                // The record that started them (its lease and journal seq) is kept on the home, so a record
                // replayed after a restart starts nothing (workspace_home.auto_start_*); a move's new home keeps
                // it on the move (home_move.setup_*) for the switch to claim.
                boolean done = List.of("completed", "skipped").contains(s.get("state"));
                String lease = leaseOf(nodeId);
                Long seq = record.get("seq") == null ? null : Executor.counter(record.get("seq"));
                if (done && moveTarget && lease != null && seq != null) {
                    store.tx(db -> store.exec(db, "UPDATE home_move SET setup_lease_id = ?, setup_seq = ? WHERE workspace_id = ? AND home_id = ?",
                            lease, seq, ws, homeId));
                }
                var auto = autoStart;
                if (auto != null
                        && !moveTarget
                        && done
                        && claimAutoStart(ws, homeId, lease, seq)
                        && autoStarted.add(homeId)) {
                    Thread.ofVirtual().start(() -> auto.accept(ws));
                }
            }
            case "homePushed" -> {
                backupSucceeded(ws, homeId);
            }
            default -> {
                // Other home records are not ported yet.
            }
        }
    }

    /**
     * The wire methods an orchestrator routes to the workspace's home ({@code
     * HomeMethod}).
     */
    static final List<String> ROUTED = List.copyOf(MachineRunner.HOME_METHODS);

    static RpcException homeUnavailable(String message) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "home-unavailable");
        return new RpcException(RpcException.INTERNAL, "home-unavailable: " + message, data);
    }

    /**
     * On an orchestrator, every {@code HomeMethod} with a workspace whose home
     * is recorded runs on the home as one {@code homeCall}; other calls keep
     * their handler.
     */
    void route(Router router) {
        for (String method : ROUTED) {
            var original = router.handler(method);
            if (original == null) {
                continue;
            }
            router.register(method,
                    (p, c) -> {
                        Object ws = p.raw().get("workspaceId");
                        if (!DaemonMode.orchestrator() || !(ws instanceof String id) || get(id) == null) {
                            return original.handle(p, c);
                        }
                        return call(id, method, p.raw());
                    });
        }
    }

    private static boolean isHomeUnknown(Map<String, Object> reply) {
        if (!(reply.get("error") instanceof Map<?, ?> err)) {
            return false;
        }
        if (err.get("data") instanceof Map<?, ?> data && "node-home-unknown".equals(data.get("code"))) {
            return true;
        }
        return err.get("message") instanceof String msg && msg.startsWith("node-home-unknown");
    }

    /** One home call: the method's own result, or its error unchanged. */
    @SuppressWarnings("unchecked")
    Object call(String ws, String method, Map<String, Object> params) {
        var h = ready(ws);
        redialIfDetached(h);
        refuseMoving(h);
        if (h == null || h.nodeId() == null || !"attached".equals(h.state())) {
            throw homeUnavailable("the workspace's home is " + (h == null ? "missing" : h.state()));
        }
        long timeout = 60_000;
        if (method.equals("host.exec") && params.get("timeoutMs") instanceof Long t && t > 0) {
            timeout = t + 5_000;
        }
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "homeCall");
        frame.put("requestId", UUID.randomUUID().toString());
        frame.put("workspaceId", ws);
        frame.put("homeId", h.homeId());
        frame.put("method", method);
        var sent = new LinkedHashMap<String, Object>(params);
        sent.remove("gitIdentity");
        // Point 7: a registered git root inside the workspace checkout runs on the home, by its relative path.
        sent.remove("gitRootPath");
        if (sent.get("gitRootId") instanceof String rootId && !rootId.isBlank()) {
            var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("not found: workspace " + ws));
            Path rootPath = remote.gitService().readRoot(w, rootId);
            Path checkout = GitService.worktreePath(w);
            Path base = checkout == null ? null : checkout.toAbsolutePath().normalize();
            Path root = rootPath == null ? null : rootPath.toAbsolutePath().normalize();
            if (base == null || root == null || !root.startsWith(base)) {
                throw new RpcException(RpcException.INVALID_PARAMS, "home-root-outside-checkout: the git root is not inside the workspace checkout, so the home does not have it",
                        new LinkedHashMap<>(Map.of("code", "home-root-outside-checkout")));
            }
            sent.put("gitRootPath", base.relativize(root).toString());
        }
        if (method.equals("git.agentCommit")) {
            // The workspace checkout's identity; the machine commits with it in memory.
            var identity = RemoteAgents.gitIdentity(workspaces.repositoryPath(ws));
            if (identity != null) {
                sent.put("gitIdentity", identity);
            }
        }
        frame.put("params", sent);
        frame.put("timeoutMs", timeout);
        var reply = remote.homeRequest(h.nodeId(), frame, timeout + 5_000);
        if (reply != null && !"ok".equals(reply.get("outcome")) && isHomeUnknown(reply)) {
            try {
                openOnce(ws);
                frame.put("requestId", UUID.randomUUID().toString());
                reply = remote.homeRequest(h.nodeId(), frame, timeout + 5_000);
            } catch (RuntimeException ignored) {
                // Keep original node-home-unknown reply if reopen fails.
            }
        }
        if (reply == null) {
            var e = homeUnavailable(h.name() + " did not answer; check that it is online");
            if (method.equals("git.agentCommit") && e.data() instanceof Map<?, ?> d) {
                ((Map<String, Object>) d).put("retryable", false);
            }
            throw e;
        }
        if ("ok".equals(reply.get("outcome"))) {
            return reply.get("result");
        }
        var err = reply.get("error") instanceof Map<?, ?> m ? m : Map.of();
        long code = err.get("code") instanceof Long c ? c : RpcException.INTERNAL;
        String message = err.get("message") instanceof String s ? s : "home call failed";
        if (sent.containsKey("gitRootPath") && message.contains("Unknown git root")) {
            // A machine that does not read gitRootPath refuses the backend's gitRootId.
            throw new RpcException(RpcException.INVALID_PARAMS, "home-root-unsupported: the home's machine needs an Intent update to work in this git root",
                    new LinkedHashMap<>(Map.of("code", "home-root-unsupported")));
        }
        @SuppressWarnings("unchecked")
        var data = err.get("data") instanceof Map<?, ?> dm ? (Map<String, Object>) dm : null;
        throw new RpcException((int) code, message, data);
    }

    // ---- terminals on the home ------------------------------------------------------------------------

    /** One home terminal: where it runs and the next output seq expected. */
    private static final class Terminal {
        final String ws;
        final String homeId;
        final String nodeId;
        final long ptyId;
        final PtyHost pty;
        long next;
        volatile int rows = 24;
        volatile int cols = 80;

        Terminal(String ws, String homeId, String nodeId,
                 long ptyId, PtyHost pty) {
            this.ws = ws;
            this.homeId = homeId;
            this.nodeId = nodeId;
            this.ptyId = ptyId;
            this.pty = pty;
        }
    }

    private final Map<String, Terminal> terminals = new ConcurrentHashMap<>();

    final HomeTerminals homeTerminals = new HomeTerminals() {
        @Override
        public boolean homed(String ws) {
            var h = ready(ws);
            redialIfDetached(h);
            if (h == null) {
                return false;
            }
            if (h.nodeId() == null || !"attached".equals(h.state()) || remote.connectedProtocol(h.nodeId()) < HOMES_PROTOCOL) {
                throw homeUnavailable("the workspace's home on " + h.name() + " cannot be reached");
            }
            return true;
        }

        @Override
        public void open(
                String ws,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env,
                int cols,
                int rows) {
            var h = get(ws);
            var opened = new Terminal(ws, h.homeId(), h.nodeId(), ptyId,
                    pty);
            opened.rows = rows;
            opened.cols = cols;
            terminals.put(terminalId, opened);
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "ptyOpen");
            frame.put("terminalId", terminalId);
            frame.put("workspaceId", ws);
            frame.put("homeId", h.homeId());
            frame.put("mode", "terminal");
            if (cwd != null) {
                frame.put("cwd", cwd);
            }
            if (command != null) {
                frame.put("command", command);
            }
            if (env != null && !env.isEmpty()) {
                var list = new ArrayList<Object>();
                env.forEach((k, v) -> list.add(Map.of("key", k, "value", v)));
                frame.put("env", list);
            }
            frame.put("cols", (long) cols);
            frame.put("rows", (long) rows);
            if (!remote.homeSend(h.nodeId(), frame)) {
                terminals.remove(terminalId);
                pty.remoteExit(ptyId, null);
            }
        }

        @Override
        public void openExec(
                String ws,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env) {
            var h = get(ws);
            terminals.put(
                    terminalId,
                    new Terminal(ws, h.homeId(), h.nodeId(), ptyId,
                            pty));
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "ptyOpen");
            frame.put("terminalId", terminalId);
            frame.put("workspaceId", ws);
            frame.put("homeId", h.homeId());
            frame.put("mode", "exec");
            if (cwd != null) {
                frame.put("cwd", cwd);
            }
            frame.put("command", command);
            if (env != null && !env.isEmpty()) {
                var list = new ArrayList<Object>();
                env.forEach((k, v) -> list.add(Map.of("key", k, "value", v)));
                frame.put("env", list);
            }
            if (!remote.homeSend(h.nodeId(), frame)) {
                terminals.remove(terminalId);
                pty.remoteExit(ptyId, null);
            }
        }

        @Override
        public void input(String terminalId, byte[] data) {
            send(
                    terminalId,
                    Map.of("type", "ptyInput", "terminalId", terminalId, "data",
                            Base64.getEncoder().encodeToString(data)));
        }

        @Override
        public void resize(String terminalId, int rows, int cols) {
            var t = terminals.get(terminalId);
            if (t != null) {
                t.rows = rows;
                t.cols = cols;
            }
            quiet(
                    terminalId,
                    Map.of("type", "ptyResize", "terminalId", terminalId, "cols",
                            (long) cols, "rows", (long) rows));
        }

        @Override
        public void kill(String terminalId) {
            quiet(terminalId, Map.of("type", "ptyKill", "terminalId", terminalId));
        }

        @Override
        public List<Map<String, Object>> targets(String ws, Connection c) {
            return terminalTargets(ws, c);
        }

        @Override
        public Map<String, Object> resolveTarget(String ws, Map<String, Object> targetReq, Connection c) {
            return resolveTerminalTarget(ws, targetReq, c);
        }

        @Override
        public void openTarget(
                String ws,
                String nodeId,
                String agentId,
                String terminalId,
                long ptyId,
                PtyHost pty,
                String cwd,
                String command,
                Map<String, String> env,
                int cols,
                int rows) {
            var opened = new Terminal(ws, null, nodeId, ptyId, pty);
            opened.rows = rows;
            opened.cols = cols;
            terminals.put(terminalId, opened);
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "ptyOpen");
            frame.put("terminalId", terminalId);
            frame.put("workspaceId", ws);
            if (agentId != null) {
                frame.put("agentId", agentId);
            } else {
                frame.put("machine", true);
            }
            frame.put("mode", "terminal");
            if (cwd != null) {
                frame.put("cwd", cwd);
            }
            if (command != null) {
                frame.put("command", command);
            }
            if (env != null && !env.isEmpty()) {
                var list = new ArrayList<Object>();
                env.forEach((k, v) -> list.add(Map.of("key", k, "value", v)));
                frame.put("env", list);
            }
            frame.put("cols", (long) cols);
            frame.put("rows", (long) rows);
            if (!remote.homeSend(nodeId, frame)) {
                terminals.remove(terminalId);
                pty.remoteExit(ptyId, null);
            }
        }

        /** Resize and kill of a terminal that already ended are no-ops. */
        private void quiet(String terminalId, Map<String, Object> frame) {
            var t = terminalId == null ? null : terminals.get(terminalId);
            if (t != null) {
                remote.homeSend(t.nodeId, new LinkedHashMap<>(frame));
            }
        }

        private void send(String terminalId, Map<String, Object> frame) {
            var t = terminalId == null ? null : terminals.get(terminalId);
            if (t == null || !remote.homeSend(t.nodeId, new LinkedHashMap<>(frame))) {
                throw homeUnavailable("the terminal's home cannot be reached");
            }
        }
    };

    private static RpcException targetUnknown(String message) {
        return new RpcException(RpcException.INVALID_PARAMS, message, Map.of("code", "terminal-target-unknown"));
    }

    private static RpcException targetUnavailable(String name, String reason, String detail) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "terminal-target-unavailable");
        data.put("reason", reason);
        return new RpcException(RpcException.INTERNAL, name + ": " + detail, data);
    }

    private static String machineTargetReason(Map<String, Object> row) {
        String state = String.valueOf(row.get("state"));
        return switch (state) {
            case "connected", "standby", "disconnected" ->
                    row.get("node_protocol") instanceof Number p && p.intValue() < Executor.PTY_TARGETS_PROTOCOL
                            ? "update-required"
                            : null;
            case "update-required" -> "update-required";
            default -> "offline";
        };
    }

    private String connectTargetNode(String nodeId) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND state != 'revoked'", nodeId));
        if (rows.isEmpty()) {
            throw targetUnknown("No machine has id " + nodeId + ".");
        }
        var row = rows.getFirst();
        String name = String.valueOf(row.get("name"));
        int protocol = remote.connectedProtocol(nodeId);
        if (protocol < 0) {
            throw targetUnavailable(name, "offline", "machine is offline");
        }
        if (protocol < Executor.PTY_TARGETS_PROTOCOL) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "machine-update-required");
            data.put("machineName", name);
            data.put("backendVersion", Version.DAEMON);
            data.put("update", "machine");
            data.put("hint", "Terminals on this machine need it on a newer Intent.");
            throw new RpcException(RpcException.INVALID_PARAMS, "machine-update-required: update Intent on " + name + " to open terminals there", data);
        }
        return name;
    }

    /**
     * {@code terminal.targets}: home, live remote agents (newest first), and
     * other machines in walk order (owner/host-execution callers only, #4645).
     */
    List<Map<String, Object>> terminalTargets(String ws, Connection c) {
        var machines = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE state != 'revoked'"));
        var byId = new LinkedHashMap<String, Map<String, Object>>();
        for (var m : machines) {
            byId.put(String.valueOf(m.get("id")), m);
        }
        var out = new ArrayList<Map<String, Object>>();
        var h = get(ws);
        if (h != null) {
            boolean unavailable = "detached".equals(h.state()) || "moving".equals(h.state());
            var row = new LinkedHashMap<String, Object>();
            row.put("kind", "home");
            if (h.nodeId() != null) {
                row.put("nodeId", h.nodeId());
            }
            row.put("label", h.name());
            row.put("available", !unavailable);
            if (unavailable) {
                row.put("reason", "home-unavailable");
            }
            out.add(row);
        }
        String homeNode = h == null ? null : h.nodeId();
        var agentRows = store.tx(db -> store.rows(db, "SELECT r.agent_id, r.node_id, a.name FROM " + RemoteLedger.AGENTS + " r JOIN agent_session a ON a.id = r.agent_id" + " WHERE r.workspace_id = ? AND a.retired_at IS NULL AND a.status NOT IN ('deleted', 'completed')" + " ORDER BY r.created_at DESC",
                ws));
        for (var ar : agentRows) {
            String nodeId = String.valueOf(ar.get("node_id"));
            var m = byId.get(nodeId);
            String machineName = m != null ? String.valueOf(m.get("name")) : nodeId;
            String reason = m != null ? machineTargetReason(m) : "offline";
            var row = new LinkedHashMap<String, Object>();
            row.put("kind", "agent");
            row.put("nodeId", nodeId);
            row.put("remoteAgentId", String.valueOf(ar.get("agent_id")));
            row.put("label",
                    ar.get("name") != null ? String.valueOf(ar.get("name")) : String.valueOf(ar.get("agent_id")));
            row.put("machineName", machineName);
            row.put("available", reason == null);
            if (reason != null) {
                row.put("reason", reason);
            }
            out.add(row);
        }
        if (c != null && c.principalId() != null) {
            return out;
        }
        var ordered = new ArrayList<String>();
        for (var key : remote.walkOrder()) {
            if ("machine".equals(key.get("kind")) && key.get("nodeId") instanceof String nid && !ordered.contains(nid)) {
                ordered.add(nid);
            }
        }
        for (String nid : byId.keySet()) {
            if (!ordered.contains(nid)) {
                ordered.add(nid);
            }
        }
        for (String nid : ordered) {
            if (nid.equals(homeNode)) {
                continue;
            }
            var m = byId.get(nid);
            if (m == null) {
                continue;
            }
            String reason = machineTargetReason(m);
            var row = new LinkedHashMap<String, Object>();
            row.put("kind", "machine");
            row.put("nodeId", nid);
            row.put("label", String.valueOf(m.get("name")));
            row.put("available", reason == null);
            if (reason != null) {
                row.put("reason", reason);
            }
            out.add(row);
        }
        return out;
    }

    /**
     * Resolves {@code terminal.create.target} (#4645): returns null when the
     * target is the workspace home, else {@code { nodeId, agentId?, wireTarget }}.
     */
    Map<String, Object> resolveTerminalTarget(String ws, Map<String, Object> targetReq, Connection c) {
        String kind = String.valueOf(targetReq.get("kind"));
        if ("home".equals(kind)) {
            return null;
        }
        var h = get(ws);
        if ("machine".equals(kind)) {
            String nodeId = String.valueOf(targetReq.get("nodeId"));
            if (h != null && nodeId.equals(h.nodeId())) {
                return null;
            }
            if (c != null && c.principalId() != null) {
                throw RpcException.forbidden("terminal.create on another machine requires the machine owner");
            }
            String name = connectTargetNode(nodeId);
            var wire = new LinkedHashMap<String, Object>();
            wire.put("kind", "machine");
            wire.put("nodeId", nodeId);
            wire.put("label", name);
            wire.put("available", true);
            var out = new LinkedHashMap<String, Object>();
            out.put("nodeId", nodeId);
            out.put("wireTarget", wire);
            return out;
        }
        String remoteAgentId = String.valueOf(targetReq.get("remoteAgentId"));
        var rows = store.tx(db -> store.rows(db, "SELECT r.node_id, a.name, a.status, a.retired_at FROM " + RemoteLedger.AGENTS + " r JOIN agent_session a ON a.id = r.agent_id" + " WHERE r.agent_id = ? AND r.workspace_id = ?",
                remoteAgentId, ws));
        if (rows.isEmpty()) {
            throw targetUnknown("No remote agent " + remoteAgentId + " in this workspace.");
        }
        var rec = rows.getFirst();
        String agentName = rec.get("name") != null ? String.valueOf(rec.get("name")) : remoteAgentId;
        String status = String.valueOf(rec.get("status"));
        if (rec.get("retired_at") != null || "deleted".equals(status) || "completed".equals(status)) {
            throw targetUnavailable(agentName, "agent-stopped", "the agent's checkout is gone");
        }
        String nodeId = String.valueOf(rec.get("node_id"));
        String machineName = connectTargetNode(nodeId);
        var wire = new LinkedHashMap<String, Object>();
        wire.put("kind", "agent");
        wire.put("nodeId", nodeId);
        wire.put("remoteAgentId", remoteAgentId);
        wire.put("label", agentName);
        wire.put("machineName", machineName);
        wire.put("available", true);
        var out = new LinkedHashMap<String, Object>();
        out.put("nodeId", nodeId);
        out.put("agentId", remoteAgentId);
        out.put("wireTarget", wire);
        return out;
    }

    /** {@code ptyOutput} / {@code ptyExited} from a home machine. */
    void onPty(String nodeId, Map<String, Object> frame) {
        var t = terminals.get(String.valueOf(frame.get("terminalId")));
        if (t == null || !t.nodeId.equals(nodeId)) {
            return;
        }
        if ("ptyOutput".equals(frame.get("type"))) {
            long seq = frame.get("seq") instanceof Long s ? s : -1;
            synchronized (t) {
                if (seq != t.next) {
                    // A seq it already has is dropped; a gap waits for the machine's resend.
                    return;
                }
                t.next++;
                byte[] data;
                try {
                    data = Base64.getDecoder().decode(String.valueOf(frame.get("data")));
                } catch (IllegalArgumentException e) {
                    data = new byte[0];
                }
                t.pty.remoteOutput(t.ptyId, data);
            }
            remote.homeSend(nodeId, new LinkedHashMap<>(Map.of("type", "ptyAck", "terminalId", frame.get("terminalId"), "seq",
                    seq)));
        } else {
            terminals.remove(String.valueOf(frame.get("terminalId")));
            if (frame.get("error") instanceof String error && !(frame.get("exitCode") instanceof Long)) {
                t.pty.remoteOutput(t.ptyId, ("\r\n" + error + "\r\n").getBytes(StandardCharsets.UTF_8));
            }
            t.pty.remoteExit(t.ptyId, frame.get("exitCode") instanceof Long c ? (int) (long) c : null);
        }
    }

    // ---- moving the home ---------------------------------------------------------------------------

    private static RpcException moveError(String code, String message) {
        return new RpcException(RpcException.INVALID_PARAMS, message, new LinkedHashMap<>(Map.of("code", code)));
    }

    static RpcException targetUnavailable(String detail) {
        return moveError("home-target-unavailable", "That can't be the workspace's home now: " + detail + ".");
    }

    private static String targetText(Map<?, ?> to, String name) {
        if (to.get(name) instanceof String v && !v.isBlank() && v.length() <= 256) {
            return v;
        }
        throw RpcException.invalidParams(to.get(name) == null ? "to." + name + " is required" : "to." + name + " must be a non-blank string of at most 256 bytes");
    }

    /**
     * {@code workspace.setHome}: check the target, record the move (the home is
     * {@code moving} from then on) and run its steps in the background. The
     * result is the moving home.
     */
    Map<String, Object> setHome(String ws, Map<String, Object> p) {
        if (!(p.get("to") instanceof Map<?, ?> to)) {
            throw RpcException.invalidParams("to is required");
        }
        String kind = to.containsKey("agentId") ? "agent" : String.valueOf(to.get("kind"));
        String value = switch (kind) {
            case "agent" -> targetText(to, "agentId");
            case "machine" -> targetText(to, "nodeId");
            case "cloud" -> targetText(to, "cloudMachineId");
            default -> throw RpcException.invalidParams("to must be { agentId }, { kind: \"machine\", nodeId } or { kind: \"cloud\", cloudMachineId }");
        };
        var h = get(ws);
        if (h == null) {
            throw RpcException.invalidParams("the workspace has no home");
        }
        if ("moving".equals(h.state()) || !store.tx(db -> store.rows(db, "SELECT 1 FROM home_move WHERE workspace_id = ?", ws)).isEmpty()) {
            throw moveError("home-moving", "The workspace's home is already moving. Wait for that move to end.");
        }
        var target = resolveTarget(ws, kind, value);
        String now = Ids.now();
        boolean begun = store.tx(db -> {
            if (!store.rows(db, "SELECT 1 FROM home_move WHERE workspace_id = ?", ws).isEmpty()) {
                return false;
            }
            store.exec(
                    db,
                    // intentd's columns carry the target (home_id, name, node_id, cloud_machine_id).
                    "INSERT INTO home_move (workspace_id, from_home_id, from_state, from_since, pushed, started_at, home_id, name, node_id, cloud_machine_id) " + "VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?)",
                    ws,
                    h.homeId(),
                    h.state(),
                    h.since(),
                    now,
                    target.get("homeId"),
                    target.get("name") == null ? "" : target.get("name"),
                    target.get("nodeId"),
                    target.get("cloudMachineId"));
            store.exec(db, "UPDATE workspace_home SET state = 'moving', since = ? WHERE workspace_id = ? AND home_id = ?",
                    now, ws, h.homeId());
            return true;
        });
        if (!begun) {
            throw moveError("home-moving", "The workspace's home is already moving. Wait for that move to end.");
        }
        LOG.info("the workspace's home is moving");
        endTerminals(ws);
        changed(ws);
        Thread.ofVirtual()
                .name("home-move-" + ws)
                .start(() -> runMove(ws));
        return Map.of("home", wire(ws));
    }

    /** The new home a target names, with a fresh homeId. */
    private Map<String, Object> resolveTarget(String ws, String kind, String value) {
        var target = new LinkedHashMap<String, Object>();
        target.put("homeId", UUID.randomUUID().toString());
        String nodeId = value;
        if (kind.equals("cloud")) {
            if (store.tx(db -> store.rows(db, "SELECT config_json AS json FROM cloud_machine_provider WHERE id = ?", value))
                     .stream()
                     .noneMatch(r ->
                             Json.parse((String) r.get("json")) instanceof Map<?, ?> m && !m.containsKey("retiredFrom"))) {
                throw targetUnavailable("there is no cloud machine entry " + value);
            }
            target.put("cloudMachineId", value);
            target.put("name", remote.cloudEntryName(value));
            return target;
        }
        if (kind.equals("agent")) {
            var rows = store.tx(db -> store.rows(db, "SELECT node_id FROM " + RemoteLedger.AGENTS + " AS remote_agent WHERE agent_id = ? AND workspace_id = ?",
                    value, ws));
            if (rows.isEmpty() || !(rows.getFirst().get("node_id") instanceof String n) || n.isEmpty()) {
                throw targetUnavailable("that agent is not on a machine of this workspace");
            }
            nodeId = n;
        }
        String node = nodeId;
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND state != 'revoked'", node));
        if (rows.isEmpty() || !allowsHomes(rows.getFirst())) {
            throw targetUnavailable("the machine is unknown, removed, offline or does not allow homes");
        }
        int protocol = remote.connectedProtocol(node);
        if (protocol < 0) {
            throw targetUnavailable("the machine is unknown, removed, offline or does not allow homes");
        }
        if (protocol < HOMES_PROTOCOL) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "machine-update-required");
            data.put("machineName", rows.getFirst().get("name"));
            data.put("update", "machine");
            throw new RpcException(RpcException.INVALID_PARAMS, "machine-update-required: update Intent on " + rows.getFirst().get("name") + " to keep a workspace's files there", data);
        }
        target.put("nodeId", node);
        target.put("name", rows.getFirst().get("name"));
        if (rows.getFirst().get("cloud_json") instanceof String cj && Json.parse(cj) instanceof Map<?, ?> c) {
            target.put("cloudMachineId", c.get("cloudMachineId"));
        }
        return target;
    }

    /** The old home's open terminals end now. */
    private void endTerminals(String ws) {
        for (var e : terminals.entrySet()) {
            if (e.getValue().ws.equals(ws)) {
                terminals.remove(e.getKey());
                e.getValue().pty.remoteExit(e.getValue().ptyId, null);
            }
        }
    }

    /** At start: go on with every move a restart interrupted. */
    void resumeMoves() {
        for (var r : store.tx(db -> store.rows(db, "SELECT workspace_id FROM home_move"))) {
            String ws = (String) r.get("workspace_id");
            Thread.ofVirtual()
                    .name("home-move-" + ws)
                    .start(() -> runMove(ws));
        }
    }

    private final Map<String, Object> moveLocks = new ConcurrentHashMap<>();

    /** The move's target homeId, while the workspace's home moves. */
    String moveTarget(String ws) {
        var rows = store.tx(db -> store.rows(db, "SELECT json_patch('{}', json_object('homeId', home_id, 'nodeId', node_id, 'name', name, 'cloudMachineId', cloud_machine_id)) AS target_json FROM home_move WHERE workspace_id = ?",
                ws));
        return !rows.isEmpty() && Json.parse((String) rows.getFirst().get("target_json")) instanceof Map<?, ?> t
                ? (String) t.get("homeId")
                : null;
    }

    /**
     * Whether {@code homeId} on {@code nodeId} is the target of the workspace's
     * move.
     */
    boolean isMoveTarget(String ws, String homeId, String nodeId) {
        var rows = store.tx(db -> store.rows(db, "SELECT json_patch('{}', json_object('homeId', home_id, 'nodeId', node_id, 'name', name, 'cloudMachineId', cloud_machine_id)) AS target_json FROM home_move WHERE workspace_id = ?",
                ws));
        return !rows.isEmpty()
                && Json.parse((String) rows.getFirst().get("target_json")) instanceof Map<?, ?> t
                && homeId.equals(t.get("homeId"))
                && nodeId.equals(t.get("nodeId"));
    }

    @SuppressWarnings("unchecked")
    void runMove(String ws) {
        synchronized (moveLocks.computeIfAbsent(ws, k -> new Object())) {
            var rows = store.tx(db -> store.rows(db, "SELECT *, json_patch('{}', json_object('homeId', home_id, 'nodeId', node_id, 'name', name, " + "'cloudMachineId', cloud_machine_id)) AS target_json FROM home_move WHERE workspace_id = ?",
                    ws));
            if (rows.isEmpty()) {
                return;
            }
            var mv = rows.getFirst();
            var target = (Map<String, Object>) Json.parse((String) mv.get("target_json"));
            try {
                moveSteps(ws, mv, target);
            } catch (RuntimeException e) {
                LOG.warning("the home move failed; the old home stays: " + e.getMessage());
                rollback(ws, mv, target);
            }
        }
    }

    private void moveSteps(String ws, Map<String, Object> mv, Map<String, Object> target) {
        String newHomeId = (String) target.get("homeId");
        if (!Long.valueOf(1).equals(mv.get("pushed"))) {
            // 1. The old home's last backup, when it was attached.
            if ("attached".equals(mv.get("from_state"))) {
                var old = get(ws);
                if (old == null || !old.homeId().equals(mv.get("from_home_id"))) {
                    throw new IllegalStateException("the workspace's home changed");
                }
                var attached = new Home(
                        old.workspaceId(),
                        old.homeId(),
                        old.nodeId(),
                        old.name(),
                        "attached",
                        old.since(),
                        old.lastBackupAt(),
                        old.backupWarning(),
                        old.cloudMachineId());
                if (!push(attached)) {
                    throw new IllegalStateException("the old home could not back up its work");
                }
            }
            store.tx(db -> store.exec(db, "UPDATE home_move SET pushed = 1 WHERE workspace_id = ?", ws));
            if (target.get("cloudMachineId") != null) {
                // Clients now see the new cloud home starting.
                changed(ws);
            }
        }
        // 2. Open the new home (a move to a cloud entry first starts a home-only sandbox).
        String nodeId = (String) target.get("nodeId");
        if (nodeId == null) {
            var c = remote.cloudStarts;
            if (c == null) {
                throw new IllegalStateException("cloud machines are not available");
            }
            nodeId = c.startMoveHome(ws, (String) target.get("cloudMachineId"));
            target.put("nodeId", nodeId);
            String placed = nodeId;
            store.tx(db -> store.exec(db, "UPDATE home_move SET node_id = ? WHERE workspace_id = ?", placed, ws));
        }
        setups.put(newHomeId, new LinkedHashMap<>(Map.of("state", "pending")));
        String error = openOn(ws, newHomeId, nodeId);
        if (error != null) {
            throw new IllegalStateException("the new home did not open: " + error);
        }
        var setup = setups.get(newHomeId);
        if (setup != null && "failed".equals(setup.get("state"))) {
            throw new IllegalStateException("the new home's setup failed");
        }
        // 3. The switch: the new home, and a final stop for the old one, in one transaction.
        String node = nodeId;
        String now = Ids.now();
        var old = get(ws);
        Object[] moveSetup = new Object[2];
        boolean switched = store.tx(
                db -> {
                    var moveRow = store.rows(db, "SELECT setup_lease_id, setup_seq FROM home_move WHERE workspace_id = ?", ws);
                    if (moveRow.isEmpty()) {
                        return false;
                    }
                    moveSetup[0] = moveRow.getFirst().get("setup_lease_id");
                    moveSetup[1] = moveRow.getFirst().get("setup_seq");
                    var oldRow = store.rows(db, "SELECT * FROM workspace_home WHERE workspace_id = ?", ws);
                    if (!oldRow.isEmpty() && oldRow.getFirst().get("node_id") instanceof String oldNode) {
                        store.exec(
                                db,
                                "INSERT INTO home_stop (stop_id, workspace_id, home_id, node_id, reason, recorded_at, orphaned_at) VALUES (?, ?, ?, ?, 'moved', ?, ?) " + "ON CONFLICT DO NOTHING",
                                UUID.randomUUID().toString(),
                                ws,
                                oldRow.getFirst().get("home_id"),
                                oldNode,
                                now,
                                orphanedAtOf(Instant.now()));
                    }
                    store.exec(db, "UPDATE workspace_home SET home_id = ?, node_id = ?, cloud_machine_id = ?, name = ?, state = 'attached', since = ?, backup_failing_since = NULL, " + "auto_start_lease_id = NULL, auto_start_seq = NULL WHERE workspace_id = ?",
                            newHomeId, node, target.get("cloudMachineId"), target.get("name"), now, ws);
                    store.exec(db, "DELETE FROM home_move WHERE workspace_id = ?", ws);
                    return true;
                });
        if (!switched) {
            return;
        }
        LOG.info("the workspace's home moved");
        if (old != null) {
            setups.remove(old.homeId());
            outputs.remove(old.homeId());
            // 4. Agents that shared the old home stay put; each gets a checkout of its own at its next start.
            remote.leaveMovedHome(ws, old.homeId());
        }
        changed(ws);
        var done = setups.get(newHomeId);
        var auto = autoStart;
        if (auto != null
                && done != null
                && List.of("completed", "skipped").contains(done.get("state"))
                && claimAutoStart(ws, newHomeId, (String) moveSetup[0],
                        (Long) moveSetup[1])
                && autoStarted.add(newHomeId)) {
            Thread.ofVirtual().start(() -> auto.accept(ws));
        }
        if (old != null && old.nodeId() != null) {
            Thread.ofVirtual().start(() -> sendStops(old.nodeId()));
        }
    }

    /**
     * The move failed before its switch: the old home gets its old state back,
     * and the new home (which its machine may have opened) gets a stop whose
     * last push is discarded.
     */
    private void rollback(String ws, Map<String, Object> mv, Map<String, Object> target) {
        String now = Ids.now();
        String targetNode = (String) target.get("nodeId");
        boolean rolled = store.tx(db -> {
            if (store.exec(db, "DELETE FROM home_move WHERE workspace_id = ?", ws) == 0) {
                return false;
            }
            store.exec(db, "UPDATE workspace_home SET state = ?, since = ? WHERE workspace_id = ? AND home_id = ?",
                    mv.get("from_state"), mv.get("from_since"), ws, mv.get("from_home_id"));
            if (targetNode != null) {
                store.exec(
                        db,
                        // intentd stop_move_target: the move's target gets a retired stop whose last push is discarded.
                        "INSERT INTO home_stop (stop_id, workspace_id, home_id, node_id, reason, recorded_at, discard_push) VALUES (?, ?, ?, ?, 'retired', ?, 1) " + "ON CONFLICT DO NOTHING",
                        UUID.randomUUID().toString(),
                        ws,
                        target.get("homeId"),
                        targetNode,
                        now);
            }
            return true;
        });
        if (!rolled) {
            return;
        }
        setups.remove(String.valueOf(target.get("homeId")));
        outputs.remove(String.valueOf(target.get("homeId")));
        changed(ws);
        if (targetNode != null) {
            Thread.ofVirtual().start(() -> sendStops(targetNode));
        }
    }

    /**
     * While the home moves, calls fail home-unavailable with {@code moving:
     * true}.
     */
    void refuseMoving(Home h) {
        if (h != null && "moving".equals(h.state())) {
            var err = homeUnavailable("the workspace's home is moving");
            if (err.data() instanceof Map<?, ?> d) {
                @SuppressWarnings("unchecked")
                var data = (Map<String, Object>) d;
                data.put("moving", true);
            }
            throw err;
        }
    }

    // ---- file and git events of a home -----------------------------------------------------------------

    private static final Set<String> HOME_EVENT_TYPES = Set.of("file:changed", "file:created", "file:deleted", "git:commit", "git:pull", "changes:git-status");

    /**
     * {@code homeEvents}: re-publish each event as the client event of its type
     * for the orchestrator's workspace ({@code file:*} transient, the others as
     * their local emitters do). A frame for a home that is not the workspace's
     * current home on that machine is dropped, as is any other type.
     */
    @SuppressWarnings("unchecked")
    void onEvents(String nodeId, Map<String, Object> frame) {
        if (!(frame.get("workspaceId") instanceof String ws) || !(frame.get("homeId") instanceof String homeId) || !(frame.get("events") instanceof List<?> list)) {
            return;
        }
        var h = get(ws);
        if (h == null || !homeId.equals(h.homeId()) || !nodeId.equals(h.nodeId())) {
            return;
        }
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> e)
                    || !(e.get("type") instanceof String type)
                    || !HOME_EVENT_TYPES.contains(type)
                    || !(e.get("data") instanceof Map<?, ?> d)) {
                continue;
            }
            var data = new LinkedHashMap<String, Object>((Map<String, Object>) d);
            if (!type.startsWith("file:")) {
                data.put("workspaceId", ws);
            }
            if (type.equals("changes:git-status") && data.get("status") instanceof Map<?, ?> status) {
                // The home holds no PR record: the workspace's is this backend's.
                var w = store.tx(db -> store.findWorkspace(db, ws)).orElse(null);
                var patched = new LinkedHashMap<String, Object>((Map<String, Object>) status);
                patched.put("existingPR", w == null ? null : AcceptChanges.existingPr(w));
                data.put("status", patched);
            }
            // file:* is broadcast only (the bus keeps no system-attributed file event).
            events.publish(type, ws, data);
        }
    }

    // ---- home runs of saved scripts ---------------------------------------------------------------------

    /** {@code start_auto_start} of a workspace (set with the script service). */
    volatile Consumer<String> autoStart;

    /** The live lease of a machine (its node_lease), or null. */
    String leaseOf(String nodeId) {
        var rows = store.tx(db -> store.rows(db, "SELECT id FROM node_lease WHERE node_id = ? AND terminal = 0", nodeId));
        return rows.isEmpty() ? null : (String) rows.getFirst().get("id");
    }

    /**
     * Claims the home's autoStart for the {@code setupFinished} record ({@code
     * lease}, {@code seq}): true once per home; a replay of the claimed record,
     * or any record after it, is false.
     */
    boolean claimAutoStart(String ws, String homeId, String lease,
                           Long seq) {
        if (lease == null || seq == null) {
            return true;
        }
        return store.tx(db -> store.exec(db, "UPDATE workspace_home SET auto_start_lease_id = ?, auto_start_seq = ? WHERE workspace_id = ? AND home_id = ? " + "AND auto_start_lease_id IS NULL",
                lease, seq, ws, homeId))
                == 1;
    }

    /** The homeIds whose autoStart ran. */
    private final Set<String> autoStarted = ConcurrentHashMap.newKeySet();

    /** One home run process: its remote PTY session on the orchestrator. */
    private record HomeRun(
            String ws,
            String homeId,
            String nodeId,
            String scriptId,
            String spawnId,
            PtyHost pty,
            long ptyId) {}

    /** Home runs in flight, by spawnId. */
    private final Map<String, HomeRun> homeRuns = new ConcurrentHashMap<>();

    /**
     * {@code home_scripts::open}: start one process of the workspace's home run
     * of a saved script as a remote PTY in {@code pty} (node-link.md "Home runs
     * and setup"); null when the workspace has no home on a machine, so the
     * caller runs it here. Its output, exit and stop go through the script
     * frames with workspaceId + homeId.
     */
    boolean isHomed(String ws) {
        return DaemonMode.orchestrator() && get(ws) != null;
    }

    Long openScript(String ws, ScriptDef def, Spec spec,
                    PtyHost pty) {
        if (!DaemonMode.orchestrator() || get(ws) == null) {
            return null;
        }
        var h = ready(ws);
        redialIfDetached(h);
        if (h == null
                || h.nodeId() == null
                || !"attached".equals(h.state())
                || remote.connectedProtocol(h.nodeId()) < HOMES_PROTOCOL) {
            throw homeUnavailable("the workspace's home"
                    + (h == null ? "" : " on " + h.name())
                    + " cannot be reached");
        }
        String spawnId = UUID.randomUUID().toString();
        String nodeId = h.nodeId();
        var frame = new LinkedHashMap<String, Object>();
        frame.put("type", "scriptStart");
        frame.put("workspaceId", ws);
        frame.put("homeId", h.homeId());
        frame.put("scriptId", def.id());
        frame.put("spawnId", spawnId);
        frame.put("command", def.command());
        frame.put("mode", def.mode() == null ? "command" : def.mode());
        if (def.cwd() != null && !def.cwd().isEmpty()) {
            frame.put("cwd", def.cwd());
        }
        if (def.env() != null && !def.env().isEmpty()) {
            var env = new ArrayList<Object>();
            def.env().forEach((k, v) -> env.add(Map.of("key", k, "value", v)));
            frame.put("env", env);
        }
        String homeId = h.homeId();
        long[] id = new long[1];
        id[0] = pty.spawnRemote(spec, ".", new RemoteIo() {
            @Override
            public void input(byte[] data) {
                // A script run has no stdin.
            }

            @Override
            public void resize(int rows, int cols) {
                // A script run has no terminal size.
            }

            @Override
            public void kill() {
                var stop = new LinkedHashMap<String, Object>();
                stop.put("type", "scriptStop");
                stop.put("workspaceId", ws);
                stop.put("homeId", homeId);
                stop.put("scriptId", def.id());
                stop.put("spawnId", spawnId);
                remote.homeSend(nodeId, stop);
            }
        });
        homeRuns.put(
                spawnId,
                new HomeRun(ws, homeId, nodeId, def.id(), spawnId,
                        pty, id[0]));
        if (!remote.homeSend(nodeId, frame)) {
            homeRuns.remove(spawnId);
            pty.remoteOutput(id[0], "remote-script-lost: the link to the home's machine is down\r\n".getBytes(StandardCharsets.UTF_8));
            pty.remoteExit(id[0], null);
        }
        return id[0];
    }

    /**
     * {@code scriptStarted} / {@code scriptOutput} / {@code scriptExited} of a
     * home run.
     */
    void onScript(String nodeId, Map<String, Object> f) {
        var r = f.get("spawnId") instanceof String spawnId ? homeRuns.get(spawnId) : null;
        if (r == null || !r.nodeId().equals(nodeId) || !r.homeId().equals(f.get("homeId"))) {
            return;
        }
        switch (String.valueOf(f.get("type"))) {
            case "scriptOutput" -> {
                if (f.get("data") instanceof String data) {
                    r.pty().remoteOutput(r.ptyId(), data.getBytes(StandardCharsets.UTF_8));
                }
            }
            case "scriptExited" -> {
                homeRuns.remove(r.spawnId());
                if (f.get("error") instanceof String error) {
                    r.pty().remoteOutput(r.ptyId(), (error + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
                r.pty().remoteExit(r.ptyId(),
                        f.get("exitCode") instanceof Long c && c >= 0
                                ? (int) (long) c
                                : null);
            }
            default -> {
                // scriptStarted: the run is already running on the orchestrator's side.
            }
        }
    }

    /** A lost link ends the machine's home runs (what a lost link does to a run). */
    void scriptsLinkLost(String nodeId) {
        for (var r : List.copyOf(homeRuns.values())) {
            if (r.nodeId().equals(nodeId) && homeRuns.remove(r.spawnId(), r)) {
                r.pty().remoteOutput(r.ptyId(), "remote-script-lost: the link to the home's machine closed\r\n".getBytes(StandardCharsets.UTF_8));
                r.pty().remoteExit(r.ptyId(), null);
            }
        }
    }

    // ---- home final stop ------------------------------------------------------------------------------

    /**
     * #4220: restore a workspace's home on unarchive if its retired
     * {@code home_stop} has not yet been acknowledged by the machine.
     */
    void onUnarchive(String ws) {
        if (get(ws) != null) {
            return;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT home_id, node_id, recorded_at FROM home_stop WHERE workspace_id = ? AND reason = 'retired' ORDER BY recorded_at DESC LIMIT 1", ws));
        if (rows.isEmpty()) {
            return;
        }
        var row = rows.getFirst();
        String homeId = (String) row.get("home_id");
        String nodeId = (String) row.get("node_id");
        String now = Ids.now();
        store.tx(db -> {
            store.exec(db, "DELETE FROM home_stop WHERE workspace_id = ? AND home_id = ? AND reason = 'retired'",
                    ws, homeId);
            store.exec(db, "INSERT OR IGNORE INTO workspace_home (workspace_id, home_id, node_id, state, created_at, updated_at) VALUES (?, ?, ?, 'ready', ?, ?)",
                    ws, homeId, nodeId, now, now);
            return null;
        });
    }

    /**
     * The workspace was archived, retired or deleted: its home gets a durable
     * {@code homeStop} (reason retired), sent now and after every bind until
     * the machine acks it; the workspace no longer has a home.
     */
    void stop(String ws, boolean deleted) {
        var h = get(ws);
        if (h == null || h.nodeId() == null) {
            return;
        }
        String stopId = UUID.randomUUID().toString();
        store.tx(db -> {
            store.exec(db, "INSERT INTO home_stop (stop_id, workspace_id, home_id, node_id, reason, recorded_at) VALUES (?, ?, ?, ?, 'retired', ?) " + "ON CONFLICT DO NOTHING",
                    stopId, ws, h.homeId(), h.nodeId(), Ids.now());
            if (deleted) {
                // retire_workspace_home: a deleted workspace's pending moved stops end as retired (nothing is pushed).
                store.exec(db, "UPDATE home_stop SET reason = 'retired', orphaned_at = NULL WHERE workspace_id = ? AND reason = 'moved'", ws);
            }
            store.exec(db, "DELETE FROM workspace_home WHERE workspace_id = ?", ws);
            return null;
        });
        setups.remove(h.homeId());
        outputs.remove(h.homeId());
        for (var e : terminals.entrySet()) {
            if (e.getValue().ws.equals(ws)) {
                terminals.remove(e.getKey());
                e.getValue().pty.remoteExit(e.getValue().ptyId, null);
            }
        }
        if (!deleted) {
            // #4220: defer sending homeStop briefly on archive so a self-archiving agent can finish its turn cleanly.
            Thread.ofVirtual()
                    .name("home-stop-defer-" + ws)
                    .start(() -> {
                        try {
                            Thread.sleep(2_000);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        sendStops(h.nodeId());
                    });
        } else {
            Thread.ofVirtual().start(() -> sendStops(h.nodeId()));
        }
    }

    /**
     * Every pending home stop of the machine goes again (after each bind, and
     * when recorded).
     */
    void sendStops(String nodeId) {
        for (var r : store.tx(db -> store.rows(db, "SELECT * FROM home_stop WHERE node_id = ? ORDER BY recorded_at", nodeId))) {
            var frame = new LinkedHashMap<String, Object>();
            frame.put("type", "homeStop");
            frame.put("stopId", r.get("stop_id"));
            frame.put("workspaceId", r.get("workspace_id"));
            frame.put("homeId", r.get("home_id"));
            frame.put("reason", r.get("reason"));
            if (r.get("orphaned_at") != null) {
                frame.put("orphanedAt", r.get("orphaned_at"));
            }
            remote.homeSend(nodeId, frame);
        }
    }

    /**
     * A moved home's pending stop on {@code nodeId}: the {@code
     * home/orphaned/<at>/} directory its last push may create (the record is
     * the only authority for it), else null.
     */
    String orphanedAt(String ws, String homeId, String nodeId) {
        var h = get(ws);
        if (h != null && homeId.equals(h.homeId()) && nodeId.equals(h.nodeId())) {
            return null;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT orphaned_at FROM home_stop WHERE workspace_id = ? AND home_id = ? AND node_id = ? AND reason = 'moved' AND orphaned_at IS NOT NULL",
                ws, homeId, nodeId));
        return rows.isEmpty() ? null : (String) rows.getFirst().get("orphaned_at");
    }

    /**
     * {@code orphaned_at_of}: the second of {@code now} in ISO 8601 basic form,
     * a valid ref component.
     */
    static String orphanedAtOf(Instant now) {
        return DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
                .withZone(ZoneOffset.UTC)
                .format(now);
    }

    /**
     * {@code homeStopAck}: a removed ack ends its stop; a moved home's ack
     * names the orphaned refs its last push left, and the workspace gets a
     * notice naming them (nothing is merged). A failed one keeps the stop.
     */
    void stopAcked(String nodeId, Map<String, Object> ack) {
        if ("failed".equals(ack.get("outcome"))) {
            LOG.warning("remote machine: a home stop failed on the machine; it is sent again");
            return;
        }
        String stopId = String.valueOf(ack.get("stopId"));
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM home_stop WHERE stop_id = ? AND node_id = ?", stopId, nodeId));
        store.tx(db -> store.exec(db, "DELETE FROM home_stop WHERE stop_id = ? AND node_id = ?", stopId, nodeId));
        if (rows.isEmpty() || !"moved".equals(rows.getFirst().get("reason")) || !(rows.getFirst().get("orphaned_at") instanceof String at)) {
            return;
        }
        String ws = (String) rows.getFirst().get("workspace_id");
        Path repo = workspaces.repositoryPath(ws);
        if (repo == null) {
            return;
        }
        var refs = new ArrayList<String>();
        for (String name : List.of("head", "wip")) {
            String ref = "refs/intent/ws/" + ws + "/home/orphaned/" + at + "/" + name;
            if (RemoteAgents.git(repo, "rev-parse", "--verify", "-q", ref) != null) {
                refs.add(ref);
            }
        }
        if (refs.isEmpty()) {
            return;
        }
        var machine = store.tx(db -> store.rows(db, "SELECT name FROM exposed_machine WHERE id = ?", nodeId));
        String from = machine.isEmpty() ? "the old home" : "the old home on " + machine.getFirst().get("name");
        var content = new StringBuilder("The workspace's home moved. Work left on " + from + " after its last backup was saved to:\n\n");
        for (String ref : refs) {
            content.append("- `")
                   .append(ref)
                   .append("`\n");
        }
        content.append("\nNothing was merged. To bring it back, fetch the ref and merge or cherry-pick it in the home checkout.\n");
        postNotice(ws, UUID.randomUUID().toString(),
                "Work left on the old home", content.toString());
    }

    /**
     * {@code post_home_notice}: a workspace note from Intent about its home
     * (tag "home").
     */
    void postNotice(String ws, String id, String title,
                    String content) {
        String now = Ids.now();
        var row = new NoteRow(
                id,
                ws,
                title,
                content,
                "markdown",
                List.of("home"),
                false,
                false,
                false,
                null,
                "workspace",
                null,
                0,
                now,
                now);
        try {
            store.tx(db -> {
                store.insertNote(db, row);
                store.appendNoteVersion(db, row, now, new VersionAuthor("system", "Intent", "system"));
                return null;
            });
        } catch (RuntimeException e) {
            LOG.warning("could not post the home's notice: " + e.getMessage());
            return;
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("noteId", id);
        data.put("title", title);
        data.put("action", "create");
        events.publish("note:created", ws, data);
    }

    /**
     * Whether a pending home stop authorizes the home's last push (not for a
     * deleted workspace).
     */
    boolean stopPending(String ws, String homeId, String nodeId) {
        return !store.tx(db -> store.rows(db, "SELECT 1 FROM home_stop WHERE workspace_id = ? AND home_id = ? AND node_id = ? " + "AND EXISTS (SELECT 1 FROM workspace WHERE id = home_stop.workspace_id)",
                ws, homeId, nodeId))
                     .isEmpty();
    }

    /** Forgets the workspace's home (archive or delete): its in-memory setup goes. */
    void forget(String ws) {
        var h = get(ws);
        if (h != null) {
            setups.remove(h.homeId());
            outputs.remove(h.homeId());
        }
    }

    /**
     * {@code home_checkout_for}: the homeId an agent placed on {@code nodeId}
     * shares, or null: the workspace's home must be on that machine (not
     * moving), the placement names no checkout, and the machine's link speaks
     * nodeProtocol 19.
     */
    String shareFor(String ws, String nodeId, Object placement) {
        if (!DaemonMode.orchestrator() || placement instanceof Map<?, ?> p && p.get("checkout") != null) {
            return null;
        }
        var h = get(ws);
        if (h == null || !nodeId.equals(h.nodeId()) || "moving".equals(h.state())) {
            return null;
        }
        var rows = store.tx(db -> store.rows(db, "SELECT node_protocol FROM exposed_machine WHERE id = ?", nodeId));
        long protocol = rows.isEmpty() || !(rows.getFirst().get("node_protocol") instanceof Long v)
                ? 0
                : v;
        return protocol >= HOMES_PROTOCOL ? h.homeId() : null;
    }
}
