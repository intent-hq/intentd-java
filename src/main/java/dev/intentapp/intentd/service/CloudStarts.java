package dev.intentapp.intentd.service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.logging.Logger;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.E2bClient.Listed;
import dev.intentapp.intentd.service.E2bClient.Lost;
import dev.intentapp.intentd.service.E2bClient.Sandbox;
import dev.intentapp.intentd.service.RemoteMachines.AddParams;
import dev.intentapp.intentd.service.VercelClient.SessionCap;
import dev.intentapp.intentd.store.NodeLedger;
import dev.intentapp.intentd.store.Store;

/**
 * intent-svc-remote's cloud {@code start.rs} and {@code bootstrap.rs} for E2B:
 * admission of {@code placement.target: "e2b"}, then the background start of
 * the agent's own sandbox (create it, start intentd in it and mint this
 * backend's credential through envd, add its hidden machine row) and the link
 * of the agent to that row. A failed start deletes the sandbox and leaves the
 * agent unlinked with a {@code placementError}; its next message starts a new
 * sandbox.
 */
final class CloudStarts {
    private static final Logger LOG = Logger.getLogger(CloudStarts.class.getName());

    static final Duration START_WAIT = Duration.ofMinutes(10);
    static final int SANDBOX_TIMEOUT_SECS = 30 * 60;
    static final int DAEMON_WAIT_SECS = 120;
    static final int MAX_NAME_BYTES = 128;
    static final int MAX_TAIL_CHARS = 600;

    /**
     * intentd's {@code START_SCRIPT}, unchanged: settings, then {@code intentd
     * serve} unless it answers.
     */
    static final String START_SCRIPT =
            """
            set -eu
            export INTENTD_DATA_DIR="${INTENTD_DATA_DIR:-$HOME/.intent}"
            dir="$INTENTD_DATA_DIR"
            mkdir -p "$dir"
            if [ ! -f "$dir/config.toml" ]; then
              printf '[server.wsApi]\\nenabled = true\\n\\n[server.tunnel]\\nenabled = true\\n' > "$dir/config.toml"
            fi
            if ! intentd call system.status >/dev/null 2>&1; then
              awk -v url="${INTENT_RELAY_URL:-}" '
                function put() { if (url != "") print "derpUrl = \\"" url "\\""; done = 1 }
                /^[[:space:]]*\\[/ { if (insec && !done) put(); insec = ($0 ~ /^[[:space:]]*\\[server\\.tunnel\\][[:space:]]*$/) }
                insec && /^[[:space:]]*derpUrl[[:space:]]*=/ { next }
                { print }
                END { if (!done) { if (!insec && url != "") print "\\n[server.tunnel]"; put() } }
              ' "$dir/config.toml" > "$dir/config.toml.new"
              mv "$dir/config.toml.new" "$dir/config.toml"
              if command -v setsid >/dev/null 2>&1; then
                setsid nohup intentd serve >"$dir/serve.log" 2>&1 </dev/null &
              else
                nohup intentd serve >"$dir/serve.log" 2>&1 </dev/null &
              fi
              echo started
              i=0
              until intentd call system.status >/dev/null 2>&1; do
                i=$((i + 1))
                [ "$i" -ge 50 ] && break
                sleep 1
              done
            fi
            """;

    /**
     * intentd's {@code MINT_SCRIPT}, unchanged: wait for the daemon (and its
     * tunnel), then mint.
     */
    /**
     * intentd's {@code RELAY_SCRIPT}, unchanged: with {@code
     * INTENT_RELAY_APPLY} move the tunnel to the relay ({@code
     * INTENT_RELAY_PARAMS}); wait for a starting daemon; start the tunnel when
     * it has no address (exit 4 when the relay check fails); print the status.
     */
    static final String RELAY_SCRIPT =
            """
            set -u
            export INTENTD_DATA_DIR="${INTENTD_DATA_DIR:-$HOME/.intent}"
            errf=$(mktemp)
            trap 'rm -f "$errf"' EXIT
            update() {
              i=0
              until intentd call settings.update --params "$1" >/dev/null 2>"$errf"; do
                # A daemon that answers its status may still be starting its services.
                i=$((i + 1))
                if [ "$i" -ge 30 ] || ! grep -qi 'not ready' "$errf"; then
                  { grep -o '"data": *"[^"]*"' "$errf" || grep -o '"message": *"[^"]*"' "$errf"; } | head -n 1 | sed 's/^"[a-z]*": *"//; s/"$//' >&2
                  return 1
                fi
                sleep 1
              done
              return 0
            }
            if [ -n "${INTENT_RELAY_APPLY:-}" ]; then
              update '{"changes":[{"path":"server.tunnel.enabled","value":false}]}' || exit 3
              update "$INTENT_RELAY_PARAMS" || exit 3
            fi
            status=$(intentd call system.status 2>/dev/null) || status=""
            # A daemon that is not ready yet is still starting its tunnel: wait for that
            # start rather than restart a tunnel that is about to come up.
            i=0
            while printf '%s' "$status" | grep -q '"ready": *false'; do
              i=$((i + 1))
              [ "$i" -ge 120 ] && break
              sleep 1
              status=$(intentd call system.status 2>/dev/null) || status=""
            done
            if ! printf '%s' "$status" | grep -q '"tcAddress"'; then
              # An unchanged setting runs no hook: turn the tunnel off, then on.
              update '{"changes":[{"path":"server.tunnel.enabled","value":false}]}' || exit 3
              if ! update '{"changes":[{"path":"server.tunnel.enabled","value":true}]}'; then
                grep -qF "$INTENT_RELAY_MARKER" "$errf" && exit 4
                exit 3
              fi
              status=$(intentd call system.status 2>/dev/null) || status=""
              if ! printf '%s' "$status" | grep -q '"tcAddress"'; then
                echo "the tunnel started but reports no address." >&2
                exit 3
              fi
            fi
            printf '%s\n' "$status"
            """;

    /**
     * What a failed relay check in the sandbox's intentd says (its tunnel
     * module's {@code RELAY_UNREACHABLE}).
     */
    static final String RELAY_MARKER = "the self-hosted relay is unreachable";

    /**
     * {@code wanted_relay}: the backend's own {@code server.tunnel.derpUrl},
     * null when empty.
     */
    static String wantedRelay() {
        var settings = GitCredential.settings;
        Object v = settings == null ? null : settings.effective("server.tunnel.derpUrl");
        return v instanceof String url && !url.strip().isEmpty()
                ? url.strip()
                : null;
    }

    /** {@code relay_unreachable}. */
    static RpcException relayUnreachable(String url, boolean start, String detail) {
        String outcome = start ? "The sandbox was deleted; no machine was added." : "The sandbox stays paused until the relay answers or the setting changes.";
        var e = CloudMachines.unavailable("relay-unreachable", true, null, "The sandbox could not use the self-hosted relay "
                + url
                + " set in Settings (server.tunnel.derpUrl)"
                + (detail.isEmpty() ? "" : " (" + detail + ")")
                + ". It never falls back to the default relay. "
                + outcome,
                null);
        if (e.data() instanceof Map<?, ?> d) {
            @SuppressWarnings("unchecked")
            var m = (Map<String, Object>) d;
            m.put("relayUrl", url);
        }
        return e;
    }

    /** {@code check_relay_url}: an http(s) URL the sandbox scripts can carry. */
    static void checkRelayUrl(String url, boolean start) {
        boolean usable = (url.startsWith("https://") || url.startsWith("http://")) && url.chars().noneMatch(c ->
                c == '"'
                        || c == '\\'
                        || Character.isWhitespace(c)
                        || Character.isISOControl(c));
        if (!usable) {
            throw relayUnreachable(url, start, "it is not an http or https URL");
        }
    }

    /**
     * {@code ensure_relay}: make the sandbox's tunnel use {@code relay}; the
     * tunnel address, or null.
     */
    private String ensureRelay(CloudApi client, Sandbox sandbox, String relay,
            boolean apply, boolean start) {
        if (relay != null) {
            checkRelayUrl(relay, start);
        }
        var envs = new LinkedHashMap<String, String>();
        envs.put(
                "INTENT_RELAY_PARAMS",
                Json.write(Map.of("changes", List.of(Map.of("path", "server.tunnel.derpUrl", "value",
                        relay == null ? "" : relay)))));
        envs.put("INTENT_RELAY_MARKER", RELAY_MARKER);
        if (apply) {
            envs.put("INTENT_RELAY_APPLY", "1");
        }
        var ran = client.run(sandbox, "/bin/sh", List.of("-c", RELAY_SCRIPT), envs,
                Duration.ofSeconds(240));
        if (!ran.success()) {
            String why = tail(ran.stderr());
            if (relay != null && ran.exitCode() == 4) {
                throw relayUnreachable(relay, start, why);
            }
            String message = "the sandbox's tunnel did not start (exit " + ran.exitCode() + "): " + why;
            throw start ? failed(message) : CloudMachines.unavailable("bootstrap-failed", true, null, message, null);
        }
        try {
            return Json.parse(new String(ran.stdout(), StandardCharsets.UTF_8).strip()) instanceof Map<?, ?> st && st.get("tcAddress") instanceof String a && !a.isEmpty()
                    ? a
                    : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Machines whose session reached the provider's cap (a refused renewal):
     * paused at the next idle tick.
     */
    private final Set<String> sessionCapped = ConcurrentHashMap.newKeySet();

    /** Machines whose last relay step failed: the next resume tries it again. */
    private final Set<String> relayUnsettled = ConcurrentHashMap.newKeySet();

    static final String MINT_SCRIPT =
            """
            set -u
            export INTENTD_DATA_DIR="${INTENTD_DATA_DIR:-$HOME/.intent}"
            i=0
            status=""
            mint_error=""
            errf=$(mktemp)
            while :; do
              if status=$(intentd call system.status 2>/dev/null); then
                if [ -n "${INTENT_DIRECT_ROUTE:-}" ] || printf '%s' "$status" | grep -q '"tcAddress"'; then
                  if out=$(intentd call executor.mint --params "$INTENT_MINT_PARAMS" 2>"$errf"); then
                    printf '%s\\n' "$out"
                    exit 0
                  fi
                  mint_error=$(grep -o '"message": *"[^"]*"' "$errf" | head -n 1)
                fi
              else
                status=""
              fi
              i=$((i + 1))
              if [ "$i" -ge "$INTENT_WAIT_SECS" ]; then
                if [ -z "$status" ]; then
                  echo "intentd did not answer on its local socket within ${INTENT_WAIT_SECS}s." >&2
                elif printf '%s' "$status" | grep -q '"port": *null'; then
                  echo "intentd started with no external listener (its settings did not turn it on), so it has no tunnel." >&2
                elif ! printf '%s' "$status" | grep -q '"tcAddress"'; then
                  echo "intentd has no tunnel address within ${INTENT_WAIT_SECS}s." >&2
                else
                  echo "the credential mint failed: ${mint_error:-no reason given}." >&2
                fi
                if pgrep -x tailcat >/dev/null 2>&1; then echo "tailcat is running." >&2; else echo "tailcat is not running." >&2; fi
                if [ -f "$INTENTD_DATA_DIR/serve.log" ]; then
                  grep -E ' (WARN|ERROR) ' "$INTENTD_DATA_DIR/serve.log" | tail -n 4 >&2
                fi
                exit 3
              fi
              sleep 1
            done
            """;

    private final Store store;
    private final CloudMachines cloud;
    private final RemoteMachines machines;
    private final RemoteAgents agents;

    /** Starts in flight, by agent id. */
    private final Map<String, CompletableFuture<Void>> starts = new ConcurrentHashMap<>();

    CloudStarts(Store store, CloudMachines cloud, RemoteMachines machines,
                RemoteAgents agents) {
        this.store = store;
        this.cloud = cloud;
        this.machines = machines;
        this.agents = agents;
    }

    /** An admitted placement: the entry a new sandbox starts with. */
    record Admitted(String entryId, String entryName) {}

    static boolean isCloud(Object placement) {
        return placement instanceof Map<?, ?> m && ("e2b".equals(m.get("target")) || "cloud".equals(m.get("target")));
    }

    /**
     * {@code admit} for an explicit {@code target: "e2b"}: the closed fields,
     * the entry ({@code resolve}), then {@code admit_entry}: its key is not
     * known to be rejected, the launch sends a profile that sets a variable,
     * and the base provider is in the template.
     */
    Admitted admit(Object raw, String providerRef, ProviderService providers) {
        var m = (Map<?, ?>) raw;
        for (Object k : m.keySet()) {
            if (!List.of("target", "checkout", "cloudMachineId").contains(k)) {
                throw RpcException.invalidParams("invalid params: placement: unknown field `" + k + "`");
            }
        }
        if (m.get("checkout") != null && !"isolated".equals(m.get("checkout"))) {
            throw RpcException.invalidParams("invalid params: placement: checkout must be \"isolated\"");
        }
        Object requested = m.get("cloudMachineId");
        if (requested != null && !(requested instanceof String)) {
            throw RpcException.invalidParams("invalid params: placement: cloudMachineId must be a string");
        }
        var entry = resolve((String) requested, "cloud".equals(m.get("target")));
        String id = entry.getKey();
        var saved = entry.getValue();
        if ("key-rejected".equals(saved.get("state"))) {
            throw CloudMachines.keyRejectedBy((String) saved.getOrDefault("provider", CloudMachines.E2B), null, id);
        }
        ProfileEnv env = providers == null ? null : providers.remoteLaunchPlan(providerRef, true).env();
        if (env == null || env.entries()
                              .stream()
                              .noneMatch(e -> e.value() != null)) {
            throw cloudProfileRequired(providerRef);
        }
        String base = providerRef.contains("@") ? providerRef.substring(0, providerRef.indexOf('@')) : providerRef;
        if (!CloudMachines.agentProviders().contains(base)) {
            var data = new LinkedHashMap<String, Object>();
            data.put("code", "model-unavailable");
            data.put("provider", base);
            data.put("model", "");
            data.put("machines", List.of());
            data.put("retryable", false);
            throw new RpcException(RpcException.INVALID_PARAMS, "Provider \"" + base + "\" isn't available: no machine is exposed to this backend.", data);
        }
        return new Admitted(id, (String) saved.get("name"));
    }

    /** {@code cloud_profile_required}. */
    static RpcException cloudProfileRequired(String providerRef) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "cloud-profile-required");
        data.put("provider", CloudMachines.E2B);
        data.put("providerRef", providerRef);
        return new RpcException(RpcException.INVALID_PARAMS, "\"" + providerRef + "\" uses this backend's own sign-in, which a cloud machine can't use; pick a profile with an API key or token.",
                data);
    }

    /**
     * {@code config::resolve} for an E2B entry: the requested one; else the
     * only E2B entry; else the legacy {@code "e2b"}; else entry-required. Not
     * ported: the creating agent's chain.
     */
    Entry<String, Map<String, Object>> resolve(String requested) {
        return resolve(requested, false);
    }

    /**
     * {@code config::resolve}; {@code anyProvider} ({@code target: "cloud"})
     * picks among every provider's entries.
     */
    Entry<String, Map<String, Object>> resolve(String requested, boolean anyProvider) {
        var all = cloud.entries();
        if (all.isEmpty()) {
            throw CloudMachines.notConfigured(requested);
        }
        if (requested != null) {
            return all.stream()
                      .filter(e -> e.getKey().equals(requested))
                      .findFirst()
                      .orElseThrow(() -> CloudMachines.notConfigured(requested));
        }
        var e2b = all.stream()
                     .filter(e -> anyProvider || CloudMachines.E2B.equals(e.getValue().getOrDefault("provider", CloudMachines.E2B)))
                     .toList();
        if (e2b.isEmpty()) {
            throw CloudMachines.notConfigured(null);
        }
        if (e2b.size() == 1) {
            return e2b.getFirst();
        }
        for (var e : e2b) {
            if (!anyProvider && e.getKey().equals(CloudMachines.LEGACY_ENTRY)) {
                return e;
            }
        }
        var names = e2b.stream()
                       .map(e -> String.valueOf(e.getValue().get("name")))
                       .toList();
        var entries = new ArrayList<Object>();
        for (var e : e2b) {
            entries.add(Map.of("id", e.getKey(), "name",
                    String.valueOf(e.getValue().get("name"))));
        }
        var data = new LinkedHashMap<String, Object>();
        data.put("provider", CloudMachines.E2B);
        data.put("reason", "entry-required");
        data.put("retryable", false);
        data.put("entries", entries);
        return failWith(RemoteMachines.coded(false, "cloud-machine-unavailable", "Several "
                + (anyProvider ? "cloud machine" : "E2B")
                + " entries are set up; pick one of: "
                + String.join(", ", names)
                + ".",
                data));
    }

    private static <T> T failWith(RpcException e) {
        throw e;
    }

    // ---- the start ---------------------------------------------------------------------------------

    /**
     * {@code begin_start}: start the agent's sandbox in the background; one
     * start per agent.
     */
    CompletableFuture<Void> begin(String ws, String agentId) {
        var fresh = new CompletableFuture<Void>();
        var running = starts.putIfAbsent(agentId, fresh);
        if (running != null) {
            return running;
        }
        Thread.ofVirtual()
                .name("cloud-start-" + agentId)
                .start(() -> {
                    try {
                        start(ws, agentId);
                        fresh.complete(null);
                    } catch (RpcException e) {
                        recordFailure(ws, agentId, e);
                        fresh.completeExceptionally(e);
                    } catch (RuntimeException e) {
                        LOG.warning("cloud machine: the start failed: " + e);
                        var err = CloudMachines.unavailable("api-error", true, null, "the cloud machine did not start: " + e.getClass().getSimpleName(), null);
                        recordFailure(ws, agentId, err);
                        fresh.completeExceptionally(err);
                    } finally {
                        starts.remove(agentId, fresh);
                    }
                });
        return fresh;
    }

    /**
     * {@code wait_linked}: wait until the cloud agent runs on its sandbox,
     * starting one when it has none and no start is in flight.
     */
    void waitLinked(String ws, String agentId) {
        var f = starts.get(agentId);
        if (f == null) {
            if (agents.cloudLinked(agentId)) {
                return;
            }
            f = begin(ws, agentId);
        }
        try {
            f.get(START_WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw CloudMachines.unavailable("api-error", true, null, "the cloud machine did not start in time", null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw CloudMachines.unavailable("api-error", true, null, "the cloud machine did not start in time", null);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RpcException r) {
                throw r;
            }
            throw CloudMachines.unavailable("api-error", true, null, "the cloud machine did not start", null);
        }
    }

    private void start(String ws, String agentId) {
        agents.cloudStep(ws, agentId, "creating-sandbox");
        String entryId = agents.cloudEntry(agentId);
        if (entryId == null) {
            // agent_entry: its entry was removed; pick one again (as for an omitted cloudMachineId) and keep it.
            var picked = resolve(null);
            entryId = picked.getKey();
            agents.setCloudEntry(ws, agentId, entryId,
                    (String) picked.getValue().get("name"));
        }
        // The workspace's cloud home of this entry that runs nowhere yet: this sandbox becomes it.
        var homes = agents.homesOf();
        var home = homes == null ? null : homes.claimable(ws, entryId);
        if (home != null) {
            homes.markStarting(ws, home.homeId());
        }
        String entry = entryId;
        var made = new String[1];
        try {
            startSandbox(
                    ws,
                    agentId,
                    entryId,
                    step -> agents.cloudStep(ws, agentId, step),
                    name -> machineName(name, agents.agentName(agentId)),
                    machineId -> {
                        made[0] = machineId;
                        if (home != null) {
                            homes.take(ws, home.homeId(), machineId);
                        }
                        agents.cloudLink(ws, agentId, machineId,
                                (String) cloud.find(entry).get("name"));
                    });
        } catch (RuntimeException e) {
            if (home != null) {
                homes.startFailed(ws, home.homeId());
            }
            throw e;
        }
    }

    /**
     * {@code start_home}: a home-only sandbox (no agent) that becomes the
     * workspace's cloud home {@code homeId}; its start registers under {@code
     * home-<ws>}.
     */
    /**
     * {@code start_move_home}: the new home-only sandbox of a home move to
     * entry {@code entryId}; its machine id (the move opens the home there).
     */
    String startMoveHome(String ws, String entryId) {
        if (cloud.find(entryId) == null) {
            throw CloudMachines.notConfigured(entryId);
        }
        String[] made = new String[1];
        startSandbox(
                ws,
                "home-" + ws,
                entryId,
                step -> {},
                name -> machineName(name, "home"),
                machineId -> made[0] = machineId);
        return made[0];
    }

    boolean homeStartInFlight(String ws) {
        var f = starts.get("home-" + ws);
        return f != null && !f.isDone();
    }

    CompletableFuture<Void> startHome(String ws, String homeId, String entryId) {
        String startKey = "home-" + ws;
        var fresh = new CompletableFuture<Void>();
        var running = starts.putIfAbsent(startKey, fresh);
        if (running != null) {
            return running;
        }
        var homes = agents.homesOf();
        homes.markStarting(ws, homeId);
        Thread.ofVirtual()
                .name("cloud-home-" + ws)
                .start(() -> {
                    try {
                        if (cloud.find(entryId) == null) {
                            throw CloudMachines.notConfigured(entryId);
                        }
                        startSandbox(ws, startKey, entryId, step -> {},
                                name -> machineName(name, "home"), machineId -> {
                                    if (!homes.take(ws, homeId, machineId)) {
                                        throw CloudMachines.unavailable("api-error", true, null, "another start became the home first", entryId);
                                    }
                                });
                        fresh.complete(null);
                    } catch (RuntimeException e) {
                        LOG.warning("cloud home: the sandbox did not start");
                        homes.startFailed(ws, homeId);
                        fresh.completeExceptionally(e);
                    } finally {
                        starts.remove(startKey, fresh);
                    }
                });
        return fresh;
    }

    /**
     * One sandbox start for {@code owner} (an agent id, or a home-only start's
     * key): create, bootstrap, add the machine row, then {@code linked} with
     * its id. The sandbox (and row) are deleted when a later step fails.
     */
    private void startSandbox(String ws, String owner, String entryId,
            Consumer<String> step, UnaryOperator<String> rowName, Consumer<String> linked) {
        var saved = cloud.find(entryId);
        String key = saved == null ? null : cloud.savedKey(entryId);
        if (saved == null || key == null) {
            throw CloudMachines.notConfigured(entryId);
        }
        String entryName = (String) saved.get("name");
        var client = CloudMachines.client(saved, key, entryId);
        String size = (String) saved.getOrDefault("size", CloudMachines.DEFAULT_SIZE);
        String template = CloudMachines.wireTemplate(saved, size);
        var metadata = new LinkedHashMap<String, String>();
        metadata.put("intentBackendId", store.daemonId());
        metadata.put("workspaceId", ws);
        metadata.put("agentId", owner);
        metadata.put("intentEntryId", entryId);
        metadata.put("intentdVersion", Version.DAEMON);
        Sandbox sandbox;
        try {
            sandbox = client.create(CloudMachines.startImage(saved, size), size, SANDBOX_TIMEOUT_SECS, metadata,
                    idempotencyKey(owner));
        } catch (RpcException e) {
            if (e.data() instanceof Map<?, ?> d && "key-rejected".equals(d.get("reason"))) {
                cloud.noteKeyRejected(entryId);
            }
            throw e;
        }
        String machineId = null;
        try {
            step.accept("starting-daemon");
            var minted = bootstrap(client, sandbox);
            step.accept("connecting");
            machineId = (String) minted.get("machineId");
            var row = new LinkedHashMap<String, Object>();
            row.put("provider", client.kind());
            row.put("cloudMachineId", entryId);
            row.put("sandboxId", sandbox.id());
            row.put("state", "running");
            row.put("template", template);
            row.put("size", size);
            row.put("startedBy", startedBy());
            row.put("agentId", owner);
            row.put("workspaceId", ws);
            String now = Ids.now();
            row.put("startedAt", now);
            row.put("runningSeconds", 0L);
            row.put("runningSince", now);
            if (minted.get("relayUrl") != null) {
                row.put("relayUrl", minted.get("relayUrl"));
            }
            @SuppressWarnings("unchecked")
            var hosts = (List<String>) minted.get("hosts");
            machines.addMachine(
                    new AddParams(
                            machineId,
                            rowName.apply(entryName),
                            hosts,
                            (Integer) minted.get("port"),
                            (String) minted.get("tcAddress"),
                            (String) minted.get("fingerprint"),
                            (String) minted.get("credentialId"),
                            (String) minted.get("token")),
                    row);
            if (cloud.find(entryId) == null) {
                // cloudMachines.remove ran meanwhile: nothing would be left to delete this sandbox.
                throw CloudMachines.notConfigured(entryId);
            }
            linked.accept(machineId);
        } catch (RuntimeException e) {
            if (machineId != null) {
                agents.dropCloudRow(machineId);
            }
            try {
                client.delete(sandbox.id());
            } catch (RuntimeException d) {
                LOG.warning("cloud machine: could not delete the sandbox of a failed start");
            }
            throw e;
        }
    }

    private Map<String, Object> startedBy() {
        var m = new LinkedHashMap<String, Object>();
        String principal = store.primaryPrincipalId();
        m.put("principalId", principal == null ? "" : principal);
        return m;
    }

    /**
     * {@code bootstrap::run} without a relay: start intentd, then mint this
     * backend's credential.
     */
    private Map<String, Object> bootstrap(CloudApi client, Sandbox sandbox) {
        String relay = wantedRelay();
        if (relay != null) {
            checkRelayUrl(relay, true);
        }
        var started = client.run(sandbox, "/bin/sh", List.of("-c", START_SCRIPT),
                Map.of("INTENT_RELAY_URL", relay == null ? "" : relay), Duration.ofSeconds(120));
        if (!started.success()) {
            throw failed("intentd could not start in the sandbox (exit " + started.exitCode() + "): " + tail(started.stderr()));
        }
        if (relay != null) {
            ensureRelay(client, sandbox, relay, false, true);
        }
        String direct = System.getenv("INTENTD_E2B_DIRECT_HOST");
        direct = direct == null || direct.isEmpty()
                ? null
                : direct;
        int wait = DAEMON_WAIT_SECS;
        try {
            String w = System.getenv("INTENTD_E2B_DAEMON_WAIT_SECS");
            if (w != null && Integer.parseInt(w) > 0) {
                wait = Integer.parseInt(w);
            }
        } catch (NumberFormatException e) {
            // The default wait.
        }
        var params = new LinkedHashMap<String, Object>();
        params.put("backendId", store.daemonId());
        params.put("backendName", agents.backendName());
        var envs = new LinkedHashMap<String, String>();
        envs.put("INTENT_MINT_PARAMS", Json.write(params));
        envs.put("INTENT_WAIT_SECS", Integer.toString(wait));
        if (direct != null) {
            envs.put("INTENT_DIRECT_ROUTE", "1");
        }
        var minted = client.run(sandbox, "/bin/sh", List.of("-c", MINT_SCRIPT), envs,
                Duration.ofSeconds(wait + 60L));
        if (!minted.success()) {
            throw failed("the sandbox's intentd did not mint a credential (exit " + minted.exitCode() + "): " + tail(minted.stderr()));
        }
        var out = parse(minted.stdout(), direct);
        if (relay != null) {
            out.put("relayUrl", relay);
        }
        return out;
    }

    /** {@code parse}: the mint result ({@code { credentialId, token, machine }}). */
    private static Map<String, Object> parse(byte[] stdout, String direct) {
        Object value;
        try {
            value = Json.parse(new String(stdout, StandardCharsets.UTF_8).strip());
        } catch (RuntimeException e) {
            throw failed("the sandbox's intentd printed an unreadable mint result.");
        }
        if (!(value instanceof Map<?, ?> v) || !(v.get("machine") instanceof Map<?, ?> machine)) {
            throw failed("the sandbox's mint result is incomplete.");
        }
        String machineId = text(machine.get("daemonId"));
        String credentialId = text(v.get("credentialId"));
        String token = text(v.get("token"));
        String fingerprint = text(machine.get("fingerprint"));
        if (machineId == null
                || credentialId == null
                || token == null
                || fingerprint == null) {
            throw failed("the sandbox's mint result is incomplete.");
        }
        if (!(machine.get("port") instanceof Number port) || port.intValue() <= 0 || port.intValue() > 65535) {
            throw failed("the sandbox's mint result has no port.");
        }
        String tc = text(machine.get("tcAddress"));
        List<String> hosts;
        if (direct != null) {
            hosts = List.of(direct);
        } else if (tc != null) {
            hosts = List.of();
        } else {
            throw failed("the sandbox's tunnel has no address.");
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("machineId", machineId);
        out.put("credentialId", credentialId);
        out.put("token", token);
        out.put("fingerprint", fingerprint);
        out.put("port", port.intValue());
        out.put("tcAddress", tc);
        out.put("hosts", hosts);
        return out;
    }

    private static String text(Object o) {
        return o instanceof String s && !s.isEmpty()
                ? s
                : null;
    }

    private static RpcException failed(String message) {
        return CloudMachines.unavailable("bootstrap-failed", true, null, message + " The sandbox was deleted; no machine was added.", null);
    }

    /**
     * {@code tail}: process stderr made safe for an error message: no control
     * characters, every token-like run (32 or more letters, digits, {@code -}
     * or {@code _}) replaced, the end kept.
     */
    static String tail(byte[] stderr) {
        String text = new String(stderr, StandardCharsets.UTF_8).strip();
        var cleaned = new StringBuilder();
        var run = new StringBuilder();
        Runnable flush = () -> {
            cleaned.append(run.length() >= 32 ? "<redacted>" : run);
            run.setLength(0);
        };
        text.codePoints().forEach(c -> {
            if (c < 128
                    && (Character.isLetterOrDigit(c) || c == '-' || c == '_')) {
                run.appendCodePoint(c);
                return;
            }
            flush.run();
            cleaned.appendCodePoint(Character.isISOControl(c) ? ' ' : c);
        });
        flush.run();
        String s = cleaned.toString();
        int count = s.codePointCount(0, s.length());
        return count <= MAX_TAIL_CHARS ? s : s.substring(s.offsetByCodePoints(0, count - MAX_TAIL_CHARS));
    }

    /**
     * {@code machine_name}: {@code "<entry name> · <agent name>"}, cut to the
     * row name limit.
     */
    static String machineName(String entryName, String agentName) {
        String name = entryName.strip()
                + " · "
                + (agentName == null ? "" : agentName.strip());
        byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_NAME_BYTES) {
            int end = MAX_NAME_BYTES;
            while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
                end--;
            }
            name = new String(bytes, 0, end, StandardCharsets.UTF_8);
        }
        var out = new StringBuilder();
        name.codePoints().forEach(c -> out.appendCodePoint(Character.isISOControl(c) ? ' ' : c));
        return out.toString();
    }

    /** {@code idempotency_key}: E2B keys match {@code [a-z0-9-]{1,255}}. */
    static String idempotencyKey(String startFor) {
        var starter = new StringBuilder();
        startFor.toLowerCase(Locale.ROOT)
                .chars()
                .forEach(c ->
                        starter.append(c < 128 && Character.isLetterOrDigit(c)
                                ? (char) c
                                : '-'));
        return "intent-" + starter + "-" + UUID.randomUUID()
                .toString()
                .replace("-", "");
    }

    // ---- the lifecycle -----------------------------------------------------------------------------

    static final String SANDBOX_LOST_MESSAGE = "The cloud provider removed this agent's sandbox, so its turn was interrupted. Work it pushed is kept; work it did not push is lost. The next message starts a new sandbox.";

    /** Lifecycle locks, by machine id. */
    private final Map<String, Object> lifecycle = new ConcurrentHashMap<>();

    private Map<String, Object> row(String machineId) {
        var rows = store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE id = ? AND cloud_json IS NOT NULL", machineId));
        return rows.isEmpty() ? null : rows.getFirst();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cloudOf(Map<String, Object> row) {
        return new LinkedHashMap<>((Map<String, Object>) Json.parse((String) row.get("cloud_json")));
    }

    /**
     * Whether the row's provider keeps a lease the backend renews ({@code
     * has_lease}).
     */
    private boolean hasLease(Map<String, Object> cloudRecord) {
        try {
            return clientFor(cloudRecord).hasLease();
        } catch (RpcException e) {
            return true;
        }
    }

    /**
     * Whether the row's provider stops a machine that runs too long ({@code
     * caps_run}).
     */
    private boolean capsRun(Map<String, Object> cloudRecord) {
        try {
            return clientFor(cloudRecord).capsRun();
        } catch (RpcException e) {
            return true;
        }
    }

    private CloudApi clientFor(Map<String, Object> cloudRecord) {
        String entryId = (String) cloudRecord.getOrDefault("cloudMachineId", CloudMachines.LEGACY_ENTRY);
        var saved = cloud.find(entryId);
        if (saved != null && "key-rejected".equals(saved.get("state"))) {
            throw CloudMachines.keyRejectedBy((String) saved.getOrDefault("provider", CloudMachines.E2B), null, entryId);
        }
        String key = cloud.savedKey(entryId);
        var settings = cloud.settingsFor(entryId);
        if (key == null || settings == null) {
            throw CloudMachines.notConfigured(entryId);
        }
        return CloudMachines.client(settings, key, entryId);
    }

    /**
     * {@code set_state} with {@code apply_state}'s running-time bookkeeping;
     * announces the row.
     */
    /**
     * {@code record_relay}: the relay the sandbox now uses, and a moved tunnel
     * address.
     */
    private void recordRelay(String machineId, String relay, String address) {
        var r = row(machineId);
        if (r == null) {
            return;
        }
        if (address != null && !address.equals(r.get("tc_address"))) {
            store.tx(db -> store.exec(db, "UPDATE exposed_machine SET tc_address = ? WHERE id = ?", address, machineId));
        }
        var c = cloudOf(r);
        if (relay == null) {
            c.remove("relayUrl");
        } else {
            c.put("relayUrl", relay);
        }
        store.tx(db -> store.exec(db, "UPDATE exposed_machine SET cloud_json = ? WHERE id = ?",
                Json.write(c), machineId));
    }

    private void setState(String machineId, String state) {
        var r = row(machineId);
        if (r == null) {
            return;
        }
        var c = cloudOf(r);
        if (state.equals(c.get("state"))) {
            return;
        }
        String now = Ids.now();
        long seconds = c.get("runningSeconds") instanceof Number n ? n.longValue() : 0;
        if (c.get("runningSince") instanceof String since) {
            try {
                seconds += Math.max(0, Duration.between(Instant.parse(since), Instant.now())
                        .toSeconds());
            } catch (DateTimeParseException e) {
                // Unreadable: the stored seconds only.
            }
        }
        switch (state) {
            case "running" -> {
                c.put("runningSince", now);
                c.remove("pausedAt");
            }
            case "paused" -> {
                c.put("runningSeconds", seconds);
                c.remove("runningSince");
                c.putIfAbsent("pausedAt", now);
            }
            case "pausing", "stopping" -> {
                c.put("runningSeconds", seconds);
                c.remove("runningSince");
            }
            default -> {}
        }
        c.put("state", state);
        store.tx(db -> store.exec(db, "UPDATE exposed_machine SET cloud_json = ? WHERE id = ?",
                Json.write(c), machineId));
        var fresh = row(machineId);
        if (fresh != null) {
            cloud.events().publish("cloudMachine:changed", String.valueOf(c.get("workspaceId")), Map.of("machine", RemoteMachines.machineJson(fresh)));
        }
    }

    /**
     * {@code cloudMachines.pause}: keep the sandbox's memory and close its
     * link; refused while an agent there runs a turn (machine-in-use). A paused
     * machine resumes at its next use.
     */
    Map<String, Object> pause(String machineId) {
        synchronized (lifecycle.computeIfAbsent(machineId, k -> new Object())) {
            var r = row(machineId);
            if (r == null) {
                throw RemoteMachines.coded(false, "not-found", "No cloud machine " + machineId + ".", Map.of());
            }
            var c = cloudOf(r);
            String entryId = (String) c.getOrDefault("cloudMachineId", CloudMachines.LEGACY_ENTRY);
            if (!List.of("running", "pausing").contains(c.get("state"))) {
                return Map.of("machine", RemoteMachines.machineJson(r));
            }
            var client = clientFor(c);
            int turns = agents.turnsOn(machineId);
            if (turns > 0) {
                throw RemoteMachines.coded(false, "machine-in-use", r.get("name")
                        + " is running "
                        + turns
                        + " agent turn"
                        + (turns == 1 ? "" : "s")
                        + "; try again when they finish.",
                        Map.of("runningAgents", (long) turns, "cloudMachineId", entryId));
            }
            agents.closeLink(machineId);
            setState(machineId, "pausing");
            try {
                client.pause((String) c.get("sandboxId"));
            } catch (Lost e) {
                lost(machineId);
                throw CloudMachines.unavailable("sandbox-lost", false, null, SANDBOX_LOST_MESSAGE, entryId);
            } catch (RpcException e) {
                setState(machineId, "running");
                throw e;
            }
            setState(machineId, "paused");
            return Map.of("machine", RemoteMachines.machineJson(row(machineId)));
        }
    }

    /**
     * {@code resume}: a paused cloud machine is resumed (E2B connect) before a
     * link is dialed; a sandbox E2B no longer has is lost: its row goes and its
     * agents are unlinked with {@code sandbox-lost}, so their next message
     * starts a new sandbox.
     */
    void resumeIfPaused(String machineId) {
        var before = row(machineId);
        if (before == null || List.of("running", "stopping").contains(cloudOf(before)
                .get("state"))) {
            // Running, or a kill already resumed it for its final stops (and holds the lifecycle lock).
            return;
        }
        synchronized (lifecycle.computeIfAbsent(machineId, k -> new Object())) {
            var r = row(machineId);
            if (r == null) {
                return;
            }
            var c = cloudOf(r);
            if ("running".equals(c.get("state"))) {
                return;
            }
            String entryId = (String) c.getOrDefault("cloudMachineId", CloudMachines.LEGACY_ENTRY);
            var client = clientFor(c);
            setState(machineId, "resuming");
            try {
                client.connect((String) c.get("sandboxId"), SANDBOX_TIMEOUT_SECS);
                String relay = wantedRelay();
                if (relay != null) {
                    try {
                        checkRelayUrl(relay, false);
                    } catch (RpcException bad) {
                        client.pause((String) c.get("sandboxId"));
                        throw bad;
                    }
                }
                boolean restarted = false;
                if (!client.keepsMemory()) {
                    // A machine that keeps only its disk runs no intentd after a resume: start it again.
                    restarted = true;
                    var started = client.run(new Sandbox((String) c.get("sandboxId"), null), "/bin/sh", List.of("-c", START_SCRIPT),
                            Map.of("INTENT_RELAY_URL", relay == null ? "" : relay), Duration.ofSeconds(120));
                    if (!started.success()) {
                        throw failed("intentd could not start in the sandbox (exit " + started.exitCode() + "): " + tail(started.stderr()));
                    }
                    if (new String(started.stdout(), StandardCharsets.UTF_8)
                            .lines()
                            .anyMatch(l -> l.strip().equals("started"))) {
                        LOG.info("cloud machine: intentd started again from the machine's disk");
                        // Each agent that ran there is told what it lost at its next launch there.
                        agents.markDiskResumed(machineId);
                    }
                }
                // The backend's relay setting reaches the sandbox at each resume (a paused one here): its
                // tunnel is moved to it and the relay checked.
                Object had = c.get("relayUrl");
                if (relay != null || had != null || relayUnsettled.contains(machineId)) {
                    try {
                        String address = ensureRelay(client, new Sandbox((String) c.get("sandboxId"), null),
                                relay, true, false);
                        relayUnsettled.remove(machineId);
                        recordRelay(machineId, relay, address);
                    } catch (RpcException failure) {
                        relayUnsettled.add(machineId);
                        LOG.warning("cloud machine: the sandbox could not use the backend's relay");
                        try {
                            client.pause((String) c.get("sandboxId"));
                        } catch (RuntimeException ignored) {
                            // It stays as it is; the next resume tries again.
                        }
                        throw failure;
                    }
                }
                if (restarted) {
                    LOG.fine("cloud machine: resumed from its disk");
                }
            } catch (Lost e) {
                lost(machineId);
                throw CloudMachines.unavailable("sandbox-lost", false, null, SANDBOX_LOST_MESSAGE, entryId,
                        client.kind());
            } catch (RpcException e) {
                setState(machineId, "paused");
                throw e;
            }
            setState(machineId, "running");
        }
    }

    // ---- an entry's removal --------------------------------------------------------------------------

    /** The machine rows of entry {@code id}. */
    List<String> entryMachines(String id) {
        var out = new ArrayList<String>();
        for (var r : store.tx(db -> store.rows(db, "SELECT id, cloud_json FROM exposed_machine WHERE cloud_json IS NOT NULL ORDER BY added_at, id"))) {
            if (id.equals(cloudOf(r).getOrDefault("cloudMachineId", CloudMachines.LEGACY_ENTRY))) {
                out.add((String) r.get("id"));
            }
        }
        return out;
    }

    /** The starts in flight for agents of entry {@code id}. */
    int entryStarts(String id) {
        int n = 0;
        for (var e : starts.entrySet()) {
            if (!e.getValue().isDone() && id.equals(agents.cloudEntry(e.getKey()))) {
                n++;
            }
        }
        return n;
    }

    /**
     * Wait (within one start's wait) for the starts in flight of entry {@code
     * id}.
     */
    void waitEntryStarts(String id) {
        long deadline = System.nanoTime() + START_WAIT.toNanos();
        for (var e : starts.entrySet()) {
            if (!id.equals(agents.cloudEntry(e.getKey()))) {
                continue;
            }
            try {
                e.getValue().get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (Exception ignored) {
                // Its outcome is on the agent.
            }
        }
    }

    /**
     * {@code forget_entry_on_agents}: agents of a removed entry pick one again
     * at their next start.
     */
    void forgetEntryOnAgents(String id) {
        agents.forgetCloudEntry(id);
    }

    // ---- the supervisor ----------------------------------------------------------------------------

    static final int RENEW_MINUTES = 10;
    static final int RUN_CAP_MINUTES = 50;

    /** {@code Clock}: a settings minute and day (test seams), and the run cap. */
    record Clock(long minuteMs, long dayMs, int runCapMinutes) {
        static Clock current() {
            return new Clock(envLong("INTENTD_E2B_MINUTE_MS", 60_000), envLong("INTENTD_E2B_DAY_MS", 86_400_000),
                    (int) envLong("INTENTD_E2B_RUN_CAP_MINUTES", RUN_CAP_MINUTES));
        }

        private static long envLong(String name, long fallback) {
            try {
                String v = System.getenv(name);
                long n = v == null ? 0 : Long.parseLong(v.strip());
                return n > 0 ? n : fallback;
            } catch (NumberFormatException e) {
                return fallback;
            }
        }
    }

    /**
     * {@code Activity}: when the machine was last busy and last renewed
     * (nanoTime).
     */
    private static final class Activity {
        long lastBusy = System.nanoTime();
        long lastRenew = System.nanoTime();
    }

    private final Map<String, Activity> activity = new ConcurrentHashMap<>();

    static final int MAX_SKIPPED_PAUSES = 2;
    private final Map<String, Integer> skippedPauses = new ConcurrentHashMap<>();

    /**
     * {@code pushed_before_pause}: each home the machine holds pushes first. A
     * failed push skips this pause (the idle time starts again), up to {@link
     * #MAX_SKIPPED_PAUSES} in a row; then it pauses anyway.
     */
    private boolean pushedBeforePause(String machineId) {
        var homes = agents.homesOn(machineId);
        boolean failed = false;
        for (var h : homes) {
            if (!agents.pushHome(h)) {
                LOG.warning("cloud machine: the home did not push before the idle pause");
                failed = true;
            }
        }
        if (!failed) {
            skippedPauses.remove(machineId);
            return true;
        }
        int skipped = skippedPauses.merge(machineId, 1, Integer::sum);
        if (skipped > MAX_SKIPPED_PAUSES) {
            LOG.warning("cloud machine: its homes keep failing to push; pausing anyway");
            skippedPauses.remove(machineId);
            return true;
        }
        return false;
    }

    static final int REAP_MINUTES = 10;
    static final int REAP_GRACE_MINUTES = 15;
    private volatile long lastReap;

    /**
     * When the reaper first saw an orphan whose start time it cannot read
     * (nanoTime).
     */
    private final Map<String, Long> firstSeen = new ConcurrentHashMap<>();

    /**
     * {@code reap}: per entry with a working key, delete every sandbox with
     * this backend's metadata that no machine row knows and no start in flight
     * owns, once it is past the reap grace.
     */
    void reap(Clock clock) {
        var known = new HashSet<String>();
        for (var r : store.tx(db -> store.rows(db, "SELECT cloud_json FROM exposed_machine WHERE cloud_json IS NOT NULL"))) {
            if (Json.parse((String) r.get("cloud_json")) instanceof Map<?, ?> c && c.get("sandboxId") instanceof String sid) {
                known.add(sid);
            }
        }
        // A removed entry's key, kept while E2B has a sandbox of it (reap_retired).
        for (var retired : cloud.retired()) {
            String key = cloud.savedKey(retired.getKey());
            if (key == null) {
                cloud.dropRetired(retired.getKey());
                continue;
            }
            var client = CloudMachines.client(cloud.rawEntry(retired.getKey()), key, retired.getValue());
            reapWith(client, known, clock);
            if (!client.sandboxesLeft(store.daemonId(), retired.getValue())) {
                cloud.dropRetired(retired.getKey());
                LOG.info("cloud machines: no sandbox of the removed entry is left; its key is gone");
            }
        }
        var keys = new HashSet<String>();
        for (var e : cloud.entries()) {
            String key = cloud.savedKey(e.getKey());
            if (key == null || "key-rejected".equals(e.getValue().get("state")) || !keys.add(key)) {
                continue;
            }
            reapWith(CloudMachines.client(e.getValue(), key, e.getKey()),
                    known, clock);
        }
    }

    private void reapWith(CloudApi client, Set<String> known, Clock clock) {
        List<Listed> listed;
        try {
            listed = client.list(Map.of("intentBackendId", store.daemonId()));
        } catch (RpcException ex) {
            LOG.warning("cloud machines: could not list sandboxes for the reaper");
            return;
        }
        for (var sb : listed) {
            boolean ownedByStart = sb.metadata().get("agentId") instanceof String agent
                    ? starts.containsKey(agent)
                    : sb.metadata().get("intentEntryId") instanceof String entryId && entryStarts(entryId) > 0;
            if (known.contains(sb.id()) || ownedByStart) {
                continue;
            }
            long ageMs;
            try {
                ageMs = sb.startedAt() == null ? -1 : Duration.between(Instant.parse(sb.startedAt()), Instant.now()).toMillis();
            } catch (DateTimeParseException ex) {
                ageMs = -1;
            }
            if (ageMs < 0) {
                ageMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - firstSeen.computeIfAbsent(sb.id(), k -> System.nanoTime()));
            }
            if (ageMs < clock.minuteMs() * REAP_GRACE_MINUTES) {
                continue;
            }
            try {
                client.delete(sb.id());
                firstSeen.remove(sb.id());
                LOG.info("cloud machines: deleted a sandbox no machine knows");
            } catch (RpcException ex) {
                LOG.warning("cloud machines: could not delete an orphan sandbox");
            }
        }
    }

    /**
     * {@code spawn_supervisor}: a check of every cloud machine each half
     * settings minute.
     */
    void startSupervisor() {
        Thread.ofVirtual()
                .name("cloud-supervisor")
                .start(() -> {
                    while (true) {
                        var clock = Clock.current();
                        try {
                            Thread.sleep(Math.max(50, clock.minuteMs() / 2));
                        } catch (InterruptedException e) {
                            return;
                        }
                        try {
                            tick(clock);
                        } catch (RuntimeException e) {
                            LOG.fine("cloud machines: lifecycle check failed: " + e);
                        }
                    }
                });
    }

    private static long since(Object iso) {
        if (!(iso instanceof String s)) {
            return 0;
        }
        try {
            return Math.max(0, Duration.between(Instant.parse(s), Instant.now())
                    .toMillis());
        } catch (DateTimeParseException e) {
            return 0;
        }
    }

    /**
     * {@code tick} / {@code check}: renew a running sandbox's timeout, pause it
     * when idle (or at the run cap), delete it when paused too long, and finish
     * a transition a restart cut.
     */
    void tick(Clock clock) {
        if (cloud.entries().isEmpty() && cloud.retired().isEmpty()) {
            return;
        }
        long now0 = System.nanoTime();
        if (lastReap == 0 || now0 - lastReap >= TimeUnit.MILLISECONDS.toNanos(clock.minuteMs() * REAP_MINUTES)) {
            lastReap = now0;
            reap(clock);
        }
        for (var r : store.tx(db -> store.rows(db, "SELECT * FROM " + NodeLedger.MACHINES + " AS exposed_machine WHERE cloud_json IS NOT NULL"))) {
            String machineId = (String) r.get("id");
            var c = cloudOf(r);
            String entryId = (String) c.getOrDefault("cloudMachineId", CloudMachines.LEGACY_ENTRY);
            var saved = cloud.find(entryId);
            if (saved == null || "key-rejected".equals(saved.get("state")) || cloud.savedKey(entryId) == null) {
                continue;
            }
            long now = System.nanoTime();
            var a = activity.computeIfAbsent(machineId, k -> new Activity());
            switch (String.valueOf(c.get("state"))) {
                case "running" -> {
                    if (hasLease(c) && now - a.lastRenew >= TimeUnit.MILLISECONDS.toNanos(clock.minuteMs() * RENEW_MINUTES)) {
                        a.lastRenew = now;
                        try {
                            clientFor(c).setTimeout((String) c.get("sandboxId"), SANDBOX_TIMEOUT_SECS);
                        } catch (Lost e) {
                            // E2B paused it itself (its timeout ran out): a demand resumes it, or finds it lost.
                            agents.closeLink(machineId);
                            setState(machineId, "paused");
                            continue;
                        } catch (SessionCap e) {
                            // The session cannot outlive the provider's cap: a planned pause at the next idle moment
                            // (the next use resumes it) starts a new one.
                            LOG.info("cloud machine: the session reached the provider's cap; pausing when idle");
                            sessionCapped.add(machineId);
                        } catch (RpcException e) {
                            LOG.warning("cloud machine: could not renew the sandbox's timeout");
                        }
                    }
                    if (agents.turnsOn(machineId) > 0) {
                        a.lastBusy = now;
                        continue;
                    }
                    long idleMinutes = saved.get("idlePauseMinutes") instanceof Number n ? n.longValue() : 10;
                    boolean idle = now - a.lastBusy >= TimeUnit.MILLISECONDS.toNanos(clock.minuteMs() * idleMinutes);
                    boolean capped = sessionCapped.remove(machineId) || capsRun(c) && since(c.get("runningSince")) >= clock.minuteMs() * clock.runCapMinutes();
                    if (idle && !pushedBeforePause(machineId)) {
                        a.lastBusy = now;
                        continue;
                    }
                    if (idle || capped) {
                        try {
                            pause(machineId);
                            LOG.info("cloud machine: paused (" + (idle ? "idle" : "run cap") + ")");
                        } catch (RpcException e) {
                            a.lastBusy = now;
                        }
                    }
                }
                case "paused" -> {
                    a.lastBusy = now;
                    long days = saved.get("pausedDeleteDays") instanceof Number n ? n.longValue() : 7;
                    if (since(c.get("pausedAt")) >= clock.dayMs() * days) {
                        LOG.info("cloud machine: paused too long; deleting it");
                        kill(machineId);
                        activity.remove(machineId);
                    }
                }
                case "pausing" -> {
                    try {
                        pause(machineId);
                    } catch (RpcException e) {
                        // The next check tries again.
                    }
                }
                case "resuming" -> setState(machineId, "paused");
                case "stopping" -> kill(machineId);
                default -> {}
            }
        }
    }

    /**
     * {@code sandbox_lost}: no final stops, no E2B delete; the agents get
     * {@code sandbox-lost}.
     */
    private void lost(String machineId) {
        var err = new LinkedHashMap<String, Object>();
        err.put("code", "sandbox-lost");
        err.put("detail", SANDBOX_LOST_MESSAGE);
        removeRow(machineId, err);
    }

    /**
     * {@code cloudMachines.kill}: final stops for its agents (a paused sandbox
     * is resumed for them), then the row, its token and the sandbox go; its
     * agents are left without a machine.
     */
    Map<String, Object> kill(String machineId) {
        List<String> unconfirmed = List.of();
        synchronized (lifecycle.computeIfAbsent(machineId, k -> new Object())) {
            var r = row(machineId);
            if (r == null) {
                return Map.of("ok", true, "unconfirmedStops", List.of());
            }
            var c = cloudOf(r);
            CloudApi client;
            try {
                client = clientFor(c);
            } catch (RpcException e) {
                client = null;
            }
            boolean stops = client != null;
            if (client != null && !"running".equals(c.get("state"))) {
                try {
                    setState(machineId, "stopping");
                    client.connect((String) c.get("sandboxId"), SANDBOX_TIMEOUT_SECS);
                } catch (RuntimeException e) {
                    stops = false;
                }
            } else {
                setState(machineId, "stopping");
            }
            if (stops) {
                unconfirmed = agents.stopMachineAgents(machineId);
            }
            removeRow(machineId, null);
            if (client != null) {
                try {
                    client.delete((String) c.get("sandboxId"));
                } catch (RuntimeException e) {
                    LOG.warning("cloud machine: could not delete its sandbox");
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("unconfirmedStops", unconfirmed);
        return out;
    }

    /**
     * {@code remove_machine}'s records: the agents are unlinked (with {@code
     * error}), the row and token go.
     */
    private void removeRow(String machineId, Map<String, Object> error) {
        var r = row(machineId);
        String ws = r == null ? "" : String.valueOf(cloudOf(r).get("workspaceId"));
        agents.unlinkAgentsOf(machineId, error);
        var homes = agents.homesOf();
        if (homes != null) {
            homes.sandboxRemoved(machineId);
        }
        agents.dropCloudRow(machineId);
        cloud.events().publish("cloudMachine:changed", ws, Map.of("machineId", machineId, "removed", true));
    }

    /**
     * {@code record_failure}: {@code placementError} from the error's data, no
     * {@code cloudStart}, unlinked.
     */
    private void recordFailure(String ws, String agentId, RpcException e) {
        LOG.warning("cloud machine: the sandbox did not start");
        var data = new LinkedHashMap<String, Object>();
        if (e.data() instanceof Map<?, ?> d) {
            d.forEach((k, v) -> data.put(String.valueOf(k), v));
        }
        Object code = data.remove("code");
        Object retryable = data.remove("retryable");
        var err = new LinkedHashMap<String, Object>();
        err.put("code", code instanceof String c ? c : "remote-launch-failed");
        err.put("detail", e.getMessage());
        if (!data.isEmpty()) {
            err.put("data", data);
        }
        if (retryable instanceof Boolean r) {
            err.put("retryable", r);
        }
        agents.cloudFailed(ws, agentId, err);
    }
}
