package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.ProfileActivation.SettingsRead;
import dev.intentapp.intentd.service.ProviderLaunch.Launch;
import dev.intentapp.intentd.service.Workloads.Kind;
import dev.intentapp.intentd.store.Store;

/**
 * {@code agent.completeOnce} (PROTOCOL §5.32): a stateless one-shot
 * prompt→completion over an ephemeral ACP session ({@code complete_ops.rs} +
 * {@code one_shot_acp.rs}). The adapter is spawned with no MCP servers,
 * every agent→client request is answered at once (permissions cancelled,
 * anything else method-not-found), and the child is reaped on every path.
 * Providers other than claude-code / codex / pi answer {@code {available:
 * false, reason}}. A quota rejection fails over to the backup profiles. Not
 * ported: the auggie print path, the adapter slot semaphore and web tools.
 */
final class CompleteOnce {
    private static final Logger LOG = Logger.getLogger(CompleteOnce.class.getName());

    static final long DEFAULT_TIMEOUT_MS = 30_000;
    static final long MAX_TIMEOUT_MS = 120_000;
    static final List<String> ACP_ONE_SHOT_PROVIDERS = List.of("claude-code", "codex", "pi");
    static final String CLAUDE_CODE_UTILITY_SYSTEM_PROMPT = "You are a text-only utility answering a single request. Reply with the requested output and nothing else.";
    private static final Duration SETUP_TIMEOUT = Duration.ofSeconds(60);

    private final Store store;
    private final AgentService agents;

    /** Quick actions on a machine (an orchestrator's route, nodeProtocol 18). */
    interface MachineQuickActions {
        Map<String, Object> complete(String selection, String model, String prompt,
                String system, String requestedEffort, long timeoutMs);
    }

    /** Wired when remote machines are on. */
    static volatile MachineQuickActions machines;

    static final String NO_MACHINE = "no machine can run quick actions; add one under Settings \u2192 Machines";

    /** Whether this daemon is an orchestrator: it never spawns a provider itself. */
    boolean orchestrator() {
        return "orchestrator".equals(agents.settingValue("daemon.mode"));
    }

    CompleteOnce(Store store, AgentService agents) {
        this.store = store;
        this.agents = agents;
    }

    void register(Router router) {
        router.register("agent.completeOnce", (p, c) -> completeOnceRpc(p));
        router.register("agent.enhancePrompt", (p, c) -> enhancePromptRpc(p));
    }

    private Object completeOnceRpc(Params p) {
        var raw = p.raw();
        String prompt = GitService.requireStr(p, "prompt");
        if (SkillService.rustTrim(prompt).isEmpty()) {
            throw RpcException.invalidParams("prompt cannot be empty");
        }
        String system = raw.get("systemPrompt") instanceof String s ? s : null;
        String model = raw.get("model") instanceof String s ? s : null;
        String effort = null;
        Object e = raw.get("reasoningEffort");
        if (e != null) {
            if (!(e instanceof String s)) {
                throw RpcException.invalidParams("reasoningEffort must be a string or null");
            }
            effort = s;
        }
        String type = raw.get("type") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String ws = raw.get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        Long timeout = null;
        Object t = raw.get("timeoutMs");
        if (t != null) {
            if (!(t instanceof Long l) || l <= 0) {
                throw RpcException.invalidParams("timeoutMs must be a positive integer");
            }
            timeout = l;
        }
        if (model != null) {
            SpecialistService.rejectCompoundModel("model", model);
        }
        return completeOnce(prompt, system, model, type, ws, timeout,
                effort);
    }

    /**
     * {@code agent.enhancePrompt} (§5.31): the checks and the availability
     * gate. Its only route is the auggie print path, which this port skips,
     * so an auggie default answers unavailable too.
     */
    private Object enhancePromptRpc(Params p) {
        var raw = p.raw();
        String prompt = GitService.requireStr(p, "prompt");
        if (SkillService.rustTrim(prompt).isEmpty()) {
            throw RpcException.invalidParams("prompt cannot be empty");
        }
        String mode = raw.get("mode") instanceof String s ? s : "enhance";
        if (!mode.equals("enhance") && !mode.equals("layout")) {
            throw RpcException.invalidParams("mode must be \"enhance\" or \"layout\"");
        }
        Object t = raw.get("timeoutMs");
        if (t != null && (!(t instanceof Long l) || l <= 0)) {
            throw RpcException.invalidParams("timeoutMs must be a positive integer");
        }
        String ws = raw.get("workspaceId") instanceof String s && !s.isEmpty()
                ? s
                : null;
        if (raw.get("model") instanceof String model) {
            SpecialistService.rejectCompoundModel("model", model);
        }
        String effective = agents.derivedDefaultProvider();
        if (effective == null || !base(effective).equals("auggie")) {
            return unavailable("enhance-prompt requires auggie as the effective default provider");
        }
        if (agents.providerDisabled("auggie")) {
            var cfg = AgentService.provider("auggie");
            return unavailable("invalid params: agent.enhancePrompt: provider \"auggie\" (" + cfg.get("displayName") + ") is not enabled \u2014 enable it in Settings > Providers, or choose an enabled provider or model.");
        }
        if (ws != null) {
            store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("Workspace not found: " + ws));
        }
        return unavailable("enhance-prompt runs auggie --print, which intentd-java does not port");
    }

    static Map<String, Object> unavailable(String reason) {
        var m = new LinkedHashMap<String, Object>();
        m.put("available", false);
        m.put("reason", reason);
        return m;
    }

    /** {@code agent_complete_once_op}. */
    Map<String, Object> completeOnce(
            String prompt,
            String system,
            String model,
            String type,
            String ws,
            Long timeoutMs,
            String effort) {
        String effective = agents.derivedDefaultProvider();
        String runProvider;
        String runModel;
        if (model != null && !SkillService.rustTrim(model).isEmpty()) {
            if (effective == null) {
                return unavailable("completeOnce requires a decidable effective default provider");
            }
            runProvider = effective;
            runModel = model;
        } else {
            String[] pair = quickActionModel(type, effective);
            if (pair == null) {
                return unavailable("completeOnce requires a decidable effective default provider");
            }
            runProvider = pair[0];
            runModel = pair[1];
        }
        long timeout = Math.min(timeoutMs == null ? DEFAULT_TIMEOUT_MS : timeoutMs, MAX_TIMEOUT_MS);
        if (orchestrator()) {
            // Nothing runs here: one machine runs it, or the action is unavailable.
            if (agents.providerDisabled(runProvider)) {
                var cfg = AgentService.provider(base(runProvider));
                String display = cfg == null ? runProvider : (String) cfg.get("displayName");
                return unavailable("invalid params: agent.completeOnce: provider \"" + runProvider + "\" (" + display + ") is not enabled — enable it in Settings > Providers, or choose an enabled provider or model.");
            }
            var m = machines;
            if (m == null) {
                return unavailable(NO_MACHINE);
            }
            return m.complete(runProvider, runModel, prompt, system, effort, timeout);
        }
        return onRoute(
                runProvider,
                runModel,
                () -> {
                    if (ws == null) {
                        return null;
                    }
                    var w = store.tx(db -> store.findWorkspace(db, ws)).orElseThrow(() -> RpcException.notFound("Workspace not found: " + ws));
                    return GitService.worktreePath(w);
                },
                prompt,
                system,
                timeout,
                effort);
    }

    /**
     * {@code complete_once_on_route} (local ACP route): the enablement gate,
     * then one run of {@code runProvider} / {@code runModel} in {@code cwd}.
     */
    Map<String, Object> onRoute(
            String runProvider,
            String runModel,
            Supplier<Path> cwdOf,
            String prompt,
            String system,
            long timeout,
            String effort) {
        if (agents.providerDisabled(runProvider)) {
            var cfg = AgentService.provider(base(runProvider));
            String display = cfg == null ? runProvider : (String) cfg.get("displayName");
            return unavailable("invalid params: agent.completeOnce: provider \"" + runProvider + "\" (" + display + ") is not enabled — enable it in Settings > Providers, or choose an enabled provider or model.");
        }
        Path cwd = cwdOf.get();
        String trimmedSystem = system == null || SkillService.rustTrim(system).isEmpty()
                ? null
                : SkillService.rustTrim(system);
        String providerId = base(runProvider);
        if (!ACP_ONE_SHOT_PROVIDERS.contains(providerId)) {
            return unavailable("completeOnce is not supported for the resolved provider: " + providerId);
        }
        if (effort != null && !SkillService.rustTrim(effort).isEmpty()) {
            throw RpcException.invalidParams("invalid params: reasoningEffort " + Json.write(effort) + " is not supported by intentd-java's one-shot path yet");
        }
        String turnPrompt;
        Map<String, Object> meta = null;
        if (providerId.equals("claude-code")) {
            turnPrompt = prompt;
            var options = new LinkedHashMap<String, Object>();
            options.put("tools", List.of());
            options.put("settingSources", List.of("user"));
            options.put("strictMcpConfig", true);
            var cc = new LinkedHashMap<String, Object>();
            cc.put("options", options);
            meta = new LinkedHashMap<>();
            meta.put("systemPrompt", trimmedSystem != null ? trimmedSystem : CLAUDE_CODE_UTILITY_SYSTEM_PROMPT);
            meta.put("claudeCode", cc);
        } else {
            turnPrompt = trimmedSystem == null ? prompt : "System: " + trimmedSystem + "\n\n" + prompt;
        }
        return failingOver(runProvider, runModel, cwd, turnPrompt, meta, timeout);
    }

    /**
     * {@code MIN_BACKUP_BUDGET}: with less time left a quota error is returned
     * instead of a backup attempt.
     */
    static final Duration MIN_BACKUP_BUDGET = Duration.ofSeconds(5);

    /**
     * {@code is_quota_rejection}: an adapter error or exit whose text reads as
     * a quota rejection.
     */
    static boolean quotaRejection(OneShotFailure f) {
        return ("rpc".equals(f.kind) || "error".equals(f.kind)) && QuotaErrors.messageIsQuotaExceeded(f.getMessage());
    }

    /**
     * {@code complete_once_failing_over} (PROTOCOL §5.54 Backup failover): the
     * configured selection is home; a selection the shared quota cache marks
     * exhausted starts on the first unmarked backup; a quota rejection marks the
     * configuration exhausted and retries on the next {@code backup: true}
     * profile of the same base (saved order, each once, home again once on a
     * backup), within the one time budget. Any other failure returns at once;
     * the last quota error is returned when no candidate or not enough time is
     * left, or a backup times out.
     */
    private Map<String, Object> failingOver(String home, String model, Path cwd,
            String turnPrompt, Map<String, Object> meta, long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        var pr = agents.providers;
        String current = home;
        if (pr != null && pr.quotaCache.isExhausted(current, Instant.now())) {
            var walk = AgentService.candidateWalk(current, List.of(current), pr.backupRefs(base(current)), home,
                    pr.savedRefs());
            var exhausted = pr.quotaCache.exhausted(Instant.now());
            String start = walk.stream()
                               .filter(c -> !exhausted.contains(c))
                               .findFirst()
                               .orElse(null);
            if (start != null) {
                LOG.info("quick action starts on a backup: " + current + " is marked out of quota; using " + start);
                current = start;
            }
        }
        var tried = new ArrayList<String>();
        RpcException lastQuota = null;
        while (true) {
            tried.add(current);
            long remaining = Math.max(1, (deadline - System.nanoTime()) / 1_000_000L);
            if (lastQuota != null && remaining <= 1) {
                throw lastQuota;
            }
            ProfileEnv profile;
            try {
                profile = agents.runtime.profileEnv.apply(current);
            } catch (RpcException e) {
                if (lastQuota != null) {
                    throw lastQuota;
                }
                throw e;
            }
            var read = new SettingsRead(
                    current,
                    profile == null || !current.contains("@")
                            ? SettingsRead.NO_SETTINGS
                            : SettingsRead.FINGERPRINT,
                    profile == null ? null : profile.fingerprint());
            Instant started = Instant.now();
            String providerId = base(current);
            try {
                String text = run(
                        current,
                        model,
                        cwd,
                        turnPrompt,
                        meta,
                        Duration.ofMillis(remaining),
                        p -> {},
                        profile == null ? null : profile.withApiKeyHome(PathUtils.homeDir()));
                if (pr != null) {
                    pr.quotaCache.markWorking(read, started, Instant.now());
                }
                var out = new LinkedHashMap<String, Object>();
                out.put("text", cleanAgentMessage(text));
                return out;
            } catch (Unavailable u) {
                if (lastQuota != null) {
                    throw lastQuota;
                }
                return unavailable(u.getMessage());
            } catch (OneShotFailure f) {
                RpcException error = RpcException.internal(providerId + ": " + f.getMessage());
                if ("timeout".equals(f.kind)) {
                    throw lastQuota != null ? lastQuota : error;
                }
                if (!quotaRejection(f) || pr == null) {
                    throw error;
                }
                Instant now = Instant.now();
                pr.quotaCache.markExhausted(
                        read,
                        ProviderReturn.parseResetTime(f.getMessage(), now, ZoneId.systemDefault()),
                        now);
                if (deadline - System.nanoTime() < MIN_BACKUP_BUDGET.toNanos()) {
                    throw error;
                }
                var walk = AgentService.candidateWalk(current, tried, pr.backupRefs(base(current)), home,
                        pr.savedRefs());
                String next = AgentService.nextCandidateAvoiding(walk, pr.quotaCache.exhausted(now));
                if (next == null) {
                    throw error;
                }
                LOG.info("provider quota exhausted; quick action retries on backup " + next + " (was " + current + ")");
                lastQuota = error;
                current = next;
            }
        }
    }

    /**
     * The machine's own one-shot run for a {@code oneShot} frame (nodeProtocol
     * 18): the same turn as {@link #onRoute} with no cwd; {@code spawned} gets
     * the process so a cancel can end it. The cleaned text.
     */
    String machineRun(
            String providerId,
            String model,
            String prompt,
            String system,
            long timeoutMs,
            Consumer<Process> spawned,
            ProfileEnv profile)
            throws OneShotFailure, Unavailable {
        String trimmedSystem = system == null || SkillService.rustTrim(system).isEmpty()
                ? null
                : SkillService.rustTrim(system);
        String turnPrompt;
        Map<String, Object> meta = null;
        if (providerId.equals("claude-code")) {
            turnPrompt = prompt;
            var options = new LinkedHashMap<String, Object>();
            options.put("tools", List.of());
            options.put("settingSources", List.of("user"));
            options.put("strictMcpConfig", true);
            var cc = new LinkedHashMap<String, Object>();
            cc.put("options", options);
            meta = new LinkedHashMap<>();
            meta.put("systemPrompt", trimmedSystem != null ? trimmedSystem : CLAUDE_CODE_UTILITY_SYSTEM_PROMPT);
            meta.put("claudeCode", cc);
        } else {
            turnPrompt = trimmedSystem == null ? prompt : "System: " + trimmedSystem + "\n\n" + prompt;
        }
        return cleanAgentMessage(run(providerId, model, null, turnPrompt, meta,
                Duration.ofMillis(timeoutMs), spawned, profile));
    }

    static final String TEST_PROMPT = "say hello";
    static final Duration TEST_PROMPT_TIMEOUT = Duration.ofSeconds(90);

    /**
     * {@code host.providerTestPrompt} ({@code provider_test_prompt.rs}): one
     * live ACP turn; {@code { ok: true }} for any completed turn (no text
     * included), else {@code { ok: false, reason, message }}. A pass promotes
     * the cached sign-in verdict, an auth error demotes it. A named profile
     * ({@code id@name}) or a Default with saved environment overrides runs
     * under that environment and touches only its own verdict ({@code
     * provider_profiles_test_prompt_impl}). Port difference: auggie is not
     * ported (not-installed).
     */
    Map<String, Object> testPrompt(String providerId, String model) {
        ProfileEnv profile = null;
        if (providerId.contains("@") || ProviderService.PROFILE_BASES.contains(providerId)) {
            profile = agents.runtime.profileEnv.apply(providerId);
            if (profile == null && providerId.contains("@")) {
                throw RpcException.invalidParams("invalid params: not a provider profile reference: " + providerId);
            }
        }
        String verdictKey = profile == null ? base(providerId) : ProviderAuth.profileKey(profile);
        Map<String, Object> provider = ProviderService.provider(base(providerId));
        if (provider == null) {
            throw new RpcException(-32602, "Unknown providerId: " + providerId, Map.of("code", "invalid-params"));
        }
        if (!Boolean.TRUE.equals(provider.get("supportsTestPrompt"))) {
            return testFailure("unsupported", "provider \"" + base(providerId) + "\" does not support the live test prompt");
        }
        if (base(providerId).equals("auggie")) {
            return testFailure("not-installed", "auggie: not supported by this daemon");
        }
        try {
            run(
                    providerId,
                    model,
                    null,
                    TEST_PROMPT,
                    null,
                    TEST_PROMPT_TIMEOUT,
                    p -> {},
                    profile == null ? null : profile.withApiKeyHome(PathUtils.homeDir()));
        } catch (Unavailable u) {
            return testFailure("not-installed", u.getMessage());
        } catch (OneShotFailure f) {
            if (!"empty".equals(f.kind)) {
                String reason = switch (f.kind) {
                    case "spawn" -> "spawn-failed";
                    case "timeout" -> "timeout";
                    case "rpc" -> f.rpcCode != null && ProviderModelParse.isAuthRequiredError(f.rpcCode, f.rpcMessage)
                            ? "auth-required"
                            : "error";
                    default -> "error";
                };
                if (reason.equals("auth-required")) {
                    ProviderAuth.demote(verdictKey);
                }
                return testFailure(reason, f.getMessage());
            }
        }
        ProviderAuth.promote(verdictKey);
        return Map.of("ok", true);
    }

    private static Map<String, Object> testFailure(String reason, String message) {
        var m = new LinkedHashMap<String, Object>();
        m.put("ok", false);
        m.put("reason", reason);
        m.put("message", message);
        return m;
    }

    static String base(String selection) {
        int at = selection.indexOf('@');
        return at > 0 && at < selection.length() - 1
                ? selection.substring(0, at)
                : selection;
    }

    /**
     * {@code resolve_quick_action_model}: the type override (vetted), else the
     * effective provider.
     */
    @SuppressWarnings("unchecked")
    private String[] quickActionModel(String type, String effective) {
        if (type != null
                && agents.settingValue("quickActions.typeOverrides") instanceof Map<?, ?> overrides
                && overrides.get(SkillService.rustTrim(type)) instanceof String configured
                && !SkillService.rustTrim(configured).isEmpty()) {
            String c = SkillService.rustTrim(configured);
            int colon = c.indexOf(':');
            if (colon >= 0) {
                String prefix = SkillService.rustTrim(c.substring(0, colon));
                String bare = SkillService.rustTrim(c.substring(colon + 1));
                var cfg = AgentService.provider(prefix);
                if (cfg != null
                        && !bare.isEmpty()
                        && !bare.contains(":")
                        && (cfg.get("id").equals("auggie") || ACP_ONE_SHOT_PROVIDERS.contains((String) cfg.get("id")))) {
                    return new String[] {(String) cfg.get("id"), bare};
                }
            } else if (effective != null) {
                return new String[] {effective, c};
            }
        }
        return effective == null ? null : new String[] {effective, null};
    }

    /**
     * The adapter cannot be resolved: an {@code {available: false}} answer, not
     * an error.
     */
    static final class Unavailable extends Exception {
        Unavailable(String message) {
            super(message, null, false, false);
        }
    }

    /** {@code missing_one_shot_adapter_message}. */
    static String missingAdapterMessage(String providerId) {
        return providerId.equals("codex") ? ModelCatalog.missingAdapterMessage("codex") : providerId + ": no adapter could be resolved (binary not found and npx unavailable)";
    }

    static final class OneShotFailure extends Exception {
        /** spawn, timeout, rpc, empty or error ({@code OneShotError}'s variant). */
        final String kind;

        final Long rpcCode;
        final String rpcMessage;

        OneShotFailure(String message) {
            this("error", message, null, null);
        }

        OneShotFailure(String kind, String message, Long rpcCode,
                       String rpcMessage) {
            super(message, null, false, false);
            this.kind = kind;
            this.rpcCode = rpcCode;
            this.rpcMessage = rpcMessage;
        }

        static OneShotFailure of(AcpConnection.Failure f, Process proc, String timeoutText) {
            if ("timeout".equals(f.kind)) {
                return new OneShotFailure("timeout", timeoutText, null, null);
            }
            return "rpc".equals(f.kind) ? new OneShotFailure("rpc", failureText(f, proc), f.rpcCode, f.rpcMessage) : new OneShotFailure("error", failureText(f, proc), null, null);
        }
    }

    /**
     * {@code run_one_shot_acp}: spawn, initialize, session/new, one prompt,
     * collect text, reap.
     */
    String run(String selection, String model, Path cwd,
               String prompt, Map<String, Object> meta, Duration timeout)
            throws OneShotFailure, Unavailable {
        return run(selection, model, cwd, prompt, meta, timeout,
                p -> {});
    }

    String run(
            String selection,
            String model,
            Path cwd,
            String prompt,
            Map<String, Object> meta,
            Duration timeout,
            Consumer<Process> spawned)
            throws OneShotFailure, Unavailable {
        ProfileEnv profile = agents.runtime.profileEnv.apply(selection);
        return run(
                selection,
                model,
                cwd,
                prompt,
                meta,
                timeout,
                spawned,
                profile == null ? null : profile.withApiKeyHome(PathUtils.homeDir()));
    }

    /**
     * {@link #run} with an already resolved overlay (a machine's one-shot gets
     * it from the backend).
     */
    String run(
            String selection,
            String model,
            Path cwd,
            String prompt,
            Map<String, Object> meta,
            Duration timeout,
            Consumer<Process> spawned,
            ProfileEnv profile)
            throws OneShotFailure, Unavailable {
        Path dir = cwd != null ? cwd : Path.of(System.getProperty("user.home"));
        Launch launch;
        try {
            launch = ProviderLaunch.build(selection, model, null, dir, "ask",
                    agents::settingValue, null, null, null, profile);
        } catch (ProviderLaunch.Failure f) {
            String msg = f.getMessage();
            throw new Unavailable(msg != null && msg.contains("npx not found")
                    ? missingAdapterMessage(base(selection))
                    : msg);
        }
        var argv = new ArrayList<String>();
        if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
            argv.add("/usr/bin/setsid");
        }
        argv.addAll(launch.argv);
        var pb = new ProcessBuilder(Workloads.wrap(Kind.ADAPTER, argv)).directory(launch.processCwd.toFile());
        pb.environment().clear();
        pb.environment().putAll(launch.env);
        Process proc;
        try {
            proc = pb.start();
        } catch (IOException e) {
            launch.release();
            throw new OneShotFailure("spawn", "failed to spawn adapter: " + launch.argv.getFirst() + ": " + FileService.ioText(e),
                    null, null);
        }
        spawned.accept(proc);
        var text = new StringBuilder();
        var conn = new AcpConnection(proc.getOutputStream(), proc.getInputStream(), proc.getErrorStream(),
                List.of());
        conn.onNotification(n -> {
            if (n.get("params") instanceof Map<?, ?> params
                    && params.get("update") instanceof Map<?, ?> u
                    && "agent_message_chunk".equals(u.get("sessionUpdate"))
                    && u.get("content") instanceof Map<?, ?> c
                    && "text".equals(c.get("type"))
                    && c.get("text") instanceof String s) {
                synchronized (text) {
                    text.append(s);
                }
            }
        });
        conn.onRequest(r -> {
            try {
                if ("session/request_permission".equals(r.method())) {
                    var outcome = new LinkedHashMap<String, Object>();
                    outcome.put("outcome", "cancelled");
                    var result = new LinkedHashMap<String, Object>();
                    result.put("outcome", outcome);
                    conn.respondResult(r.id(), result);
                } else {
                    conn.respondError(r.id(), -32601, "Method not found", null);
                }
            } catch (AcpConnection.Failure ignored) {
                // the adapter went away
            }
        });
        try {
            String sessionId;
            try {
                AgentRuntime.initialize(conn);
                if (Boolean.TRUE.equals(launch.config.get("supportsAuthenticate"))) {
                    var auth = new LinkedHashMap<String, Object>();
                    auth.put("methodId", "none");
                    conn.request("authenticate", auth, SETUP_TIMEOUT);
                }
                var created = AcpSession.newSession(conn, dir.toString(), List.of(), meta);
                sessionId = (String) created.get("sessionId");
            } catch (AcpConnection.Failure f) {
                throw OneShotFailure.of(f, proc, "one-shot session setup timed out");
            }
            var params = new LinkedHashMap<String, Object>();
            params.put("sessionId", sessionId);
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text", prompt);
            params.put("prompt", List.of(block));
            try {
                conn.request("session/prompt", params, timeout);
            } catch (AcpConnection.Failure f) {
                throw OneShotFailure.of(f, proc, "one-shot prompt timed out");
            }
            String out;
            synchronized (text) {
                out = text.toString();
            }
            if (out.isBlank()) {
                throw new OneShotFailure("empty", "adapter returned no text", null, null);
            }
            return out;
        } finally {
            conn.close();
            McpService.reapProcess(proc);
            try {
                proc.waitFor(2, TimeUnit.SECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            launch.release();
        }
    }

    private static String failureText(AcpConnection.Failure f, Process proc) {
        if ("rpc".equals(f.kind)) {
            return "adapter returned an error: " + f.getMessage();
        }
        if (!proc.isAlive()) {
            return "adapter exited before replying (exit " + proc.exitValue() + ")";
        }
        return "one-shot transport failed: " + f.getMessage();
    }

    private static final List<String> ARTIFACT_PREFIXES = List.of(
            "Here's the result of running",
            "Here's the file and directories",
            "Here's the files and directories",
            "Here's the content",
            "Created note:",
            "Created file:",
            "Created workspace:",
            "Updated note:",
            "Updated file:",
            "Updated workspace:",
            "Successfully edited",
            "Successfully created",
            "Successfully deleted",
            "Successfully modified",
            "Result for ",
            "Total lines in file:");

    /** {@code clean_agent_message}. */
    static String cleanAgentMessage(String content) {
        if (content.isEmpty()) {
            return "";
        }
        String cleaned = TerminalText.stripAnsi(content);
        int robot = cleaned.lastIndexOf("🤖");
        if (robot >= 0) {
            cleaned = SkillService.rustTrim(cleaned.substring(robot + 2));
        } else {
            var kept = new ArrayList<String>();
            boolean inTool = false;
            for (String line : cleaned.split("\n", -1)) {
                String trimmed = SkillService.rustTrim(line);
                if (trimmed.startsWith("🔧 Tool call:")
                        || trimmed.startsWith("Tool call:")
                        || trimmed.startsWith("📋 Tool result:")
                        || trimmed.startsWith("Tool result:")) {
                    inTool = true;
                    continue;
                }
                if (inTool
                        && (line.startsWith("   ")
                                || line.startsWith("\t")
                                || (trimmed.contains(":") && !trimmed.startsWith("#")))) {
                    continue;
                }
                if (inTool && trimmed.isEmpty()) {
                    inTool = false;
                    continue;
                }
                if (!inTool) {
                    kept.add(line);
                }
            }
            cleaned = String.join("\n", kept);
        }
        var out = new ArrayList<String>();
        for (String line : cleaned.split("\n", -1)) {
            if (ARTIFACT_PREFIXES.stream().noneMatch(line::startsWith)) {
                out.add(line);
            }
        }
        return SkillService.rustTrim(String.join("\n", out));
    }
}
