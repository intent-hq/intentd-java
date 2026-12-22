package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import dev.intentapp.intentd.config.Config;
import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * {@code settings.list / get / update / reset} (protocol §5.12), ported from
 * intentd's {@code SettingsService} and {@code SettingsRegistry}. The catalog
 * (133 definitions) is intentd's, verified verbatim against the pinned source;
 * {@code agents.memoryBudgetMb} and {@code agents.workloadMemoryMaxMb} compute
 * their maximum and default from this host's memory, as intentd does. The 116
 * TOML-backed keys live in {@code config.toml} (value = startup pin, else the
 * file, else the {@code SettingsFile} schema default, with {@code origin});
 * secrets in {@code .secrets.json} (served redacted); the rest in the SQLite
 * {@code settings} table. Each update that changes something bumps the
 * in-memory revision and publishes {@code settings:changed}. Not ported: the
 * typed-schema re-validation of TOML values beyond type / enum / range,
 * forge-token sibling secrets, provider-profile checks.
 */
public final class SettingsService {
    static final String REDACTED = "********";
    static final Set<String> KNOWN_PATHS = Set.of(
            "remoteAgents.permission",
            "remoteAgents.allowHomes",
            "daemon.mode",
            "providers.active",
            "providers.enabled",
            "providers.paths",
            "providers.fastMode",
            "model.default",
            "model.defaultProvider",
            "model.providerDefaults",
            "model.defaultReasoningEffort",
            "quickActions.defaultModel",
            "quickActions.typeOverrides",
            "quickActions.defaultReasoningEffort",
            "quickActions.typeReasoningEffortOverrides",
            "quickActions.providerSettings",
            "specialists.default",
            "specialists.dir",
            "workspace.branchPrefix",
            "workspace.worktreesLocation",
            "workspace.sshKeyPath",
            "workspace.defaultShell",
            "workspace.autoArchiveIdleAfterDays",
            "workspace.purgeArchivedAfterDays",
            "workspace.autoRetireArchivedAfterDays",
            "workspace.repoCacheRefreshHours",
            "git.autoCommit",
            "mcp.enableUserServers",
            "mcp.disabledServers",
            "notifications.enabled",
            "notifications.soundEnabled",
            "notifications.soundOnlyWhenUnfocused",
            "notifications.volume",
            "rtk.enabled",
            "push.relayEnabled",
            "server.socketPath",
            "server.bindAddress",
            "server.port",
            "server.originAllowList",
            "server.maxOutstandingRpcs",
            "server.wsApi.enabled",
            "server.wsApi.port",
            "server.tunnel.enabled",
            "server.tunnel.derpUrl",
            "server.tunnel.only",
            "server.tls.enabled",
            "server.auth.enabled",
            "sourceControl.activeProvider",
            "sourceControl.github.tokenSource",
            "sourceControl.github.apiBaseUrl",
            "sourceControl.github.oauthClientId",
            "sourceControl.github.exposeGitCredentialToChildren",
            "sourceControl.gitlab.host",
            "sourceControl.gitlab.shareTokenWithRemoteMachines",
            "sourceControl.gitlab.instanceBaseUrl",
            "sourceControl.gitlab.oauthClientId",
            "sourceControl.gitlab.apiBaseUrl",
            "identity.provider",
            "accounts.sentry.organization",
            "voice.provider",
            "voice.language",
            "voice.openai.model",
            "voice.fal.model",
            "voice.whisper.model",
            "voice.whisper.allowOnOrchestrator",
            "voice.workspaceVocabulary.maxTerms",
            "autocomplete.enabled",
            "autocomplete.service",
            "autocomplete.model",
            "context.enabled",
            "context.auggiePath",
            "context.allowIndexing",
            "storage.dataDir",
            "storage.autoCleanupEnabled",
            "storage.lowSpaceThresholdGb",
            "storage.targetFreeSpaceGb",
            "storage.predictHorizonHours",
            "storage.idleArtifactAgeHours",
            "storage.autoCleanupIncludeArchivedWorkspaces",
            "workspaces.root",
            "logging.level",
            "agents.maxConcurrent",
            "agents.maxConcurrentAdapters",
            "agents.maxTopLevelAgents",
            "agents.maxSubAgents",
            "agents.maxDelegationDepth",
            "agents.memoryBudgetMb",
            "agents.workloadMemoryMaxMb",
            "agents.acpNodeMaxOldSpaceMb",
            "agents.idleReapMinutes",
            "agents.reportToParentDebounceSeconds",
            "agents.historyReplayToolContentChars",
            "agents.toolPayloadRetentionDays",
            "agents.resumeInterruptedOnStart",
            "agents.resumePromptEnabled",
            "agents.resumePromptThresholdTokens",
            "agents.autoCompactEnabled",
            "agents.autoCompactThresholdTokens",
            "agents.permissionPolicy",
            "events.streamRetentionHours",
            "scripts.outputRetentionHours",
            "scripts.outputMaxBytesPerRun",
            "workspaceApi.maxOutputChars",
            "workspaceApi.toonOutput",
            "agentFeatures.backgroundHooks",
            "agentFeatures.hostExec",
            "agentFeatures.scripts",
            "agentFeatures.terminalAccess",
            "agentFeatures.browserAutomation",
            "agentFeatures.desktopControl",
            "agentFeatures.richChatBlocks",
            "agentFeatures.structuredQuestions",
            "agentFeatures.secretRequests",
            "agentFeatures.attentionRequests",
            "agentFeatures.stateSnapshot",
            "agentFeatures.prMonitor",
            "agentFeatures.taskGraph",
            "agentFeatures.peerAgents",
            "agentFeatures.mcpTools",
            "agentFeatures.crossWorkspaceSearch",
            "prMonitor.debounceSeconds",
            "prMonitor.maxPerAgent",
            "prMonitor.pollSeconds",
            "prMonitor.hourlyRequestBudget",
            "prMonitor.quotaSharePercent",
            "prCache.maxAgeSeconds",
            "updates.checkOnIdle",
            "updates.idleCheckIntervalMinutes",
            "updates.idleGraceSeconds",
            "sharing.machineName",
            "sharing.maxGuestsPerWorkspace",
            "sharing.maxGuestConnections",
            "sharing.maxConnectionsPerGuest",
            "remoteAgents.workDir",
            "remoteAgents.purgeIdleAfterDays",
            "labs.intentApps",
            "providers.order");
    private static final Set<String> IGNORED_PATHS = Set.of(
            "backgroundAgents.defaultModel",
            "backgroundAgents.typeOverrides",
            "backgroundAgents.providerSettings",
            "providers.active",
            "quickActions.defaultModel",
            "quickActions.defaultReasoningEffort",
            "workspace.autoRetireArchivedAfterDays",
            "agents.flushQueuedMessages",
            "workspace.cowIsolation");
    private static final Set<String> WHOLE_DAY_PATHS = Set.of("workspace.autoArchiveIdleAfterDays", "workspace.purgeArchivedAfterDays", "remoteAgents.purgeIdleAfterDays");
    private static final Set<String> BARE_MODEL_STRING_PATHS = Set.of("model.default", "quickActions.defaultModel");
    private static final Set<String> BARE_MODEL_MAP_PATHS = Set.of("model.providerDefaults", "quickActions.typeOverrides");
    private static final long MIB = 1024L * 1024;
    private static final long GIB = 1024 * MIB;
    private static final double MEMORY_BUDGET_MAX_MB_FALLBACK = 1_024_000.0;

    private final List<Map<String, Object>> catalog;
    private final Map<String, Object> schemaDefaults;
    private final Config config;
    private final SecretStore secrets;
    private final Store store;
    private final EventBus events;
    private final Map<String, Pin> pins;

    /** A startup pin: the value and the flag or variable that set it. */
    public record Pin(Object value, String flag) {}

    private final AtomicLong revision = new AtomicLong();
    private BiConsumer<List<Map<String, Object>>, Connection> serverHook = (applied, c) -> {};
    private BiConsumer<List<Map<String, Object>>, Connection> serverCheck = (changes, c) -> {};

    /**
     * The usable GitHub token for {@code sourceControl.github.tokenSource}, or
     * null (a background remote read uses it for an HTTPS GitHub remote).
     */
    String githubToken() {
        String source = effective("sourceControl.github.tokenSource") instanceof String t ? t : "auto";
        return GitHub.usableToken(GitHub.resolve(source, secrets, new ArrayList<>()));
    }

    public SettingsService(Config config, SecretStore secrets, Store store,
                           EventBus events, Map<String, Pin> pins)
            throws IOException {
        this.config = config;
        this.secrets = secrets;
        this.store = store;
        this.events = events;
        this.pins = pins;
        this.catalog = loadCatalog();
        this.schemaDefaults = asMap(Json.parse(resource("settings-defaults.json")));
    }

    /**
     * The listener's hooks: {@code check} runs on the validated changes before
     * anything is saved, {@code apply} after a change landed.
     */
    public void onServerChanges(BiConsumer<List<Map<String, Object>>, Connection> check,
            BiConsumer<List<Map<String, Object>>, Connection> apply) {
        this.serverCheck = check;
        this.serverHook = apply;
    }

    /**
     * The provider-profile reference check ({@code validate_settings_references}),
     * run on the raw changes before anything else.
     */
    private Consumer<Object> referenceCheck = changes -> {};

    public void onReferenceCheck(Consumer<Object> check) {
        this.referenceCheck = check;
    }

    public long revision() {
        return revision.get();
    }

    public void register(Router router) {
        router.register("settings.list", (p, c) -> list());
        router.register("settings.get", (p, c) -> get(requirePath(p)));
        router.register("settings.update", this::update);
        router.register("settings.reset", (p, c) -> reset(requirePath(p), c));
    }

    // ---- catalog ---------------------------------------------------------------------------

    private static String resource(String name) throws IOException {
        try (InputStream in = SettingsService.class.getResourceAsStream("/dev/intentapp/intentd/config/" + name)) {
            if (in == null) {
                throw new IOException("missing resource " + name);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object o) {
        return (Map<String, Object>) o;
    }

    /** MemTotal from /proc/meminfo, in bytes, or 0. */
    static long totalMemoryBytes() {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
                if (line.startsWith("MemTotal:")) {
                    return Long.parseLong(line.substring(9)
                            .strip()
                            .replace("kB", "")
                            .strip())
                            * 1024;
                }
            }
        } catch (IOException | NumberFormatException e) {
            // Unknown: the fallback bounds apply.
        }
        return 0;
    }

    static double memoryMaxMb(long total) {
        return total > 0 ? Math.min((double) (total / MIB), MEMORY_BUDGET_MAX_MB_FALLBACK) : MEMORY_BUDGET_MAX_MB_FALLBACK;
    }

    /** {@code recommended_memory_budget_bytes}. */
    static long recommendedBudgetBytes(long total) {
        long today = Math.max(Math.max(total - 8 * GIB, 0) / 2, 4 * GIB);
        if (total > 0 && total < 12 * GIB) {
            long reserve = Math.clamp(total / 2, GIB, 8 * GIB);
            return Math.min(today,
                    Math.max(Math.max(total - reserve, 0) / 2, GIB / 2));
        }
        return today;
    }

    /** {@code auto_ceiling_bytes}. */
    static long autoCeilingBytes(long total) {
        long reserve = Math.clamp(total / 100 * 15, 768 * MIB, 2048 * MIB);
        return Math.max(Math.max(total - reserve, 0), 256 * MIB);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> loadCatalog() throws IOException {
        var list = new ArrayList<Map<String, Object>>();
        long total = totalMemoryBytes();
        double max = memoryMaxMb(total);
        for (Object o : (List<Object>) Json.parse(resource("settings-catalog.json"))) {
            var def = new LinkedHashMap<>((Map<String, Object>) o);
            switch ((String) def.get("path")) {
                case "agents.memoryBudgetMb" -> {
                    def.put("max", max);
                    def.put("defaultValue", Math.min((double) (recommendedBudgetBytes(total) / MIB), max));
                }
                case "agents.workloadMemoryMaxMb" -> {
                    def.put("max", max);
                    def.put("defaultValue", Math.min((double) (autoCeilingBytes(total) / MIB), max));
                }
                default -> {}
            }
            list.add(def);
        }
        return list;
    }

    private Map<String, Object> definition(String path) {
        for (var def : catalog) {
            if (def.get("path").equals(path)) {
                return def;
            }
        }
        throw RpcException.invalidParams("unknown setting: " + path);
    }

    private static boolean sensitive(Map<String, Object> def) {
        return Boolean.TRUE.equals(def.get("sensitive"));
    }

    private static String type(Map<String, Object> def) {
        return (String) def.get("type");
    }

    // ---- values ----------------------------------------------------------------------------

    private Object schemaDefault(String path) {
        Object cur = schemaDefaults;
        for (String seg : path.split("\\.", -1)) {
            if (!(cur instanceof Map<?, ?> m)) {
                return null;
            }
            cur = m.get(seg);
        }
        return cur;
    }

    /** {@code origin_for}: default | file | flag for TOML-backed keys, else null. */
    String origin(String path) {
        if (!KNOWN_PATHS.contains(path)) {
            return null;
        }
        if (pins.containsKey(path)) {
            return "flag";
        }
        return config.has(path) ? "file" : "default";
    }

    /**
     * The effective value of a registry setting (pin, file, default), for other
     * services.
     */
    public Object effective(String path) {
        return registryValue(path);
    }

    /** The registry's effective value: pin, else file, else schema default. */
    private Object registryValue(String path) {
        if (pins.containsKey(path)) {
            return pins.get(path).value();
        }
        Object v = config.get(path);
        return v != null ? v : schemaDefault(path);
    }

    /** {@code wire_value}: numbers are served as floats. */
    private static Object wire(Map<String, Object> def, Object value) {
        return "number".equals(type(def)) && value instanceof Number n
                ? (Object) n.doubleValue()
                : value;
    }

    private Object currentValue(Map<String, Object> def) {
        String path = (String) def.get("path");
        if (sensitive(def)) {
            return secrets.load(path) != null ? REDACTED : null;
        }
        if (KNOWN_PATHS.contains(path)) {
            return wire(def, registryValue(path));
        }
        var raw = store.tx(db -> store.getSetting(db, path));
        if (raw.isPresent()) {
            try {
                return Json.parse(raw.get());
            } catch (ParseException e) {
                return null;
            }
        }
        return def.get("defaultValue");
    }

    private Map<String, Object> definitionJson(Map<String, Object> def) {
        return new LinkedHashMap<>(def);
    }

    // ---- methods ---------------------------------------------------------------------------

    private static String requirePath(Params p) {
        if (p.raw().get("path") instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: path");
    }

    private Map<String, Object> list() {
        var out = new ArrayList<Object>();
        for (var def : catalog) {
            var row = definitionJson(def);
            row.put("value", currentValue(def));
            String origin = origin((String) def.get("path"));
            if (origin != null) {
                row.put("origin", origin);
            }
            out.add(row);
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("settings", out);
        result.put("revision", revision.get());
        return result;
    }

    Map<String, Object> get(String path) {
        var def = definition(path);
        var out = new LinkedHashMap<String, Object>();
        out.put("path", def.get("path"));
        out.put("value", currentValue(def));
        out.put("definition", definitionJson(def));
        String origin = origin(path);
        if (origin != null) {
            out.put("origin", origin);
        }
        out.put("revision", revision.get());
        return out;
    }

    /** {@code SettingDefinition::validate}. */
    private static void validate(Map<String, Object> def, Object value) {
        String path = (String) def.get("path");
        switch (type(def)) {
            case "boolean" -> {
                if (!(value instanceof Boolean)) {
                    throw RpcException.invalidParams(path + ": expected a boolean");
                }
            }
            case "string" -> {
                boolean stringOrArray = path.equals("server.bindAddress");
                if (stringOrArray) {
                    boolean ok = value instanceof String || (value instanceof List<?> l && l.stream().allMatch(String.class::isInstance));
                    if (!ok) {
                        throw RpcException.invalidParams(path + ": expected a string or an array of strings");
                    }
                } else if (!(value instanceof String)) {
                    throw RpcException.invalidParams(path + ": expected a string");
                }
            }
            case "object" -> {
                if (!(value instanceof Map<?, ?> || value instanceof List<?>)) {
                    throw RpcException.invalidParams(path + ": expected an object or array");
                }
            }
            case "enum" -> {
                @SuppressWarnings("unchecked")
                var values = (List<String>) def.get("enumValues");
                boolean ok = (value instanceof String s && values.contains(s))
                        || (value == null && !def.containsKey("defaultValue"));
                if (!ok) {
                    throw RpcException.invalidParams(path + ": must be one of [" + String.join(", ", values) + "]");
                }
            }
            case "number" -> {
                if (value == null && !def.containsKey("defaultValue")) {
                    return;
                }
                if (!(value instanceof Number n)) {
                    throw RpcException.invalidParams(path + ": expected a number");
                }
                double d = n.doubleValue();
                if (WHOLE_DAY_PATHS.contains(path) && (d != Math.rint(d) || d > 4294967295.0)) {
                    throw RpcException.invalidParams(path + ": expected a whole number of days");
                }
                if (def.get("min") instanceof Number min && d < min.doubleValue()) {
                    throw RpcException.invalidParams(path + ": must be >= " + Toml.rustDisplay(min.doubleValue()));
                }
                if (def.get("max") instanceof Number max && d > max.doubleValue()) {
                    throw RpcException.invalidParams(path + ": must be <= " + Toml.rustDisplay(max.doubleValue()));
                }
            }
            default -> {}
        }
    }

    /** {@code validate_bare_model_id}. */
    private static void validateBareModel(String path, Object value) {
        List<Object> candidates = new ArrayList<>();
        if (BARE_MODEL_STRING_PATHS.contains(path)) {
            candidates.add(value);
        }
        if (BARE_MODEL_MAP_PATHS.contains(path) && value instanceof Map<?, ?> m) {
            candidates.addAll(m.values());
        }
        for (Object c : candidates) {
            if (c instanceof String s && s.contains(":")) {
                throw RpcException.invalidParams(path + ": model values must be bare model ids without ':' (got \"" + s + "\"); set the provider via model.defaultProvider instead");
            }
        }
    }

    /** {@code registry_value}: whole floats become integers for the typed schema. */
    private static Object registryForm(Map<String, Object> def, Object value) {
        if ("number".equals(type(def))
                && value instanceof Double d
                && Double.isFinite(d)
                && d == Math.rint(d)
                && Math.abs(d) <= 9.223372036854776E18) {
            return (long) (double) d;
        }
        return value;
    }

    private record Planned(int index, Map<String, Object> def, Object value) {}

    private List<Planned> validateUpdate(Object changes) {
        if (!(changes instanceof List<?> entries)) {
            throw RpcException.invalidParams("'changes' must be an array");
        }
        var planned = new ArrayList<Planned>();
        int index = 0;
        for (Object entry : entries) {
            if (!(entry instanceof Map<?, ?> m) || !(m.get("path") instanceof String path)) {
                throw RpcException.invalidParams("each change requires a 'path'");
            }
            if (IGNORED_PATHS.contains(path)) {
                continue;
            }
            if (!m.containsKey("value")) {
                throw RpcException.invalidParams("change for " + path + " requires a 'value'");
            }
            Object value = m.get("value");
            var def = definition(path);
            if (Boolean.TRUE.equals(def.get("readOnly")) || path.equals("server.auth.token") || path.equals("specialists.dir")) {
                throw RpcException.invalidParams(path + " is read-only");
            }
            validate(def, value);
            validateBareModel(path, value);
            if (KNOWN_PATHS.contains(path) && pins.containsKey(path)) {
                throw pinned(path);
            }
            planned.add(new Planned(index++, def, value));
        }
        return planned;
    }

    private RpcException pinned(String path) {
        return RpcException.invalidParams(path + " is overridden by startup flag " + pins.get(path).flag() + " and cannot be changed while the daemon is running");
    }

    /**
     * After a provider profile is deleted: drop its keys from {@code
     * model.providerDefaults} and {@code providers.fastMode} (best effort).
     */
    @SuppressWarnings("unchecked")
    public void pruneProviderReference(String reference) {
        var changes = new ArrayList<Object>();
        for (String path : List.of("model.providerDefaults", "providers.fastMode")) {
            if (effective(path) instanceof Map<?, ?> m && m.containsKey(reference)) {
                var next = new LinkedHashMap<String, Object>((Map<String, Object>) m);
                next.remove(reference);
                var change = new LinkedHashMap<String, Object>();
                change.put("path", path);
                change.put("value", next);
                changes.add(change);
            }
        }
        if (changes.isEmpty()) {
            return;
        }
        try {
            update(new Params(Map.of("changes", changes)), null);
        } catch (RuntimeException e) {
            System.err.println("pruning the deleted profile's settings keys failed: " + e);
        }
    }

    /**
     * A registry write from another service (intentd's {@code
     * SettingsRegistry::apply}).
     */
    public void applyInternal(String path, Object value) {
        var change = new LinkedHashMap<String, Object>();
        change.put("path", path);
        change.put("value", value);
        update(new Params(Map.of("changes", List.of(change))), null);
    }

    private Map<String, Object> update(Params p, Connection c) {
        if (!p.raw().containsKey("changes") || p.raw().get("changes") == null) {
            throw RpcException.invalidParams("Missing required parameter: changes");
        }
        // settings_update_checking_profiles: a reference to a missing provider profile is refused
        // before the batch is validated or written.
        referenceCheck.accept(p.raw().get("changes"));
        List<Planned> planned = validateUpdate(p.raw().get("changes"));
        serverCheck.accept(planned.stream()
                .map(pl -> {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("path", pl.def().get("path"));
                    m.put("value", pl.value());
                    return (Map<String, Object>) m;
                })
                .toList(),
                c);
        var applied = new ArrayList<Map<String, Object>>();
        var toml = new LinkedHashMap<String, Object>();
        try {
            for (Planned pl : planned) {
                String path = (String) pl.def().get("path");
                var entry = new LinkedHashMap<String, Object>();
                entry.put("path", path);
                if (sensitive(pl.def())) {
                    String desired = pl.value() instanceof String s ? s : Json.write(pl.value());
                    String prior = secrets.load(path);
                    if (REDACTED.equals(desired)) {
                        if (prior == null) {
                            throw RpcException.invalidParams(path + ": the redaction placeholder cannot be stored as a secret (no secret is currently stored for this setting)");
                        }
                    } else if (!desired.equals(prior)) {
                        secrets.store(path, desired);
                    }
                    entry.put("value", REDACTED);
                    applied.add(entry);
                    continue;
                }
                if (KNOWN_PATHS.contains(path)) {
                    Object next = registryForm(pl.def(), pl.value());
                    if (config.has(path) && Objects.equals(normalizeNumber(config.get(path)), normalizeNumber(next))) {
                        continue;
                    }
                    toml.put(path, next);
                    entry.put("value",
                            wire(pl.def(), pl.value()));
                } else {
                    String raw = Json.write(pl.value());
                    var prior = store.tx(db -> store.getSetting(db, path));
                    boolean unchanged = prior.isPresent()
                            ? prior.get().equals(raw) || Objects.equals(Json.parse(prior.get()), pl.value())
                            : Objects.equals(pl.def().get("defaultValue"),
                                    pl.value());
                    if (unchanged) {
                        continue;
                    }
                    store.tx(db -> {
                        store.setSetting(db, path, raw);
                        return null;
                    });
                    entry.put("value", pl.value());
                }
                applied.add(entry);
            }
            if (!toml.isEmpty()) {
                config.putAll(toml);
            }
        } catch (IOException e) {
            throw RpcException.internal("cannot save settings: " + e.getMessage());
        }
        for (var entry : applied) {
            String origin = origin((String) entry.get("path"));
            if (origin != null) {
                entry.put("origin", origin);
            }
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("applied", applied);
        if (applied.isEmpty()) {
            result.put("revision", revision.get());
            return result;
        }
        serverHook.accept(applied, c);
        long rev = revision.incrementAndGet();
        publishChanged(applied, rev);
        result.put("revision", rev);
        return result;
    }

    private static Object normalizeNumber(Object v) {
        return v instanceof Number n && !(v instanceof Double)
                ? (Object) n.longValue()
                : v;
    }

    /**
     * A setting changed outside {@code settings.*} (for example
     * {@code endUserRules} by {@code rules.update}): bump the revision and
     * publish {@code settings:changed}.
     */
    public synchronized long publishExternalChange(Map<String, Object> change) {
        long rev = revision.incrementAndGet();
        publishChanged(List.of(change), rev);
        return rev;
    }

    private void publishChanged(List<Map<String, Object>> changes, long rev) {
        var data = new LinkedHashMap<String, Object>();
        data.put("changes", changes);
        data.put("revision", rev);
        events.publish("settings:changed", "", data);
    }

    private Map<String, Object> reset(String path, Connection c) {
        var def = definition(path);
        boolean changed;
        try {
            if (sensitive(def)) {
                changed = secrets.load(path) != null;
                secrets.delete(path);
            } else if (KNOWN_PATHS.contains(path)) {
                if (pins.containsKey(path)) {
                    throw pinned(path);
                }
                changed = config.has(path);
                if (changed) {
                    var removal = new LinkedHashMap<String, Object>();
                    removal.put(path, null);
                    config.putAll(removal);
                }
            } else {
                changed = store.tx(db -> store.getSetting(db, path)).isPresent();
                if (changed) {
                    store.tx(db -> {
                        store.deleteSetting(db, path);
                        return null;
                    });
                }
            }
        } catch (IOException e) {
            throw RpcException.internal("cannot save settings: " + e.getMessage());
        }
        var result = new LinkedHashMap<String, Object>();
        result.put("path", def.get("path"));
        result.put("value", currentValue(def));
        String origin = origin(path);
        if (origin != null) {
            result.put("origin", origin);
        }
        long rev = revision.get();
        if (changed) {
            serverHook.accept(List.of(result), c);
            rev = revision.incrementAndGet();
            publishChanged(List.of(result), rev);
        }
        var out = new LinkedHashMap<String, Object>(result);
        out.put("revision", rev);
        return out;
    }
}
