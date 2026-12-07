package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.service.AdapterProbe.CliOutput;
import dev.intentapp.intentd.service.AdapterProbe.Command;
import dev.intentapp.intentd.service.AdapterProbe.ProbeError;
import dev.intentapp.intentd.service.AdapterProbe.Unavailable;
import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.ProviderArgs.Inputs;

/**
 * intentd's per-provider model catalog ({@code model_catalog} +
 * {@code provider_models}): one cache for every provider, keyed by provider
 * id and pinned to a version key, persisted to {@code models-cache.json},
 * served fresh for 24 h, then stale-while-revalidate; failed probes are
 * negatively cached for 60 s, concurrent probes single-flight, and
 * background refreshes share a cap of two with a 30 s timeout. Also the
 * {@code models.list} RPC.
 */
public final class ModelCatalog {
    private static final Logger LOG = Logger.getLogger(ModelCatalog.class.getName());

    public static final String CACHE_FILE = "models-cache.json";
    static final long NEGATIVE_TTL_MS = 60_000;
    static final long STALE_AFTER_MS = 24L * 60 * 60 * 1000;
    static final Duration BACKGROUND_REFRESH_TIMEOUT = Duration.ofSeconds(30);
    static final int BACKGROUND_REFRESH_CONCURRENCY = 2;
    static final int PERSIST_VERSION = 2;
    static final String AUGGIE_CATALOG_VERSION = "preserve-legacy-v1";
    static final List<String> PSEUDO_ROW_RESOLVING_PROVIDERS = List.of("claude-code", "pi", "droid");

    static final Duration OPENCODE_CLI_TIMEOUT = Duration.ofSeconds(10);
    static final Duration GROK_CLI_TIMEOUT = Duration.ofSeconds(10);
    static final Duration NPX_CLI_TIMEOUT = Duration.ofSeconds(120);

    /** {@code ModelWarningKind} wire values. */
    static final String CLI_MISSING = "cli-missing";

    static final String PREREQUISITE_MISSING = "prerequisite-missing";
    static final String TIMEOUT = "timeout";

    /** A probe outcome: rows, or null on failure, plus warning and kind. */
    record Fetch(List<Object> models, String warning, String warningKind) {
        static Fetch ok(List<?> models) {
            return new Fetch(new ArrayList<>(models), null, null);
        }

        static Fetch unavailable(String provider, String reason) {
            return new Fetch(null, provider + ": " + reason, null);
        }
    }

    /** What {@link #resolveWithCache} serves. */
    record Resolved(List<Object> models, boolean stale, String warning,
                    String warningKind) {}

    private record Entry(String versionKey, long fetchedAtMs, List<Object> models) {}

    private record Negative(String versionKey, long failedAtMs, String reason,
                            String kind) {}

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Map<String, Negative> negative = new HashMap<>();
    private final Map<String, CompletableFuture<Fetch>> inflight = new HashMap<>();
    private final Semaphore refreshPermits = new Semaphore(BACKGROUND_REFRESH_CONCURRENCY, true);
    private final Path persistPath;
    private final SettingsService settings;

    public ModelCatalog(Path persistPath, SettingsService settings) {
        this.persistPath = persistPath;
        this.settings = settings;
        if (persistPath != null) {
            entries.putAll(loadPersisted(persistPath));
        }
        if (settings != null && settings.effective("agents.maxConcurrentAdapters") instanceof Number n) {
            AdapterProbe.initSlots((int) Math.min(Integer.MAX_VALUE, Math.max(1, n.longValue())));
        }
    }

    static long nowMs() {
        return System.currentTimeMillis();
    }

    // ---- persistence ---------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Map<String, Entry> loadPersisted(Path path) {
        var out = new LinkedHashMap<String, Entry>();
        try {
            Object doc = Json.parse(Files.readString(path));
            if (!(doc instanceof Map<?, ?> m)
                    || !(m.get("version") instanceof Number v)
                    || v.longValue() != PERSIST_VERSION
                    || !(m.get("entries") instanceof Map<?, ?> es)) {
                return out;
            }
            for (var e : es.entrySet()) {
                if (!(e.getKey() instanceof String provider)
                        || !(e.getValue() instanceof Map<?, ?> row)
                        || !(row.get("versionKey") instanceof String key)
                        || !(row.get("fetchedAtMs") instanceof Number at)
                        || at.longValue() < 0
                        || !(row.get("models") instanceof List<?> models)) {
                    return new LinkedHashMap<>();
                }
                var list = new ArrayList<Object>((List<Object>) models);
                if (PSEUDO_ROW_RESOLVING_PROVIDERS.contains(provider)) {
                    dropStalePseudoRow(list);
                }
                out.put(provider, new Entry(key, at.longValue(), list));
            }
        } catch (IOException | RuntimeException e) {
            return new LinkedHashMap<>();
        }
        return out;
    }

    private static void dropStalePseudoRow(List<Object> models) {
        boolean real = models.stream().anyMatch(r -> !(r instanceof Map<?, ?> m) || !ProviderModelParse.isDefaultPseudoRow(m));
        if (real) {
            models.removeIf(r -> r instanceof Map<?, ?> m && ProviderModelParse.isDefaultPseudoRow(m));
        }
    }

    private void persistLocked() {
        if (persistPath == null) {
            return;
        }
        var es = new LinkedHashMap<String, Object>();
        entries.forEach((k, v) -> {
            if (!v.versionKey().startsWith("installed-")) {
                var row = new LinkedHashMap<String, Object>();
                row.put("versionKey", v.versionKey());
                row.put("fetchedAtMs", v.fetchedAtMs());
                row.put("models", v.models());
                es.put(k, row);
            }
        });
        var doc = new LinkedHashMap<String, Object>();
        doc.put("version", (long) PERSIST_VERSION);
        doc.put("entries", es);
        Path tmp = persistPath.resolveSibling(persistPath.getFileName() + ".tmp");
        try {
            Files.writeString(tmp, Json.write(doc));
            Files.move(tmp, persistPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            // best effort
        }
    }

    // ---- cache primitives ----------------------------------------------------------------------

    private synchronized List<Object> lastGood(String provider, String key) {
        Entry e = entries.get(provider);
        return e != null && e.versionKey().equals(key)
                ? new ArrayList<>(e.models())
                : null;
    }

    synchronized List<Object> freshHit(String provider, String key, long now) {
        Entry e = entries.get(provider);
        if (e == null || !e.versionKey().equals(key)) {
            return null;
        }
        long age = Math.max(0, now - e.fetchedAtMs());
        return age < STALE_AFTER_MS ? new ArrayList<>(e.models()) : null;
    }

    private synchronized void store(String provider, String key, List<Object> models,
            long now) {
        entries.put(provider, new Entry(key, now, new ArrayList<>(models)));
        persistLocked();
    }

    /** Test-only seeding of an entry. */
    synchronized void storeForTest(String provider, String key, List<Object> models,
            long at) {
        store(provider, key, models, at);
    }

    private synchronized Negative negativeReason(String provider, String key, long now) {
        Negative n = negative.get(provider);
        if (n == null || !n.versionKey().equals(key) || now < n.failedAtMs()) {
            return null;
        }
        return now - n.failedAtMs() < NEGATIVE_TTL_MS ? n : null;
    }

    private synchronized void storeNegative(String provider, String key, String reason,
            String kind, long now) {
        negative.put(provider, new Negative(key, now, reason, kind));
    }

    private synchronized void clearNegative(String provider) {
        negative.remove(provider);
    }

    private static String slot(String provider, String key) {
        return provider + "\u0000" + key;
    }

    private void recordOutcome(String provider, String key, Fetch f,
            long now) {
        // A finisher for a replaced installed selection records nothing.
        if (key.startsWith("installed-") && !key.equals(installedKey(provider))) {
            return;
        }
        if (f.models() != null) {
            clearNegative(provider);
            if (!f.models().isEmpty()) {
                store(provider, key, f.models(), now);
            }
        } else {
            String reason = f.warning() != null ? f.warning() : "model discovery for '" + provider + "' failed";
            storeNegative(provider, key, reason, f.warningKind(), now);
        }
    }

    private Resolved failureFallback(String provider, String key, String reason,
            String kind) {
        List<Object> models = lastGood(provider, key);
        if (models != null) {
            return new Resolved(models, true, reason + "; serving last known model list", kind);
        }
        return new Resolved(null, false, reason, kind);
    }

    /** {@code resolve_with_cache}: the single cache policy. */
    Resolved resolveWithCache(String provider, String key, boolean force,
            long now, Supplier<Fetch> fetch) {
        if (!force) {
            List<Object> fresh = freshHit(provider, key, now);
            if (fresh != null) {
                return new Resolved(fresh, false, null, null);
            }
            Negative n = negativeReason(provider, key, now);
            if (n != null) {
                return failureFallback(provider, key, n.reason(), n.kind());
            }
            List<Object> last = lastGood(provider, key);
            if (last != null) {
                spawnBackgroundRefresh(provider, key, now, fetch);
                return new Resolved(last, true, "cached model list for '" + provider + "' is stale; refreshing in the background", null);
            }
        }
        CompletableFuture<Fetch> cell;
        boolean owner = false;
        synchronized (inflight) {
            cell = inflight.get(slot(provider, key));
            if (cell == null) {
                cell = new CompletableFuture<>();
                inflight.put(slot(provider, key), cell);
                owner = true;
            }
        }
        if (owner) {
            Fetch f;
            try {
                f = fetch.get();
            } catch (RuntimeException e) {
                f = new Fetch(null, "model discovery for '" + provider + "' failed: " + e.getMessage(), null);
            }
            recordOutcome(provider, key, f, now);
            cell.complete(f);
        }
        Fetch fetched = cell.join();
        finishInflight(provider, key, cell);
        if (key.startsWith("installed-") && !key.equals(installedKey(provider))) {
            return new Resolved(null, false, INSTALLED_SOURCE_CHANGED, null);
        }
        if (fetched.models() != null) {
            return new Resolved(new ArrayList<>(fetched.models()), false, fetched.warning(), null);
        }
        String reason = fetched.warning() != null ? fetched.warning() : "model discovery for '" + provider + "' failed";
        return failureFallback(provider, key, reason, fetched.warningKind());
    }

    private void finishInflight(String provider, String key, CompletableFuture<Fetch> cell) {
        synchronized (inflight) {
            inflight.remove(slot(provider, key), cell);
        }
    }

    private void spawnBackgroundRefresh(String provider, String key, long now,
            Supplier<Fetch> fetch) {
        CompletableFuture<Fetch> cell;
        synchronized (inflight) {
            if (inflight.containsKey(slot(provider, key))) {
                return;
            }
            cell = new CompletableFuture<>();
            inflight.put(slot(provider, key), cell);
        }
        Thread.ofVirtual()
                .name("models-refresh")
                .start(
                        () -> {
                            long started = System.nanoTime();
                            Fetch f;
                            try {
                                refreshPermits.acquire();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                cell.complete(new Fetch(null, "model discovery for '" + provider + "' was interrupted", null));
                                finishInflight(provider, key, cell);
                                return;
                            }
                            try {
                                var run = CompletableFuture.supplyAsync(fetch, Thread::startVirtualThread);
                                try {
                                    f = run.get(BACKGROUND_REFRESH_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                                } catch (TimeoutException e) {
                                    run.cancel(true);
                                    f = new Fetch(null, "model discovery for '" + provider + "' timed out after " + BACKGROUND_REFRESH_TIMEOUT.toSeconds() + "s", null);
                                } catch (Exception e) {
                                    f = new Fetch(null, "model discovery for '" + provider + "' failed", null);
                                }
                            } finally {
                                refreshPermits.release();
                            }
                            recordOutcome(provider, key, f, now + (System.nanoTime() - started) / 1_000_000);
                            cell.complete(f);
                            finishInflight(provider, key, cell);
                        });
    }

    // ---- cache readers -------------------------------------------------------------------------

    /**
     * {@code cached_default_model}: the {@code isDefault} row of a provider's
     * last-good entry under its current key (probe-free).
     */
    String cachedDefaultModel(String provider) {
        return cachedRowId(provider, true);
    }

    /**
     * {@code cached_catalog_rows} for a bare provider: the last-good rows
     * under the current version key, or null. Profile slots are not cached
     * by this port.
     */
    List<Map<String, Object>> cachedCatalogRows(String provider) {
        Source source = source(provider);
        if (source == null) {
            return null;
        }
        List<Object> rows = lastGood(provider, versionKey(source));
        if (rows == null) {
            return null;
        }
        var out = new ArrayList<Map<String, Object>>();
        for (Object row : rows) {
            if (row instanceof Map<?, ?> m && m.get("id") instanceof String id) {
                var r = new LinkedHashMap<String, Object>();
                r.put("id", id);
                r.put("displayName", m.get("name") instanceof String n ? n : id);
                out.add(r);
            }
        }
        return out;
    }

    /** {@code cached_default_or_first_model}. */
    String cachedDefaultOrFirstModel(String provider) {
        String d = cachedRowId(provider, true);
        return d != null ? d : cachedRowId(provider, false);
    }

    private String cachedRowId(String provider, boolean marked) {
        Source source = source(provider);
        if (source == null) {
            return null;
        }
        String entryKey;
        String id = null;
        synchronized (this) {
            Entry e = entries.get(provider);
            if (e == null) {
                return null;
            }
            entryKey = e.versionKey();
            for (Object row : e.models()) {
                if (row instanceof Map<?, ?> m && (!marked || Boolean.TRUE.equals(m.get("isDefault")))) {
                    id = m.get("id") instanceof String s ? s : null;
                    break;
                }
            }
        }
        return id != null && entryKey.equals(versionKey(source))
                ? id
                : null;
    }

    /**
     * {@code cached_catalog_claims}: whether the provider's current entry
     * names {@code bareId}, or null without evidence.
     */
    Boolean cachedCatalogClaims(String provider, String bareId) {
        Source source = source(provider);
        if (source == null) {
            return null;
        }
        String key = versionKey(source);
        synchronized (this) {
            Entry e = entries.get(provider);
            if (e == null || !e.versionKey().equals(key)) {
                return null;
            }
            for (Object row : e.models()) {
                if (row instanceof Map<?, ?> m && m.get("id") instanceof String id && rowIdMatches(provider, id, bareId)) {
                    return true;
                }
            }
            return false;
        }
    }

    static boolean rowIdMatches(String provider, String rowId, String bareId) {
        if (rowId.equals(bareId)) {
            return true;
        }
        int colon = rowId.indexOf(':');
        return colon >= 0 && rowId.substring(0, colon).equals(provider) && rowId.substring(colon + 1).equals(bareId);
    }

    /** {@code cached_effort_levels}: the first cached effort list for a model. */
    List<String> cachedEffortLevels(String modelId) {
        String scoped = null;
        String bare = modelId;
        int colon = modelId.indexOf(':');
        if (colon >= 0 && source(modelId.substring(0, colon)) != null) {
            scoped = modelId.substring(0, colon);
            bare = modelId.substring(colon + 1);
        }
        Map<String, Entry> snapshot;
        synchronized (this) {
            snapshot = new LinkedHashMap<>(entries);
        }
        for (Source s : SOURCES) {
            if (scoped != null && !scoped.equals(s.id())) {
                continue;
            }
            Entry e = snapshot.get(s.id());
            if (e == null || !e.versionKey().equals(versionKey(s))) {
                continue;
            }
            for (Object row : e.models()) {
                if (row instanceof Map<?, ?> m && m.get("id") instanceof String id && rowIdMatches(s.id(), id, bare)) {
                    if (m.get("effortLevels") instanceof List<?> l) {
                        var levels = new ArrayList<String>();
                        for (Object o : l) {
                            if (o instanceof String str) {
                                levels.add(str);
                            }
                        }
                        if (!levels.isEmpty()) {
                            return levels;
                        }
                    }
                    break;
                }
            }
        }
        return null;
    }

    // ---- sources -------------------------------------------------------------------------------

    /** One registered provider model source. */
    record Source(String id) {}

    static final List<Source> SOURCES = List.of(
            new Source("antigravity"),
            new Source("auggie"),
            new Source("cortex"),
            new Source("claude-code"),
            new Source("codex"),
            new Source("pi"),
            new Source("droid"),
            new Source("opencode"),
            new Source("grok"),
            new Source("cursor"),
            new Source("dsh"),
            new Source("unsloth"));

    static Source source(String id) {
        for (Source s : SOURCES) {
            if (s.id().equals(id)) {
                return s;
            }
        }
        return null;
    }

    private String pathOverride(String provider) {
        if (settings != null && settings.effective("providers.paths") instanceof Map<?, ?> m && m.get(provider) instanceof String s) {
            return s;
        }
        return null;
    }

    static String sha256Key(String prefix, Path path) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(path.toString()
                    .getBytes(StandardCharsets.UTF_8));
            return prefix + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String npxPackage(String provider) {
        Map<String, Object> p = ProviderService.provider(provider);
        return p != null && p.get("npxOnlyPackage") instanceof String s
                ? s
                : null;
    }

    /** The source's cache version key. */
    String versionKey(Source s) {
        return switch (s.id()) {
            case "antigravity" -> {
                Path bin = ProviderDiscovery.findProviderBinary("antigravity", "agy", pathOverride("antigravity"));
                yield bin == null ? "antigravity-agy-v1:missing" : sha256Key("antigravity-agy-v1:", bin);
            }
            case "cursor" -> {
                Path bin = ProviderDiscovery.findProviderBinary("cursor", "cursor-agent", pathOverride("cursor"));
                yield bin == null ? "cursor-executable-v1:missing" : sha256Key("cursor-executable-v1:", bin);
            }
            case "auggie" -> AUGGIE_CATALOG_VERSION;
            case "claude-code", "codex" -> {
                String key = installedKey(s.id());
                yield key != null ? key : "installed-unobserved";
            }
            case "pi" -> {
                String pkg = npxPackage(s.id());
                yield pkg == null ? "" : pkg;
            }
            default -> "";
        };
    }

    static String gatedReason(String provider) {
        Map<String, Object> p = ProviderService.provider(provider);
        return p == null ? "provider config missing" : ProviderService.gatedReason(p);
    }

    /** Probe the provider (no cache). */
    Fetch fetch(String provider) {
        return switch (provider) {
            case "cortex" -> {
                String reason = gatedReason("cortex");
                yield new Fetch(new ArrayList<>(),
                        reason == null ? null : "Cortex not available (" + reason + ")", null);
            }
            case "droid" -> {
                String reason = gatedReason("droid");
                if (reason != null) {
                    yield new Fetch(new ArrayList<>(), "Droid not available (" + reason + ")", null);
                }
                yield fetchDroid();
            }
            case "opencode" -> fetchOpencode();
            case "grok" -> fetchGrok();
            case "pi" -> fetchPi();
            case "cursor" -> fetchCursor(ProviderDiscovery.findProviderBinary("cursor", "cursor-agent", pathOverride("cursor")));
            case "antigravity" -> fetchAntigravity(ProviderDiscovery.findProviderBinary("antigravity", "agy", pathOverride("antigravity")));
            case "claude-code", "codex" -> {
                try {
                    yield fetchInstalledAt(provider, installedModelCommand(provider), null);
                } catch (Unavailable u) {
                    yield new Fetch(null, provider + ": " + u.getMessage(), u.kind);
                }
            }
            case "unsloth" -> UnslothCatalog.fetch();
            case "auggie" -> new Fetch(null, "auggie CLI unavailable or returned no models", null);
            case "dsh" -> ProviderDiscovery.findProviderBinary("dsh", "dsh", pathOverride("dsh")) == null ? Fetch.unavailable("dsh", "dsh binary not found") : Fetch.unavailable("dsh", "model discovery is not available in this daemon yet");
            default -> Fetch.unavailable(provider, "no dynamic model source");
        };
    }

    static Fetch finish(String provider, List<Map<String, Object>> rows, ProbeError err) {
        if (err == null) {
            return Fetch.ok(rows);
        }
        return new Fetch(null, provider + ": " + err.getMessage(),
                err.timedOut() ? TIMEOUT : null);
    }

    private static Fetch probe(String provider, Command cmd,
            Function<Object, List<Map<String, Object>>> extract, boolean authMapped) {
        try {
            return Fetch.ok(AdapterProbe.runAcpProbe(cmd, extract));
        } catch (ProbeError e) {
            if (authMapped && e.authRequired()) {
                return Fetch.unavailable(provider, "authentication required");
            }
            return finish(provider, null, e);
        }
    }

    Fetch fetchPi() {
        Path npx = ProviderDiscovery.findNpx();
        if (npx == null) {
            return Fetch.unavailable("pi", "npx not found; cannot run the pinned pi-acp adapter");
        }
        return probe("pi", Command.npx(npx, npxPackage("pi")), v -> ProviderModelParse.parseAcpModels(v, "pi"),
                false);
    }

    Fetch fetchDroid() {
        Path bin = ProviderDiscovery.findProviderBinary("droid", "droid", null);
        if (bin == null) {
            return Fetch.unavailable("droid", "droid binary not found");
        }
        var cmd = Command.binary(bin, List.of("exec", "--output-format", "acp"));
        return probe("droid", cmd, v -> ProviderModelParse.parseAcpModels(v, "droid"), true);
    }

    Fetch fetchCursor(Path bin) {
        if (bin == null) {
            return Fetch.unavailable("cursor", "cursor-agent binary not found");
        }
        var cmd = Command.binary(bin, List.of("acp"))
                .env("FORCE_COLOR", "0")
                .env("NO_COLOR", "1");
        try {
            return Fetch.ok(AdapterProbe.runMethodProbe(cmd, "cursor/list_available_models", ProviderModelParse::parseCursorAvailableModels));
        } catch (ProbeError e) {
            if (e.authRequired()) {
                return Fetch.unavailable("cursor", "authentication required");
            }
            return finish("cursor", null, e);
        }
    }

    // ---- installed CLIs (Claude Code, Codex) ------------------------------------------------

    static final String INSTALLED_SOURCE_CHANGED = "installed CLI or authentication/configuration changed during model discovery; refresh again";

    /**
     * One installed selection: when it was observed, its cache key, its command
     * or failure.
     */
    private record Selection(long observedNanos, String key, Command cmd,
            Unavailable err) {}

    private final Map<String, Selection> installed = new HashMap<>();
    private final Map<String, ReentrantLock> installedLocks = new ConcurrentHashMap<>();

    static boolean isInstalledCli(String provider) {
        return Cli.forProvider(provider) != null;
    }

    String installedKey(String provider) {
        synchronized (installed) {
            Selection s = installed.get(provider);
            return s == null ? null : s.key();
        }
    }

    static String unavailableKey(String provider, String kind) {
        return kind == null ? "installed-unavailable:" + provider : "installed-unavailable:" + provider + ":" + kind;
    }

    /** {@code missing_one_shot_adapter_message}. */
    static String missingAdapterMessage(String provider) {
        return provider.equals("codex") ? "Codex requires Node.js with npx to run the pinned codex-acp adapter. Install Node.js (with npm) on the daemon host and try again." : provider + ": no adapter could be resolved (binary not found and npx unavailable)";
    }

    /** {@code guard_npx_version}: npm 7.7+ (permissive when the probe fails). */
    static String staleNpxReason(Path npx) {
        String out = ProviderDiscovery.cachedVersion(npx);
        long[] found = out == null ? null : ProviderDiscovery.parseCliVersion(out);
        if (found == null) {
            return null;
        }
        long[] min = {7, 7, 0};
        for (int i = 0; i < 3; i++) {
            int c = Long.compareUnsigned(found[i], min[i]);
            if (c > 0) {
                return null;
            }
            if (c < 0) {
                Path node = ProviderDiscovery.findNode();
                return "invalid input: npx at "
                        + npx
                        + " is npm "
                        + found[0]
                        + "."
                        + found[1]
                        + "."
                        + found[2]
                        + ", which cannot run the pinned adapter — npm 7.7+ is required"
                        + (node == null ? "" : " while the detected node is " + node)
                        + ". Remove the stale global npm/npx, or put the Node installation's bin directory ahead of it on PATH, so npx comes from the same Node as node.";
            }
        }
        return null;
    }

    /**
     * {@code installed_model_command}: the one-shot launch, prepared for the
     * catalog.
     */
    static Command installedModelCommand(String provider) throws Unavailable {
        Map<String, Object> config = ProviderService.provider(provider);
        if (config == null) {
            throw new Unavailable("unknown provider", null);
        }
        boolean codex = provider.equals("codex");
        Path npx = codex ? ProviderDiscovery.findCodexNpx() : ProviderDiscovery.findNpx();
        String pkg = npxPackage(provider);
        if (npx == null || pkg == null) {
            throw new Unavailable(missingAdapterMessage(provider), PREREQUISITE_MISSING);
        }
        var cmd = Command.npx(npx, pkg).args(ProviderArgs.buildArgs(config, Inputs.of(null)));
        ProviderArgs.buildEnvForSpawn(config, null, null, null, true, null).forEach(cmd::env);
        if (codex) {
            cmd.env("CODEX_CONFIG", InstalledCli.CODEX_SUBAGENT_POLICY_CONFIG);
        } else {
            cmd.sessionMeta = claudeProbeSessionMeta();
        }
        String stale = staleNpxReason(npx);
        if (stale != null) {
            throw new Unavailable(stale, null);
        }
        return AdapterProbe.prepareInstalledCatalog(cmd);
    }

    /**
     * {@code one_shot_session_shape("claude-code", "", None,
     * OneShotTools::None)}'s meta.
     */
    static Map<String, Object> claudeProbeSessionMeta() {
        var options = new LinkedHashMap<String, Object>();
        options.put("tools", new ArrayList<>());
        options.put("settingSources", new ArrayList<>(List.of("user")));
        options.put("strictMcpConfig", true);
        var claude = new LinkedHashMap<String, Object>();
        claude.put("options", options);
        var meta = new LinkedHashMap<String, Object>();
        meta.put("systemPrompt", "You are a text-only utility answering a single request. Reply with the requested output and nothing else.");
        meta.put("claudeCode", claude);
        return meta;
    }

    /** {@code fetch_installed_models_at}. */
    Fetch fetchInstalledAt(String provider, Command cmd, String key) {
        List<Map<String, Object>> rows = null;
        ProbeError err = null;
        try {
            rows = provider.equals("codex") ? AdapterProbe.runAcpProbe(cmd, ProviderModelParse::parseCodexAcpModels) : AdapterProbe.runAcpProbe(cmd, v -> ProviderModelParse.parseAcpModels(v, "claude-code"));
        } catch (ProbeError e) {
            err = e;
        }
        if (!AdapterProbe.installedStillCurrent(cmd)) {
            synchronized (installed) {
                Selection s = installed.get(provider);
                if (s != null && s.key().equals(key)) {
                    installed.remove(provider);
                }
            }
            return Fetch.unavailable(provider, INSTALLED_SOURCE_CHANGED);
        }
        return finish(provider, rows, err);
    }

    /** {@code resolve_installed_for} (Default configuration). */
    Resolved resolveInstalled(String provider, boolean force) {
        long requested = System.nanoTime();
        var lock = installedLocks.computeIfAbsent(provider, k -> new ReentrantLock());
        Selection selection;
        lock.lock();
        try {
            Selection prior;
            synchronized (installed) {
                prior = installed.get(provider);
            }
            if (prior != null
                    && (prior.observedNanos() - requested >= 0 || (!force && System.nanoTime() - prior.observedNanos() < 60_000_000_000L))) {
                selection = prior;
            } else {
                Command cmd = null;
                Unavailable err = null;
                try {
                    cmd = installedModelCommand(provider);
                } catch (Unavailable e) {
                    err = e;
                }
                String key = cmd != null ? AdapterProbe.installedKey(cmd) : null;
                if (key == null) {
                    key = unavailableKey(provider, err == null ? null : err.kind);
                }
                selection = new Selection(System.nanoTime(), key, cmd, err);
                synchronized (installed) {
                    installed.put(provider, selection);
                }
                if (prior != null && prior.cmd() != null && prior.cmd().prepared != null) {
                    var old = prior.cmd().prepared;
                    // An in-flight probe may still run in the old folders; release them later.
                    Thread.ofVirtual().start(() -> {
                        try {
                            Thread.sleep(Duration.ofMinutes(5));
                        } catch (InterruptedException ignored) {
                            // release now
                        }
                        old.release();
                    });
                }
            }
        } finally {
            lock.unlock();
        }
        String key = selection.key();
        Selection sel = selection;
        Resolved r = resolveWithCache(provider, key, force, nowMs(),
                () -> sel.err() != null ? new Fetch(null, sel.err().getMessage(),
                        sel.err().kind)
                        : fetchInstalledAt(provider, sel.cmd(), key));
        if (!key.equals(installedKey(provider))) {
            return new Resolved(null, false, INSTALLED_SOURCE_CHANGED, null);
        }
        return r;
    }

    /**
     * {@code isolated_codex_home}: a fresh private {@code CODEX_HOME} with the
     * user's {@code auth.json} and a minimal {@code config.toml} seed (model
     * routing and provider transport only; never MCP servers or hooks).
     */
    static Path isolatedCodexHome(Path userDir) throws IOException {
        Path dir;
        try {
            dir = Files.createTempDirectory("intentd-codex-home-", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException e) {
            dir = Files.createTempDirectory("intentd-codex-home-");
        }
        if (userDir != null) {
            Path auth = userDir.resolve("auth.json");
            if (Files.isRegularFile(auth)) {
                try {
                    Files.copy(auth, dir.resolve("auth.json"));
                } catch (IOException e) {
                    LOG.warning("failed to seed auth.json into isolated CODEX_HOME (probe will run logged-out): " + e);
                }
            }
            String seed = CodexSeed.minimalConfigSeed(userDir.resolve("config.toml"));
            if (seed != null) {
                try {
                    Files.writeString(dir.resolve("config.toml"), seed);
                } catch (IOException e) {
                    LOG.warning("failed to seed minimal config.toml into isolated CODEX_HOME (probe will use adapter presets): " + e);
                }
            }
        }
        return dir;
    }

    Fetch fetchAntigravity(Path bin) {
        if (bin == null) {
            return Fetch.unavailable("antigravity", "agy binary not found");
        }
        Path dir;
        try {
            dir = isolatedAntigravityDir();
        } catch (IOException e) {
            return Fetch.unavailable("antigravity", "failed to spawn adapter: failed to create isolated antigravity probe dir: " + FileService.ioText(e));
        }
        try {
            String reason = AgyCli.ensureCurrent(bin);
            if (reason != null) {
                return Fetch.unavailable("antigravity", "failed to spawn adapter: " + reason);
            }
            var cmd = Command.binary(bin, List.of("acp", "--gemini-dir", dir.toString()));
            return probe("antigravity", cmd, v -> ProviderModelParse.parseAcpConfigOptionModels(v, "antigravity"), true);
        } finally {
            AdapterProbe.deleteTree(dir);
        }
    }

    static Path isolatedAntigravityDir() throws IOException {
        Path dir;
        try {
            dir = Files.createTempDirectory("intentd-antigravity-probe-", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } catch (UnsupportedOperationException e) {
            dir = Files.createTempDirectory("intentd-antigravity-probe-");
        }
        Path home = ProviderDiscovery.home();
        if (home != null) {
            Path user = home.resolve(".gemini").resolve("antigravity-cli");
            for (String rel : List.of("antigravity-oauth-token", "cache/acp-auth-state.json")) {
                Path src = user.resolve(rel);
                if (Files.isRegularFile(src)) {
                    Path dst = dir.resolve("antigravity-cli").resolve(rel);
                    try {
                        Files.createDirectories(dst.getParent(), PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
                        Files.write(dst, Files.readAllBytes(src), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                        Files.setPosixFilePermissions(dst, PosixFilePermissions.fromString("rw-------"));
                    } catch (IOException | UnsupportedOperationException e) {
                        LOG.warning("failed to seed antigravity auth file into isolated probe dir: " + rel);
                    }
                }
            }
        }
        return dir;
    }

    // ---- CLI sources ---------------------------------------------------------------------------

    /** {@code ProviderCli}: an installed CLI, else its pinned npm package via npx. */
    record ProviderCli(Path program, List<String> prefix, boolean npx) {
        static ProviderCli resolve(String provider) {
            Map<String, Object> p = ProviderService.provider(provider);
            if (p == null) {
                return null;
            }
            Path bin = ProviderDiscovery.findProviderBinary(provider, (String) p.get("command"), null);
            if (bin != null) {
                return new ProviderCli(bin, List.of(), false);
            }
            if (!(p.get("fallbackNpxPackage") instanceof String pkg)) {
                return null;
            }
            Path npx = ProviderDiscovery.findNpx();
            return npx == null ? null : new ProviderCli(npx, AdapterProbe.npxRunArgs(pkg), true);
        }

        List<String> argv(String... args) {
            var out = new ArrayList<String>();
            out.add(program.toString());
            out.addAll(prefix);
            out.addAll(List.of(args));
            return out;
        }

        Duration timeout(Duration installed) {
            return npx ? (NPX_CLI_TIMEOUT.compareTo(installed) > 0 ? NPX_CLI_TIMEOUT : installed) : installed;
        }

        Map<String, String> env() {
            return Map.of("PATH", ProviderDiscovery.spawnPath(program));
        }
    }

    static Path neutralCwd() {
        Path home = ProviderDiscovery.home();
        if (home != null
                && home.isAbsolute()
                && Files.isReadable(home)
                && Files.isDirectory(home)) {
            return home;
        }
        return Path.of(System.getProperty("java.io.tmpdir"));
    }

    Fetch fetchOpencode() {
        ProviderCli cli = ProviderCli.resolve("opencode");
        if (cli == null) {
            return Fetch.unavailable("opencode", "opencode binary not found");
        }
        CliOutput out;
        try {
            out = AdapterProbe.runCli(cli.argv("models"), cli.env(), neutralCwd(),
                    cli.timeout(OPENCODE_CLI_TIMEOUT));
        } catch (IOException e) {
            return Fetch.unavailable("opencode", "failed to run opencode models: " + FileService.ioText(e));
        }
        if (out == null) {
            return Fetch.unavailable("opencode", "opencode models timed out");
        }
        if (out.status() != 0) {
            return Fetch.unavailable("opencode", "opencode models exited with " + AdapterProbe.exitStatusText(out.status()) + ": " + AdapterProbe.stderrTail(out.stderr()));
        }
        var models = ProviderModelParse.parseOpencodeModels(out.stdout());
        return models.isEmpty() ? Fetch.unavailable("opencode", "no models reported") : Fetch.ok(models);
    }

    Fetch fetchGrok() {
        ProviderCli cli = ProviderCli.resolve("grok");
        if (cli == null) {
            return Fetch.unavailable("grok", "grok binary not found");
        }
        CliOutput out;
        try {
            out = AdapterProbe.runCli(cli.argv("models"), cli.env(), neutralCwd(),
                    cli.timeout(GROK_CLI_TIMEOUT));
        } catch (IOException e) {
            return Fetch.unavailable("grok", "failed to run grok models: " + FileService.ioText(e));
        }
        if (out == null) {
            return Fetch.unavailable("grok", "grok models timed out");
        }
        return grokOutcome(out.stdout(), out.status(), out.stderr());
    }

    static Fetch grokOutcome(String stdout, int status, String stderr) {
        var parsed = GrokModels.parseCommandOutput(stdout);
        if (Boolean.FALSE.equals(parsed.authenticated())) {
            return Fetch.unavailable("grok", "authentication required");
        }
        var rows = GrokModels.wireRows(parsed.models());
        if (!rows.isEmpty()) {
            return Fetch.ok(rows);
        }
        if (status == 0) {
            return Fetch.unavailable("grok", "no models reported");
        }
        return Fetch.unavailable("grok", "grok models exited with " + AdapterProbe.exitStatusText(status) + ": " + AdapterProbe.stderrTail(stderr));
    }

    // ---- models.list ---------------------------------------------------------------------------

    static Map<String, Object> staticResponse(String provider, String warning) {
        var out = new LinkedHashMap<String, Object>();
        out.put("providerId", provider);
        out.put("models", new ArrayList<>());
        out.put("source", "static");
        out.put("warning", warning);
        return out;
    }

    static void insertWarningKind(Map<String, Object> out, String kind) {
        if (kind != null && out.containsKey("warning")) {
            out.put("warningKind", kind);
        }
    }

    private boolean orchestrator() {
        return settings != null && "orchestrator".equals(settings.effective("daemon.mode"));
    }

    /** {@code models_list_op}. */
    Map<String, Object> list(String providerId, boolean force) {
        if (orchestrator()) {
            var empty = new LinkedHashMap<String, Object>();
            empty.put("models", new ArrayList<>());
            empty.put("source", "static");
            if (providerId != null) {
                empty.put("providerId", providerId);
            }
            return empty;
        }
        if (providerId == null) {
            return auggieList(force, false);
        }
        if (providerId.equals("auggie")) {
            var out = auggieList(force, true);
            out.put("providerId", providerId);
            return out;
        }
        Source source = source(providerId);
        if (source == null) {
            return staticResponse(providerId, "no dynamic model discovery for provider '" + providerId + "'");
        }
        Resolved r;
        ClaudeAccountModels claudeCheck = "claude-code".equals(providerId) ? ClaudeAccountModels.fromEnv(System::getenv) : null;
        if (claudeCheck != null && force) {
            try {
                if (claudeCheck.clearStale(nowMs())) {
                    LOG.info("cleared Claude Code's stale saved account models before the refresh");
                }
            } catch (IOException e) {
                LOG.warning("could not clear Claude Code's stale saved account models: " + e.getMessage());
            }
        }
        if (isInstalledCli(providerId)) {
            r = resolveInstalled(providerId, force);
        } else {
            String key = versionKey(source);
            r = resolveWithCache(providerId, key, force, nowMs(),
                    () -> fetch(providerId));
        }
        if (claudeCheck != null
                && r.warning() == null
                && r.models() != null
                && !r.models().isEmpty()) {
            String w = claudeCheck.warning(nowMs());
            if (w != null) {
                r = new Resolved(r.models(), r.stale(), w,
                        r.warningKind());
            }
        }
        Map<String, Object> out;
        if (r.models() != null) {
            out = new LinkedHashMap<>();
            out.put("providerId", providerId);
            out.put("models", r.models());
            out.put("source", providerId);
            if (r.stale()) {
                out.put("stale", true);
            }
            if (r.warning() != null) {
                out.put("warning", r.warning());
            }
        } else {
            out = staticResponse(providerId,
                    r.warning() != null ? r.warning() : "model discovery for '" + providerId + "' failed");
        }
        insertWarningKind(out, r.warningKind());
        return out;
    }

    private Map<String, Object> auggieList(boolean force, boolean includeFallbackWarning) {
        Resolved r = resolveWithCache("auggie", AUGGIE_CATALOG_VERSION, force, nowMs(),
                () -> fetch("auggie"));
        var out = new LinkedHashMap<String, Object>();
        if (r.models() != null) {
            out.put("models", r.models());
            out.put("source", "auggie");
            if (r.stale()) {
                out.put("stale", true);
                if (r.warning() != null) {
                    out.put("warning", r.warning());
                }
            }
            return out;
        }
        out.put("models", new ArrayList<>());
        out.put("source", "static");
        if (includeFallbackWarning && r.warning() != null) {
            out.put("warning", r.warning());
        }
        return out;
    }

    public void register(Router router) {
        router.register("models.list",
                (p, c) -> {
                    String provider = p.optString("providerId");
                    if (provider != null && SkillService.rustTrim(provider).isEmpty()) {
                        provider = null;
                    }
                    return list(provider, Boolean.TRUE.equals(p.raw().get("forceRefresh")));
                });
    }
}
