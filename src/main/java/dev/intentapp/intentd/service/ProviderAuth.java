package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.AdapterProbe.CliOutput;
import dev.intentapp.intentd.service.AdapterProbe.Command;
import dev.intentapp.intentd.service.AdapterProbe.ProbeError;
import dev.intentapp.intentd.service.AdapterProbe.Unavailable;
import dev.intentapp.intentd.service.InstalledCli.Bundled;
import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.InstalledCli.Runtime;

/**
 * Provider sign-in probes for {@code host.providerAuthStatus}
 * ({@code provider_auth.rs}): one probe per provider (the CLI's auth check
 * with exit-code, JSON or model-list semantics, or an ACP handshake), run in
 * parallel with a per-probe timeout, cached for 60 s and single-flighted;
 * {@code force} bypasses the cache read. Not-installed providers are not
 * probed ({@code authenticated: null}); Codex and Claude Code fall back to
 * Intent's bundled CLI when it is installed.
 *
 * <p>Named profiles and Default configurations with saved environment are
 * probed under their overlay ({@link #profileStatus}). Port difference: an
 * npm package that would run
 * through npx (opencode) is not probed when not installed.
 */
final class ProviderAuth {
    static final List<String> PROVIDERS = List.of("auggie", "claude-code", "codex", "opencode", "droid", "grok",
            "pi", "antigravity", "cursor", "dsh");
    static final Duration CLI_TIMEOUT = Duration.ofSeconds(8);
    static final Duration OPENCODE_TIMEOUT = Duration.ofSeconds(10);
    static final long CACHE_TTL_NANOS = 60_000_000_000L;
    static final String CURSOR_STORED_LOGIN_NOTE = "Using the stored Cursor login. CURSOR_API_KEY is also set; Cursor uses the stored login while it exists.";

    private ProviderAuth() {}

    enum Probe {
        AUTHENTICATED,
        NOT_AUTHENTICATED,
        UNKNOWN,
        FAILED,
        TIMED_OUT;

        Boolean status() {
            return this == AUTHENTICATED
                    ? Boolean.TRUE
                    : this == NOT_AUTHENTICATED ? Boolean.FALSE : null;
        }
    }

    record Verdict(Boolean authenticated, Map<String, Object> identity, String note) {
        static final Verdict UNKNOWN = new Verdict(null, null, null);

        static Verdict plain(Boolean b) {
            return new Verdict(b, null, null);
        }
    }

    // ------------------------------------------------------------ cache

    private record Cached(long at, Verdict verdict) {}

    private static final Map<String, Cached> CACHE = new ConcurrentHashMap<>();
    private static final Map<String, CompletableFuture<Verdict>> INFLIGHT = new ConcurrentHashMap<>();
    private static final Map<String, Long> DEMOTIONS = new ConcurrentHashMap<>();

    static Verdict fresh(String key) {
        Cached c = CACHE.get(key);
        return c != null && System.nanoTime() - c.at < CACHE_TTL_NANOS
                ? c.verdict
                : null;
    }

    /** {@code demote_auth_verdict}: an authoritative runtime sign-out. */
    static void demote(String key) {
        synchronized (DEMOTIONS) {
            DEMOTIONS.merge(key, 1L, Long::sum);
            CACHE.put(key,
                    new Cached(System.nanoTime(), Verdict.plain(false)));
        }
    }

    /** {@code promote_auth_verdict}: a runtime sign-in proof. */
    static void promote(String key) {
        synchronized (DEMOTIONS) {
            DEMOTIONS.merge(key, 1L, Long::sum);
            Verdict prior = fresh(key);
            CACHE.put(
                    key,
                    new Cached(
                            System.nanoTime(),
                            new Verdict(true, prior == null ? null : prior.identity,
                                    prior == null ? null : prior.note)));
        }
    }

    /** {@code resolve_cached}: single-flighted; a demotion during the probe wins. */
    static Verdict resolveCached(String key, Supplier<Verdict> probe) {
        return resolveCachedFor(key, key, probe);
    }

    /**
     * {@code resolve_cached_for} (#4785): single-flighted probe for
     * {@code cacheKey} that also tracks the runtime demotion epoch of
     * {@code baseKey}. If a demotion/promotion lands mid-flight on either key,
     * the stale verdict is discarded; otherwise {@code cacheKey} is populated
     * and any stale pre-login demotion on {@code baseKey} is cleared.
     */
    static Verdict resolveCachedFor(String cacheKey, String baseKey, Supplier<Verdict> probe) {
        var mine = new CompletableFuture<Verdict>();
        CompletableFuture<Verdict> cell = INFLIGHT.putIfAbsent(cacheKey, mine);
        if (cell == null) {
            cell = mine;
            long cacheEpoch;
            long baseEpoch;
            synchronized (DEMOTIONS) {
                cacheEpoch = DEMOTIONS.getOrDefault(cacheKey, 0L);
                baseEpoch = DEMOTIONS.getOrDefault(baseKey, 0L);
            }
            Verdict v;
            try {
                v = probe.get();
            } catch (RuntimeException e) {
                v = Verdict.UNKNOWN;
            }
            synchronized (DEMOTIONS) {
                if (DEMOTIONS.getOrDefault(cacheKey, 0L) != cacheEpoch || DEMOTIONS.getOrDefault(baseKey, 0L) != baseEpoch) {
                    Verdict f = fresh(baseKey);
                    if (f == null && !cacheKey.equals(baseKey)) {
                        f = fresh(cacheKey);
                    }
                    v = f == null ? Verdict.UNKNOWN : f;
                } else {
                    CACHE.put(cacheKey, new Cached(System.nanoTime(), v));
                    if (!cacheKey.equals(baseKey)) {
                        CACHE.remove(baseKey);
                    }
                }
            }
            mine.complete(v);
            INFLIGHT.remove(cacheKey, mine);
            return v;
        }
        try {
            return cell.join();
        } catch (RuntimeException e) {
            return Verdict.UNKNOWN;
        }
    }

    // ------------------------------------------------------- commands

    static Map<String, Object> config(String id) {
        return ProviderService.provider(id);
    }

    @SuppressWarnings("unchecked")
    static List<String> authArgs(String id) {
        Map<String, Object> cfg = config(id);
        if (cfg != null && cfg.get("authCheckArgs") instanceof List<?> l) {
            return (List<String>) l;
        }
        return List.of();
    }

    /**
     * {@code probe_command}'s env: the enhanced PATH, then credentials the
     * daemon lacks.
     */
    static Map<String, String> probeEnv(Path program, boolean claude, boolean gapFill) {
        var env = new LinkedHashMap<String, String>();
        if (gapFill) {
            var creds = PathUtils.loginShellCredentials().env();
            for (var e : creds.entrySet()) {
                if (System.getenv(e.getKey()) != null) {
                    continue;
                }
                if (claude && !Cli.CLAUDE.acceptsEnv(e.getKey())) {
                    continue;
                }
                env.put(e.getKey(), e.getValue());
            }
        }
        env.put("PATH", ProviderDiscovery.spawnPath(program));
        return env;
    }

    private interface Run {
        CliOutput run() throws IOException;
    }

    private static CliOutput run(Path program, List<String> args, Map<String, String> env,
            Path cwd, Duration timeout)
            throws IOException {
        Path dir = cwd != null ? cwd : ModelCatalog.neutralCwd();
        var argv = new ArrayList<String>();
        argv.add(program.toString());
        argv.addAll(args);
        if (PROFILE.isBound()) {
            var full = new TreeMap<String, String>(System.getenv());
            full.putAll(env);
            PROFILE.get().applyTo(full);
            return AdapterProbe.runCli(argv, full, dir, timeout, true);
        }
        return AdapterProbe.runCli(argv, env, dir, timeout);
    }

    /**
     * The profile a sign-in probe runs under ({@code probe_provider}'s
     * {@code profile}): its overlay applies above the probe's environment.
     */
    static final ScopedValue<ProfileEnv> PROFILE = ScopedValue.newInstance();

    /** The profile's set values, for an ACP probe's overlay. */
    private static Command underProfile(Command cmd) {
        if (PROFILE.isBound()) {
            var overlay = new LinkedHashMap<String, String>();
            for (var e : PROFILE.get().entries()) {
                if (e.value() != null) {
                    overlay.put(e.key(), e.value());
                }
            }
            cmd.overlay = overlay;
        }
        return cmd;
    }

    /**
     * A variable as the probe sees it: the profile's value when it controls
     * the key (null when it unsets it), else the daemon's, else the login
     * shell's.
     */
    private static String probeVar(String key, Map<String, String> creds) {
        if (PROFILE.isBound() && PROFILE.get().controls(key)) {
            for (var e : PROFILE.get().entries()) {
                if (e.key().equals(key)) {
                    return e.value();
                }
            }
        }
        String v = System.getenv(key);
        return v != null ? v : creds.get(key);
    }

    /** {@code CURSOR_CREDENTIAL_STORE_ENV}. */
    static final String CURSOR_CREDENTIAL_STORE_ENV = "AGENT_CLI_CREDENTIAL_STORE";

    /**
     * {@code profile_auth_cache_key}: the reference plus the settings
     * fingerprint.
     */
    static String profileKey(ProfileEnv profile) {
        return profile.providerRef() + "#" + profile.fingerprint();
    }

    /**
     * {@code profile_auth_status}: one named profile (or a Default with saved
     * overrides) probed under its overlay and cached under {@link #profileKey},
     * never the base verdict. A missing installation is unknown.
     */
    static Map<String, Object> profileStatus(ProfileEnv profile, boolean force, String override) {
        String reference = profile.providerRef();
        String key = profileKey(profile);
        Verdict cached = force ? null : fresh(key);
        if (cached != null) {
            return entry(reference, cached);
        }
        String base = CompleteOnce.base(reference);
        Path program = base.equals("auggie")
                ? HostService.resolveAuggie(override)
                : PROVIDERS.contains(base) ? probeBinary(base, override) : null;
        if (program == null) {
            Path bundled = bundledProgram(base);
            if (bundled == null) {
                return entry(reference, Verdict.UNKNOWN);
            }
            String fallbackKey = key + "#npx";
            if (!force) {
                Verdict fallbackCached = fresh(fallbackKey);
                if (fallbackCached != null) {
                    return entry(reference, fallbackCached);
                }
            }
            ProfileEnv launch = profile.withApiKeyHome(PathUtils.homeDir());
            Verdict v = resolveCachedFor(fallbackKey, key,
                    () -> ScopedValue.where(PROFILE, launch).call(() -> profileProbe(base, bundled)));
            return entry(reference, v);
        }
        ProfileEnv launch = profile.withApiKeyHome(PathUtils.homeDir());
        Verdict v = resolveCached(key,
                () -> ScopedValue.where(PROFILE, launch).call(() -> profileProbe(base, program)));
        return entry(reference, v);
    }

    private static Verdict profileProbe(String base, Path program) {
        ProfileEnv profile = PROFILE.get();
        boolean apiKey = profile.entries()
                                .stream()
                                .anyMatch(e -> e.key().equals("DEFAULT_AUTH_REQUEST") && "{\"methodId\":\"api-key\"}".equals(e.value()));
        if (base.equals("codex") && apiKey) {
            return Verdict.plain(true);
        }
        if (base.equals("cursor")) {
            Boolean auth = cli(base, program, authArgs(base)).status();
            boolean memory = profile.entries()
                                    .stream()
                                    .anyMatch(e -> e.key().equals(CURSOR_CREDENTIAL_STORE_ENV) && "memory".equals(e.value()));
            String note = Boolean.TRUE.equals(auth) && !memory
                    ? cursorNote(program)
                    : null;
            return new Verdict(auth, null, note);
        }
        if (base.equals("auggie")) {
            List<String> args = authArgs(base);
            return args.isEmpty() ? Verdict.UNKNOWN : Verdict.plain(cli(base, program, args).status());
        }
        return probe(base, program);
    }

    /** {@code could_not_run}. */
    static boolean couldNotRun(int status) {
        return status == 127;
    }

    /** {@code check_provider_auth_cli_with}. */
    static Probe cli(String id, Path program, List<String> args) {
        try {
            switch (id) {
                case "claude-code" -> {
                    return claude(program, args).probe;
                }
                case "grok" -> {
                    CliOutput o = run(program, args, probeEnv(program, false, true), null, CLI_TIMEOUT);
                    if (o == null) {
                        return Probe.TIMED_OUT;
                    }
                    var parsed = GrokModels.parseCommandOutput(o.stdout());
                    return grokOutcome(
                            parsed.authenticated(),
                            parsed.models().isEmpty(),
                            o.status() == 0);
                }
                case "cursor" -> {
                    CliOutput o = run(program, args, probeEnv(program, false, true), null, CLI_TIMEOUT);
                    if (o == null) {
                        return Probe.TIMED_OUT;
                    }
                    if (couldNotRun(o.status())) {
                        return Probe.FAILED;
                    }
                    return cursorOutcome(o.stdout(), o.stderr(), o.status() == 0);
                }
                case "opencode" -> {
                    CliOutput o = run(program, args, probeEnv(program, false, true), ModelCatalog.neutralCwd(),
                            OPENCODE_TIMEOUT);
                    if (o == null) {
                        return Probe.TIMED_OUT;
                    }
                    if (couldNotRun(o.status())) {
                        return Probe.FAILED;
                    }
                    if (o.status() != 0) {
                        return Probe.NOT_AUTHENTICATED;
                    }
                    return opencodeReady(o.stdout()) ? Probe.AUTHENTICATED : Probe.NOT_AUTHENTICATED;
                }
                default -> {
                    CliOutput o = run(program, args, probeEnv(program, false, true), null, CLI_TIMEOUT);
                    if (o == null) {
                        return Probe.TIMED_OUT;
                    }
                    if (o.status() == 0) {
                        return Probe.AUTHENTICATED;
                    }
                    return couldNotRun(o.status()) ? Probe.FAILED : Probe.NOT_AUTHENTICATED;
                }
            }
        } catch (IOException e) {
            return Probe.FAILED;
        }
    }

    static Probe grokOutcome(Boolean marker, boolean modelsEmpty, boolean success) {
        if (Boolean.FALSE.equals(marker)) {
            return Probe.NOT_AUTHENTICATED;
        }
        if (Boolean.TRUE.equals(marker) || !modelsEmpty) {
            return Probe.AUTHENTICATED;
        }
        return success ? Probe.UNKNOWN : Probe.FAILED;
    }

    /** {@code parse_cursor_models_command_output} reduced to its verdict. */
    static Probe cursorOutcome(String stdout, String stderr, boolean success) {
        String out = TerminalText.stripAnsi(stdout);
        String err = TerminalText.stripAnsi(stderr);
        if (AdapterProbe.lowerAscii(out).contains("authentication required") || AdapterProbe.lowerAscii(err).contains("authentication required")) {
            return Probe.NOT_AUTHENTICATED;
        }
        if (success) {
            for (String line : VoiceVocabulary.lines(out)) {
                if (cursorModelRow(line)) {
                    return Probe.AUTHENTICATED;
                }
            }
            return Probe.UNKNOWN;
        }
        return Probe.FAILED;
    }

    static boolean cursorModelRow(String line) {
        var b = new StringBuilder();
        line.codePoints()
            .filter(c ->
                    c != 0x200B
                            && c != 0x200C
                            && c != 0x200D
                            && c != 0x2060
                            && c != 0xFEFF)
            .forEach(b::appendCodePoint);
        String clean = String.join(" ", SkillService.splitWhitespace(b.toString()));
        int sep = clean.indexOf(" - ");
        if (sep < 0) {
            return false;
        }
        String id = clean.substring(0, sep).trim();
        return !id.isEmpty() && id.chars().allMatch(c -> c < 0x80 && (Character.isLetterOrDigit(c) || ".-_[]=,".indexOf(c) >= 0));
    }

    static boolean opencodeReady(String stdout) {
        for (String line : VoiceVocabulary.lines(stdout)) {
            String t = line.trim();
            if (!t.isEmpty() && t.contains("/") && !t.startsWith("#")) {
                return true;
            }
        }
        return false;
    }

    private record ClaudeStatus(Probe probe, Map<String, Object> identity) {}

    /** {@code check_claude_code_auth_cli}: an explicit loggedIn is authoritative. */
    private static ClaudeStatus claude(Path program, List<String> args) {
        CliOutput o;
        try {
            o = run(program, args, probeEnv(program, true, true), null, CLI_TIMEOUT);
        } catch (IOException e) {
            return new ClaudeStatus(Probe.FAILED, null);
        }
        if (o == null) {
            return new ClaudeStatus(Probe.TIMED_OUT, null);
        }
        if (couldNotRun(o.status()) || o.status() > 128) {
            return new ClaudeStatus(Probe.FAILED, null);
        }
        Object parsed;
        try {
            parsed = Json.parse(o.stdout());
        } catch (RuntimeException e) {
            parsed = null;
        }
        Object logged = parsed instanceof Map<?, ?> m ? m.get("loggedIn") : null;
        if (Boolean.TRUE.equals(logged)) {
            return new ClaudeStatus(Probe.AUTHENTICATED, identity((Map<?, ?>) parsed));
        }
        if (Boolean.FALSE.equals(logged)) {
            return new ClaudeStatus(Probe.NOT_AUTHENTICATED, null);
        }
        return new ClaudeStatus(o.status() == 0 ? Probe.UNKNOWN : Probe.FAILED, null);
    }

    static Map<String, Object> identity(Map<?, ?> v) {
        var out = new LinkedHashMap<String, Object>();
        for (String[] k : new String[][] {{"email", "email"}, {"orgName", "orgName"}, {"subscriptionType", "subscriptionType"}}) {
            if (v.get(k[0]) instanceof String s && !s.trim().isEmpty()) {
                out.put(k[1], s.trim());
            }
        }
        return out.isEmpty() ? null : out;
    }

    // --------------------------------------------------- per provider

    /** {@code resolve_probe_binary}. */
    static Path probeBinary(String id, String override) {
        String command = switch (id) {
            case "claude-code" -> "claude";
            case "codex" -> "codex";
            case "opencode" -> "opencode";
            case "droid" -> "droid";
            case "grok" -> "grok";
            case "pi" -> "pi";
            case "antigravity" -> "agy";
            case "cursor" -> "cursor-agent";
            case "dsh" -> "dsh";
            default -> null;
        };
        if (command == null) {
            return null;
        }
        Map<String, Object> cfg = config(id);
        boolean overrideApplies = cfg != null && command.equals(cfg.get("command"));
        return ProviderDiscovery.findProviderBinary(id, command, overrideApplies ? override : null);
    }

    /** {@code probe_provider} for a Default (no profile). */
    static Verdict probe(String id, Path program) {
        switch (id) {
            case "cursor" -> {
                Boolean auth = cli(id, program, authArgs(id)).status();
                String note = Boolean.TRUE.equals(auth) ? cursorNote(program) : null;
                return new Verdict(auth, null, note);
            }
            case "auggie", "codex", "opencode", "grok" -> {
                List<String> args = authArgs(id);
                return args.isEmpty() ? Verdict.UNKNOWN : Verdict.plain(cli(id, program, args).status());
            }
            case "claude-code" -> {
                List<String> args = authArgs(id);
                if (args.isEmpty()) {
                    return Verdict.UNKNOWN;
                }
                ClaudeStatus s = claude(program, args);
                Boolean auth = switch (s.probe) {
                    case AUTHENTICATED -> Boolean.TRUE;
                    case NOT_AUTHENTICATED -> Boolean.FALSE;
                    default -> claudeAcpFallback();
                };
                return new Verdict(auth, s.identity, null);
            }
            case "droid" -> {
                return Verdict.plain(acpAuth(underProfile(Command.binary(program, List.of("exec", "--output-format", "acp"))),
                        "droid", false));
            }
            case "pi" -> {
                Path npx = ProviderDiscovery.findNpx();
                String pkg = ModelCatalog.npxPackage("pi");
                return npx == null || pkg == null
                        ? Verdict.UNKNOWN
                        : Verdict.plain(acpAuth(Command.npx(npx, pkg), "pi", true));
            }
            case "antigravity" -> {
                return Verdict.plain(antigravity(program));
            }
            case "dsh" -> {
                return Verdict.plain(dshKeyKnown());
            }
            default -> {
                return Verdict.UNKNOWN;
            }
        }
    }

    /**
     * droid / pi: a non-empty model list, an auth error, else unknown (pi:
     * empty is out).
     */
    static Boolean acpAuth(Command cmd, String provider, boolean emptyIsSignedOut) {
        try {
            var models = AdapterProbe.runAcpProbe(cmd, v -> ProviderModelParse.parseAcpModels(v, provider));
            if (!models.isEmpty()) {
                return true;
            }
            return emptyIsSignedOut ? Boolean.FALSE : null;
        } catch (ProbeError e) {
            if (e.code != null && ProviderModelParse.isAuthRequiredError(e.code, e.rpcMessage)) {
                return false;
            }
            return emptyIsSignedOut && "empty".equals(e.kind) ? Boolean.FALSE : null;
        }
    }

    /** {@code probe_claude_code_auth}: only an auth-required error is conclusive. */
    static Boolean claudeAcpFallback() {
        try {
            Command cmd = underProfile(ModelCatalog.installedModelCommand("claude-code"));
            AdapterProbe.runAcpProbe(cmd, v -> ProviderModelParse.parseAcpModels(v, "claude-code"));
            return null;
        } catch (ProbeError e) {
            return e.code != null && ProviderModelParse.isAuthRequiredError(e.code, e.rpcMessage)
                    ? Boolean.FALSE
                    : null;
        } catch (RuntimeException | Unavailable e) {
            return null;
        }
    }

    /** {@code probe_antigravity_auth}: a session id proves the sign-in. */
    static Boolean antigravity(Path bin) {
        Path dir;
        try {
            dir = ModelCatalog.isolatedAntigravityDir();
        } catch (IOException e) {
            return null;
        }
        try {
            if (AgyCli.ensureCurrent(bin) != null) {
                return null;
            }
            var rows = AdapterProbe.runAcpProbe(Command.binary(bin, List.of("acp", "--gemini-dir", dir.toString())),
                    v ->
                            v instanceof Map<?, ?> m && m.get("sessionId") instanceof String s && !s.isEmpty()
                                    ? List.of(Map.of("ok", true))
                                    : List.of());
            return rows.isEmpty() ? null : Boolean.TRUE;
        } catch (ProbeError e) {
            return e.code != null && ProviderModelParse.isAuthRequiredError(e.code, e.rpcMessage)
                    ? Boolean.FALSE
                    : null;
        } finally {
            AdapterProbe.deleteTree(dir);
        }
    }

    /** {@code cursor_stored_login_note}. */
    static String cursorNote(Path program) {
        var creds = PathUtils.loginShellCredentials().env();
        String daemonKey = System.getenv("CURSOR_API_KEY");
        boolean keyPresent = daemonKey != null && !daemonKey.isEmpty()
                || creds.get("CURSOR_API_KEY") != null && !creds.get("CURSOR_API_KEY").isEmpty();
        if (!keyPresent) {
            return null;
        }
        try {
            CliOutput o = run(program, List.of("status", "--format", "json"), probeEnv(program, false, true), null,
                    CLI_TIMEOUT);
            if (o == null) {
                return null;
            }
            if (Json.parse(TerminalText.stripAnsi(o.stdout())) instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("hasAccessToken"))) {
                return CURSOR_STORED_LOGIN_NOTE;
            }
        } catch (IOException | RuntimeException e) {
            return null;
        }
        return null;
    }

    // -------------------------------------------------------------- dsh

    /** {@code api_key_known_in} for the Default launch environment. */
    static boolean dshKeyKnown() {
        var creds = PathUtils.loginShellCredentials().env();
        String key = probeVar("DEEPSEEK_API_KEY", creds);
        if (key != null && !key.trim().isEmpty()) {
            return true;
        }
        String home = probeVar("HOME", creds);
        if (home == null) {
            return false;
        }
        String dshHome = probeVar("DSH_HOME", creds);
        Path dir = dshHome != null && !dshHome.trim().isEmpty() && Path.of(dshHome.trim()).isAbsolute()
                ? Path.of(dshHome.trim())
                : Path.of(home).resolve(".dsh");
        return homeHasApiKey(dir);
    }

    static boolean homeHasApiKey(Path dshHome) {
        String yaml = read(dshHome.resolve(".credentials.yaml"));
        if (yaml != null && credentialsYamlHasKey(yaml, "DEEPSEEK_API_KEY")) {
            return true;
        }
        String env = read(dshHome.resolve(".env"));
        return env != null && dotenvHasKey(env, "DEEPSEEK_API_KEY");
    }

    private static String read(Path p) {
        try {
            return Files.readString(p);
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    static String unquote(String value) {
        int hash = value.indexOf(" #");
        String v = (hash >= 0 ? value.substring(0, hash) : value).trim();
        if (v.length() >= 2 && v.startsWith("\"") && v.endsWith("\"")) {
            v = v.substring(1, v.length() - 1);
        } else if (v.length() >= 2 && v.startsWith("'") && v.endsWith("'")) {
            v = v.substring(1, v.length() - 1);
        }
        return v.trim();
    }

    private static boolean namesKey(String k, String v, String key) {
        return unquote(k.trim()).equals(key) && !unquote(v.trim()).isEmpty();
    }

    static boolean credentialsYamlHasKey(String doc, String key) {
        var lines = new ArrayList<String>();
        for (String line : VoiceVocabulary.lines(doc)) {
            String t = SkillService.rustTrimStart(line);
            if (!t.isEmpty() && !t.startsWith("#")) {
                lines.add(line);
            }
        }
        boolean versioned = false;
        for (String line : lines) {
            if (!line.startsWith(" ")
                    && !line.startsWith("\t")
                    && line.contains(":")
                    && unquote(line.substring(0, line.indexOf(':')).trim()).equals("version")) {
                versioned = true;
            }
        }
        if (!versioned) {
            for (String line : lines) {
                int c = line.indexOf(':');
                if (!line.startsWith(" ")
                        && !line.startsWith("\t")
                        && c >= 0
                        && namesKey(line.substring(0, c), line.substring(c + 1), key)) {
                    return true;
                }
            }
            return false;
        }
        boolean inRefs = false;
        Integer childIndent = null;
        for (String line : lines) {
            int indent = line.length() - SkillService.rustTrimStart(line).length();
            if (indent == 0) {
                inRefs = false;
                childIndent = null;
                int c = line.indexOf(':');
                if (c < 0 || !unquote(line.substring(0, c).trim()).equals("refs")) {
                    continue;
                }
                String v = line.substring(c + 1).trim();
                if (v.startsWith("{")) {
                    String flow = v.substring(1);
                    int close = flow.indexOf('}');
                    if (close >= 0) {
                        flow = flow.substring(0, close);
                    }
                    for (String pair : flow.split(",", -1)) {
                        int pc = pair.indexOf(':');
                        if (pc >= 0 && namesKey(pair.substring(0, pc), pair.substring(pc + 1), key)) {
                            return true;
                        }
                    }
                } else {
                    inRefs = v.isEmpty() || v.startsWith("#");
                }
                continue;
            }
            if (childIndent == null) {
                childIndent = indent;
            }
            if (!inRefs || childIndent != indent) {
                continue;
            }
            String t = SkillService.rustTrimStart(line);
            int c = t.indexOf(':');
            if (c >= 0 && namesKey(t.substring(0, c), t.substring(c + 1), key)) {
                return true;
            }
        }
        return false;
    }

    static boolean dotenvHasKey(String doc, String key) {
        for (String raw : VoiceVocabulary.lines(doc)) {
            String line = raw.trim();
            if (line.startsWith("export ")) {
                line = line.substring("export ".length());
            }
            int eq = line.indexOf('=');
            if (eq >= 0 && line.substring(0, eq)
                               .trim()
                               .equals(key)
                    && !unquote(line.substring(eq + 1).trim()).isEmpty()) {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------ entry point

    /** The bundled Codex / Claude Code CLI when it is installed, else null. */
    static Path bundledProgram(String id) {
        Cli cli = switch (id) {
            case "codex" -> Cli.CODEX;
            case "claude-code" -> Cli.CLAUDE;
            default -> null;
        };
        String spec = cli == null ? null : ProviderDiscovery.bundledSpec(id);
        Path home = PathUtils.homeDir();
        if (spec == null || home == null) {
            return null;
        }
        try {
            Runtime r = Bundled.existing(Bundled.rootIn(home), cli, spec);
            return r == null ? null : r.path();
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** {@code resolve_auth_status}. */
    static Verdict resolve(String id, boolean force, String override) {
        if (id.equals("auggie")) {
            // checkAuggie parity: a configured override (context.auggiePath, then providers.paths.auggie) that
            // exists, else ~/.augment, the auggie-path marker and the enhanced PATH; the registry's `token print`
            // decides by exit code alone (its output is the session secret and is never read).
            if (!force) {
                Verdict cached = fresh(id);
                if (cached != null) {
                    return cached;
                }
            }
            Path auggie = HostService.resolveAuggie(override);
            if (auggie == null) {
                return Verdict.UNKNOWN;
            }
            return resolveCached(id, () -> probe(id, auggie));
        }
        if (!force) {
            Verdict cached = fresh(id);
            if (cached != null) {
                return cached;
            }
        }
        Path program = probeBinary(id, override);
        if (program == null) {
            Path bundled = bundledProgram(id);
            if (bundled == null) {
                return Verdict.UNKNOWN;
            }
            String key = id + "#npx";
            if (!force) {
                Verdict cached = fresh(key);
                if (cached != null) {
                    return cached;
                }
            }
            return resolveCachedFor(key, id, () -> {
                if (authArgs(id).isEmpty()) {
                    return Verdict.UNKNOWN;
                }
                if (id.equals("claude-code")) {
                    ClaudeStatus s = claude(bundled, authArgs(id));
                    return new Verdict(s.probe.status(), s.identity, null);
                }
                return Verdict.plain(cli(id, bundled, authArgs(id)).status());
            });
        }
        return resolveCached(id, () -> probe(id, program));
    }

    static Map<String, Object> entry(String id, Verdict v) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("authenticated", v.authenticated);
        if (v.identity != null) {
            m.put("identity", v.identity);
        }
        if (v.note != null) {
            m.put("statusNote", v.note);
        }
        return m;
    }

    /** {@code provider_auth_status}: probes in parallel, rows in the fixed order. */
    static Map<String, Object> status(String providerId, boolean force, Map<String, String> paths) {
        List<String> selected;
        if (providerId != null) {
            if (!PROVIDERS.contains(providerId)) {
                throw new IllegalArgumentException("Unknown providerId: " + providerId);
            }
            selected = List.of(providerId);
        } else {
            selected = PROVIDERS;
        }
        var futures = new ArrayList<CompletableFuture<Verdict>>();
        for (String id : selected) {
            Map<String, Object> cfg = config(id);
            String key = cfg == null ? id : ProviderLaunch.primaryBinaryProviderId(cfg);
            String override = paths.get(key);
            futures.add(CompletableFuture.supplyAsync(() -> resolve(id, force, override), Thread::startVirtualThread));
        }
        var rows = new ArrayList<Object>();
        for (int i = 0; i < selected.size(); i++) {
            Verdict v;
            try {
                v = futures.get(i).join();
            } catch (RuntimeException e) {
                v = Verdict.UNKNOWN;
            }
            rows.add(entry(selected.get(i), v));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("providers", rows);
        return out;
    }

    static Map<String, String> paths(SettingsService settings) {
        var out = new HashMap<String, String>();
        if (settings != null && settings.effective("providers.paths") instanceof Map<?, ?> m) {
            m.forEach((k, v) -> {
                if (k instanceof String key && v instanceof String val && !SkillService.rustTrim(val).isEmpty()) {
                    out.put(key, val);
                }
            });
        }
        return out;
    }
}
