package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.logging.Logger;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.CliEnv.CodexEnvNames;

/**
 * intentd's installed-CLI launch context ({@code intent_providers::installed_cli}
 * + {@code intent_services::installed_cli} + {@code bundled_cli}): Codex and
 * Claude Code run the user's installed CLI through the pinned ACP adapter,
 * with only the CLI's own, network and runtime variables (plus the login
 * shell's captured credentials) passed through; a missing or too-old CLI is
 * replaced by Intent's bundled copy, installed with npm under
 * {@code ~/.local/share/intent/providers/bundled-cli}.
 */
final class InstalledCli {
    private InstalledCli() {}

    private static final Logger LOG = Logger.getLogger(InstalledCli.class.getName());

    static final String CODEX_SUBAGENT_POLICY_CONFIG = "{\"agents\":{\"enabled\":false},\"features\":{\"multi_agent\":false,\"multi_agent_v2\":false}}";

    /** {@code InstalledCli}. */
    enum Cli {
        CODEX("codex", "codex", "CODEX_PATH"),
        CLAUDE("claude-code", "claude", "CLAUDE_CODE_EXECUTABLE");

        final String providerId;
        final String command;
        final String pathEnv;

        Cli(String providerId, String command, String pathEnv) {
            this.providerId = providerId;
            this.command = command;
            this.pathEnv = pathEnv;
        }

        static Cli forProvider(String providerId) {
            return switch (providerId) {
                case "codex" -> CODEX;
                case "claude-code" -> CLAUDE;
                default -> null;
            };
        }

        boolean acceptsEnv(String key) {
            boolean own = this == CODEX ? CliEnv.isCodexCliEnv(key) : CliEnv.isClaudeCliEnv(key);
            return own || CliEnv.CLI_NETWORK_ENV.contains(key) || CliEnv.CLI_RUNTIME_ENV.contains(key);
        }

        String displayName() {
            return this == CODEX ? "Codex" : "Claude Code";
        }

        String missingMessage() {
            return "Install " + command + " on the execution host and make it available on PATH, then retry.";
        }
    }

    /** {@code DiscoveryError}. */
    static final class DiscoveryError extends Exception {
        final boolean cliMissing;

        DiscoveryError(String message, boolean cliMissing) {
            super(message, null, false, false);
            this.cliMissing = cliMissing;
        }
    }

    /** {@code InstalledCliRuntime}: a CLI and its resolved executable. */
    record Runtime(Cli cli, Path path) {
        static Runtime resolve(Cli cli) {
            return resolveIn(PathUtils.enhancedPathDirs(), cli);
        }

        static Runtime resolveIn(List<Path> dirs, Cli cli) {
            var abs = new ArrayList<Path>();
            for (Path d : dirs) {
                abs.add(d.toAbsolutePath());
            }
            Path found = ProviderDiscovery.findInDirs(abs, cli.command);
            return found == null ? null : new Runtime(cli, found);
        }

        /** {@code environment}: the CLI's own variables plus its path pin. */
        TreeMap<String, String> environment(Map<String, String> captured, Map<String, String> inherited, CodexEnvNames names) {
            var env = new TreeMap<String, String>();
            for (var source : List.of(captured, inherited)) {
                source.forEach((k, v) -> {
                    if (cli.acceptsEnv(k) || (cli == Cli.CODEX && names.contains(k))) {
                        env.put(k, v);
                    }
                });
            }
            env.keySet().removeIf(this::reserved);
            env.put(cli.pathEnv, path.toString());
            if (cli == Cli.CODEX) {
                env.put("CODEX_CONFIG", CODEX_SUBAGENT_POLICY_CONFIG);
            }
            return env;
        }

        boolean reserved(String key) {
            return ModelNames.asciiEqIgnoreCase(key, "CODEX_PATH")
                    || ModelNames.asciiEqIgnoreCase(key, "CLAUDE_CODE_EXECUTABLE")
                    || (cli == Cli.CODEX && ModelNames.asciiEqIgnoreCase(key, "CODEX_CONFIG"));
        }

        /** {@code identity}: the observed version plus the executable's file identity. */
        Identity identity(String version) throws IOException {
            String v = SkillService.rustTrim(version);
            if (v.isEmpty()) {
                throw new IOException("installed CLI version is empty");
            }
            if (!PathUtils.isExecutableFile(path)) {
                throw new IOException("installed CLI is no longer executable");
            }
            Path target = path.toRealPath();
            long length = Files.size(target);
            FileTime modified = Files.getLastModifiedTime(target);
            Object dev = null;
            Object ino = null;
            Object ctime = null;
            try {
                dev = Files.getAttribute(target, "unix:dev");
                ino = Files.getAttribute(target, "unix:ino");
                ctime = Files.getAttribute(target, "unix:ctime");
            } catch (UnsupportedOperationException | IllegalArgumentException e) {
                // not a unix file system
            }
            return new Identity(cli, path, target, length, modified.toString(),
                    v, Objects.toString(dev)
                            + ":"
                            + Objects.toString(ino)
                            + ":"
                            + Objects.toString(ctime));
        }
    }

    /** {@code InstalledCliIdentity}. */
    record Identity(
            Cli cli,
            Path entry,
            Path target,
            long length,
            String modified,
            String version,
            String unix) {}

    // ---- context ---------------------------------------------------------------------------------

    private static final byte[] SALT = new byte[16];

    static {
        new SecureRandom().nextBytes(SALT);
    }

    /** A process-private hash (intentd's random-state {@code private_hash}). */
    static String privateHash(Object... parts) {
        try {
            var md = MessageDigest.getInstance("SHA-256");
            md.update(SALT);
            for (Object p : parts) {
                byte[] b = (p instanceof byte[] bytes ? bytes : String.valueOf(p).getBytes(StandardCharsets.UTF_8));
                md.update(Long.toString(b.length).getBytes(StandardCharsets.UTF_8));
                md.update((byte) 0);
                md.update(b);
            }
            return HexFormat.of().formatHex(md.digest(), 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** {@code InstalledContext}: the runtime and the exact environment it runs in. */
    static final class Context {
        Runtime runtime;
        TreeMap<String, String> env;
        String contextKey;
        CodexEnvNames names;
        Runtime host;

        Context copy() {
            var c = new Context();
            c.runtime = runtime;
            c.env = new TreeMap<>(env);
            c.contextKey = contextKey;
            c.names = names.copy();
            c.host = host;
            return c;
        }

        static Context withRuntime(Runtime runtime) {
            var creds = PathUtils.loginShellCredentials();
            var inherited = new TreeMap<>(System.getenv());
            var overlay = runtime.environment(creds.env(), inherited, creds.codexNames());
            var c = new Context();
            c.runtime = runtime;
            c.env = inherited;
            c.env.putAll(overlay);
            c.names = creds.codexNames().copy();
            return c;
        }

        static Context discover(Cli cli) throws DiscoveryError {
            Runtime r = Runtime.resolve(cli);
            if (r == null) {
                throw new DiscoveryError(cli.missingMessage(), true);
            }
            return withRuntime(r);
        }

        /** {@code discover_or_bundled}. */
        static Context discoverOrBundled(Cli cli, boolean install) throws DiscoveryError {
            DiscoveryError missing;
            try {
                return discover(cli);
            } catch (DiscoveryError e) {
                if (!e.cliMissing) {
                    throw e;
                }
                missing = e;
            }
            Path home = PathUtils.homeDir();
            Runtime runtime;
            try {
                runtime = Bundled.forMissing(cli, home, install);
            } catch (IOException e) {
                throw new DiscoveryError(missing.getMessage() + " " + e.getMessage(), true);
            }
            return withRuntime(runtime);
        }

        String nonempty(String key) {
            String v = env.get(key);
            return v == null || v.isEmpty()
                    ? null
                    : v;
        }

        Path home() {
            String h = nonempty("HOME");
            if (h == null) {
                h = nonempty("USERPROFILE");
            }
            return h == null ? null : Path.of(h);
        }

        Path codexHome() {
            String h = nonempty("CODEX_HOME");
            if (h != null) {
                return Path.of(h);
            }
            return home() == null ? null : home().resolve(".codex");
        }

        Context withCatalogFingerprint() throws IOException {
            contextKey = contextKey(runtime.cli(), env, names);
            return this;
        }

        /** {@code apply}: the context's environment under the command's own overrides. */
        void apply(Map<String, String> target, Map<String, String> overrides) {
            target.clear();
            target.putAll(env);
            target.putAll(overrides);
            applySelection(target);
        }

        void applySelection(Map<String, String> target) {
            target.keySet().removeIf(runtime::reserved);
            target.put(runtime.cli().pathEnv, runtime.path().toString());
            if (runtime.cli() == Cli.CODEX) {
                target.put("CODEX_CONFIG", CODEX_SUBAGENT_POLICY_CONFIG);
            }
        }

        String validateLaunchVersion(String version) {
            var r = ProviderDiscovery.requirement(runtime.cli().providerId);
            if (r == null) {
                return null;
            }
            if (Boolean.FALSE.equals(ProviderDiscovery.versionOk(r, version))) {
                String name = runtime.cli().displayName();
                return "Installed "
                        + name
                        + " CLI "
                        + version
                        + " is below the required minimum "
                        + r.minimum()[0]
                        + "."
                        + r.minimum()[1]
                        + "."
                        + r.minimum()[2]
                        + " (adapter declares "
                        + r.range()
                        + "). Upgrade "
                        + name
                        + " on the execution host and retry.";
            }
            return null;
        }

        private Context withBundled(Runtime bundled) throws IOException {
            var next = copy();
            next.host = host != null ? host : runtime;
            next.env.put(bundled.cli().pathEnv, bundled.path().toString());
            next.runtime = bundled;
            if (next.contextKey != null) {
                next.withCatalogFingerprint();
            }
            return next;
        }

        /** The observed identity and version of a launch. */
        record Observed(Identity identity, String version) {}

        /**
         * {@code observe}: {@code <cli> --version} under the launch's exact
         * environment and folder (3 s, 4 KiB).
         */
        Observed observe(Map<String, String> launchEnv, Path cwd) throws IOException {
            var pb = new ProcessBuilder(runtime.path().toString(), "--version")
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectError(Redirect.DISCARD);
            pb.environment().clear();
            pb.environment().putAll(launchEnv);
            if (cwd != null) {
                pb.directory(cwd.toFile());
            }
            Process p;
            try {
                p = pb.start();
            } catch (IOException e) {
                throw new IOException("installed CLI version check could not start");
            }
            var out = CompletableFuture.supplyAsync(
                    () -> {
                        try (InputStream in = p.getInputStream()) {
                            return in.readNBytes(4097);
                        } catch (IOException e) {
                            return null;
                        }
                    },
                    Thread::startVirtualThread);
            byte[] bytes;
            try {
                if (!p.waitFor(3, TimeUnit.SECONDS)) {
                    McpService.reapProcess(p);
                    throw new IOException("installed CLI version check timed out");
                }
                bytes = out.get(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                McpService.reapProcess(p);
                throw new IOException("installed CLI version check timed out");
            } catch (Exception e) {
                McpService.reapProcess(p);
                throw new IOException("installed CLI version read failed");
            }
            p.descendants().forEach(ProcessHandle::destroyForcibly);
            if (bytes == null) {
                throw new IOException("installed CLI version read failed");
            }
            if (bytes.length > 4096) {
                throw new IOException("installed CLI version output exceeds the limit");
            }
            if (p.exitValue() != 0) {
                throw new IOException("installed CLI version check exited unsuccessfully");
            }
            String text = new String(bytes, StandardCharsets.UTF_8);
            String version = SkillService.rustTrim(text);
            if (version.isEmpty() || version.chars().anyMatch(Character::isISOControl) || !Arrays.equals(text.getBytes(StandardCharsets.UTF_8), bytes)) {
                throw new IOException("installed CLI returned an invalid version");
            }
            try {
                return new Observed(runtime.identity(version), version);
            } catch (IOException e) {
                throw new IOException("installed CLI changed or disappeared");
            }
        }

        /**
         * {@code select_launch}: observe the CLI; a confirmed-old installed CLI
         * switches to Intent's bundled copy (Claude falls back to the installed
         * CLI when the bundled install fails).
         */
        Observed selectLaunch(Map<String, String> launchEnv, Path cwd) throws IOException {
            Observed observed = observe(launchEnv, cwd);
            if (host != null) {
                String bad = validateLaunchVersion(observed.version());
                if (bad != null) {
                    throw new IOException(bad);
                }
                return observed;
            }
            Cli cli = runtime.cli();
            String bundledSpec = Bundled.fallbackFor(cli, observed.version());
            if (bundledSpec == null) {
                String bad = validateLaunchVersion(observed.version());
                if (bad != null) {
                    throw new IOException(bad);
                }
                return observed;
            }
            String reason = Objects.requireNonNullElse(validateLaunchVersion(observed.version()), "");
            Path root = home() == null ? null : Bundled.rootIn(home());
            Runtime installed;
            try {
                if (root == null) {
                    throw new IOException("the launch environment has no absolute home directory");
                }
                installed = Bundled.ensure(root, cli, bundledSpec);
            } catch (IOException e) {
                if (cli == Cli.CLAUDE) {
                    LOG.warning("could not install Intent's bundled Claude Code CLI; launching the installed CLI: " + e.getMessage());
                    return observed;
                }
                throw new IOException(reason + " Intent could not install its bundled " + bundledSpec + " instead: " + e.getMessage());
            }
            Context next = withBundled(installed);
            this.runtime = next.runtime;
            this.env = next.env;
            this.contextKey = next.contextKey;
            this.host = next.host;
            var probeEnv = new TreeMap<>(launchEnv);
            applySelection(probeEnv);
            Observed again = observe(probeEnv, cwd);
            String bad = validateLaunchVersion(again.version());
            if (bad != null) {
                throw new IOException(bad);
            }
            return again;
        }

        /** {@code key}: the catalog cache key for an observed identity. */
        String key(Identity identity) {
            if (contextKey == null) {
                return null;
            }
            String adapter = ModelCatalog.npxPackage(runtime.cli().providerId);
            return "installed-v1:" + privateHash(adapter, identity, contextKey);
        }

        /**
         * {@code still_current}: nothing about the launch changed since it was
         * prepared.
         */
        boolean stillCurrent(Identity identity, Map<String, String> launchEnv, Path cwd) {
            try {
                Context current = discoverOrBundled(runtime.cli(), false).withCatalogFingerprint();
                if (host != null) {
                    if (!current.runtime.equals(host)) {
                        return false;
                    }
                    Observed v = current.observe(launchEnv, cwd);
                    if (Bundled.fallbackFor(runtime.cli(), v.version()) == null) {
                        return false;
                    }
                    current = current.withBundled(runtime);
                }
                if (!current.runtime.equals(runtime) || !Objects.equals(current.contextKey, contextKey)) {
                    return false;
                }
                return observe(launchEnv, cwd)
                        .identity()
                        .equals(identity);
            } catch (DiscoveryError | IOException e) {
                return false;
            }
        }
    }

    // ---- catalog fingerprint ---------------------------------------------------------------------

    private static byte[] boundedConfig(Path path) throws IOException {
        if (!Files.exists(path)) {
            return null;
        }
        if (!Files.isRegularFile(path)) {
            throw new IOException("installed CLI authentication/configuration is not a regular file");
        }
        try (InputStream in = Files.newInputStream(path)) {
            byte[] data = in.readNBytes(1024 * 1024 + 1);
            if (data.length > 1024 * 1024) {
                throw new IOException("installed CLI configuration exceeds the inspection limit");
            }
            return data;
        } catch (NoSuchFileException e) {
            return null;
        } catch (IOException e) {
            if (e.getMessage() != null && e.getMessage().startsWith("installed CLI")) {
                throw e;
            }
            throw new IOException("cannot read installed CLI authentication/configuration");
        }
    }

    private static Object canonical(Object v) {
        if (v instanceof Map<?, ?> m) {
            var sorted = new TreeMap<String, Object>();
            m.forEach((k, val) -> sorted.put(String.valueOf(k), canonical(val)));
            return new LinkedHashMap<>(sorted);
        }
        if (v instanceof List<?> l) {
            return l.stream()
                    .map(InstalledCli::canonical)
                    .toList();
        }
        return v;
    }

    static byte[] claudeStateProjection(byte[] bytes) {
        Object state;
        try {
            state = Json.parse(new String(bytes, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            return bytes;
        }
        if (!(state instanceof Map<?, ?> m)) {
            return bytes;
        }
        var projection = new LinkedHashMap<String, Object>();
        for (String key : List.of("oauthAccount", "primaryApiKey", "customApiKeyResponses")) {
            if (!m.containsKey(key)) {
                continue;
            }
            Object value = m.get(key);
            if (value instanceof Map<?, ?> account) {
                var copy = new LinkedHashMap<String, Object>();
                account.forEach((k, v) -> {
                    if (!String.valueOf(k).endsWith("FetchedAt")) {
                        copy.put(String.valueOf(k), v);
                    }
                });
                value = copy;
            }
            projection.put(key, canonical(value));
        }
        return ("claude-state-v1:" + Json.write(projection)).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * {@code context_key}: the environment plus every auth/config file the CLI
     * reads.
     */
    static String contextKey(Cli cli, Map<String, String> env, CodexEnvNames names) throws IOException {
        Function<String, String> nonempty = k -> {
            String v = env.get(k);
            return v == null || v.isEmpty()
                    ? null
                    : v;
        };
        String h = nonempty.apply("HOME") != null ? nonempty.apply("HOME") : nonempty.apply("USERPROFILE");
        Path home = h == null ? null : Path.of(h);
        var files = new ArrayList<Path>();
        var claudeState = new ArrayList<Path>();
        if (cli == Cli.CODEX) {
            Path root = nonempty.apply("CODEX_HOME") != null
                    ? Path.of(nonempty.apply("CODEX_HOME"))
                    : home == null ? null : home.resolve(".codex");
            if (root != null) {
                files.add(root.resolve("auth.json"));
                files.add(root.resolve("config.toml"));
            }
            files.add(Path.of("/etc/codex/config.toml"));
        } else {
            Path root = nonempty.apply("CLAUDE_CONFIG_DIR") != null
                    ? Path.of(nonempty.apply("CLAUDE_CONFIG_DIR"))
                    : home == null ? null : home.resolve(".claude");
            if (root != null) {
                files.add(root.resolve(".credentials.json"));
                files.add(root.resolve("settings.json"));
                claudeState.add(root.resolve(".claude.json"));
            }
            if (home != null) {
                claudeState.add(home.resolve(".claude.json"));
                files.add(home.resolve(".aws/credentials"));
                files.add(home.resolve(".aws/config"));
                files.add(home.resolve(".config/gcloud/application_default_credentials.json"));
            }
        }
        for (String key : List.of(
                "AWS_SHARED_CREDENTIALS_FILE",
                "AWS_CONFIG_FILE",
                "GOOGLE_APPLICATION_CREDENTIALS",
                "AWS_WEB_IDENTITY_TOKEN_FILE",
                "AZURE_FEDERATED_TOKEN_FILE",
                "AZURE_CLIENT_CERTIFICATE_PATH",
                "CLAUDE_CODE_CLIENT_CERT",
                "CLAUDE_CODE_CLIENT_KEY")) {
            if ((cli.acceptsEnv(key) || names.contains(key)) && nonempty.apply(key) != null) {
                files.add(Path.of(nonempty.apply(key)));
            }
        }
        var parts = new ArrayList<Object>();
        parts.add(Json.write(new TreeMap<>(env)));
        for (Path p : claudeState) {
            byte[] data = boundedConfig(p);
            parts.add(p.toString());
            parts.add(data == null ? "<none>" : claudeStateProjection(data));
        }
        for (Path p : files) {
            byte[] data = boundedConfig(p);
            parts.add(p.toString());
            parts.add(data == null ? "<none>" : data);
        }
        return privateHash(parts.toArray());
    }

    // ---- bundled CLI ---------------------------------------------------------------------------

    /** {@code bundled_cli}: Intent's npm-installed copy of a CLI. */
    static final class Bundled {
        private Bundled() {}

        static final Duration INSTALL_TIMEOUT = Duration.ofSeconds(600);
        static final Duration VERIFY_TIMEOUT = Duration.ofSeconds(60);
        static final String READY = ".intent-bundled-ready";
        static final String LOCK = ".install.lock";
        static final int KEEP_VERSIONS = 3;
        static final int STDERR_TAIL = 600;
        private static final ReentrantLock INSTALL = new ReentrantLock();

        static Path rootIn(Path home) {
            return home.isAbsolute() ? home.resolve(".local/share/intent/providers/bundled-cli") : null;
        }

        /**
         * {@code bundled_fallback}: the bundled spec when the installed CLI is
         * too old.
         */
        static String fallbackFor(Cli cli, String version) {
            var r = ProviderDiscovery.requirement(cli.providerId);
            if (r == null || !Boolean.FALSE.equals(ProviderDiscovery.versionOk(r, version))) {
                return null;
            }
            return ProviderDiscovery.bundledSpec(cli.providerId);
        }

        static String[] split(String spec) {
            int at = spec.lastIndexOf('@');
            return new String[] {spec.substring(0, at), spec.substring(at + 1)};
        }

        static Path versionDir(Path root, String spec) {
            String[] pv = split(spec);
            String pkg = pv[0].startsWith("@") ? pv[0].substring(1) : pv[0];
            var sb = new StringBuilder();
            for (int i = 0; i < pkg.length(); i++) {
                char c = pkg.charAt(i);
                boolean keep = (c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9')
                        || c == '-'
                        || c == '.';
                sb.append(keep ? c : '_');
            }
            return root.resolve(sb.toString()).resolve(pv[1]);
        }

        static Runtime complete(Path dir, Cli cli, String spec) {
            try {
                if (!SkillService.rustTrim(Files.readString(dir.resolve(READY))).equals(spec)) {
                    return null;
                }
            } catch (IOException e) {
                return null;
            }
            return Runtime.resolveIn(List.of(dir.resolve("node_modules").resolve(".bin")), cli);
        }

        static Runtime existing(Path root, Cli cli, String spec) {
            return complete(versionDir(root, spec), cli, spec);
        }

        static Runtime forMissing(Cli cli, Path home, boolean install) throws IOException {
            String spec = ProviderDiscovery.bundledSpec(cli.providerId);
            if (spec == null) {
                throw new IOException("Intent has no bundled copy of this CLI.");
            }
            Path root = home == null ? null : rootIn(home);
            if (root == null) {
                throw new IOException("Intent's bundled CLI needs an absolute home directory.");
            }
            if (install) {
                try {
                    return ensure(root, cli, spec);
                } catch (IOException e) {
                    throw new IOException("Intent could not install its bundled " + spec + ": " + e.getMessage());
                }
            }
            Runtime r = existing(root, cli, spec);
            if (r == null) {
                throw new IOException("Intent's bundled " + spec + " is not installed yet.");
            }
            return r;
        }

        static Path findNpm() {
            Path npx = ProviderDiscovery.findNpx();
            if (npx == null || npx.getParent() == null) {
                return null;
            }
            Path npm = npx.getParent().resolve("npm");
            return PathUtils.isExecutableFile(npm) ? npm : null;
        }

        static String tail(String text) {
            String t = SkillService.rustTrim(text);
            int count = t.codePointCount(0, t.length());
            return count > STDERR_TAIL ? t.substring(t.offsetByCodePoints(0, count - STDERR_TAIL - 1)) : t;
        }

        /** {@code ensure}: the installed copy, installing it first when needed. */
        static Runtime ensure(Path root, Cli cli, String spec) throws IOException {
            Runtime have = existing(root, cli, spec);
            if (have != null) {
                return have;
            }
            Path npm = findNpm();
            if (npm == null) {
                throw new IOException("npm was not found next to npx on the execution host");
            }
            String path = ProviderDiscovery.spawnPath(npm);
            INSTALL.lock();
            try {
                Path destination = versionDir(root, spec);
                Path parent = destination.getParent();
                try {
                    Files.createDirectories(parent);
                } catch (IOException e) {
                    throw new IOException("cannot create " + parent + ": " + FileService.ioText(e));
                }
                try (FileChannel ch = FileChannel.open(parent.resolve(LOCK), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                     FileLock ignored = ch.lock()) {
                    Runtime done = complete(destination, cli, spec);
                    if (done != null) {
                        return done;
                    }
                    Path staging = Files.createTempDirectory(parent, ".install-");
                    try {
                        var manifest = new LinkedHashMap<String, Object>();
                        manifest.put("private", true);
                        manifest.put("allowScripts", Map.of(spec, true));
                        Files.writeString(staging.resolve("package.json"), Json.write(manifest));
                        LOG.info("installing Intent's bundled CLI " + spec);
                        var argv = new ArrayList<String>(
                                List.of(
                                        npm.toString(),
                                        "install",
                                        "--no-save",
                                        "--no-package-lock",
                                        "--no-audit",
                                        "--no-fund",
                                        "--loglevel=error",
                                        "--ignore-scripts=false",
                                        "--include=optional",
                                        "--prefix",
                                        staging.toString(),
                                        spec));
                        var env = new TreeMap<String, String>();
                        env.put("PATH", path);
                        env.put("NPM_CONFIG_UPDATE_NOTIFIER", "false");
                        var out = AdapterProbe.runCli(argv, env, staging, INSTALL_TIMEOUT);
                        if (out == null) {
                            throw new IOException("npm install " + spec + " timed out after " + INSTALL_TIMEOUT.toSeconds() + "s");
                        }
                        if (out.status() != 0) {
                            throw new IOException("npm install "
                                    + spec
                                    + " failed ("
                                    + AdapterProbe.exitStatusText(out.status())
                                    + "): "
                                    + tail(out.stderr()));
                        }
                        Runtime staged = Runtime.resolveIn(List.of(staging.resolve("node_modules").resolve(".bin")), cli);
                        if (staged == null) {
                            throw new IOException("npm install " + spec + " did not provide a " + cli.command + " executable");
                        }
                        verifyVersion(staged.path(), staging, path, spec);
                        Files.writeString(staging.resolve(READY), spec);
                        if (Files.exists(destination)) {
                            Path stale = parent.resolve(".stale-" + UUID.randomUUID());
                            Files.move(destination, stale);
                            AdapterProbe.deleteTree(stale);
                        }
                        Files.move(staging, destination);
                    } finally {
                        if (Files.exists(staging)) {
                            AdapterProbe.deleteTree(staging);
                        }
                    }
                    prune(parent, destination);
                    Runtime r = complete(destination, cli, spec);
                    if (r == null) {
                        throw new IOException(spec + " is not usable after install");
                    }
                    return r;
                }
            } finally {
                INSTALL.unlock();
            }
        }

        private static void verifyVersion(Path exe, Path cwd, String path,
                String spec)
                throws IOException {
            var out = AdapterProbe.runCli(List.of(exe.toString(), "--version"),
                    Map.of("PATH", path), cwd, VERIFY_TIMEOUT);
            if (out == null) {
                throw new IOException("installed " + spec + " did not report its version in time");
            }
            String version = split(spec)[1];
            if (out.status() == 0) {
                for (String t : SkillService.splitWhitespace(out.stdout())) {
                    if ((t.startsWith("v") ? t.substring(1) : t).equals(version)) {
                        return;
                    }
                }
            }
            throw new IOException("installed "
                    + spec
                    + " is not runnable (--version exited "
                    + AdapterProbe.exitStatusText(out.status())
                    + "): "
                    + tail(out.stderr().isEmpty() ? out.stdout() : out.stderr()));
        }

        private static void prune(Path parent, Path keep) {
            var versions = new ArrayList<Object[]>();
            try (var entries = Files.list(parent)) {
                for (Path p : entries.toList()) {
                    if (p.equals(keep) || !Files.isDirectory(p)) {
                        continue;
                    }
                    String name = p.getFileName().toString();
                    if (name.startsWith(".")) {
                        AdapterProbe.deleteTree(p);
                    } else {
                        long[] v = ProviderDiscovery.parseCliVersion(name);
                        if (v != null && name.matches("\\d+\\.\\d+\\.\\d+")) {
                            versions.add(new Object[] {v, p});
                        }
                    }
                }
            } catch (IOException e) {
                return;
            }
            versions.sort((a, b) -> {
                long[] x = (long[]) a[0];
                long[] y = (long[]) b[0];
                for (int i = 0; i < 3; i++) {
                    int c = Long.compareUnsigned(y[i], x[i]);
                    if (c != 0) {
                        return c;
                    }
                }
                return 0;
            });
            for (int i = KEEP_VERSIONS - 1; i < versions.size(); i++) {
                AdapterProbe.deleteTree((Path) versions.get(i)[1]);
            }
        }
    }
}
