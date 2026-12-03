package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import dev.intentapp.intentd.json.Json;

/**
 * intent-providers' {@code discover.rs} and intentd's discovery payload
 * ({@code host.providerDiscovery}): which provider CLIs are installed, where,
 * the npx launcher and its version, display versions, and the Codex / Claude
 * Code / Antigravity CLI requirement fields.
 */
final class ProviderDiscovery {
    private ProviderDiscovery() {}

    static Path home() {
        String h = System.getenv("HOME");
        return h == null || h.isEmpty()
                ? null
                : Path.of(h);
    }

    // ---- binaries -------------------------------------------------------------------------------

    static Path findInDirs(List<Path> dirs, String command) {
        for (Path dir : dirs) {
            Path full = dir.resolve(command);
            if (PathUtils.isExecutableFile(full)) {
                return full;
            }
        }
        return null;
    }

    /** {@code resolve_explicit_path}: an absolute, executable override, or null. */
    static Path resolveExplicitPath(String path) {
        String t = SkillService.rustTrim(path);
        if (t.isEmpty()) {
            return null;
        }
        Path p = Path.of(t);
        return p.isAbsolute() && PathUtils.isExecutableFile(p)
                ? p
                : null;
    }

    private static Path auggieMarker(Path home) {
        if (home == null) {
            return null;
        }
        try {
            for (String line : SkillService.lines(Files.readString(home.resolve(".augment").resolve("auggie-path"), StandardCharsets.UTF_8))) {
                String t = SkillService.rustTrim(line);
                if (!t.isEmpty()) {
                    Path recorded = Path.of(t);
                    return recorded.isAbsolute() && PathUtils.isExecutableFile(recorded)
                            ? recorded
                            : null;
                }
            }
        } catch (IOException | RuntimeException e) {
            return null;
        }
        return null;
    }

    // ---- cursor ---------------------------------------------------------------------------------

    static Path grokHome(Path home) {
        String env = System.getenv("GROK_HOME");
        return env != null && !env.isEmpty()
                ? Path.of(env)
                : home == null ? null : home.resolve(".grok");
    }

    static Path cursorConfigDir(Path home) {
        String env = System.getenv("CURSOR_CONFIG_DIR");
        return env != null && !env.isEmpty()
                ? Path.of(env)
                : home == null ? null : home.resolve(".cursor");
    }

    private static Path real(Path p) {
        try {
            return p.toRealPath();
        } catch (IOException e) {
            return p;
        }
    }

    /** {@code is_grok_agent_host_path}. */
    static boolean isGrokAgentHostPath(Path path, Path grokHome) {
        Path r = real(path);
        boolean named = r.getFileName() != null && r.getFileName()
                .toString()
                .startsWith("agent-host");
        return named || (grokHome != null && r.startsWith(real(grokHome)));
    }

    private static boolean grokSwitchActive(Path cursorConfigDir) {
        if (cursorConfigDir == null) {
            return false;
        }
        try {
            return SerdeJson.parse(Files.readString(cursorConfigDir.resolve("grok-switch.json"))) instanceof Map<?, ?> m && "active".equals(m.get("state"));
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    private static List<Path> cursorVersionedInstalls(Path home) {
        Path root = home.resolve(".local")
                        .resolve("share")
                        .resolve("cursor-agent")
                        .resolve("versions");
        var names = new ArrayList<String>();
        try (var s = Files.list(root)) {
            s.map(p -> p.getFileName().toString())
             .filter(n -> !n.startsWith("."))
             .forEach(names::add);
        } catch (IOException e) {
            return List.of();
        }
        names.sort((a, b) -> GitService.byteCompare(b, a));
        return names.stream()
                    .map(n -> root.resolve(n).resolve("cursor-agent"))
                    .filter(PathUtils::isExecutableFile)
                    .toList();
    }

    /** {@code grok_host_override_reason}. */
    static String grokHostOverrideReason(String override) {
        if (override == null) {
            return null;
        }
        String t = SkillService.rustTrim(override);
        if (t.isEmpty()) {
            return null;
        }
        Path p = Path.of(t);
        if (p.isAbsolute() && PathUtils.isExecutableFile(p) && isGrokAgentHostPath(p, grokHome(home()))) {
            return "providers.paths.cursor (" + t + ") points at the Grok agent host, not the Cursor CLI. " + "Point it at the Cursor install under ~/.local/share/cursor-agent/versions/, or clear it.";
        }
        return null;
    }

    /** {@code find_provider_binary}. */
    static Path findProviderBinary(String providerId, String command, String explicit) {
        Path home = home();
        List<Path> enhanced = PathUtils.enhancedPathDirs();
        if (providerId.equals("cursor")) {
            Path grok = grokHome(home);
            if (explicit != null) {
                Path pb = resolveExplicitPath(explicit);
                if (pb != null) {
                    return isGrokAgentHostPath(pb, grok) ? null : pb;
                }
            }
            if (!grokSwitchActive(cursorConfigDir(home))) {
                Path hit = findInDirs(enhanced, command);
                if (hit != null && !isGrokAgentHostPath(hit, grok)) {
                    return hit;
                }
            }
            if (home == null) {
                return null;
            }
            return cursorVersionedInstalls(home)
                    .stream()
                    .filter(p -> !isGrokAgentHostPath(p, grok))
                    .findFirst()
                    .orElse(null);
        }
        if (explicit != null) {
            Path pb = resolveExplicitPath(explicit);
            if (pb != null) {
                return pb;
            }
        }
        if (home != null) {
            String dot = switch (providerId) {
                case "grok" -> ".grok";
                case "opencode", "unsloth" -> ".opencode";
                default -> null;
            };
            if (dot != null && PathUtils.isExecutableFile(home.resolve(dot)
                    .resolve("bin")
                    .resolve(command))) {
                return home.resolve(dot)
                           .resolve("bin")
                           .resolve(command);
            }
            Path managed = home.resolve(".augment")
                               .resolve("bin")
                               .resolve(command);
            if (PathUtils.isExecutableFile(managed)) {
                return managed;
            }
            if (providerId.equals("auggie")) {
                Path marked = auggieMarker(home);
                if (marked != null) {
                    return marked;
                }
            }
        }
        return findInDirs(enhanced, command);
    }

    /**
     * {@code find_auggie_candidates}: explicit, managed, marker, every
     * enhanced-PATH hit.
     */
    static List<Path> auggieCandidates(String explicit) {
        var out = new LinkedHashSet<Path>();
        Path home = home();
        if (explicit != null && resolveExplicitPath(explicit) != null) {
            out.add(resolveExplicitPath(explicit));
        }
        if (home != null && PathUtils.isExecutableFile(home.resolve(".augment")
                .resolve("bin")
                .resolve("auggie"))) {
            out.add(home.resolve(".augment")
                        .resolve("bin")
                        .resolve("auggie"));
        }
        if (auggieMarker(home) != null) {
            out.add(auggieMarker(home));
        }
        for (Path dir : PathUtils.enhancedPathDirs()) {
            if (PathUtils.isExecutableFile(dir.resolve("auggie"))) {
                out.add(dir.resolve("auggie"));
            }
        }
        return new ArrayList<>(out);
    }

    /**
     * {@code InstalledCli::resolve}: the CLI on the enhanced PATH (absolute
     * dirs).
     */
    static Path installedCli(String command) {
        var dirs = PathUtils.enhancedPathDirs()
                .stream()
                .map(Path::toAbsolutePath)
                .toList();
        return findInDirs(dirs, command);
    }

    private static Path resolveCatalogBinary(String id, String cmd) {
        if (id.equals("codex") && cmd.equals("codex")) {
            return installedCli("codex");
        }
        if (id.equals("claude") && cmd.equals("claude")) {
            return installedCli("claude");
        }
        return findProviderBinary(id, cmd, null);
    }

    // ---- node / npx -----------------------------------------------------------------------------

    static Path findNode() {
        List<Path> inherited = PathUtils.inheritedPathDirs();
        List<Path> enriched = PathUtils.enrichedToolDirs();
        Path n = findInDirs(inherited, "node");
        if (n == null) {
            n = findInDirs(enriched.stream()
                                   .filter(PathUtils::isNvmNodeBinDir)
                                   .toList(),
                    "node");
        }
        return n != null ? n : findInDirs(enriched, "node");
    }

    static Path findNpx() {
        Path node = findNode();
        if (node != null) {
            var dirs = new LinkedHashSet<Path>();
            Path realParent = real(node).getParent();
            if (realParent != null) {
                dirs.add(realParent);
            }
            if (node.getParent() != null) {
                dirs.add(node.getParent());
            }
            Path beside = findInDirs(new ArrayList<>(dirs), "npx");
            if (beside != null) {
                return beside;
            }
        }
        Path p = findInDirs(PathUtils.inheritedPathDirs(), "npx");
        return p != null ? p : findInDirs(PathUtils.enrichedToolDirs(), "npx");
    }

    static Path findCodexNpx() {
        return findNode() == null ? null : findNpx();
    }

    // ---- availability ---------------------------------------------------------------------------

    record Availability(
            Map<String, Object> config,
            boolean installed,
            Path resolvedPath,
            String gatedOff,
            String secondaryCommand,
            boolean secondaryResolved,
            Path secondaryPath) {}

    static String gatedReason(Map<String, Object> p) {
        if (p.get("requiresEnvVar") instanceof String var && System.getenv(var) == null) {
            return "requires env var " + var;
        }
        if (p.get("requiresFeatureCode") instanceof String code) {
            return "requires feature code " + code;
        }
        return null;
    }

    static boolean missingFallback(String providerId) {
        return requirement(providerId) instanceof Requirement r
                && r.bundled() != null
                && (providerId.equals("codex") || providerId.equals("claude-code"));
    }

    /** {@code availability_for}. */
    static Availability availability(Map<String, Object> p, Map<String, String> overrides) {
        String id = (String) p.get("id");
        String command = (String) p.get("command");
        String gated = gatedReason(p);
        boolean npxOnly = p.get("npxOnlyPackage") instanceof String;
        Path resolved = gated != null
                ? null
                : npxOnly
                        ? (id.equals("codex") ? findCodexNpx() : findNpx())
                        : resolveCatalogBinary(id, command);
        Path primaryOverride = null;
        String key = id.equals("unsloth") ? "opencode" : id;
        if (gated == null && !(npxOnly && !Boolean.TRUE.equals(p.get("npxOnlyHonorsPathOverride"))) && overrides.get(key) != null) {
            String o = overrides.get(key);
            if (!(id.equals("cursor") && grokHostOverrideReason(o) != null)) {
                primaryOverride = resolveExplicitPath(o);
            }
        }
        String secondary = gated == null && p.get("requiresSecondaryBinary") instanceof String s
                ? s
                : null;
        Path secondaryAuto = null;
        boolean secondaryResolved = false;
        if (secondary != null) {
            secondaryAuto = resolveCatalogBinary(secondary, secondary);
            Path secondaryOverride = null;
            if (!(id.equals("codex") || id.equals("claude-code")) && overrides.get(id) != null) {
                secondaryOverride = resolveExplicitPath(overrides.get(id));
            }
            secondaryResolved = secondaryAuto != null || secondaryOverride != null;
        }
        boolean bundled = missingFallback(id);
        boolean installed = gated == null
                && (resolved != null || primaryOverride != null)
                && (p.get("requiresSecondaryBinary") == null || bundled || secondaryResolved);
        return new Availability(p, installed, resolved, gated, secondary, secondaryResolved,
                secondaryAuto);
    }

    // ---- versions -------------------------------------------------------------------------------

    private record Probed(long size, long modified, String version,
                          long at) {}

    private static final Map<Path, Probed> VERSION_CACHE = new ConcurrentHashMap<>();

    /**
     * {@code version_line}: the first non-blank line, at most 80 chars, no
     * control characters.
     */
    private static String versionLine(byte[] out) {
        for (String line : SkillService.lines(new String(out, StandardCharsets.UTF_8))) {
            String t = SkillService.rustTrim(line);
            if (!t.isEmpty()) {
                return t.codePointCount(0, t.length()) <= 80 && t.chars().noneMatch(Character::isISOControl)
                        ? t
                        : null;
            }
        }
        return null;
    }

    private static byte[] runCapture(List<String> argv, Map<String, String> env, Path cwd,
            long timeoutMs, boolean clearEnv) {
        try {
            var pb = new ProcessBuilder(argv)
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectError(Redirect.DISCARD);
            if (clearEnv) {
                pb.environment().clear();
            }
            pb.environment().putAll(env);
            if (cwd != null) {
                pb.directory(cwd.toFile());
            }
            Process p = pb.start();
            var out = CompletableFuture.supplyAsync(
                    () -> {
                        try (InputStream in = p.getInputStream()) {
                            return in.readNBytes(64 * 1024);
                        } catch (IOException e) {
                            return new byte[0];
                        }
                    },
                    Thread::startVirtualThread);
            if (!p.waitFor(timeoutMs, TimeUnit.MILLISECONDS)) {
                p.descendants().forEach(ProcessHandle::destroyForcibly);
                p.destroyForcibly();
                return null;
            }
            p.descendants().forEach(ProcessHandle::destroyForcibly);
            if (p.exitValue() != 0) {
                return null;
            }
            return out.get(2, TimeUnit.SECONDS);
        } catch (IOException | ExecutionException | TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    /**
     * {@code enhanced_path}: the binary's folder, ~/.augment/bin, enriched
     * dirs, the inherited PATH.
     */
    static String spawnPath(Path binary) {
        var dirs = new ArrayList<Path>();
        var seen = new LinkedHashSet<Path>();
        if (binary != null && binary.isAbsolute() && binary.getParent() != null) {
            PathUtils.pushDir(dirs, seen, binary.getParent());
        }
        Path home = home();
        if (home != null) {
            PathUtils.pushDir(dirs, seen,
                    home.resolve(".augment").resolve("bin"));
        }
        for (Path d : PathUtils.enrichedToolDirs()) {
            PathUtils.pushDir(dirs, seen, d);
        }
        for (Path d : PathUtils.inheritedPathDirs()) {
            PathUtils.pushDir(dirs, seen, d);
        }
        return String.join(File.pathSeparator,
                dirs.stream()
                    .map(Path::toString)
                    .toList());
    }

    /**
     * {@code cached_version}: {@code <bin> --version}, cached per file
     * fingerprint (failures 10 min).
     */
    static String cachedVersion(Path path) {
        long size;
        long modified;
        try {
            size = Files.size(path);
            modified = Files.getLastModifiedTime(path).toMillis();
        } catch (IOException e) {
            return null;
        }
        Probed hit = VERSION_CACHE.get(path);
        if (hit != null
                && hit.size() == size
                && hit.modified() == modified
                && (hit.version() != null || System.nanoTime() - hit.at() < TimeUnit.MINUTES.toNanos(10))) {
            return hit.version();
        }
        var env = new LinkedHashMap<String, String>();
        env.put("PATH", spawnPath(path));
        env.put("NO_COLOR", "1");
        byte[] out = runCapture(List.of(path.toString(), "--version"),
                env, null, 5000, false);
        String version = out == null ? null : versionLine(out);
        VERSION_CACHE.put(path, new Probed(size, modified, version, System.nanoTime()));
        return version;
    }

    /**
     * {@code parse_cli_version}: the first token that reads as {@code
     * [v]X.Y[.Z]}.
     */
    static long[] parseCliVersion(String output) {
        for (String token : SkillService.splitWhitespace(output)) {
            String t = token.startsWith("v") ? token.substring(1) : token;
            t = t.split("[-+]", -1)[0];
            String[] parts = t.split("\\.", -1);
            if (parts.length < 2 || parts.length > 3) {
                continue;
            }
            try {
                long major = Long.parseUnsignedLong(parts[0]);
                long minor = Long.parseUnsignedLong(parts[1]);
                long patch = parts.length == 3 ? Long.parseUnsignedLong(parts[2]) : 0;
                return new long[] {major, minor, patch};
            } catch (NumberFormatException e) {
                // next token
            }
        }
        return null;
    }

    private static int compare(long[] a, long[] b) {
        for (int i = 0; i < 3; i++) {
            int c = Long.compareUnsigned(a[i], b[i]);
            if (c != 0) {
                return c;
            }
        }
        return 0;
    }

    /**
     * {@code probe_display_versions}: installed, non-npx-only providers (not
     * cursor / dsh / mock).
     */
    static Map<String, String> displayVersions(List<Availability> rows, Map<String, String> overrides) {
        var futures = new LinkedHashMap<String, CompletableFuture<String>>();
        for (var a : rows) {
            String id = (String) a.config().get("id");
            if (a.gatedOff() != null
                    || !a.installed()
                    || a.config().get("npxOnlyPackage") != null
                    || List.of("cursor", "dsh", "mock").contains(id)) {
                continue;
            }
            String explicit = overrides.get(id);
            if (id.equals("auggie")) {
                List<Path> candidates = auggieCandidates(explicit);
                futures.put(id,
                        CompletableFuture.supplyAsync(() -> {
                            for (Path c : candidates) {
                                String v = cachedVersion(c);
                                long[] found = v == null ? null : parseCliVersion(v);
                                if (found != null && compare(found, new long[] {0, 7, 0}) < 0) {
                                    continue;
                                }
                                return v;
                            }
                            return null;
                        },
                                Thread::startVirtualThread));
                continue;
            }
            String locateId = a.secondaryCommand() != null ? a.secondaryCommand() : id;
            String locateCmd = a.secondaryCommand() != null
                    ? a.secondaryCommand()
                    : (String) a.config().get("command");
            Path target = findProviderBinary(locateId, locateCmd, explicit);
            if (target != null) {
                futures.put(id,
                        CompletableFuture.supplyAsync(() -> cachedVersion(target), Thread::startVirtualThread));
            }
        }
        var out = new LinkedHashMap<String, String>();
        futures.forEach((id, f) -> {
            String v = f.join();
            if (v != null) {
                out.put(id, v);
            }
        });
        return out;
    }

    // ---- adapter CLI requirements ---------------------------------------------------------------

    record Requirement(String command, String range, long[] minimum,
                       String bundled) {}

    private static Map<?, ?> adapterPackages() {
        try (InputStream in = ProviderDiscovery.class.getResourceAsStream("/dev/intentapp/intentd/providers/adapter-cli-packages.json")) {
            return (Map<?, ?>) Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException e) {
            return Map.of();
        }
    }

    private static long[] semver(String v) {
        String[] parts = v.split("\\.", -1);
        if (parts.length != 3) {
            return null;
        }
        try {
            return new long[] {Long.parseUnsignedLong(parts[0]), Long.parseUnsignedLong(parts[1]), Long.parseUnsignedLong(parts[2])};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * The smallest version a single comparator range ({@code ^x.y.z}, {@code
     * ~x.y.z}, {@code >=x.y.z}, {@code x.y.z}) admits.
     */
    private static long[] rangeMinimum(String range) {
        String r = range.strip();
        for (String prefix : List.of("^", "~", ">=", "=")) {
            if (r.startsWith(prefix)) {
                return semver(r.substring(prefix.length()).strip());
            }
        }
        return semver(r);
    }

    private static String fmt(long[] v) {
        return v[0] + "." + v[1] + "." + v[2];
    }

    /** {@code adapter_cli::requirement} for the pinned adapter snapshot. */
    static Requirement requirement(String providerId) {
        if (!(adapterPackages().get(providerId) instanceof Map<?, ?> mapping) || !(mapping.get("package") instanceof Map<?, ?> pkg)) {
            return null;
        }
        Map<String, Object> config = ProviderService.PROVIDERS
                .stream()
                .filter(p -> providerId.equals(p.get("id")))
                .findFirst()
                .orElse(null);
        if (config == null || !(pkg.get("name") + "@" + pkg.get("version")).equals(config.get("npxOnlyPackage"))) {
            return null;
        }
        if (!(mapping.get("cliCommand") instanceof String command)) {
            return null;
        }
        if (mapping.get("runtimePackage") instanceof String runtimePackage) {
            String field = (String) mapping.get("runtimeVersionField");
            Map<?, ?> runtime = (Map<?, ?>) mapping.get("runtime");
            Object declared = pkg.get("optionalDependencies") instanceof Map<?, ?> o && o.get(runtimePackage) != null
                    ? o.get(runtimePackage)
                    : pkg.get("dependencies") instanceof Map<?, ?> d ? d.get(runtimePackage) : null;
            if (declared == null
                    || runtime == null
                    || !runtimePackage.equals(runtime.get("name"))
                    || !declared.equals(runtime.get("version"))) {
                return null;
            }
            long[] builtFor = runtime.get(field) instanceof String s ? semver(s) : null;
            if (builtFor == null || compare(builtFor, new long[] {0, 0, 0}) <= 0) {
                return null;
            }
            long[] minimum = {builtFor[0], builtFor[1], 0};
            return new Requirement(command, ">=" + fmt(minimum), minimum, fmt(builtFor));
        }
        String cliPackage = (String) mapping.get("cliPackage");
        var declarations = new ArrayList<String>();
        Object dep = pkg.get("optionalDependencies") instanceof Map<?, ?> o && o.get(cliPackage) != null
                ? o.get(cliPackage)
                : pkg.get("dependencies") instanceof Map<?, ?> d ? d.get(cliPackage) : null;
        if (dep instanceof String s) {
            declarations.add(s);
        }
        if (pkg.get("peerDependencies") instanceof Map<?, ?> peers && peers.get(cliPackage) instanceof String s) {
            declarations.add(s);
        }
        long[] minimum = null;
        for (String d : declarations) {
            long[] m = rangeMinimum(d);
            if (m == null) {
                return null;
            }
            minimum = minimum == null || compare(m, minimum) > 0
                    ? m
                    : minimum;
        }
        if (minimum == null || compare(minimum, new long[] {0, 0, 0}) <= 0) {
            return null;
        }
        return new Requirement(command, String.join(" and ", declarations), minimum, fmt(minimum));
    }

    /**
     * {@code CliRequirement::version_ok}: the first semver token against the
     * minimum; null when none.
     */
    static Boolean versionOk(Requirement r, String output) {
        for (String token : SkillService.splitWhitespace(output)) {
            String t = token.startsWith("v") ? token.substring(1) : token;
            int plus = t.indexOf('+');
            String noBuild = plus >= 0 ? t.substring(0, plus) : t;
            int dash = noBuild.indexOf('-');
            String core = dash >= 0 ? noBuild.substring(0, dash) : noBuild;
            String pre = dash >= 0 ? noBuild.substring(dash + 1) : null;
            if ((plus >= 0 && t.substring(plus + 1).isEmpty())
                    || (pre != null && pre.isEmpty())) {
                continue;
            }
            long[] v = semver(core);
            if (v != null) {
                int c = compare(v, r.minimum());
                // A prerelease sorts below its release (semver precedence).
                return pre == null ? c >= 0 : c > 0;
            }
        }
        return null;
    }

    /**
     * The bundled fallback package spec ({@code <cliPackage>@<version>}), or
     * null.
     */
    static String bundledSpec(String providerId) {
        Requirement r = requirement(providerId);
        if (r == null
                || r.bundled() == null
                || !(adapterPackages().get(providerId) instanceof Map<?, ?> mapping)
                || !(mapping.get("cliPackage") instanceof String pkg)) {
            return null;
        }
        return pkg + "@" + r.bundled();
    }

    // ---- payload --------------------------------------------------------------------------------

    /**
     * {@code discover_providers_with_npx_overrides} + {@code
     * add_installed_cli_versions}.
     */
    static Map<String, Object> discover(Map<String, String> overrides) {
        var rows = new ArrayList<Availability>();
        for (var p : ProviderService.PROVIDERS) {
            rows.add(availability(p, overrides));
        }
        Path npx = findNpx();
        String npxVersion = null;
        if (npx != null) {
            byte[] out = runCapture(List.of(npx.toString(), "--version"), Map.of(), null, 3000,
                    false);
            if (out != null) {
                List<String> lines = SkillService.lines(new String(out, StandardCharsets.UTF_8));
                String first = lines.isEmpty() ? "" : SkillService.rustTrim(lines.getFirst());
                npxVersion = first.isEmpty() ? null : first;
            }
        }
        boolean npxOk = false;
        if (npxVersion != null) {
            try {
                npxOk = Long.parseUnsignedLong(npxVersion.split("\\.", -1)[0]) >= 7;
            } catch (NumberFormatException e) {
                npxOk = false;
            }
        }
        String cursorOverrideReason = grokHostOverrideReason(overrides.get("cursor"));
        PiStatus piStatus = rows.stream().anyMatch(a -> "pi".equals(a.config().get("id")) && a.gatedOff() == null) ? probePi() : null;
        Map<String, String> versions = displayVersions(rows, overrides);
        var list = new ArrayList<Object>();
        for (var a : rows) {
            var p = a.config();
            String id = (String) p.get("id");
            var obj = new LinkedHashMap<String, Object>();
            obj.put("id", id);
            if (versions.containsKey(id)) {
                obj.put("cliVersion", versions.get(id));
            }
            obj.put("displayName", p.get("displayName"));
            obj.put("command", p.get("command"));
            boolean installed = a.installed();
            if (id.equals("pi") && piStatus != null) {
                installed = applyPiFields(obj, installed, piStatus);
            }
            if (id.equals("cursor") && a.gatedOff() == null && cursorOverrideReason != null) {
                installed = false;
                obj.put("unavailableReason", cursorOverrideReason);
            }
            obj.put("installed", installed);
            if (a.resolvedPath() != null) {
                obj.put("resolvedPath", a.resolvedPath().toString());
            }
            if (a.gatedOff() != null) {
                obj.put("gatedOff", a.gatedOff());
            }
            obj.put("hasNpxFallback", p.get("fallbackNpxPackage") != null);
            obj.put("npxOnly", p.get("npxOnlyPackage") != null);
            if (p.get("npxOnlyPackage") != null) {
                obj.put("npxPackage", p.get("npxOnlyPackage"));
            }
            if (a.secondaryCommand() != null) {
                obj.put("secondaryCommand", a.secondaryCommand());
                obj.put("secondaryResolved", a.secondaryResolved());
                if (a.secondaryPath() != null) {
                    obj.put("secondaryResolvedPath", a.secondaryPath().toString());
                }
            }
            list.add(obj);
        }
        addInstalledCliVersions(list);
        var npxObj = new LinkedHashMap<String, Object>();
        npxObj.put("resolvedPath", npx == null ? null : npx.toString());
        npxObj.put("version", npxVersion);
        npxObj.put("versionOk", npxOk);
        var out = new LinkedHashMap<String, Object>();
        out.put("providers", list);
        out.put("npx", npxObj);
        return out;
    }

    /**
     * {@code PiCliStatus}: the command, where it resolved, its version line,
     * and the gate (ok / tooOld / missing / unknown).
     */
    record PiStatus(String command, Path path, String version,
                    String gate, String found) {}

    static final String PI_REQUIREMENT = "Pi CLI 0.81.0+";

    /**
     * {@code probe_pi_cli}: {@code $PI_ACP_PI_COMMAND} or {@code pi} on the
     * spawn PATH, gated at 0.81.0.
     */
    static PiStatus probePi() {
        String env = System.getenv("PI_ACP_PI_COMMAND");
        String command = env != null && !SkillService.rustTrim(env).isEmpty()
                ? env
                : "pi";
        Path resolved;
        if (Path.of(command).isAbsolute() || command.contains("/")) {
            resolved = PathUtils.isExecutableFile(Path.of(command)) ? Path.of(command) : null;
        } else {
            var dirs = new ArrayList<Path>();
            for (String d : spawnPath(findNpx()).split(File.pathSeparator, -1)) {
                dirs.add(Path.of(d));
            }
            resolved = findInDirs(dirs, command);
        }
        if (resolved == null) {
            boolean relSep = !Path.of(command).isAbsolute() && command.contains("/");
            return new PiStatus(command, null, null, relSep ? "unknown" : "missing",
                    null);
        }
        byte[] out = runCapture(List.of(resolved.toString(), "--version"), Map.of(), null, 3000,
                false);
        String line = null;
        if (out != null) {
            List<String> lines = SkillService.lines(new String(out, StandardCharsets.UTF_8));
            String first = lines.isEmpty() ? "" : SkillService.rustTrim(lines.getFirst());
            line = first.isEmpty() ? null : first;
        }
        if (line == null) {
            return new PiStatus(command, resolved, null, "unknown", null);
        }
        long[] found = parseCliVersion(line);
        if (found == null) {
            return new PiStatus(command, resolved, line, "unknown", null);
        }
        return compare(found, new long[] {0, 81, 0}) < 0 ? new PiStatus(command, resolved, line, "tooOld", fmt(found)) : new PiStatus(command, resolved, line, "ok", null);
    }

    /** {@code apply_pi_cli_fields}; the installed flag afterwards. */
    static boolean applyPiFields(Map<String, Object> obj, boolean installed, PiStatus st) {
        obj.put("cliCommand", st.command());
        obj.put("cliResolved", st.path() != null);
        if (st.path() != null) {
            obj.put("cliResolvedPath", st.path().toString());
        }
        if (st.version() != null) {
            obj.put("cliVersion", st.version());
        }
        obj.put("cliVersionOk", st.gate().equals("ok"));
        obj.put("cliRequirement", PI_REQUIREMENT);
        String reason = switch (st.gate()) {
            case "tooOld" -> "pi CLI " + st.found() + " is too old — " + PI_REQUIREMENT + " is required by pi-acp@0.0.34";
            case "missing" -> "pi CLI not found — " + PI_REQUIREMENT + " is required by pi-acp@0.0.34";
            default -> null;
        };
        if (reason != null) {
            obj.put("unavailableReason", reason);
            return false;
        }
        return installed;
    }

    @SuppressWarnings("unchecked")
    private static void addInstalledCliVersions(List<Object> providers) {
        for (Object o : providers) {
            var row = (Map<String, Object>) o;
            String id = (String) row.get("id");
            if (row.containsKey("gatedOff")) {
                continue;
            }
            if (id.equals("antigravity")) {
                applyAgyFields(row);
                continue;
            }
            Requirement req = requirement(id);
            if (req == null || !(id.equals("codex") || id.equals("claude-code"))) {
                continue;
            }
            Path path = installedCli(id.equals("codex") ? "codex" : "claude");
            String version = null;
            if (path != null) {
                Path npx = id.equals("codex") ? findCodexNpx() : findNpx();
                Path dir = null;
                try {
                    dir = Files.createTempDirectory("intent-npx-");
                    var env = new LinkedHashMap<>(System.getenv());
                    env.put("PATH", spawnPath(npx));
                    env.remove("CODEX_PATH");
                    env.remove("CLAUDE_CODE_EXECUTABLE");
                    env.put(id.equals("codex") ? "CODEX_PATH" : "CLAUDE_CODE_EXECUTABLE", path.toString());
                    byte[] out = runCapture(List.of(path.toString(), "--version"),
                            env, dir, 10_000, true);
                    if (out != null) {
                        String t = SkillService.rustTrim(new String(out, StandardCharsets.UTF_8));
                        version = !t.isEmpty() && t.chars().noneMatch(Character::isISOControl)
                                ? t
                                : null;
                    }
                } catch (IOException e) {
                    version = null;
                } finally {
                    if (dir != null) {
                        try {
                            Files.deleteIfExists(dir);
                        } catch (IOException e) {
                            // best effort
                        }
                    }
                }
            }
            for (String k : List.of("cliVersion", "cliVersionOk", "cliResolvedPath", "cliBundledVersion")) {
                CatalogPage.swapRemove(row, k);
            }
            row.put("cliCommand", req.command());
            row.put("cliResolved", path != null);
            row.put("cliRequirement", req.command() + " " + req.range());
            row.put("cliVersionRange", req.range());
            row.put("cliMinimumVersion", fmt(req.minimum()));
            if (path != null) {
                row.put("cliResolvedPath", path.toString());
            } else if (missingFallback(id)) {
                row.put("hasNpxFallback", true);
            }
            if (version != null) {
                row.put("cliVersion", version);
                Boolean ok = versionOk(req, version);
                if (ok != null) {
                    row.put("cliVersionOk", ok);
                }
                if (Boolean.FALSE.equals(ok) && req.bundled() != null) {
                    row.put("cliBundledVersion", req.bundled());
                }
            }
        }
    }

    private static void applyAgyFields(Map<String, Object> row) {
        boolean installed = Boolean.TRUE.equals(row.get("installed"));
        row.put("cliCommand", "agy");
        row.put("cliResolved", installed);
        row.put("cliRequirement", "agy >=1.5.6");
        row.put("cliVersionRange", ">=1.5.6");
        row.put("cliMinimumVersion", "1.5.6");
        CatalogPage.swapRemove(row, "cliVersionOk");
        CatalogPage.swapRemove(row, "cliUpdateError");
        if (!installed) {
            return;
        }
        long[] found = row.get("cliVersion") instanceof String v ? parseCliVersion(v) : null;
        if (found != null) {
            row.put("cliVersionOk", compare(found, new long[] {1, 5, 6}) >= 0);
        }
    }
}
