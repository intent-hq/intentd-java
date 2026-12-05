package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.transport.HostAddresses;

/**
 * intentd's {@code host.*} fast-path methods (intent-transport host.rs /
 * host_ops.rs): host status and environment, tool discovery (git / node /
 * gh, any safe binary name, the default tool set).
 */
public final class HostService {
    private final SettingsService settings;
    private final ProviderService providers;

    /** Detected once at startup ({@code detect_host_environment}). */
    private final Map<String, Object> environment = detectEnvironment();

    public HostService(SettingsService settings, ProviderService providers) {
        this.settings = settings;
        this.providers = providers;
    }

    public void register(Router router) {
        router.register("host.status", (p, c) -> status(c));
        router.register("host.checkGit", (p, c) -> check("git"));
        router.register("host.checkNode", (p, c) -> check("node"));
        router.register("host.checkGh", (p, c) -> check("gh"));
        router.register("host.checkAuggie", (p, c) -> checkAuggie());
        router.register("host.findBinary", (p, c) -> findBinary(p.raw()));
        router.register("host.toolAvailability", (p, c) -> toolAvailability(p.raw()));
        router.register("host.env", (p, c) -> env());
        router.register("host.providerDiscovery", (p, c) -> providerDiscovery());
        router.register("host.listDirectory", (p, c) -> listDirectory(p.raw()));
        router.register("host.createDirectory", (p, c) -> createDirectory(p.raw()));
        router.register("host.directoryStatus", (p, c) -> directoryStatus(p.raw()));
        HostEditors.register(router);
        router.register("host.providerAuthStatus", (p, c) -> providerAuthStatus(p.raw()));
        new ProviderPreparation().register(router);
    }

    // ---- status ---------------------------------------------------------------------------------

    private static String os() {
        String name = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        return name.contains("mac")
                ? "macos"
                : name.contains("win")
                        ? "windows"
                        : name.contains("linux") ? "linux" : name;
    }

    private static String arch() {
        String a = System.getProperty("os.arch", "");
        return switch (a) {
            case "amd64", "x86_64" -> "x86_64";
            case "aarch64", "arm64" -> "aarch64";
            default -> a;
        };
    }

    static boolean hasDisplay() {
        boolean display = System.getenv("DISPLAY") != null;
        boolean wayland = System.getenv("WAYLAND_DISPLAY") != null;
        boolean ssh = System.getenv("SSH_CONNECTION") != null || System.getenv("SSH_TTY") != null;
        boolean gui = os().equals("macos") || os().equals("windows");
        if (display || wayland) {
            return true;
        }
        return gui && !ssh;
    }

    private static String displayServer() {
        if (System.getenv("WAYLAND_DISPLAY") != null) {
            return "wayland";
        }
        if (System.getenv("DISPLAY") != null) {
            return "x11";
        }
        return null;
    }

    private static String readTrimmed(String path) {
        try {
            String v = Files.readString(Path.of(path), StandardCharsets.UTF_8);
            String t = v.replaceAll("^[\\x00\\r\\n ]+|[\\x00\\r\\n ]+$", "");
            return t.isEmpty() ? null : t;
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    static String hostname() {
        String h = readTrimmed("/proc/sys/kernel/hostname");
        if (h == null) {
            h = HostAddresses.hostname();
        }
        return h == null || h.isEmpty()
                ? "intent"
                : h;
    }

    /** whoami's device name: /etc/machine-info PRETTY_HOSTNAME, else the hostname. */
    static String prettyHostname() {
        try {
            for (String line : Files.readAllLines(Path.of("/etc/machine-info"), StandardCharsets.UTF_8)) {
                if (line.startsWith("PRETTY_HOSTNAME=")) {
                    String v = line.substring("PRETTY_HOSTNAME=".length()).replaceAll("^\"|\"$", "");
                    if (!v.isEmpty()) {
                        return v;
                    }
                }
            }
        } catch (IOException | RuntimeException e) {
            // fall back
        }
        return hostname();
    }

    /** {@code classify_linux}. */
    static String classifyLinux(String vendor, String product, String chassis,
            String hypervisor, boolean container, boolean display) {
        String v = ModelNames.asciiLower(vendor == null ? "" : vendor);
        String p = ModelNames.asciiLower(product == null ? "" : product);
        boolean virtual = List.of("qemu", "kvm", "vmware", "virtualbox", "xen", "amazon ec2", "google compute engine")
                .stream()
                .anyMatch(n -> v.contains(n) || p.contains(n))
                || (v.contains("microsoft") && p.contains("virtual machine"));
        if (container || (hypervisor != null && !SkillService.rustTrim(hypervisor).isEmpty()) || virtual) {
            return "cloudVm";
        }
        return switch (ModelNames.asciiLower(SkillService.rustTrim(chassis == null ? "" : chassis))) {
            case "8", "9", "10", "portable", "laptop", "notebook" ->
                    "laptop";
            case "3", "4", "5", "6", "7", "13", "15", "16", "35", "36", "desktop", "low profile desktop", "pizza box", "mini tower", "tower", "all in one", "space-saving", "mini pc", "stick pc" ->
                    "desktop";
            case "17", "23", "28", "29", "server", "main server chassis", "rack mount chassis", "blade", "blade enclosure" ->
                    "server";
            default -> display ? "desktop" : "server";
        };
    }

    private static Map<String, Object> detectEnvironment() {
        var m = new LinkedHashMap<String, Object>();
        m.put("hostname", hostname());
        m.put("prettyHostname", prettyHostname());
        if (os().equals("linux")) {
            String product = readTrimmed("/sys/class/dmi/id/product_name");
            m.put(
                    "deviceKind",
                    classifyLinux(
                            readTrimmed("/sys/class/dmi/id/sys_vendor"),
                            product,
                            readTrimmed("/sys/class/dmi/id/chassis_type"),
                            readTrimmed("/sys/hypervisor/type"),
                            Files.exists(Path.of("/.dockerenv")) || Files.exists(Path.of("/run/.containerenv")),
                            hasDisplay()));
            m.put("hardwareModel", product);
        }
        return m;
    }

    /**
     * {@code host.status}: os, arch, hostnames, display, locality, device,
     * daemon mode.
     */
    Map<String, Object> status(Connection connection) {
        var r = new LinkedHashMap<String, Object>();
        r.put("os", os());
        r.put("arch", arch());
        r.put("hostname", environment.get("hostname"));
        r.put("prettyHostname", environment.get("prettyHostname"));
        r.put("hasDisplay", hasDisplay());
        r.put("locality",
                connection == null || connection.isLocal()
                        ? "local"
                        : "remote");
        String ds = displayServer();
        if (ds != null) {
            r.put("displayServer", ds);
        }
        if (environment.get("deviceKind") != null) {
            r.put("deviceKind", environment.get("deviceKind"));
        }
        if (environment.get("hardwareModel") != null) {
            r.put("hardwareModel", environment.get("hardwareModel"));
        }
        Object mode = settings == null ? null : settings.effective("daemon.mode");
        r.put("daemonMode",
                mode instanceof String s && List.of("regular", "node", "orchestrator").contains(s)
                        ? s
                        : "regular");
        return r;
    }

    // ---- binaries -------------------------------------------------------------------------------

    /** {@code lookup_in_path}: the first line of {@code which <name>}. */
    private static Path lookupInPath(String name) {
        try {
            Process p = new ProcessBuilder("which", name)
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectError(Redirect.DISCARD)
                    .start();
            byte[] out = p.getInputStream().readAllBytes();
            if (p.waitFor() != 0) {
                return null;
            }
            for (String line : SkillService.lines(new String(out, StandardCharsets.UTF_8))) {
                String t = SkillService.rustTrim(line);
                if (!t.isEmpty()) {
                    return Path.of(t);
                }
            }
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    private static List<Path> commonDirs() {
        return os().equals("macos") ? List.of(Path.of("/opt/homebrew/bin"), Path.of("/usr/local/bin"), Path.of("/usr/bin")) : List.of(Path.of("/usr/bin"), Path.of("/bin"), Path.of("/usr/local/bin"));
    }

    /**
     * {@code resolve_binary_path}: PATH, nvm (node only), caller hints,
     * enriched dirs, common dirs.
     */
    static Path resolveBinaryPath(String name, List<String> commonPaths) {
        if (name.isEmpty()) {
            return null;
        }
        Path onPath = lookupInPath(name);
        if (onPath != null && PathUtils.fileOrSymlink(onPath)) {
            return onPath;
        }
        List<Path> enriched = PathUtils.enrichedToolDirs();
        if (name.equals("node")) {
            for (Path dir : enriched) {
                if (PathUtils.isNvmNodeBinDir(dir) && PathUtils.isExecutableFile(dir.resolve(name))) {
                    return dir.resolve(name);
                }
            }
        }
        for (String hint : commonPaths) {
            Path c = Path.of(hint);
            if (PathUtils.fileOrSymlink(c)) {
                return c;
            }
        }
        for (List<Path> dirs : List.of(enriched, commonDirs())) {
            for (Path dir : dirs) {
                Path full = dir.resolve(name);
                if (PathUtils.fileOrSymlink(full)) {
                    return full;
                }
            }
        }
        return null;
    }

    /**
     * {@code build_enriched_path_for_binary}: the binary's folder, enriched
     * dirs, the inherited PATH.
     */
    static String enrichedPathFor(Path binary) {
        var dirs = new ArrayList<Path>();
        var seen = new LinkedHashSet<Path>();
        if (binary.isAbsolute() && binary.getParent() != null) {
            PathUtils.pushDir(dirs, seen, binary.getParent());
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
     * {@code run_version}: the first non-blank line of {@code <bin> --version}
     * (5 s, success only).
     */
    static String runVersion(Path binary) {
        try {
            var pb = new ProcessBuilder(binary.toString(), "--version")
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectError(Redirect.DISCARD);
            pb.environment().put("PATH", enrichedPathFor(binary));
            Process p = pb.start();
            var out = CompletableFuture.supplyAsync(
                    () -> {
                        try (var in = p.getInputStream()) {
                            return in.readAllBytes();
                        } catch (IOException e) {
                            return new byte[0];
                        }
                    },
                    Thread::startVirtualThread);
            if (!p.waitFor(5, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return null;
            }
            if (p.exitValue() != 0) {
                return null;
            }
            for (String line : SkillService.lines(new String(out.join(), StandardCharsets.UTF_8))) {
                String t = SkillService.rustTrim(line);
                if (!t.isEmpty()) {
                    return t;
                }
            }
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return null;
    }

    private static Map<String, Object> unavailable() {
        var m = new LinkedHashMap<String, Object>();
        m.put("available", false);
        return m;
    }

    /**
     * {@code host.checkGit / checkNode / checkGh}: available with version and
     * path, or {@code {available: false}}.
     */
    Map<String, Object> check(String name) {
        Path path = resolveBinaryPath(name, List.of());
        String version = path == null ? null : runVersion(path);
        if (version == null) {
            return unavailable();
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("available", true);
        m.put("version", version);
        m.put("path", path.toString());
        return m;
    }

    static boolean safeBinaryName(String name) {
        return !name.isEmpty() && name.chars().allMatch(b ->
                (b >= 'a' && b <= 'z')
                        || (b >= 'A' && b <= 'Z')
                        || (b >= '0' && b <= '9')
                        || b == '.'
                        || b == '_'
                        || b == '-');
    }

    private record Cached(long at, Map<String, Object> value) {}

    private final Map<String, Cached> findCache = new ConcurrentHashMap<>();

    /**
     * {@code find_binary_op}: path and (when it answers) version; found results
     * cached 60 s.
     */
    Map<String, Object> findBinaryOp(String name, List<String> commonPaths) {
        if (!safeBinaryName(name)) {
            return unavailable();
        }
        String key = name + "\u0001" + commonPaths;
        Cached hit = findCache.get(key);
        long now = System.nanoTime();
        if (hit != null && now - hit.at() < TimeUnit.SECONDS.toNanos(60)) {
            return hit.value();
        }
        Path path = resolveBinaryPath(name, commonPaths);
        Map<String, Object> result;
        if (path == null) {
            result = unavailable();
        } else {
            result = new LinkedHashMap<>();
            result.put("available", true);
            result.put("path", path.toString());
            String version = runVersion(path);
            if (version != null) {
                result.put("version", version);
            }
            findCache.put(key, new Cached(now, result));
        }
        return result;
    }

    private static List<String> stringList(Object raw) {
        var out = new ArrayList<String>();
        if (raw instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String s) {
                    out.add(s);
                }
            }
        }
        return out;
    }

    Map<String, Object> findBinary(Map<String, Object> p) {
        if (!(p.get("name") instanceof String name) || name.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: name");
        }
        return findBinaryOp(name, stringList(p.get("commonPaths")));
    }

    static final List<String> DEFAULT_TOOLS = List.of("claude", "claude-agent-acp", "opencode", "codex", "codex-acp", "cortex",
            "grok", "git", "code");

    /**
     * {@code host.toolAvailability}: {@code {tools: {name: findBinary result}}}
     * for the requested or default tools.
     */
    Map<String, Object> toolAvailability(Map<String, Object> p) {
        List<String> names = p.get("tools") instanceof List<?> ? stringList(p.get("tools")) : List.of();
        if (names.isEmpty()) {
            names = DEFAULT_TOOLS;
        }
        var tools = new LinkedHashMap<String, Object>();
        for (String name : names) {
            List<String> hints = List.of();
            if (name.equals("grok") && PathUtils.homeDir() != null) {
                hints = List.of(PathUtils.homeDir()
                        .resolve(".grok")
                        .resolve("bin")
                        .resolve("grok")
                        .toString());
            }
            tools.put(name, findBinaryOp(name, hints));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("tools", tools);
        return out;
    }

    // ---- directories ----------------------------------------------------------------------------

    private static String homeString() {
        Path h = PathUtils.homeDir();
        return h == null ? "/" : h.toString();
    }

    /**
     * {@code expand_tilde_with}: {@code ~} and {@code ~/...} against home
     * (empty segments dropped).
     */
    static String expandPath(String input, String home) {
        if (input.equals("~")) {
            return home;
        }
        if (input.startsWith("~/")) {
            var out = new StringBuilder(home);
            for (String seg : input.substring(2).split("/", -1)) {
                if (!seg.isEmpty()) {
                    if (out.length() == 0 || out.charAt(out.length() - 1) != '/') {
                        out.append('/');
                    }
                    out.append(seg);
                }
            }
            return out.toString();
        }
        return input;
    }

    private static String join(String dir, String name) {
        return dir.endsWith("/") ? dir + name : dir + "/" + name;
    }

    /**
     * {@code has_git_marker}: a {@code .git} folder, or a {@code .git} file
     * starting with {@code gitdir:}.
     */
    static boolean hasGitMarker(Path dir) {
        Path git = dir.resolve(".git");
        if (Files.isDirectory(git)) {
            return true;
        }
        if (Files.isRegularFile(git)) {
            try {
                return SkillService.rustTrimStart(Files.readString(git, StandardCharsets.UTF_8)).startsWith("gitdir:");
            } catch (IOException | RuntimeException e) {
                return false;
            }
        }
        return false;
    }

    private static Map<String, Path> xdgUserDirs(Path home) {
        var map = new LinkedHashMap<String, Path>();
        String content;
        try {
            content = Files.readString(home.resolve(".config").resolve("user-dirs.dirs"), StandardCharsets.UTF_8);
        } catch (IOException | RuntimeException e) {
            return map;
        }
        for (String raw : SkillService.lines(content)) {
            String line = SkillService.rustTrim(raw);
            if (line.isEmpty() || line.startsWith("#") || !line.contains("=")) {
                continue;
            }
            String key = SkillService.rustTrim(line.substring(0, line.indexOf('=')));
            String value = SkillService.rustTrim(line.substring(line.indexOf('=') + 1));
            if (!key.startsWith("XDG_")
                    || !key.endsWith("_DIR")
                    || value.length() < 2
                    || !value.startsWith("\"")
                    || !value.endsWith("\"")) {
                continue;
            }
            value = value.substring(1, value.length() - 1);
            Path path;
            if (value.equals("$HOME") || value.startsWith("$HOME/")) {
                String rest = unescapeXdg(value.substring(5)).replaceAll("^/+", "");
                path = rest.isEmpty() ? home : home.resolve(rest);
            } else {
                String unescaped = unescapeXdg(value);
                if (!Path.of(unescaped).isAbsolute()) {
                    continue;
                }
                path = Path.of(unescaped);
            }
            map.put(key, path);
        }
        return map;
    }

    private static String unescapeXdg(String s) {
        var out = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\') {
                if (i + 1 < s.length()) {
                    out.append(s.charAt(++i));
                }
            } else {
                out.append(c);
            }
        }
        return out.toString();
    }

    private record CachedList(long at, List<Object> value) {}

    private final Map<String, CachedList> favoritesCache = new ConcurrentHashMap<>();

    private List<Object> favorites(Path home) {
        String key = home.toString();
        CachedList hit = favoritesCache.get(key);
        long now = System.nanoTime();
        if (hit != null && now - hit.at() < TimeUnit.SECONDS.toNanos(60)) {
            return hit.value();
        }
        var xdg = xdgUserDirs(home);
        var out = new ArrayList<Object>();
        var homeEntry = new LinkedHashMap<String, Object>();
        homeEntry.put("id", "home");
        homeEntry.put("path", home.toString());
        out.add(homeEntry);
        for (String[] f : new String[][] {{"desktop", "XDG_DESKTOP_DIR", "Desktop"}, {"documents", "XDG_DOCUMENTS_DIR", "Documents"},
                {"downloads", "XDG_DOWNLOAD_DIR", "Downloads"}}) {
            Path p = xdg.get(f[1]);
            if (p == null || p.equals(home)) {
                p = home.resolve(f[2]);
            }
            if (Files.isDirectory(p)) {
                var m = new LinkedHashMap<String, Object>();
                m.put("id", f[0]);
                m.put("path", p.toString());
                out.add(m);
            }
        }
        favoritesCache.put(key, new CachedList(now, out));
        return out;
    }

    private static RpcException internalPlain(String message) {
        return new RpcException(RpcException.INTERNAL, message, null);
    }

    /**
     * {@code host.listDirectory}: entries (directories first, then by name),
     * parent, home, favorites.
     */
    Map<String, Object> listDirectory(Map<String, Object> p) {
        String home = homeString();
        String target = p.get("path") instanceof String s && !s.isEmpty()
                ? expandPath(s, home)
                : home;
        Path dir = Path.of(target);
        record Entry(String name, String path, boolean dir,
                     boolean git) {}
        var entries = new ArrayList<Entry>();
        try (var stream = Files.newDirectoryStream(dir)) {
            for (Path e : stream) {
                String name = e.getFileName().toString();
                boolean isDir = Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS);
                entries.add(new Entry(name, join(target, name), isDir,
                        isDir && hasGitMarker(e)));
            }
        } catch (IOException e) {
            throw internalPlain(target + ": " + FileService.ioText(e));
        }
        entries.sort((a, b) -> a.dir() != b.dir()
                ? (a.dir() ? -1 : 1)
                : GitService.byteCompare(a.name(), b.name()));
        var list = new ArrayList<Object>();
        for (var e : entries) {
            var m = new LinkedHashMap<String, Object>();
            m.put("name", e.name());
            m.put("path", e.path());
            m.put("isDirectory", e.dir());
            m.put("isGitRepo", e.git());
            list.add(m);
        }
        Path parent = dir.getParent();
        var out = new LinkedHashMap<String, Object>();
        out.put("path", target);
        out.put("parent",
                parent == null || parent.toString().isEmpty() || parent.equals(dir)
                        ? null
                        : parent.toString());
        out.put("home", home);
        out.put("entries", list);
        out.put("favorites", favorites(Path.of(home)));
        return out;
    }

    /** {@code host.createDirectory}: create the folder and its parents. */
    Map<String, Object> createDirectory(Map<String, Object> p) {
        if (!(p.get("path") instanceof String raw) || raw.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: path");
        }
        String target = expandPath(raw, homeString());
        try {
            Files.createDirectories(Path.of(target));
        } catch (IOException e) {
            throw internalPlain(target + ": " + FileService.ioText(e));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("path", target);
        return out;
    }

    /**
     * {@code host.directoryStatus}: existence, emptiness, and git repository /
     * subfolder facts.
     */
    Map<String, Object> directoryStatus(Map<String, Object> p) {
        if (!(p.get("path") instanceof String raw) || raw.isEmpty()) {
            throw RpcException.invalidParams("Missing required parameter: path");
        }
        String expanded = expandPath(raw, homeString());
        Path path = Path.of(expanded);
        boolean exists = Files.exists(path);
        boolean isDir = exists && Files.isDirectory(path);
        boolean empty = true;
        boolean git = false;
        String parentRoot = null;
        String relative = null;
        if (isDir) {
            try (var stream = Files.newDirectoryStream(path)) {
                empty = !stream.iterator().hasNext();
            } catch (IOException e) {
                empty = true;
            }
            git = hasGitMarker(path);
            if (!git) {
                Path current = path;
                while (current != null) {
                    if (hasGitMarker(current)) {
                        parentRoot = current.toString();
                        relative = current.relativize(path).toString();
                        break;
                    }
                    current = current.getParent();
                }
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("exists", exists);
        out.put("isDirectory", isDir);
        out.put("isEmpty", empty);
        out.put("isGitRepo", git);
        out.put("isSubdirectoryOfGitRepo", parentRoot != null);
        out.put("path", expanded);
        if (parentRoot != null) {
            out.put("parentGitRoot", parentRoot);
            out.put("relativePathFromGitRoot", relative);
        }
        return out;
    }

    // ---- host.checkAuggie -----------------------------------------------------------------------

    /**
     * {@code host.checkAuggie} ({@code host_ops::check_auggie}): resolution
     * only, {@code {available, path?}} and never an RPC error. A configured
     * {@code providers.paths.auggie} that exists wins; then {@code
     * ~/.augment/bin/auggie}, the {@code ~/.augment/auggie-path} marker (first
     * non-blank line, absolute, executable) and the enhanced PATH.
     */
    Map<String, Object> checkAuggie() {
        Path found = null;
        try {
            found = resolveAuggie(providerPaths().get("auggie"));
        } catch (RuntimeException e) {
            // unavailable
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("available", found != null);
        if (found != null) {
            out.put("path", found.toString());
        }
        return out;
    }

    static Path resolveAuggie(String configured) {
        if (configured != null && !configured.strip().isEmpty()) {
            Path p = Path.of(configured.strip());
            if (Files.isRegularFile(p) || Files.isSymbolicLink(p)) {
                return p;
            }
        }
        Path home = ProviderDiscovery.home();
        if (home != null) {
            Path managed = home.resolve(".augment")
                               .resolve("bin")
                               .resolve("auggie");
            if (PathUtils.isExecutableFile(managed)) {
                return managed;
            }
            try {
                for (String line : Files.readAllLines(home.resolve(".augment").resolve("auggie-path"))) {
                    String t = line.strip();
                    if (t.isEmpty()) {
                        continue;
                    }
                    Path recorded = Path.of(t);
                    if (recorded.isAbsolute() && PathUtils.isExecutableFile(recorded)) {
                        return recorded;
                    }
                    break;
                }
            } catch (IOException | RuntimeException e) {
                // no marker
            }
        }
        return ProviderDiscovery.findInDirs(PathUtils.enhancedPathDirs(), "auggie");
    }

    // ---- provider discovery ---------------------------------------------------------------------

    /** The {@code providers.paths} overrides. */
    Map<String, String> providerPaths() {
        var out = new LinkedHashMap<String, String>();
        if (settings != null && settings.effective("providers.paths") instanceof Map<?, ?> m) {
            m.forEach((k, v) -> {
                if (k instanceof String key && v instanceof String val) {
                    out.put(key, val);
                }
            });
        }
        return out;
    }

    /**
     * {@code host.providerDiscovery}: provider availability and the npx
     * launcher (empty in orchestrator mode).
     */
    Map<String, Object> providerDiscovery() {
        if (settings != null && "orchestrator".equals(settings.effective("daemon.mode"))) {
            var npx = new LinkedHashMap<String, Object>();
            npx.put("resolvedPath", null);
            npx.put("version", null);
            npx.put("versionOk", false);
            var out = new LinkedHashMap<String, Object>();
            out.put("providers", List.of());
            out.put("npx", npx);
            return out;
        }
        return ProviderDiscovery.discover(providerPaths());
    }

    // ---- env ------------------------------------------------------------------------------------

    static String enhancedPathFrom(String current) {
        var dirs = new ArrayList<Path>();
        var seen = new LinkedHashSet<Path>();
        for (String d : current.split(File.pathSeparator, -1)) {
            PathUtils.pushDir(dirs, seen, Path.of(d));
        }
        for (Path d : PathUtils.enrichedToolDirs()) {
            PathUtils.pushDir(dirs, seen, d);
        }
        for (String d : List.of("/bin", "/usr/bin", "/usr/local/bin", "/opt/homebrew/bin", "/usr/sbin", "/sbin")) {
            PathUtils.pushDir(dirs, seen, Path.of(d));
        }
        return String.join(File.pathSeparator,
                dirs.stream()
                    .map(Path::toString)
                    .toList());
    }

    /**
     * {@code host.env}: PATH and its entries, the enhanced PATH, login shell,
     * home, sorted variable names.
     */
    Map<String, Object> env() {
        String raw = System.getenv().getOrDefault("PATH", "");
        var entries = new ArrayList<String>();
        for (String s : raw.split(File.pathSeparator, -1)) {
            if (!s.isEmpty()) {
                entries.add(s);
            }
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("path", raw);
        m.put("pathEntries", entries);
        m.put("enhancedPath", enhancedPathFrom(raw));
        String shell = PathUtils.loginShell();
        m.put("shell", shell == null ? "" : shell);
        Path home = PathUtils.homeDir();
        m.put("home", home == null ? "/" : home.toString());
        m.put("varNames",
                new ArrayList<>(new TreeSet<>(System.getenv().keySet())));
        return m;
    }

    /**
     * {@code host.providerAuthStatus}: the Default sign-in verdicts; a Default
     * with saved environment overrides reports the verdict of those settings,
     * a named profile ({@code id@name}) is probed under its own environment,
     * and {@code includeProfiles} adds a row per saved profile.
     */
    private Map<String, Object> providerAuthStatus(Map<String, Object> p) {
        Object pid = p.get("providerId");
        String providerId = null;
        if (pid instanceof String s && !s.isEmpty()) {
            providerId = s;
        } else if (pid != null) {
            throw new RpcException(-32602, "Invalid parameter: providerId must be a non-empty string", Map.of("code", "invalid-params"));
        }
        Object f = p.get("force");
        if (f != null && !(f instanceof Boolean)) {
            throw new RpcException(-32602, "Invalid parameter: force must be a boolean", Map.of("code", "invalid-params"));
        }
        Object inc = p.get("includeProfiles");
        if (inc != null && !(inc instanceof Boolean)) {
            throw new RpcException(-32602, "Invalid parameter: includeProfiles must be a boolean", Map.of("code", "invalid-params"));
        }
        boolean force = Boolean.TRUE.equals(f);
        boolean includeProfiles = Boolean.TRUE.equals(inc) && providerId == null;
        var paths = ProviderAuth.paths(settings);
        // auggie follows the host.checkAuggie precedence: context.auggiePath wins over providers.paths.auggie.
        if (settings != null && settings.effective("context.auggiePath") instanceof String ap && !ap.isBlank()) {
            paths.put("auggie", ap);
        }
        if (providerId != null && providerId.contains("@")) {
            return Map.of("providers",
                    providers == null ? List.of() : providers.profileAuthStatus(providerId, force, paths));
        }
        Map<String, Object> result;
        try {
            result = ProviderAuth.status(providerId, force, paths);
        } catch (IllegalArgumentException e) {
            throw new RpcException(-32602, e.getMessage(), Map.of("code", "invalid-params"));
        }
        if (providers == null) {
            return result;
        }
        @SuppressWarnings("unchecked")
        var rows = (List<Object>) result.get("providers");
        try {
            for (var entry : providers.defaultAuthStatus(providerId, force, paths)) {
                for (int i = 0; i < rows.size(); i++) {
                    if (rows.get(i) instanceof Map<?, ?> row && entry.get("id").equals(row.get("id"))) {
                        rows.set(i, entry);
                    }
                }
            }
        } catch (RuntimeException e) {
            // A failed Default sweep keeps the base rows.
        }
        if (includeProfiles) {
            try {
                rows.addAll(providers.profileAuthStatus(null, force, paths));
            } catch (RuntimeException e) {
                // A failed profile sweep adds no rows.
            }
        }
        return result;
    }
}
