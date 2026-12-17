package dev.intentapp.intentd.service;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Plugins.Entry;
import dev.intentapp.intentd.service.Plugins.Installed;
import dev.intentapp.intentd.service.Plugins.Loaded;
import dev.intentapp.intentd.service.Plugins.Paths;
import dev.intentapp.intentd.service.Plugins.Reject;

/**
 * {@code plugin.*} on user-scope plugins (intentd {@code plugins/ops.rs}).
 * Mutations are serialized, stage into a hidden sibling directory, validate,
 * then swap in by rename, so a failed install or update never leaves a
 * half-written plugin. The MCP hub sync after a change comes with {@code
 * mcp.servers.*}.
 */
public final class PluginService {
    static final long CLONE_TIMEOUT_SECONDS = 180;
    static final int MAX_COPY_ENTRIES = 20_000;
    private static final Object MUTATION_LOCK = new Object();

    /** Test seam: fixed plugin paths. */
    volatile Paths override;

    /**
     * The MCP hub sync after a successful change ({@code sync_plugin_servers});
     * the name to refresh on update.
     */
    private volatile Consumer<String> onChange = name -> {};

    public void onChange(Consumer<String> hook) {
        this.onChange = hook;
    }

    private <T> T synced(T result, String refresh) {
        onChange.accept(refresh);
        return result;
    }

    public void register(Router router) {
        router.register("plugin.list", (p, c) -> list());
        router.register("plugin.install",
                (p, c) ->
                        synced(install(requireStr(p.raw(), "source")), null));
        router.register("plugin.update",
                (p, c) -> {
                    String name = requireStr(p.raw(), "name");
                    return synced(update(name), name);
                });
        router.register("plugin.uninstall",
                (p, c) -> {
                    String name = requireStr(p.raw(), "name");
                    boolean keepData = Boolean.TRUE.equals(p.raw().get("keepData"));
                    return synced(uninstall(name, keepData), null);
                });
        router.register("plugin.toggle",
                (p, c) -> {
                    String name = requireStr(p.raw(), "name");
                    if (!(p.raw().get("enabled") instanceof Boolean enabled)) {
                        throw RpcException.invalidParams("enabled is required");
                    }
                    return synced(toggle(name, enabled), null);
                });
    }

    private static String requireStr(Map<String, Object> raw, String name) {
        if (raw.get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    private Paths paths() {
        if (override != null) {
            return override;
        }
        Paths p = Paths.user();
        if (p == null) {
            throw RpcException.internal("home directory is not set");
        }
        return p;
    }

    private static RpcException io(String action, IOException e) {
        return RpcException.internal(action + ": " + FileService.ioText(e));
    }

    Map<String, Object> list() {
        return Plugins.listValue(paths());
    }

    Map<String, Object> install(String rawSource) {
        Paths paths = paths();
        synchronized (MUTATION_LOCK) {
            String[] classified = classifySource(rawSource);
            String kind = classified[0];
            String source = classified[1];
            Staged staged = stage(paths, kind, source);
            String name = staged.plugin().name();
            Path target = paths.pluginDir(name);
            if (Files.exists(target)) {
                staged.discard();
                throw RpcException.invalidParams("plugin `" + name + "` is already installed; update or uninstall it first");
            }
            try {
                Files.move(staged.dir(), target);
            } catch (IOException e) {
                throw io("install plugin", e);
            }
            var registry = paths.readRegistry();
            registry.put(name, new Entry(source, kind, true, System.currentTimeMillis()));
            try {
                paths.writeRegistry(registry);
            } catch (IOException e) {
                throw io("write plugins.json", e);
            }
            return pluginValue(paths, name);
        }
    }

    Map<String, Object> update(String name) {
        Paths paths = paths();
        synchronized (MUTATION_LOCK) {
            var registry = paths.readRegistry();
            Entry entry = registry.getOrDefault(name, Entry.DEFAULT);
            Path target = paths.pluginDir(name);
            if (!Files.isDirectory(target)) {
                throw RpcException.notFound("plugin `" + name + "` is not installed");
            }
            if (entry.source() == null || entry.kind() == null) {
                throw RpcException.invalidParams("plugin `" + name + "` was not installed from a source Intent can update");
            }
            Staged staged = stage(paths, entry.kind(), entry.source());
            if (!staged.plugin()
                       .name()
                       .equals(name)) {
                String found = staged.plugin().name();
                staged.discard();
                throw RpcException.invalidParams("source now provides plugin `" + found + "`, not `" + name + "`");
            }
            Path retired = paths.pluginsDir().resolve(".retired-" + UUID.randomUUID());
            try {
                Files.move(target, retired);
            } catch (IOException e) {
                throw io("replace plugin", e);
            }
            try {
                Files.move(staged.dir(), target);
            } catch (IOException e) {
                try {
                    Files.move(retired, target);
                } catch (IOException ignored) {
                    // intentd ignores a failed restore
                }
                staged.discard();
                throw io("replace plugin", e);
            }
            Plugins.removeQuietly(retired);
            registry.put(
                    name,
                    new Entry(entry.source(), entry.kind(), entry.enabled(),
                            System.currentTimeMillis()));
            try {
                paths.writeRegistry(registry);
            } catch (IOException e) {
                throw io("write plugins.json", e);
            }
            return pluginValue(paths, name);
        }
    }

    Map<String, Object> uninstall(String rawName, boolean keepData) {
        Paths paths = paths();
        synchronized (MUTATION_LOCK) {
            String name = installedName(paths, rawName);
            try {
                Plugins.removeDirAll(paths.pluginDir(name));
            } catch (IOException e) {
                throw io("remove plugin", e);
            }
            if (!keepData) {
                Path data = paths.dataDir(name);
                if (Files.exists(data)) {
                    try {
                        Plugins.removeDirAll(data);
                    } catch (IOException e) {
                        throw io("remove plugin data", e);
                    }
                }
            }
            var registry = paths.readRegistry();
            if (registry.remove(name) != null) {
                try {
                    paths.writeRegistry(registry);
                } catch (IOException e) {
                    throw io("write plugins.json", e);
                }
            }
            var out = new LinkedHashMap<String, Object>();
            out.put("name", name);
            out.put("removed", true);
            return out;
        }
    }

    Map<String, Object> toggle(String rawName, boolean enabled) {
        Paths paths = paths();
        synchronized (MUTATION_LOCK) {
            String name = installedName(paths, rawName);
            var registry = paths.readRegistry();
            Entry e = registry.getOrDefault(name, Entry.DEFAULT);
            registry.put(
                    name,
                    new Entry(e.source(), e.kind(), enabled,
                            e.installedAt()));
            try {
                paths.writeRegistry(registry);
            } catch (IOException ex) {
                throw io("write plugins.json", ex);
            }
            return pluginValue(paths, name);
        }
    }

    private static String installedName(Paths paths, String name) {
        if (!name.startsWith(".")
                && name.indexOf('/') < 0
                && name.indexOf('\\') < 0
                && Files.isDirectory(paths.pluginDir(name))) {
            return name;
        }
        throw RpcException.notFound("plugin `" + name + "` is not installed");
    }

    private static Map<String, Object> pluginValue(Paths paths, String name) {
        for (Installed p : Plugins.listInstalled(paths)) {
            if (p.dirName().equals(name)) {
                var out = new LinkedHashMap<String, Object>();
                out.put("plugin", Plugins.info(p));
                return out;
            }
        }
        throw RpcException.notFound("plugin `" + name + "` is not installed");
    }

    /**
     * {@code classify_source}: [kind, source]; git URLs clone, else an absolute
     * folder ({@code ~/} expanded).
     */
    static String[] classifySource(String raw) {
        String source = SkillService.rustTrim(raw);
        if (source.isEmpty()) {
            throw RpcException.invalidParams("source is required");
        }
        boolean git = List.of("https://", "http://", "ssh://", "git://", "git@")
                .stream()
                .anyMatch(source::startsWith);
        if (git) {
            if (source.startsWith("-") || source.codePoints().anyMatch(Plugins::rustWhitespace)) {
                throw RpcException.invalidParams("invalid git URL");
            }
            return new String[] {"git", source};
        }
        Path path;
        if (source.startsWith("~/")) {
            Path home = Paths.home();
            if (home == null) {
                throw RpcException.invalidParams("home directory is not set");
            }
            path = Plugins.join(home, source.substring(2));
        } else {
            path = Path.of(source);
        }
        if (!path.isAbsolute()) {
            throw RpcException.invalidParams("source must be a git URL or an absolute folder path");
        }
        if (!Files.isDirectory(path)) {
            throw RpcException.invalidParams("folder `" + path + "` does not exist");
        }
        return new String[] {"path", path.toString()};
    }

    record Staged(Path dir, Loaded plugin) {
        void discard() {
            Plugins.removeQuietly(dir);
        }
    }

    private static Staged stage(Paths paths, String kind, String source) {
        Path pluginsDir = paths.pluginsDir();
        try {
            Files.createDirectories(pluginsDir);
        } catch (IOException e) {
            throw io("create plugins folder", e);
        }
        Path dir = pluginsDir.resolve(".staging-" + UUID.randomUUID());
        try {
            if (kind.equals("git")) {
                cloneInto(source, dir);
            } else {
                copyTree(Path.of(source), dir);
            }
        } catch (RuntimeException e) {
            Plugins.removeQuietly(dir);
            throw e;
        }
        try {
            return new Staged(dir, Plugins.load(dir, paths.dataDir("staging")));
        } catch (Reject r) {
            Plugins.removeQuietly(dir);
            throw RpcException.invalidParams("not a valid plugin: " + r.getMessage());
        }
    }

    private static void cloneInto(String url, Path dir) {
        var pb = new ProcessBuilder("git", "clone", "--depth", "1", "--quiet", "--",
                url, dir.toString());
        GitCli.applyEnhancedGitPath(pb);
        pb.environment().put("GIT_TERMINAL_PROMPT", "0");
        pb.redirectInput(Redirect.from(new File("/dev/null")));
        pb.redirectOutput(Redirect.DISCARD);
        Process proc;
        try {
            proc = pb.start();
        } catch (IOException e) {
            throw RpcException.internal("cannot run git: " + FileService.ioText(e));
        }
        var stderr = new ByteArrayOutputStream();
        Thread drain = Thread.ofVirtual().start(() -> {
            try {
                proc.getErrorStream().transferTo(stderr);
            } catch (IOException ignored) {
                // the process went away
            }
        });
        try {
            if (!proc.waitFor(CLONE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                throw RpcException.invalidParams("git clone timed out");
            }
            drain.join();
        } catch (InterruptedException e) {
            proc.destroyForcibly();
            Thread.currentThread().interrupt();
            throw RpcException.internal("cannot run git: interrupted");
        }
        if (proc.exitValue() == 0) {
            Plugins.removeQuietly(dir.resolve(".git"));
            return;
        }
        String text = new String(stderr.toByteArray(), StandardCharsets.UTF_8);
        throw RpcException.invalidParams("git clone failed: " + SkillService.rustTrim(text));
    }

    /**
     * {@code copy_tree}: skip {@code .git}, copy links as links, at most 20,000
     * entries.
     */
    static void copyTree(Path from, Path to) {
        int[] remaining = {MAX_COPY_ENTRIES};
        copyDir(from, to, remaining);
    }

    private static void copyDir(Path from, Path to, int[] remaining) {
        try {
            Files.createDirectories(to);
        } catch (IOException e) {
            throw io("copy plugin", e);
        }
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(from)) {
            for (Path src : ds) {
                if (remaining[0] == 0) {
                    throw RpcException.invalidParams("plugin folder has too many files");
                }
                remaining[0]--;
                String name = src.getFileName().toString();
                if (name.equals(".git")) {
                    continue;
                }
                Path dst = to.resolve(name);
                if (Files.isSymbolicLink(src)) {
                    try {
                        Files.createSymbolicLink(dst, Files.readSymbolicLink(src));
                    } catch (IOException e) {
                        throw io("copy plugin", e);
                    }
                } else if (Files.isDirectory(src, LinkOption.NOFOLLOW_LINKS)) {
                    copyDir(src, dst, remaining);
                } else if (Files.isRegularFile(src, LinkOption.NOFOLLOW_LINKS)) {
                    try {
                        Files.copy(src, dst, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES);
                    } catch (IOException e) {
                        throw io("copy plugin", e);
                    }
                }
            }
        } catch (IOException | DirectoryIteratorException e) {
            throw io("read plugin folder", e instanceof IOException io ? io : ((DirectoryIteratorException) e).getCause());
        }
    }
}
