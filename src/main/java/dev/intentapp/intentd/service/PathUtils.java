package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.service.CliEnv.CodexEnvNames;
import dev.intentapp.intentd.service.CliEnv.Credentials;

/**
 * intent-core's {@code path_utils}: the directories a daemon started outside
 * a login shell still needs to find tools in (system and user bin folders,
 * Volta, asdf, nvm (newest first), and the login shell's own PATH, captured
 * once).
 */
final class PathUtils {
    private PathUtils() {}

    /** {@code dirs::home_dir}: {@code $HOME}, else the account's home. */
    static Path homeDir() {
        String env = System.getenv("HOME");
        if (env != null && !env.isEmpty()) {
            return Path.of(env);
        }
        String h = System.getProperty("user.home");
        return h == null || h.isEmpty()
                ? null
                : Path.of(h);
    }

    /** {@code login_shell}: {@code $SHELL}, else (macOS) /bin/zsh. */
    static String loginShell() {
        String env = System.getenv("SHELL");
        if (env != null && !env.isEmpty()) {
            return env;
        }
        return System.getProperty("os.name", "")
                .toLowerCase(Locale.ROOT)
                .contains("mac")
                ? "/bin/zsh" : null;
    }

    private static final String PATH_START = "__INTENT_PATH_S__";
    private static final String PATH_END = "__INTENT_PATH_E__";
    private static final String ENV_START = "__INTENT_ENV_S__";
    private static final String ENV_END = "__INTENT_ENV_E__";

    private static volatile List<Path> loginDirs;
    private static volatile Credentials loginCredentials;

    /**
     * {@code login_shell_credential_env} / {@code
     * login_shell_codex_env_names}: allow-listed credentials from the same
     * capture (secrets: never log them).
     */
    static Credentials loginShellCredentials() {
        loginShellDirs();
        Credentials c = loginCredentials;
        return c != null ? c : new Credentials(new TreeMap<>(), new CodexEnvNames());
    }

    /**
     * {@code login_shell_dirs}: the login shell's PATH, captured once ({@code
     * -ilc}, then {@code -lc}; 5 s each).
     */
    static List<Path> loginShellDirs() {
        List<Path> dirs = loginDirs;
        if (dirs == null) {
            synchronized (PathUtils.class) {
                if (loginDirs == null) {
                    var dirsCaptured = captureLoginShell();
                    if (loginCredentials == null) {
                        loginCredentials = new Credentials(new TreeMap<>(), new CodexEnvNames());
                    }
                    loginDirs = dirsCaptured;
                }
                dirs = loginDirs;
            }
        }
        return dirs;
    }

    private static List<Path> captureLoginShell() {
        String shell = loginShell();
        if (shell == null || File.pathSeparatorChar == ';') {
            return List.of();
        }
        for (String flag : List.of("-ilc", "-lc")) {
            List<Path> dirs = tryCapture(shell, flag);
            if (dirs != null) {
                return dirs;
            }
        }
        return List.of();
    }

    private static List<Path> tryCapture(String shell, String flag) {
        String cmd = "printf '"
                + PATH_START
                + "%s"
                + PATH_END
                + "'  \"$PATH\"; printf '"
                + ENV_START
                + "'; /usr/bin/env -0 2>/dev/null || /usr/bin/awk 'BEGIN{for(k in ENVIRON)printf \"%s=%s%c\",k,ENVIRON[k],0}' 2>/dev/null || true; printf '"
                + ENV_END
                + "'";
        var command = new ArrayList<String>();
        // The shell must not share the daemon's controlling terminal (intentd: setsid in pre_exec).
        if (Files.isExecutable(Path.of("/usr/bin/setsid"))) {
            command.add("/usr/bin/setsid");
        } else if (Files.isExecutable(Path.of("/bin/setsid"))) {
            command.add("/bin/setsid");
        }
        command.add(shell);
        command.add(flag);
        command.add(cmd);
        try {
            Process p = new ProcessBuilder(command)
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectError(Redirect.DISCARD)
                    .start();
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
            String text = new String(out.join(), StandardCharsets.UTF_8);
            int envAt = text.lastIndexOf(ENV_START);
            String region = envAt >= 0 ? text.substring(0, envAt) : text;
            int end = region.lastIndexOf(PATH_END);
            if (end < 0) {
                return null;
            }
            int start = region.substring(0, end).lastIndexOf(PATH_START);
            if (start < 0) {
                return null;
            }
            var dirs = new ArrayList<Path>();
            for (String d : region.substring(start + PATH_START.length(), end).split(File.pathSeparator, -1)) {
                if (!d.isEmpty() && Path.of(d).isAbsolute()) {
                    dirs.add(Path.of(d));
                }
            }
            String payload = "";
            int envEnd = text.lastIndexOf(ENV_END);
            if (envEnd >= 0) {
                int envStart = text.substring(0, envEnd).lastIndexOf(ENV_START);
                if (envStart >= 0) {
                    payload = text.substring(envStart + ENV_START.length(), envEnd);
                }
            }
            loginCredentials = CliEnv.captureCredentials(payload);
            return dirs;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    static void pushDir(List<Path> dirs, Set<Path> seen, Path dir) {
        if (dir.toString().isEmpty()) {
            return;
        }
        if (seen.add(dir)) {
            dirs.add(dir);
        }
    }

    static List<Path> inheritedPathDirs() {
        String path = System.getenv("PATH");
        var out = new ArrayList<Path>();
        if (path != null) {
            for (String d : path.split(File.pathSeparator, -1)) {
                out.add(Path.of(d));
            }
        }
        return out;
    }

    /**
     * {@code nvm_node_version}: (major, minor, patch, stable) of a {@code v*}
     * directory, or null.
     */
    private static long[] nvmVersion(Path p) {
        if (p.getFileName() == null) {
            return null;
        }
        String name = p.getFileName().toString();
        if (!name.startsWith("v")) {
            return null;
        }
        String version = name.substring(1);
        String core = version.split("[-+]", -1)[0];
        String[] parts = core.split("\\.", -1);
        if (parts.length != 3) {
            return null;
        }
        try {
            return new long[] {Long.parseUnsignedLong(parts[0]), Long.parseUnsignedLong(parts[1]), Long.parseUnsignedLong(parts[2]),
                    version.contains("-") ? 0 : 1};
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static int compareVersions(long[] a, long[] b) {
        if (a == null || b == null) {
            return a == null
                    ? (b == null ? 0 : -1)
                    : 1;
        }
        for (int i = 0; i < 4; i++) {
            int c = Long.compareUnsigned(a[i], b[i]);
            if (c != 0) {
                return c;
            }
        }
        return 0;
    }

    /** {@code enriched_tool_dirs}. */
    static List<Path> enrichedToolDirs() {
        return enrichedToolDirs(homeDir());
    }

    static List<Path> enrichedToolDirs(Path home) {
        var dirs = new ArrayList<Path>();
        var seen = new LinkedHashSet<Path>();
        String voltaEnv = System.getenv("VOLTA_HOME");
        Path volta = voltaEnv != null && !voltaEnv.isEmpty()
                ? Path.of(voltaEnv)
                : home == null ? null : home.resolve(".volta");
        for (String p : List.of("/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin", "/opt/homebrew/bin",
                "/opt/homebrew/sbin", "/usr/local/opt/node/bin")) {
            pushDir(dirs, seen, Path.of(p));
        }
        if (home != null) {
            pushDir(dirs, seen,
                    home.resolve(".npm-global").resolve("bin"));
            pushDir(dirs, seen,
                    home.resolve(".npm-packages").resolve("bin"));
            pushDir(dirs, seen,
                    home.resolve(".local").resolve("bin"));
        }
        if (volta != null) {
            pushDir(dirs, seen, volta.resolve("bin"));
        }
        if (home != null) {
            pushDir(dirs, seen,
                    home.resolve(".asdf").resolve("shims"));
            Path nvm = home.resolve(".nvm")
                           .resolve("versions")
                           .resolve("node");
            try (var entries = Files.list(nvm)) {
                var versions = new ArrayList<>(entries.toList());
                versions.sort(Comparator.<Path, long[]>comparing(PathUtils::nvmVersion, PathUtils::compareVersions)
                        .thenComparing(p -> p.getFileName().toString())
                        .reversed());
                for (Path v : versions) {
                    pushDir(dirs, seen, v.resolve("bin"));
                }
            } catch (IOException e) {
                // no nvm
            }
        }
        for (Path d : loginShellDirs()) {
            pushDir(dirs, seen, d);
        }
        return dirs;
    }

    /**
     * {@code enhanced_path_dirs}: the inherited PATH, then the enriched tool
     * directories.
     */
    static List<Path> enhancedPathDirs() {
        var dirs = new ArrayList<Path>();
        var seen = new LinkedHashSet<Path>();
        for (Path d : inheritedPathDirs()) {
            pushDir(dirs, seen, d);
        }
        for (Path d : enrichedToolDirs()) {
            pushDir(dirs, seen, d);
        }
        return dirs;
    }

    /** {@code is_nvm_node_bin_dir}: {@code .nvm/versions/node/<v>/bin}. */
    static boolean isNvmNodeBinDir(Path p) {
        Path version = p.getParent();
        Path node = version == null ? null : version.getParent();
        Path versions = node == null ? null : node.getParent();
        Path nvm = versions == null ? null : versions.getParent();
        return nvm != null
                && "bin".equals(String.valueOf(p.getFileName()))
                && "node".equals(String.valueOf(node.getFileName()))
                && "versions".equals(String.valueOf(versions.getFileName()))
                && ".nvm".equals(String.valueOf(nvm.getFileName()));
    }

    /** {@code is_executable_file}: a regular file with an execute bit. */
    static boolean isExecutableFile(Path p) {
        return Files.isRegularFile(p) && Files.isExecutable(p);
    }

    /** {@code is_file() || is_symlink()}. */
    static boolean fileOrSymlink(Path p) {
        return Files.isRegularFile(p) || Files.isSymbolicLink(p);
    }
}
