package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

/**
 * Pure helpers of script runs, ported from intentd's {@code script_ops.rs},
 * {@code shell.rs}, {@code path_utils.rs} and {@code identity.rs}: the shell
 * argv, the saved-script environment, local dev-server URL detection and the
 * {@code script.output} / {@code script.run} reply text.
 */
final class ScriptRuns {
    private ScriptRuns() {}

    static final List<String> SCRUBBED_ENV_VARS = List.of("npm_config_prefix", "XPC_FLAGS");
    static final List<String> GIT_IDENTITY_ENV_VARS = List.of("GIT_AUTHOR_NAME", "GIT_AUTHOR_EMAIL", "GIT_COMMITTER_NAME", "GIT_COMMITTER_EMAIL");
    static final String OUTPUT_TAIL_TRUNCATED_NOTE = "older output omitted to fit the reply size limit";

    // ---- shell --------------------------------------------------------------------------------

    /** {@code default_shell} (POSIX): $SHELL, else /bin/sh. */
    static String defaultShell() {
        String shell = System.getenv("SHELL");
        return shell != null ? shell : "/bin/sh";
    }

    /** {@code shell_args} (POSIX): sh and dash get -c; login shells -l -c. */
    static List<String> shellArgs(String shell, String command) {
        Path name = Path.of(shell).getFileName();
        String file = (name == null ? shell : name.toString()).toLowerCase(Locale.ROOT);
        String base = file.endsWith(".exe") ? file.substring(0, file.length() - 4) : file;
        if (base.equals("sh") || base.equals("dash")) {
            return List.of("-c", command);
        }
        return List.of("-l", "-c", command);
    }

    // ---- environment --------------------------------------------------------------------------

    private static void pushDir(List<String> dirs, Set<Path> seen, String dir) {
        if (dir.isEmpty()) {
            return;
        }
        if (seen.add(Path.of(dir).normalize())) {
            dirs.add(dir);
        }
    }

    private static long[] nvmNodeVersion(Path path) {
        Path name = path.getFileName();
        if (name == null || !name.toString().startsWith("v")) {
            return null;
        }
        String version = name.toString().substring(1);
        String core = version.split("[-+]", -1)[0];
        String[] parts = core.split("\\.", -1);
        if (parts.length != 3) {
            return null;
        }
        try {
            long[] out = new long[4];
            for (int i = 0; i < 3; i++) {
                if (parts[i].isEmpty() || !parts[i].chars().allMatch(c -> c >= '0' && c <= '9')) {
                    return null;
                }
                out[i] = Long.parseUnsignedLong(parts[i]);
            }
            out[3] = version.contains("-") ? 0 : 1;
            return out;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static int compareVersion(long[] a, long[] b) {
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

    /**
     * {@code enhanced_path_dirs} (POSIX): the inherited PATH, then common
     * tool directories and the nvm Node versions, newest first. The
     * login-shell PATH capture comes with provider discovery.
     */
    static List<String> enhancedPathDirs(String home) {
        var dirs = new ArrayList<String>();
        var seen = new HashSet<Path>();
        String path = System.getenv("PATH");
        if (path != null) {
            for (String d : path.split(File.pathSeparator, -1)) {
                pushDir(dirs, seen, d);
            }
        }
        for (String d : List.of("/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin", "/opt/homebrew/bin",
                "/opt/homebrew/sbin", "/usr/local/opt/node/bin")) {
            pushDir(dirs, seen, d);
        }
        if (home != null) {
            for (String sub : List.of(".npm-global/bin", ".npm-packages/bin", ".local/bin")) {
                pushDir(dirs, seen,
                        Path.of(home, sub).toString());
            }
        }
        String volta = System.getenv("VOLTA_HOME");
        if (volta != null && !volta.isEmpty()) {
            pushDir(dirs, seen,
                    Path.of(volta, "bin").toString());
        } else if (home != null) {
            pushDir(dirs, seen,
                    Path.of(home, ".volta", "bin").toString());
        }
        if (home != null) {
            pushDir(dirs, seen,
                    Path.of(home, ".asdf", "shims").toString());
            var versions = new ArrayList<Path>();
            try (DirectoryStream<Path> entries = Files.newDirectoryStream(Path.of(home, ".nvm", "versions", "node"))) {
                entries.forEach(versions::add);
            } catch (IOException | RuntimeException e) {
                // no nvm
            }
            versions.sort(Comparator.<Path, long[]>comparing(ScriptRuns::nvmNodeVersion, ScriptRuns::compareVersion)
                    .thenComparing(p -> p.getFileName().toString())
                    .reversed());
            for (Path v : versions) {
                pushDir(dirs, seen,
                        v.resolve("bin").toString());
            }
        }
        return dirs;
    }

    static String enhancedShellPath() {
        var dirs = enhancedPathDirs(String.valueOf(PathUtils.homeDir()));
        return dirs.isEmpty() ? null : String.join(File.pathSeparator, dirs);
    }

    /**
     * {@code commit_identity_env}: the GIT_AUTHOR / GIT_COMMITTER vars of the
     * repository containing {@code cwd}, skipping vars the daemon inherited.
     */
    static List<Entry<String, String>> commitIdentityEnv(Path cwd) {
        if (cwd == null || !Files.isDirectory(cwd) || !GitCli.run(cwd, "rev-parse", "--git-dir").ok()) {
            return List.of();
        }
        var name = GitCli.run(cwd, "config", "--get", "user.name");
        var email = GitCli.run(cwd, "config", "--get", "user.email");
        if (!name.ok() || !email.ok()) {
            return List.of();
        }
        String n = name.out().strip();
        String e = email.out().strip();
        if (n.isEmpty() || e.isEmpty()) {
            return List.of();
        }
        var out = new ArrayList<Entry<String, String>>();
        for (String key : GIT_IDENTITY_ENV_VARS) {
            if (System.getenv(key) == null) {
                out.add(new SimpleEntry<>(key, key.endsWith("EMAIL") ? e : n));
            }
        }
        return out;
    }

    /** {@code saved_script_env_overlay}. */
    static List<Entry<String, String>> envOverlay(Path cwd, Map<String, String> scriptEnv) {
        var env = new ArrayList<Entry<String, String>>();
        GitCredential.childEnv(cwd).forEach((k, v) -> env.add(new SimpleEntry<>(k, v)));
        env.add(new SimpleEntry<>("FORCE_COLOR", "1"));
        env.add(new SimpleEntry<>("TERM", "xterm-256color"));
        env.add(new SimpleEntry<>("PAGER", "cat"));
        env.add(new SimpleEntry<>("GIT_PAGER", "cat"));
        String path = enhancedShellPath();
        if (path != null) {
            env.add(new SimpleEntry<>("PATH", path));
        }
        env.addAll(commitIdentityEnv(cwd));
        if (scriptEnv != null) {
            for (var e : scriptEnv.entrySet()) {
                env.add(new SimpleEntry<>(e.getKey(), e.getValue()));
            }
        }
        return env;
    }

    /** {@code scrubbed_env_vars_except}. */
    static List<String> scrubbedExcept(List<Entry<String, String>> overlay) {
        return SCRUBBED_ENV_VARS.stream()
                                .filter(name -> overlay.stream().noneMatch(e -> e.getKey().equals(name)))
                                .toList();
    }

    // ---- URL detection ------------------------------------------------------------------------

    /**
     * {@code find_local_url}: the first
     * http(s)://localhost|127.0.0.1:PORT[/path].
     */
    static String findLocalUrl(String text) {
        int i = 0;
        while (i < text.length()) {
            String url = matchLocalUrl(text, i);
            if (url != null) {
                return url;
            }
            i += Character.charCount(text.codePointAt(i));
        }
        return null;
    }

    private static String matchLocalUrl(String s, int at) {
        String scheme = s.startsWith("https://", at)
                ? "https://"
                : s.startsWith("http://", at) ? "http://" : null;
        if (scheme == null) {
            return null;
        }
        int i = at + scheme.length();
        String host = s.startsWith("localhost", i)
                ? "localhost"
                : s.startsWith("127.0.0.1", i) ? "127.0.0.1" : null;
        if (host == null) {
            return null;
        }
        i += host.length();
        if (i >= s.length() || s.charAt(i) != ':') {
            return null;
        }
        i++;
        int digits = i;
        while (i < s.length() && s.charAt(i) >= '0' && s.charAt(i) <= '9') {
            i++;
        }
        if (i == digits) {
            return null;
        }
        String port = s.substring(digits, i);
        int pathStart = i;
        if (i < s.length() && s.charAt(i) == '/') {
            while (i < s.length()) {
                int cp = s.codePointAt(i);
                if (SetContentRules.isUnicodeWhiteSpace(cp)
                        || cp == ')'
                        || cp == '}'
                        || cp == ']'
                        || cp == '"'
                        || cp == '\'') {
                    break;
                }
                i += Character.charCount(cp);
            }
        }
        return scheme + host + ":" + port + s.substring(pathStart, i);
    }

    // ---- replies ------------------------------------------------------------------------------

    /** {@code clamp_line_count}. */
    static int clampLineCount(Long maxLines, int fallback) {
        long n = maxLines == null ? fallback : maxLines;
        return (int) Math.clamp(n, 1, 10_000);
    }

    /** {@code format_output_tail}. */
    static String formatOutputTail(String tail, int total, int lineCount) {
        var cut = TerminalText.tailWithinJsonBytes(tail, TerminalText.OUTPUT_TAIL_MAX_JSON_BYTES);
        String header;
        if (cut.cut()) {
            int shown = cut.text().split("\n", -1).length;
            header = "[showing last "
                     + shown
                     + " of "
                     + total
                     + " lines; "
                     + OUTPUT_TAIL_TRUNCATED_NOTE
                     + "]";
        } else if (total > lineCount) {
            header = "[showing last " + lineCount + " of " + total + " lines]";
        } else {
            header = "[" + total + " lines]";
        }
        return header + "\n" + cut.text();
    }

    /** {@code run_result}. */
    static Map<String, Object> runResult(long exitCode, String output, boolean timedOut) {
        var cut = TerminalText.tailWithinJsonBytes(output, TerminalText.OUTPUT_TAIL_MAX_JSON_BYTES);
        var reply = new LinkedHashMap<String, Object>();
        reply.put("exitCode", exitCode);
        reply.put("output", cut.text());
        reply.put("timedOut", timedOut);
        if (cut.cut()) {
            reply.put("outputTruncated", true);
        }
        return reply;
    }

    /** {@code last_n_lines}. */
    static String lastNLines(String text, int n) {
        String[] lines = text.split("\n", -1);
        if (lines.length <= n) {
            return text;
        }
        return String.join("\n", Arrays.asList(lines).subList(lines.length - n, lines.length));
    }
}
