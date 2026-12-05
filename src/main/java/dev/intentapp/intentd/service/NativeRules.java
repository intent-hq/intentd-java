package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.service.InstalledCli.Cli;
import dev.intentapp.intentd.service.InstalledCli.Runtime;

/**
 * Which workspace rule files a provider loads by itself, so harness 3.10 (and
 * 3.12 on) skips injecting them a second time (intentd {@code
 * native_rules.rs}). Every check fails safe: when anything is unknown the file
 * counts as not loaded and is injected.
 * <ul>
 * <li>Claude Code always loads {@code CLAUDE.md}; from 2.1.281 also {@code
 * AGENTS.md} when the project has no {@code CLAUDE.md}, {@code
 * CLAUDE.local.md} or {@code .claude/CLAUDE.md} (here or above). An off switch
 * ({@code CLAUDE_CODE_DISABLE_CLAUDE_MDS}, {@code CLAUDE_CODE_SIMPLE}) or a
 * {@code claudeMdExcludes} setting (or an unreadable settings file) turns it
 * off.</li>
 * <li>Codex loads {@code AGENTS.md} from the project root within {@code
 * project_doc_max_bytes} (default 32 KiB), prefers {@code AGENTS.override.md},
 * and loads nothing for an untrusted project.</li>
 * </ul>
 */
final class NativeRules {
    private NativeRules() {}

    static final int[] CLAUDE_AGENTS_MD_MIN = {2, 1, 281};
    static final long CODEX_DEFAULT_PROJECT_DOC_MAX_BYTES = 32 * 1024;
    static final List<String> CLAUDE_INSTRUCTION_OFF_ENV = List.of("CLAUDE_CODE_DISABLE_CLAUDE_MDS", "CLAUDE_CODE_SIMPLE");
    static final Path CLAUDE_MANAGED_SETTINGS = Path.of("/etc/claude-code/managed-settings.json");
    static final Path CODEX_SYSTEM_CONFIG = Path.of("/etc/codex/config.toml");

    /** {@code RuleExecutor}: what runs the agent, as far as rule loading goes. */
    record Executor(String providerId, String cliVersion, Long codexDocCap) {}

    private static final Pattern VERSION = Pattern.compile("(\\d+)\\.(\\d+)\\.(\\d+)");

    static int[] parseVersion(String text) {
        if (text == null) {
            return null;
        }
        Matcher m = VERSION.matcher(text);
        return m.find() ? new int[] {Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)), Integer.parseInt(m.group(3))} : null;
    }

    private static boolean atLeast(int[] v, int[] min) {
        for (int i = 0; i < 3; i++) {
            if (v[i] != min[i]) {
                return v[i] > min[i];
            }
        }
        return true;
    }

    private static boolean regularFile(Path p) {
        return Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS);
    }

    /**
     * {@code native_loader}: the provider that loads {@code source} itself, or
     * null.
     */
    static String nativeLoader(String source, Path workspace, Executor ex) {
        if (ex == null || workspace == null || !regularFile(workspace.resolve(source))) {
            return null;
        }
        switch (ex.providerId() + "|" + source) {
            case "claude-code|CLAUDE.md" -> {
                return parseVersion(ex.cliVersion()) != null ? "Claude Code" : null;
            }
            case "claude-code|AGENTS.md" -> {
                int[] v = parseVersion(ex.cliVersion());
                return v != null && atLeast(v, CLAUDE_AGENTS_MD_MIN) && !claudeInstructionsAbove(workspace)
                        ? "Claude Code"
                        : null;
            }
            case "codex|AGENTS.md" -> {
                if (ex.codexDocCap() == null) {
                    return null;
                }
                long len;
                try {
                    len = Files.size(workspace.resolve(source));
                } catch (IOException e) {
                    return null;
                }
                return len <= ex.codexDocCap() && Files.exists(workspace.resolve(".git")) && !Files.exists(workspace.resolve("AGENTS.override.md"))
                        ? "Codex"
                        : null;
            }
            default -> {
                return null;
            }
        }
    }

    private static boolean claudeInstructionsAbove(Path workspace) {
        for (Path dir = workspace.toAbsolutePath();
             dir != null;
             dir = dir.getParent()) {
            for (String name : List.of("CLAUDE.md", "CLAUDE.local.md", ".claude/CLAUDE.md")) {
                if (Files.exists(dir.resolve(name))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * {@code local_executor}: the executor of a local spawn of {@code providerId}
     * (null for a provider that loads no rule files itself). {@code launchEnv}
     * reads the launch overlay (a profile's values; null when unset).
     */
    static Executor localExecutor(String providerId, Function<String, String> launchEnv, Path workspace) {
        if (providerId == null || workspace == null) {
            return null;
        }
        Function<String, String> env = key -> {
            String v = launchEnv == null ? null : launchEnv.apply(key);
            return v != null ? v : System.getenv(key);
        };
        switch (providerId) {
            case "claude-code" -> {
                var settings = new ArrayList<Path>(
                        List.of(workspace.resolve(".claude").resolve("settings.json"),
                                workspace.resolve(".claude").resolve("settings.local.json"), CLAUDE_MANAGED_SETTINGS));
                String configDir = env.apply("CLAUDE_CONFIG_DIR");
                Path home = PathUtils.homeDir();
                if (configDir != null && !configDir.isBlank()) {
                    settings.add(Path.of(configDir).resolve("settings.json"));
                } else if (home != null) {
                    settings.add(home.resolve(".claude").resolve("settings.json"));
                }
                if (claudeOff(launchEnv, settings)) {
                    return new Executor(providerId, null, null);
                }
                var runtime = Runtime.resolve(Cli.CLAUDE);
                String version = runtime == null ? null : ProviderDiscovery.cachedVersion(runtime.path());
                return new Executor(providerId, version, null);
            }
            case "codex" -> {
                String codexHome = env.apply("CODEX_HOME");
                Path home = codexHome != null && !codexHome.isBlank()
                        ? Path.of(codexHome)
                        : PathUtils.homeDir() == null ? null : PathUtils.homeDir().resolve(".codex");
                return new Executor(providerId, null,
                        home == null ? null : codexDocCap(home, workspace));
            }
            default -> {
                return null;
            }
        }
    }

    /** {@code claude_native_off}. */
    static boolean claudeOff(Function<String, String> launchEnv, List<Path> settings) {
        for (String key : CLAUDE_INSTRUCTION_OFF_ENV) {
            if (truthy(launchEnv == null ? null : launchEnv.apply(key)) || truthy(System.getenv(key))) {
                return true;
            }
        }
        for (Path p : settings) {
            try {
                if (Files.readString(p).contains("claudeMdExcludes")) {
                    return true;
                }
            } catch (NoSuchFileException e) {
                // no file in this tier
            } catch (IOException | RuntimeException e) {
                return true;
            }
        }
        return false;
    }

    static boolean truthy(String value) {
        if (value == null) {
            return false;
        }
        String v = value.strip().toLowerCase(Locale.ROOT);
        return !v.isEmpty() && !List.of("0", "false", "no", "off").contains(v);
    }

    /**
     * {@code codex_doc_cap}: the smallest {@code project_doc_max_bytes}
     * anywhere, else 32 KiB; null when unknown.
     */
    static Long codexDocCap(Path codexHome, Path workspace) {
        List<Path> trust = trustPaths(workspace);
        if (trust == null) {
            return null;
        }
        long cap = CODEX_DEFAULT_PROJECT_DOC_MAX_BYTES;
        for (Path config : List.of(CODEX_SYSTEM_CONFIG, codexHome.resolve("config.toml"),
                workspace.resolve(".codex").resolve("config.toml"))) {
            String text;
            try {
                text = Files.readString(config);
            } catch (NoSuchFileException e) {
                continue;
            } catch (IOException | RuntimeException e) {
                return null;
            }
            Map<String, Object> doc;
            try {
                doc = new Toml(text).values();
            } catch (RuntimeException e) {
                return null;
            }
            if (untrusted(doc, trust)) {
                return null;
            }
            Long smallest = smallestCap(doc);
            if (smallest == null) {
                return null;
            }
            cap = Math.min(cap, smallest);
        }
        return cap;
    }

    private static Long smallestCap(Map<?, ?> table) {
        long cap = Long.MAX_VALUE;
        for (var e : table.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object value = e.getValue();
            switch (key) {
                case "project_doc_max_bytes" -> {
                    if (!(value instanceof Long l) || l < 0) {
                        return null;
                    }
                    cap = Math.min(cap, l);
                }
                case "project_root_markers" -> {
                    return null;
                }
                case "projects" -> {
                    // trust entries, not caps
                }
                default -> {
                    if (value instanceof Map<?, ?> sub) {
                        Long s = smallestCap(sub);
                        if (s == null) {
                            return null;
                        }
                        cap = Math.min(cap, s);
                    }
                }
            }
        }
        return cap;
    }

    /**
     * {@code codex_trust_paths}: the path, its canonical form and a worktree's
     * main repository root.
     */
    private static List<Path> trustPaths(Path workspace) {
        var out = new ArrayList<Path>(List.of(workspace));
        try {
            out.add(workspace.toRealPath());
        } catch (IOException e) {
            // keep the given path
        }
        Path dotGit = workspace.resolve(".git");
        if (Files.exists(dotGit, LinkOption.NOFOLLOW_LINKS) && !Files.isDirectory(dotGit, LinkOption.NOFOLLOW_LINKS)) {
            try {
                String text = Files.readString(dotGit).strip();
                if (!text.startsWith("gitdir:")) {
                    return null;
                }
                Path gitdir = workspace.resolve(text.substring("gitdir:".length())
                        .strip());
                Path common = gitdir.resolve(Files.readString(gitdir.resolve("commondir"))
                        .strip())
                                    .toRealPath();
                if (common.getParent() == null) {
                    return null;
                }
                out.add(common.getParent());
            } catch (IOException | RuntimeException e) {
                return null;
            }
        }
        return out;
    }

    private static boolean untrusted(Map<String, Object> doc, List<Path> paths) {
        if (!(doc.get("projects") instanceof Map<?, ?> projects)) {
            return false;
        }
        for (var e : projects.entrySet()) {
            if (!(e.getValue() instanceof Map<?, ?> entry) || !"untrusted".equals(entry.get("trust_level"))) {
                continue;
            }
            Path key = Path.of(String.valueOf(e.getKey()));
            Path canonical;
            try {
                canonical = key.toRealPath();
            } catch (IOException e2) {
                canonical = key;
            }
            for (Path p : paths) {
                if (p.startsWith(key) || p.startsWith(canonical)) {
                    return true;
                }
            }
        }
        return false;
    }
}
