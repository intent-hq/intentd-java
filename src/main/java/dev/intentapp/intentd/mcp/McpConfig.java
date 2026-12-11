package dev.intentapp.intentd.mcp;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * intent-acp's {@code mcp_config} / {@code mcp_env} for the agent's own
 * servers: the {@code workspace-mcp} stdio entry ({@code <daemon>
 * mcp-bridge --connect <addr>}, token in the env) with the baseline env
 * (the daemon's env minus likely secrets) merged in, rendered as an
 * {@code --mcp-config} file, an opencode {@code mcp} block, or ACP
 * {@code session/new} servers.
 */
public final class McpConfig {
    private McpConfig() {}

    /** A normalized stdio server. */
    public record Stdio(String command, List<String> args, TreeMap<String, String> env) {}

    static final List<String> INTENT_CONTROLLED_ENV_KEYS = List.of("ELECTRON_RUN_AS_NODE");
    static final List<String> SECRET_ENV_KEY_DENYLIST = List.of(
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "GITHUB_TOKEN",
            "GH_TOKEN",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "GOOGLE_API_KEY",
            "GEMINI_API_KEY",
            "HF_TOKEN",
            "NPM_TOKEN",
            "SLACK_TOKEN",
            "FIGMA_TOKEN");

    /** {@code is_likely_secret_env_key}. */
    public static boolean isLikelySecretEnvKey(String key) {
        if (SECRET_ENV_KEY_DENYLIST.contains(key)) {
            return true;
        }
        String upper = key.toUpperCase(Locale.ROOT);
        for (String p : List.of("API_KEY", "ACCESS_KEY", "PRIVATE_KEY", "PASSWORD", "PASSWD", "CREDENTIAL")) {
            if (upper.contains(p)) {
                return true;
            }
        }
        for (String seg : upper.split("_", -1)) {
            if (seg.equals("SECRET") || seg.equals("TOKEN")) {
                return true;
            }
        }
        return false;
    }

    /** {@code build_baseline_mcp_env_from_process}. */
    public static TreeMap<String, String> baselineEnv() {
        var out = new TreeMap<String, String>();
        System.getenv().forEach((k, v) -> {
            if (!INTENT_CONTROLLED_ENV_KEYS.contains(k) && !isLikelySecretEnvKey(k)) {
                out.put(k, v);
            }
        });
        return out;
    }

    /**
     * {@code normalized_mcp_servers} for the workspace server alone (user
     * servers are merged by the caller): the bridge command, then the
     * baseline env under the entry's own env.
     */
    public static TreeMap<String, Stdio> workspaceServers(String bridgeExe, String connectAddr, String token) {
        String command = bridgeExe;
        var env = new TreeMap<String, String>();
        if (bridgeExe.chars().anyMatch(Character::isWhitespace)) {
            Path p = Path.of(bridgeExe);
            if (p.getFileName() != null && p.getParent() != null) {
                command = p.getFileName().toString();
                String inherited = System.getenv("PATH");
                env.put("PATH",
                        inherited == null || inherited.isEmpty()
                                ? p.getParent().toString()
                                : p.getParent() + File.pathSeparator + inherited);
            }
        }
        env.put(McpBridge.BRIDGE_TOKEN_ENV, token);
        var args = new ArrayList<String>();
        if (isJvmLauncher(bridgeExe)) {
            String cp = System.getProperty("java.class.path");
            if (cp != null && !cp.isEmpty()) {
                args.add("-XX:TieredStopAtLevel=1");
                args.add("-Xmx64m");
                args.add("-cp");
                args.add(cp);
                args.add("dev.intentapp.intentd.Main");
            }
        }
        args.add("mcp-bridge");
        args.add("--connect");
        args.add(connectAddr);
        var servers = new TreeMap<String, Stdio>();
        servers.put("workspace-mcp", new Stdio(command, List.copyOf(args), env));
        return withBaseline(servers);
    }

    static boolean isJvmLauncher(String exe) {
        if (exe == null || exe.isEmpty()) {
            return false;
        }
        Path p = Path.of(exe);
        Path fn = p.getFileName();
        if (fn == null) {
            return false;
        }
        String name = fn.toString().toLowerCase(Locale.ROOT);
        return name.equals("java") || name.equals("java.exe");
    }

    static TreeMap<String, Stdio> withBaseline(TreeMap<String, Stdio> servers) {
        var baseline = baselineEnv();
        var out = new TreeMap<String, Stdio>();
        servers.forEach((name, s) -> {
            var env = new TreeMap<String, String>(baseline);
            env.putAll(s.env());
            out.put(name,
                    new Stdio(s.command(), s.args(), env));
        });
        return out;
    }

    /** {@code to_auggie_mcp_config}: the {@code --mcp-config} file. */
    public static Map<String, Object> toAuggieConfig(Map<String, Stdio> servers) {
        var entries = new LinkedHashMap<String, Object>();
        servers.forEach(
                (name, s) -> {
                    var e = new LinkedHashMap<String, Object>();
                    e.put("command", s.command());
                    e.put("args", new ArrayList<Object>(s.args()));
                    e.put("env", new LinkedHashMap<String, Object>(s.env()));
                    entries.put(name, e);
                });
        var out = new LinkedHashMap<String, Object>();
        out.put("mcpServers", entries);
        return out;
    }

    /** {@code to_opencode_mcp_config}. */
    public static Map<String, Object> toOpencodeConfig(Map<String, Stdio> servers) {
        var mcp = new LinkedHashMap<String, Object>();
        servers.forEach(
                (name, s) -> {
                    var cmd = new ArrayList<Object>();
                    cmd.add(s.command());
                    cmd.addAll(s.args());
                    var e = new LinkedHashMap<String, Object>();
                    e.put("type", "local");
                    e.put("command", cmd);
                    e.put("enabled", true);
                    e.put("environment", new LinkedHashMap<String, Object>(s.env()));
                    mcp.put(name, e);
                });
        return mcp;
    }

    /** {@code to_acp_session_mcp_servers}: stdio servers for {@code session/new}. */
    public static List<Object> toAcpSession(Map<String, Stdio> servers) {
        var out = new ArrayList<Object>();
        servers.forEach(
                (name, s) -> {
                    var env = new ArrayList<Object>();
                    s.env().forEach(
                            (k, v) -> {
                                var pair = new LinkedHashMap<String, Object>();
                                pair.put("name", k);
                                pair.put("value", v);
                                env.add(pair);
                            });
                    var e = new LinkedHashMap<String, Object>();
                    e.put("name", name);
                    e.put("command", s.command());
                    e.put("args", new ArrayList<Object>(s.args()));
                    e.put("env", env);
                    out.add(e);
                });
        return out;
    }
}
