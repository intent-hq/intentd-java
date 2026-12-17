package dev.intentapp.intentd.service;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.ProcessBuilder.Redirect;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.transport.UdsClient;

/**
 * The daemon-backed git credential helper (monorepo#884): child git in
 * agents, terminals and scripts gets {@code credential.https://github.com.helper}
 * pointing at {@code intentd-java git-credential} through {@code
 * GIT_CONFIG_PARAMETERS}, ahead of the helpers git would otherwise consult
 * (re-added behind it); no token bytes enter the child environment. The
 * helper asks the daemon over the socket ({@code system.gitCredential},
 * local connections only), which answers only for https://github.com while
 * {@code sourceControl.github.exposeGitCredentialToChildren} is on
 * ({@code intent-git/src/auth.rs}, {@code intentd/src/git_credential.rs},
 * {@code control.rs}). While the owner's GitLab child-git policy is on
 * ({@link GitLabChildGit}), the helper is also configured for the GitLab
 * instance and answers {@code oauth2} with the stored token.
 */
public final class GitCredential {
    static final String GIT_CONFIG_PARAMETERS = "GIT_CONFIG_PARAMETERS";
    static final String GITHUB_HELPER_KEY = "credential.https://github.com.helper";
    static final String GITHUB_HELPER_RESET = GITHUB_HELPER_KEY + "=";
    static final String TOKEN_USERNAME = "x-access-token";
    static final long DAEMON_RPC_TIMEOUT_MS = 5000;

    private GitCredential() {}

    /** The daemon's settings and data dir, set once at startup. */
    static volatile SettingsService settings;

    static volatile Path dataDir;

    /** Startup wiring from {@code Main}. */
    public static void useDataDir(Path dir) {
        dataDir = dir;
    }

    /** {@link #childEnv(SettingsService, Path)} with the daemon's settings. */
    static Map<String, String> childEnv(Path cwd) {
        return childEnv(settings, cwd);
    }

    // ------------------------------------------------------- child env

    /** {@code expose_git_credential}. */
    static boolean expose(SettingsService settings) {
        if (System.getenv(GitHub.PRIVATE_PROFILE_ENV) != null) {
            return false;
        }
        Object v = settings == null ? null : settings.effective("sourceControl.github.exposeGitCredentialToChildren");
        return !(v instanceof Boolean b) || b;
    }

    /**
     * {@code git_credential_env} / {@code daemon_helper_env}: the {@code
     * GIT_CONFIG_PARAMETERS} pair for a child spawned in {@code cwd}, or none.
     */
    /** The GitLab child-git policy, when wired. */
    static volatile GitLabChildGit gitlabChild;

    static Map<String, String> childEnv(SettingsService settings, Path cwd) {
        var child = gitlabChild;
        String gitlabKey = child == null ? null : child.helperKey();
        if (!expose(settings) && gitlabKey == null) {
            return Map.of();
        }
        String exe = AgentRuntime.bridgeExe();
        if (exe == null || exe.isEmpty()) {
            return Map.of();
        }
        String inherited = System.getenv(GIT_CONFIG_PARAMETERS);
        // Port difference: the helper names this daemon's data dir, so it
        // reaches the right socket whatever the child's environment says.
        Path dir = dataDir;
        String command = shQuote(exe)
                + (dir == null ? "" : " --data-dir " + shQuote(dir.toString()))
                + " git-credential";
        var entries = new ArrayList<String>();
        if (expose(settings)) {
            entries.addAll(githubHelperEntries(GITHUB_HELPER_KEY + "=!" + command, discoverGithubHelpers(cwd, inherited)));
        }
        if (gitlabKey != null) {
            entries.add(gitlabKey + "=!" + command);
        }
        return Map.of(GIT_CONFIG_PARAMETERS, configParameters(inherited, entries));
    }

    static List<String> githubHelperEntries(String entry, List<String> fallbacks) {
        if (fallbacks == null) {
            return List.of(entry);
        }
        var seen = new ArrayList<String>(List.of(entry));
        var entries = new ArrayList<String>(List.of(GITHUB_HELPER_RESET, entry));
        for (String f : fallbacks) {
            if (seen.contains(f)) {
                continue;
            }
            seen.add(f);
            entries.add(f);
        }
        return entries;
    }

    /**
     * {@code discover_github_helpers}: {@code git config --list -z} as the
     * child sees it.
     */
    static List<String> discoverGithubHelpers(Path cwd, String inherited) {
        var pb = new ProcessBuilder(
                "git",
                "-C",
                cwd == null ? "/" : cwd.toString(),
                "config",
                "--list",
                "-z");
        GitCli.applyEnhancedGitPath(pb);
        if (inherited != null && !inherited.trim().isEmpty()) {
            pb.environment().put(GIT_CONFIG_PARAMETERS, inherited);
        } else {
            pb.environment().remove(GIT_CONFIG_PARAMETERS);
        }
        pb.redirectInput(Redirect.from(new File("/dev/null")));
        pb.redirectError(Redirect.DISCARD);
        try {
            Process p = pb.start();
            byte[] out = p.getInputStream().readAllBytes();
            if (p.waitFor() != 0) {
                return null;
            }
            return helpersFromConfigList(new String(out, StandardCharsets.UTF_8));
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    static List<String> helpersFromConfigList(String list) {
        var helpers = new ArrayList<String>();
        for (String record : list.split("\0", -1)) {
            int nl = record.indexOf('\n');
            if (nl < 0) {
                continue;
            }
            String key = record.substring(0, nl);
            String value = record.substring(nl + 1);
            switch (keyScope(key)) {
                case 1 -> {
                    if (value.isEmpty()) {
                        helpers.clear();
                    } else {
                        helpers.add(GITHUB_HELPER_KEY + "=" + value);
                    }
                }
                case 2 -> helpers.add(key + "=" + value);
                default -> {}
            }
        }
        return helpers;
    }

    /**
     * {@code github_helper_key_scope}: 0 unrelated, 1 every github.com request,
     * 2 some.
     */
    static int keyScope(String key) {
        if (!key.startsWith("credential.")) {
            return 0;
        }
        String rest = key.substring("credential.".length());
        if (rest.equals("helper")) {
            return 1;
        }
        if (!rest.endsWith(".helper")) {
            return 0;
        }
        String pattern = rest.substring(0, rest.length() - ".helper".length());
        int sep = pattern.indexOf("://");
        if (sep >= 0) {
            if (!pattern.substring(0, sep).equalsIgnoreCase("https")) {
                return 0;
            }
            pattern = pattern.substring(sep + 3);
        }
        int slash = pattern.indexOf('/');
        String authority = slash < 0 ? pattern : pattern.substring(0, slash);
        String path = slash < 0 ? "" : pattern.substring(slash + 1);
        if (authority.contains("@")) {
            return 0;
        }
        String host = authority.endsWith(":443") ? authority.substring(0, authority.length() - 4) : authority;
        if (!host.equalsIgnoreCase("github.com")) {
            return 0;
        }
        return path.isEmpty() ? 1 : 2;
    }

    static String configParameters(String inherited, List<String> entries) {
        var params = new StringBuilder();
        if (inherited != null && !inherited.trim().isEmpty()) {
            params.append(inherited);
        }
        for (String e : entries) {
            if (!params.isEmpty()) {
                params.append(' ');
            }
            params.append(sqQuote(e));
        }
        return params.toString();
    }

    static String shQuote(String s) {
        return "'" + s.replace("'", "'\\''") + "'";
    }

    /** {@code sq_quote}: git's own quoting of {@code '} and {@code !}. */
    static String sqQuote(String s) {
        var out = new StringBuilder("'");
        for (char c : s.toCharArray()) {
            if (c == '\'' || c == '!') {
                out.append("'\\")
                   .append(c)
                   .append('\'');
            } else {
                out.append(c);
            }
        }
        return out.append('\'').toString();
    }

    // -------------------------------------------------------- server

    static void register(Router router, SettingsService settings, SecretStore secrets) {
        GitCredential.settings = settings;
        router.register(
                "system.gitCredential",
                (p, c) -> {
                    if (c != null && !c.isLocal()) {
                        throw new RpcException(RpcException.UNAUTHORIZED, "system.gitCredential is available over UDS only", null);
                    }
                    Map<String, Object> params = p.raw();
                    var out = new LinkedHashMap<String, Object>();
                    boolean scope = params.get("protocol") instanceof String proto
                            && proto.equalsIgnoreCase("https")
                            && params.get("host") instanceof String host
                            && host.equalsIgnoreCase("github.com");
                    String token = scope && expose(settings)
                            ? usableToken(
                                    GitHub.resolve(settings != null && settings.effective("sourceControl.github.tokenSource") instanceof String s
                                            ? s
                                            : "auto",
                                            secrets, new ArrayList<>()))
                            : null;
                    var child = gitlabChild;
                    if (!scope
                            && child != null
                            && params.get("protocol") instanceof String proto
                            && proto.equalsIgnoreCase("https")
                            && params.get("host") instanceof String host
                            && params.get("path") instanceof String path
                            && (params.get("username") == null || "oauth2".equals(params.get("username")))) {
                        out.put("credential", child.credential(host, path));
                        return out;
                    }
                    if (token == null) {
                        out.put("credential", null);
                    } else {
                        var cred = new LinkedHashMap<String, Object>();
                        cred.put("username", TOKEN_USERNAME);
                        cred.put("password", token);
                        out.put("credential", cred);
                    }
                    return out;
                });
    }

    /** {@code usable_token}. */
    static String usableToken(String token) {
        if (token == null) {
            return null;
        }
        String t = token.trim();
        return t.isEmpty() || t.chars().anyMatch(Character::isISOControl)
                ? null
                : t;
    }

    // ----------------------------------------------------------- CLI

    /** {@code should_answer}. */
    static boolean shouldAnswer(String operation, Map<String, String> attrs) {
        if (!operation.equals("get")) {
            return false;
        }
        boolean protocolOk = attrs.get("protocol") != null && attrs.get("protocol").equalsIgnoreCase("https");
        boolean hostOk = attrs.get("host") != null && attrs.get("host").equalsIgnoreCase("github.com");
        String user = attrs.get("username");
        if (protocolOk && hostOk) {
            return user == null || user.equals(TOKEN_USERNAME);
        }
        String host = attrs.get("host");
        String path = attrs.get("path");
        if (host == null || path == null) {
            return false;
        }
        return protocolOk
                && !host.isEmpty()
                && !path.isEmpty()
                && host.chars().noneMatch(ch -> "/@?#\\".indexOf(ch) >= 0)
                && !path.startsWith("/")
                && path.chars().noneMatch(ch -> "?#\\".indexOf(ch) >= 0)
                && host.codePoints().noneMatch(Character::isISOControl)
                && path.codePoints().noneMatch(Character::isISOControl)
                && (user == null || user.equals("oauth2"));
    }

    /** The longest token the machine hands out, plus its status byte and newline. */
    static final int MAX_NODE_REPLY = 16 * 1024 + 2;

    /**
     * {@code intentd git-credential --node --socket <path> <op>} (nodeProtocol
     * 15), for a top-level remote agent's git: answers {@code get} for HTTPS
     * github.com with the backend's live token from the machine's intentd at
     * {@code socket}. The machine's answer wins, also "none" (revoked, gate
     * off, dropped); {@code $GH_TOKEN} only when it cannot be reached. Silent
     * otherwise; the token is never logged.
     */
    public static int runNodeHelper(String operation, Path socket) {
        return runNodeHelper(operation, socket, null);
    }

    /**
     * {@code intentd git-credential --node --socket <path> [--gitlab-root
     * <root>] <op>} (nodeProtocol 15 for GitHub, nodeProtocol 24 for GitLab):
     * answers {@code get} with the backend's live token from the machine's
     * intentd at {@code socket}. The machine's answer wins, also "none"; {@code
     * $GH_TOKEN} / {@code $GITLAB_TOKEN} (when {@code GITLAB_HOST} matches
     * {@code gitlabRoot}) is used only when the machine cannot be reached.
     */
    public static int runNodeHelper(String operation, Path socket, String gitlabRoot) {
        var attrs = new TreeMap<String, String>();
        try {
            var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            String line;
            while ((line = in.readLine()) != null && !line.isEmpty()) {
                int eq = line.indexOf('=');
                if (eq >= 0) {
                    attrs.put(line.substring(0, eq), line.substring(eq + 1));
                }
            }
        } catch (IOException e) {
            return 0;
        }
        if (!operation.equals("get")
                || socket == null
                || attrs.get("protocol") == null
                || !attrs.get("protocol").equalsIgnoreCase("https")) {
            return 0;
        }
        if (gitlabRoot != null) {
            String host = attrs.get("host");
            String path = attrs.get("path");
            String user = attrs.get("username");
            if (host == null
                    || !MachineRunner.gitlabRootMatches(gitlabRoot, host, path)
                    || (user != null && !user.equals("oauth2"))) {
                return 0;
            }
            String[] answer;
            try {
                answer = CompletableFuture.supplyAsync(() -> machineToken(socket, gitlabRoot)).get(DAEMON_RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                answer = null;
            }
            String envHost = System.getenv("GITLAB_HOST");
            String fallback = envHost != null && envHost.equalsIgnoreCase(gitlabRoot)
                    ? System.getenv("GITLAB_TOKEN")
                    : null;
            String token = answer != null ? answer[0] : fallback;
            if (token == null || !MachineRunner.usableForgeToken(token)) {
                return 0;
            }
            System.out.print("username=oauth2\npassword=" + token + "\n");
            System.out.flush();
            return 0;
        }
        boolean github = attrs.get("host") != null
                && attrs.get("host").equalsIgnoreCase("github.com")
                && (attrs.get("username") == null || attrs.get("username").equals(TOKEN_USERNAME));
        if (!github) {
            return 0;
        }
        String[] answer;
        try {
            answer = CompletableFuture.supplyAsync(() -> machineToken(socket, "github.com")).get(DAEMON_RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            answer = null;
        }
        String token = answer != null ? answer[0] : System.getenv("GH_TOKEN");
        if (token == null || !MachineRunner.usableForgeToken(token)) {
            return 0;
        }
        System.out.print("username=" + TOKEN_USERNAME + "\npassword=" + token + "\n");
        System.out.flush();
        return 0;
    }

    /**
     * The machine's answer: {token} or {null} (it holds none); null when it
     * cannot be reached.
     */
    private static String[] machineToken(Path socket, String host) {
        try (var ch = SocketChannel.open(UnixDomainSocketAddress.of(socket))) {
            ch.write(ByteBuffer.wrap((NodeGit.CREDENTIAL_REQUEST + " " + host + "\n").getBytes(StandardCharsets.UTF_8)));
            var in = Channels.newInputStream(ch);
            byte[] reply = in.readNBytes(MAX_NODE_REPLY + 1);
            if (reply.length > 0 && reply[0] == 1) {
                return new String[] {null};
            }
            if (reply.length < 2 || reply[0] != 0 || reply[reply.length - 1] != '\n') {
                return null;
            }
            return new String[] {new String(reply, 1, reply.length - 2, StandardCharsets.UTF_8)};
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code intentd git-credential <op>}: every miss is silent and exits 0,
     * so git falls through to its remaining helpers.
     */
    public static int runHelper(String operation, Path socket) {
        var attrs = new TreeMap<String, String>();
        try {
            var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            String line;
            while ((line = in.readLine()) != null && !line.isEmpty()) {
                int eq = line.indexOf('=');
                if (eq >= 0) {
                    attrs.put(line.substring(0, eq), line.substring(eq + 1));
                }
            }
        } catch (IOException e) {
            return 0;
        }
        if (!shouldAnswer(operation, attrs)) {
            return 0;
        }
        var params = new LinkedHashMap<String, Object>();
        params.put("pid", ProcessHandle.current().pid());
        params.put("protocol", attrs.get("protocol"));
        params.put("host", attrs.get("host"));
        params.put("path", attrs.get("path"));
        params.put("username", attrs.get("username"));
        Map<String, Object> response;
        try {
            response = CompletableFuture.supplyAsync(() -> {
                try {
                    return UdsClient.call(socket, "system.gitCredential", params);
                } catch (IOException e) {
                    return null;
                }
            })
                    .get(DAEMON_RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            return 0;
        }
        if (response == null
                || !(response.get("result") instanceof Map<?, ?> result)
                || !(result.get("credential") instanceof Map<?, ?> cred)
                || !(cred.get("username") instanceof String user)
                || !(cred.get("password") instanceof String pass)
                || user.isEmpty()
                || pass.isEmpty()
                || user.chars().anyMatch(Character::isISOControl)
                || pass.chars().anyMatch(Character::isISOControl)) {
            return 0;
        }
        PrintStream out = System.out;
        out.print("username=" + user + "\npassword=" + pass + "\n");
        out.flush();
        return 0;
    }
}
