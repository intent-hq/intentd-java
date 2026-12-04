package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * Small host-level reads: {@code host.executionContext} (the presence-only
 * execution context of {@code host_execution.rs}) and {@code
 * workspace.findRepositories} ({@code scan_for_repositories}).
 */
final class HostMethods {
    static final String GIT_HELPER_SETTING = "sourceControl.github.exposeGitCredentialToChildren";

    private final SettingsService settings;
    private final AgentService agents;
    private final SecretStore secrets;

    HostMethods(SettingsService settings, AgentService agents, SecretStore secrets) {
        this.settings = settings;
        this.agents = agents;
        this.secrets = secrets;
    }

    void register(Router router) {
        router.register("host.executionContext", (p, c) -> executionContext());
        // workspace.setHome: homes exist only on an orchestrator, which this port never is.
        router.register("workspace.setHome",
                (p, c) -> {
                    String id = WorkspaceService.workspaceIdParam(p);
                    if (agents.store()
                              .tx(db -> agents.store().findWorkspace(db, id))
                              .isEmpty()) {
                        throw RpcException.notFound("Workspace not found");
                    }
                    throw new RpcException(-32602, "This backend doesn't keep workspace homes.", Map.of("code", "homes-unsupported"));
                });
        new GitHubMethods(secrets).register(router);
        var autocomplete = new Autocomplete(settings, secrets);
        router.register("input.autocomplete", (p, c) -> autocomplete.complete(p.raw()));
        router.register(
                "workspace.findRepositories",
                (p, c) -> {
                    String dir = GitService.requireStr(p, "directory");
                    var out = new LinkedHashMap<String, Object>();
                    out.put("repositories", findRepositories(dir));
                    return out;
                });
    }

    private Object setting(String path) {
        return settings == null ? null : settings.effective(path);
    }

    /**
     * {@code execution_context_snapshot}: presence only, no forge request or
     * provider spawn.
     */
    Map<String, Object> executionContext() {
        String source = setting("sourceControl.github.tokenSource") instanceof String s ? s : "auto";
        boolean stored = false;
        if (source.equals("auto") || source.equals("explicit")) {
            String token = secrets == null ? null : secrets.load("sourceControl.github.token");
            stored = token != null && !token.isBlank();
        }
        boolean configured = stored || switch (source) {
                    case "explicit" -> false;
                    case "env" -> envToken();
                    case "gh-cli", "ghCli" -> ghCliToken();
                    default -> envToken() || ghCliToken();
                };
        String apiBase = setting("sourceControl.github.apiBaseUrl") instanceof String s ? s : "https://api.github.com";
        var github = new LinkedHashMap<String, Object>();
        github.put("provider", "github");
        String host = githubExecutionHost(apiBase);
        github.put("host", host == null ? "github.com" : host);
        github.put("configured", configured);
        var policy = new LinkedHashMap<String, Object>();
        policy.put("provider", "github");
        policy.put("protocol", "https");
        policy.put("host", "github.com");
        policy.put("managedHelperEnabled", !Boolean.FALSE.equals(setting(GIT_HELPER_SETTING)));
        policy.put("setting", GIT_HELPER_SETTING);
        var out = new LinkedHashMap<String, Object>();
        out.put("defaultProviderId", setting("model.defaultProvider") instanceof String s ? s : null);
        out.put("defaultModelId", setting("model.default") instanceof String s ? s : null);
        out.put("enabledProviderIds", agents.enabledProviderIds());
        out.put("repositoryConnections", List.of(github));
        out.put("gitCredentialPolicy", policy);
        return out;
    }

    /**
     * {@code github_execution_host}: api.github.com is github.com; any other
     * host is itself.
     */
    static String githubExecutionHost(String apiBaseUrl) {
        try {
            String host = URI.create(apiBaseUrl).getHost();
            if (host == null) {
                return null;
            }
            host = ModelNames.asciiLower(host);
            return host.equals("api.github.com") ? "github.com" : host;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /** {@code env_token}: GITHUB_TOKEN, then GH_TOKEN, ignoring empty values. */
    static boolean envToken() {
        for (String k : List.of("GITHUB_TOKEN", "GH_TOKEN")) {
            String v = System.getenv(k);
            if (v != null && !v.trim().isEmpty()) {
                return true;
            }
        }
        return false;
    }

    /** {@code gh_cli_token}: {@code gh auth token} prints one (bounded to 5 s). */
    static boolean ghCliToken() {
        try {
            var proc = new ProcessBuilder("gh", "auth", "token")
                    .redirectErrorStream(false)
                    .start();
            proc.getOutputStream().close();
            if (!proc.waitFor(5, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                return false;
            }
            String out = new String(proc.getInputStream().readAllBytes()).trim();
            return proc.exitValue() == 0 && !out.isEmpty();
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * {@code find_repositories}: absolute repository roots under the
     * directory, three levels deep, hidden directories skipped.
     */
    static List<String> findRepositories(String directory) {
        Path requested = Path.of(directory);
        Path root;
        if (requested.isAbsolute()) {
            root = requested;
        } else {
            try {
                root = requested.toRealPath();
            } catch (IOException e) {
                root = Path.of("")
                        .toAbsolutePath()
                        .resolve(requested);
            }
        }
        var out = new ArrayList<String>();
        scan(root, 0, out);
        return out;
    }

    private static void scan(Path dir, int depth, List<String> out) {
        if (depth > 3) {
            return;
        }
        var entries = new ArrayList<Path>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir)) {
            ds.forEach(entries::add);
        } catch (IOException | RuntimeException e) {
            return;
        }
        for (Path e : entries) {
            if (!e.getFileName()
                  .toString()
                  .equals(".git")) {
                continue;
            }
            if (Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                out.add(dir.toString());
                return;
            }
            if (Files.isRegularFile(e, LinkOption.NOFOLLOW_LINKS)) {
                try {
                    if (Files.readString(e)
                            .stripLeading()
                            .startsWith("gitdir:")) {
                        out.add(dir.toString());
                        return;
                    }
                } catch (IOException | RuntimeException ignored) {
                    // unreadable .git file: not a repository marker
                }
            }
        }
        for (Path e : entries) {
            String name = e.getFileName().toString();
            if (name.startsWith(".") || !Files.isDirectory(e, LinkOption.NOFOLLOW_LINKS)) {
                continue;
            }
            scan(dir.resolve(name), depth + 1, out);
        }
    }
}
