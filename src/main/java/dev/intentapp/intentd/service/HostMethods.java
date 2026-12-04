package dev.intentapp.intentd.service;

import java.io.IOException;
import java.lang.System.Logger.Level;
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
import dev.intentapp.intentd.event.EventBus;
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

    /**
     * {@code spawn_execution_context_loop}: a committed settings change under
     * {@code model.}, {@code providers.}, {@code sourceControl.} or {@code
     * context.auggiePath}, or a source-control auth change, publishes {@code
     * host:execution-context-changed} with the snapshot (global, system actor).
     */
    void watchExecutionContext(EventBus events) {
        events.listen(event -> {
            String type = (String) event.get("type");
            boolean relevant = "sourceControl:auth-changed".equals(type)
                    || ("settings:changed".equals(type) && event.get("data") instanceof Map<?, ?> data && executionSettingsChanged(data));
            if (!relevant) {
                return;
            }
            Thread.ofVirtual().start(() -> {
                try {
                    events.publish("host:execution-context-changed", "", executionContext());
                } catch (RuntimeException e) {
                    System.getLogger("intentd.host").log(Level.WARNING, "safe execution context unavailable during invalidation");
                }
            });
        });
    }

    /** {@code execution_settings_changed}. */
    static boolean executionSettingsChanged(Map<?, ?> data) {
        if (!(data.get("changes") instanceof List<?> changes)) {
            return false;
        }
        for (Object o : changes) {
            if (o instanceof Map<?, ?> c
                    && c.get("path") instanceof String path
                    && (path.startsWith("model.")
                            || path.startsWith("providers.")
                            || path.startsWith("sourceControl.")
                            || path.equals("context.auggiePath"))) {
                return true;
            }
        }
        return false;
    }

    void register(Router router) {
        router.register("host.executionContext", (p, c) -> executionContext());
        // agent.retrySetup: only a remote agent's checkout has a setup to retry, and
        // this port places no agent remotely, so every valid request is refused.
        router.register(
                "agent.retrySetup",
                (p, c) -> {
                    String agentId = GitService.requireStr(p, "agentId");
                    if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
                        throw RpcException.invalidParams("workspaceId is required");
                    }
                    String caller = CallerAgent.id();
                    if (caller != null && !caller.equals(agentId)) {
                        throw RpcException.forbidden("an agent can retry only its own setup");
                    }
                    var rows = agents.store().tx(db -> agents.store().rows(db, "SELECT workspace_id FROM agent_session WHERE id = ? AND status <> 'deleted'", agentId));
                    if (rows.isEmpty() || !ws.equals(rows.getFirst().get("workspace_id"))) {
                        throw RpcException.notFound("not found: agent " + agentId + " not found");
                    }
                    var remote = agents.remoteAgents;
                    if (remote != null && remote.placed(agentId)) {
                        // nodeProtocol 22: run the setup again in the remote agent's kept checkout.
                        if (caller == null && c != null && c.principalId() != null) {
                            throw RpcException.forbidden("agent.retrySetup is for the host owner");
                        }
                        return remote.retrySetup(ws, agentId, caller != null);
                    }
                    throw new RpcException(RpcException.INVALID_PARAMS, "Retry setup is for a remote agent's checkout on its machine; this agent has no setup there.", Map.of("code", "setup-retry-not-remote"));
                });
        // workspace.setHome (nodes.md "Moving the home"): homes exist only on an orchestrator.
        router.register(
                "workspace.setHome",
                (p, c) -> {
                    String id = WorkspaceService.workspaceIdParam(p);
                    if (agents.store()
                              .tx(db -> agents.store().findWorkspace(db, id))
                              .isEmpty()) {
                        throw RpcException.notFound("Workspace not found");
                    }
                    var homes = WorkspaceService.homes;
                    if (!DaemonMode.orchestrator() || homes == null) {
                        throw new RpcException(-32602, "This backend doesn't keep workspace homes.", Map.of("code", "homes-unsupported"));
                    }
                    // require_workspace_manager: the host owner, a host member, or the workspace's manager.
                    var sharing = Sharing.current;
                    if (sharing != null) {
                        sharing.requireWorkspaceManager(id, "workspace.setHome");
                    } else if (c != null && c.principalId() != null) {
                        throw new RpcException(-32003, "Forbidden", new LinkedHashMap<>(Map.of("code", "forbidden", "detail", "workspace.setHome is for the workspace owner")));
                    }
                    return homes.setHome(id, p.raw());
                });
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
