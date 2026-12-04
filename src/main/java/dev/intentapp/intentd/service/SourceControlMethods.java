package dev.intentapp.intentd.service;

import java.util.LinkedHashMap;
import java.util.Map;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHub.User;
import dev.intentapp.intentd.service.GitLabAuth.Host;

/**
 * The provider-generic forge auth methods {@code sourceControl.authStatus},
 * {@code connect}, {@code cancelAuth}, {@code revoke} and {@code getUser}
 * (PROTOCOL §5.27): GitHub targets reuse the {@code github.*} device flow,
 * GitLab targets run {@link GitLabAuth}.
 */
final class SourceControlMethods {
    private final SecretStore secrets;
    private final SettingsService settings;
    private final GitHubMethods github;
    private final GitLabAuth gitlab;

    SourceControlMethods(SecretStore secrets, SettingsService settings, GitHubMethods github,
                         GitLabAuth gitlab) {
        this.secrets = secrets;
        this.settings = settings;
        this.github = github;
        this.gitlab = gitlab;
    }

    void register(Router router) {
        router.register("sourceControl.authStatus",
                (p, c) -> {
                    var t = target(p);
                    return t == null ? githubStatus() : gitlab.authStatus(t);
                });
        router.register("sourceControl.connect", (p, c) -> connect(p));
        router.register("sourceControl.cancelAuth",
                (p, c) -> {
                    var t = target(p);
                    return t == null ? github.auth().cancel(null) : gitlab.cancel(t);
                });
        router.register("sourceControl.revoke",
                (p, c) -> {
                    var t = target(p);
                    return t == null ? github.auth().revoke() : gitlab.revoke(t);
                });
        router.register("sourceControl.getUser",
                (p, c) -> {
                    var t = target(p);
                    return t == null ? githubUser() : gitlab.getUser(t);
                });
    }

    private static String requireStr(Params p, String name) {
        if (p.raw().get(name) instanceof String s) {
            return s;
        }
        throw RpcException.invalidParams("Missing required parameter: " + name);
    }

    private static String optStrStrict(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null || v instanceof String) {
            return (String) v;
        }
        throw RpcException.invalidParams(name + " must be a string");
    }

    /** {@code Provider::parse}: true for GitLab. */
    private static boolean gitlabProvider(String raw) {
        return switch (SkillService.rustTrim(raw)) {
            case "github" -> false;
            case "gitlab" -> true;
            default ->
                    throw RpcException.invalidParams("invalid params: provider must be \"github\" or \"gitlab\" (got " + GitLabAuth.debug(SkillService.rustTrim(raw)) + ")");
        };
    }

    /**
     * {@code resolve_source_control_target_for_instance}: null for GitHub,
     * else the GitLab instance.
     */
    private Host target(Params p) {
        String provider = requireStr(p, "provider");
        String host = optStrStrict(p, "host");
        String instance = optStrStrict(p, "instanceBaseUrl");
        boolean isGitlab = gitlabProvider(provider);
        if (instance != null && !isGitlab) {
            throw RpcException.invalidParams("invalid params: instanceBaseUrl is only accepted for GitLab");
        }
        if (!isGitlab) {
            String h = host == null ? null : SkillService.rustTrim(host);
            if (h != null && !h.isEmpty()) {
                throw RpcException.invalidParams("invalid params: host is only accepted for provider \"gitlab\" (got " + GitLabAuth.debug(h) + ")");
            }
            return null;
        }
        return gitlab.resolve(host, instance);
    }

    private Map<String, Object> connect(Params p) {
        requireStr(p, "provider");
        optStrStrict(p, "host");
        optStrStrict(p, "instanceBaseUrl");
        String method = optStrStrict(p, "method");
        String token = optStrStrict(p, "token");
        var t = target(p);
        boolean pat;
        String m = method == null ? null : SkillService.rustTrim(method);
        if (m == null || m.equals("device")) {
            pat = false;
        } else if (m.equals("pat")) {
            pat = true;
        } else {
            throw RpcException.invalidParams("invalid params: method must be \"device\" or \"pat\" (got " + GitLabAuth.debug(m) + ")");
        }
        if (token != null && SkillService.rustTrim(token).isEmpty()) {
            token = null;
        }
        if (!pat && token != null) {
            throw RpcException.invalidParams("invalid params: token is only accepted with method \"pat\"");
        }
        if (t == null) {
            if (pat) {
                throw RpcException.invalidParams("invalid params: method \"pat\" is not accepted for provider \"github\"; set sourceControl.github.token via settings.update");
            }
            return github.auth().connect();
        }
        if (pat) {
            if (token == null) {
                throw RpcException.invalidParams("invalid params: token is required with method \"pat\"");
            }
            return gitlab.connectPat(t, token);
        }
        return gitlab.connectDevice(t);
    }

    /** {@code github_credential_method}. */
    private String githubMethod() {
        String stored = secrets.load(GitHub.SECRET_ACCOUNT);
        if (stored == null || SkillService.rustTrim(stored).isEmpty()) {
            return "env";
        }
        return "device".equals(secrets.load(GitHubAuth.TOKEN_METHOD_ACCOUNT)) ? "device" : "pat";
    }

    private static Map<String, Object> githubUserWire(User u) {
        return GitLabAuth.userWire(u.id() == null ? "" : Long.toString(u.id()),
                u.login(), u.name(), u.avatarUrl());
    }

    private Map<String, Object> githubStatus() {
        var base = new LinkedHashMap<String, Object>(github.authStatus());
        boolean configured = Boolean.TRUE.equals(base.get("isConfigured"));
        String method = null;
        Map<String, Object> user = null;
        if (configured) {
            try {
                user = githubUserWire(GitHub.open(secrets).user());
            } catch (ScError e) {
                user = null;
            }
            method = githubMethod();
        }
        base.put("provider", "github");
        base.put("host", "github.com");
        base.put("method", method);
        if (user != null) {
            base.put("user", user);
        }
        String client = settings != null && settings.effective("sourceControl.github.oauthClientId") instanceof String s
                ? s
                : GitHubAuth.DEFAULT_CLIENT_ID;
        base.put("deviceGrantSupported", !SkillService.rustTrim(client).isEmpty());
        return base;
    }

    private Map<String, Object> githubUser() {
        GitHub gh;
        try {
            gh = GitHub.open(secrets);
        } catch (ScError e) {
            if (e.kind == Kind.NOT_CONFIGURED) {
                var out = new LinkedHashMap<String, Object>();
                out.put("user", null);
                return out;
            }
            throw GitHub.toRpc(e);
        }
        try {
            return Map.of("user", githubUserWire(gh.user()));
        } catch (ScError e) {
            if (e.kind == Kind.AUTH) {
                var d = new LinkedHashMap<String, Object>();
                d.put("code", "source-control-unauthorized");
                d.put("provider", "github");
                d.put("host", "github.com");
                throw new RpcException(RpcException.INTERNAL, "github host github.com rejected the credential", d);
            }
            throw GitHub.toRpc(e);
        }
    }
}
