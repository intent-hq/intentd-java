package dev.intentapp.intentd.service;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpClient.Redirect;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitLabAuth.Host;

/**
 * The identity proofs a guest publishes with its own forge account
 * ({@code identity_proof.rs}, {@code identity_proof/gitlab.rs}): a secret
 * GitHub gist or a public GitLab snippet whose first line is the host's
 * nonce, and their deletion, which refuses anything that is not an Intent
 * proof. {@code sourceControl.identityProof.*} serves the repository
 * credential ({@code purpose: "repository"}) and the collaboration
 * credential ({@code "collaboration"}); {@code github.identityProof.*} is
 * the legacy GitHub projection.
 */
final class IdentityProofs {
    static final String PROOF_FILE_NAME = "intent-join-proof.txt";

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(GitHub.CONNECT_TIMEOUT)
            .followRedirects(Redirect.NEVER)
            .build();

    private final SecretStore secrets;
    private final GitLabAuth gitlab;
    private final Collaboration collaboration;

    IdentityProofs(SecretStore secrets, GitLabAuth gitlab, Collaboration collaboration) {
        this.secrets = secrets;
        this.gitlab = gitlab;
        this.collaboration = collaboration;
    }

    // ----------------------------------------------------------- errors

    /** {@code IdentityProofError}, carried as an exception. */
    static final class ProofError extends RuntimeException {
        enum Type {
            SCOPE_MISSING,
            NOT_PROOF_GIST,
            NOT_PROOF_SNIPPET,
            NOT_FOUND,
            UNVERIFIABLE,
            UNAUTHORIZED,
            UNREACHABLE,
            OTHER
        }

        final Type type;
        final String subject;
        final ScError other;

        ProofError(Type type, String subject, ScError other) {
            super(subject);
            this.type = type;
            this.subject = subject;
            this.other = other;
        }

        static ProofError other(ScError e) {
            return new ProofError(Type.OTHER, e.getMessage(), e);
        }
    }

    /** {@code map_identity_proof_err_for}. */
    static RpcException map(boolean github, ProofError e) {
        return switch (e.type) {
            case SCOPE_MISSING -> github ? Collaboration.identityProof("github-scope-missing", "internal error: the stored GitHub token lacks the `gist` scope — sign in again (github.connect) to grant it") : Collaboration.identityProof("gitlab-scope-missing", "internal error: the stored GitLab token lacks the `api` scope — reconnect (sourceControl.connect) with a token that grants it");
            case NOT_PROOF_GIST -> RpcException.invalidParams("invalid params: gistId " + GitLabAuth.debug(e.subject) + " does not name an Intent identity-proof gist (nothing deleted)");
            case NOT_PROOF_SNIPPET -> RpcException.invalidParams("invalid params: proofId " + GitLabAuth.debug(e.subject) + " does not name an Intent identity-proof snippet (nothing deleted)");
            case NOT_FOUND -> RpcException.notFound("not found: identity proof " + GitLabAuth.debug(e.subject) + " not found");
            case UNVERIFIABLE -> new RpcException(RpcException.INTERNAL, "cannot verify identity on " + e.subject, Map.of("code", "identity-unverifiable", "host", e.subject));
            case UNAUTHORIZED -> notConnected(github);
            case UNREACHABLE -> github ? Collaboration.identityProof("github-unreachable", "internal error: GitHub could not be reached") : Collaboration.identityProof("gitlab-unreachable", "internal error: the GitLab instance could not be reached");
            case OTHER -> GitHub.toRpc(e.other);
        };
    }

    static RpcException notConnected(boolean github) {
        return github ? Collaboration.identityProof("github-not-connected", "internal error: GitHub is not connected — sign in (github.connect) before proving your identity") : Collaboration.identityProof("gitlab-not-connected", "internal error: GitLab is not connected for this host — sign in (sourceControl.connect) before proving your identity");
    }

    /** {@code proof_line_param}. */
    static String proofLine(String name, String value) {
        String v = SkillService.rustTrim(value);
        if (v.isEmpty()) {
            throw RpcException.invalidParams("invalid params: " + name + " must be non-empty");
        }
        if (v.codePoints().anyMatch(Character::isISOControl)) {
            throw RpcException.invalidParams("invalid params: " + name + " must not contain control characters");
        }
        return v;
    }

    // ------------------------------------------------------------- http

    private record Resp(int status, String body, HttpResponse<byte[]> raw) {}

    private static Resp send(String method, String url, String token,
            Object json, String accept, boolean github) {
        try {
            var b = HttpRequest.newBuilder(URI.create(url))
                    .timeout(GitHub.READ_TIMEOUT)
                    .header("Accept", accept)
                    .header("User-Agent", "intentd");
            if (token != null) {
                b.header("Authorization", "Bearer " + token);
            }
            if (json != null) {
                b.header("Content-Type", "application/json").method(method, BodyPublishers.ofString(Json.write(json)));
            } else {
                b.method(method, BodyPublishers.noBody());
            }
            HttpResponse<byte[]> r = CLIENT.send(b.build(), BodyHandlers.ofByteArray());
            return new Resp(r.statusCode(), new String(r.body(), StandardCharsets.UTF_8), r);
        } catch (IOException e) {
            throw new ProofError(ProofError.Type.UNREACHABLE, (github ? "" : "gitlab request failed: ") + e.getMessage(), null);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ProofError(ProofError.Type.UNREACHABLE, "interrupted", null);
        } catch (IllegalArgumentException e) {
            throw ProofError.other(new ScError(Kind.CONFIG, e.getMessage()));
        }
    }

    // ----------------------------------------------------------- GitHub

    private static String githubBase() {
        return GitHub.apiBase().replaceAll("/+$", "");
    }

    /** An HTTP failure through octocrab's classification. */
    private static ProofError githubError(Resp r) {
        ScError e = GitHub.classify(r.status, r.body);
        return e.kind == Kind.AUTH ? new ProofError(ProofError.Type.UNAUTHORIZED, e.detail, null) : ProofError.other(e);
    }

    private record UserScopes(String login, String scopes) {}

    private static UserScopes userAndScopes(String token) {
        Resp r = send("GET", githubBase() + "/user", token, null, "application/vnd.github+json",
                true);
        if (r.status >= 400) {
            throw githubError(r);
        }
        String scopes = r.raw.headers()
                         .firstValue("x-oauth-scopes")
                         .orElse(null);
        Object body;
        try {
            body = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw ProofError.other(new ScError(Kind.DECODE, e.getMessage()));
        }
        if (!(body instanceof Map<?, ?> m) || !(m.get("login") instanceof String login) || login.isEmpty()) {
            throw ProofError.other(new ScError(Kind.DECODE, "GET /user response missing `login`"));
        }
        return new UserScopes(login, scopes);
    }

    static boolean hasGistScope(String header) {
        if (header == null) {
            return false;
        }
        for (String s : header.split(",", -1)) {
            if (s.trim().equals("gist")) {
                return true;
            }
        }
        return false;
    }

    record Created(String proofId, String login, String externalUserId,
                   String avatarUrl) {}

    /** {@code create_proof_gist}. */
    static Created createGist(String token, String nonce, String label) {
        UserScopes u = userAndScopes(token);
        if (!hasGistScope(u.scopes)) {
            throw new ProofError(ProofError.Type.SCOPE_MISSING,
                    u.scopes == null ? "" : u.scopes, null);
        }
        var file = new LinkedHashMap<String, Object>();
        file.put("content", nonce + "\nProof of GitHub identity for Intent host " + label + "; safe to delete.\n");
        var body = new LinkedHashMap<String, Object>();
        body.put("description", "Intent identity proof for " + label + " (safe to delete)");
        body.put("public", false);
        body.put("files", Map.of(PROOF_FILE_NAME, file));
        Resp r = send("POST", githubBase() + "/gists", token, body, "application/vnd.github+json",
                true);
        if (r.status >= 400) {
            throw githubError(r);
        }
        Object gist;
        try {
            gist = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw ProofError.other(new ScError(Kind.DECODE, e.getMessage()));
        }
        if (!(gist instanceof Map<?, ?> m) || !(m.get("id") instanceof String id) || id.isEmpty()) {
            throw ProofError.other(new ScError(Kind.DECODE, "POST /gists response missing `id`"));
        }
        return new Created(id, u.login, null, null);
    }

    /** {@code is_proof_gist}: exactly the one proof file. */
    static boolean isProofGist(Object gist) {
        return gist instanceof Map<?, ?> m
                && m.get("files") instanceof Map<?, ?> files
                && files.size() == 1
                && files.containsKey(PROOF_FILE_NAME);
    }

    /** {@code delete_proof_gist}: scope first, then read back, then delete. */
    static void deleteGist(String token, String gistId) {
        UserScopes u = userAndScopes(token);
        if (!hasGistScope(u.scopes)) {
            throw new ProofError(ProofError.Type.SCOPE_MISSING,
                    u.scopes == null ? "" : u.scopes, null);
        }
        Resp r = send("GET", githubBase() + "/gists/" + gistId, token, null, "application/vnd.github+json",
                true);
        if (r.status == 404) {
            return;
        }
        if (r.status >= 400) {
            throw githubError(r);
        }
        Object gist;
        try {
            gist = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw ProofError.other(new ScError(Kind.DECODE, e.getMessage()));
        }
        if (!isProofGist(gist)) {
            throw new ProofError(ProofError.Type.NOT_PROOF_GIST, gistId, null);
        }
        Resp d = send("DELETE", githubBase() + "/gists/" + gistId, token, null, "application/vnd.github+json",
                true);
        if (d.status == 404 || d.status < 400) {
            return;
        }
        throw githubError(d);
    }

    // ----------------------------------------------------------- GitLab

    static boolean validSnippetId(String id) {
        return !id.isEmpty() && id.length() <= 20 && id.chars().allMatch(c -> c >= '0' && c <= '9');
    }

    static boolean isProofSnippet(Object snippet) {
        if (!(snippet instanceof Map<?, ?> m)) {
            return false;
        }
        if (m.get("files") instanceof List<?> files) {
            return files.size() == 1 && files.getFirst() instanceof Map<?, ?> f && PROOF_FILE_NAME.equals(f.get("path"));
        }
        return PROOF_FILE_NAME.equals(m.get("file_name"));
    }

    private static Created author(Object snippet, String what, String id) {
        if (!(snippet instanceof Map<?, ?> m) || !(m.get("author") instanceof Map<?, ?> a)) {
            throw ProofError.other(new ScError(Kind.DECODE, what + " response missing `author`"));
        }
        if (!(a.get("id") instanceof Long aid) || aid < 0) {
            throw ProofError.other(new ScError(Kind.DECODE, what + " response missing `author.id`"));
        }
        if (!(a.get("username") instanceof String username) || username.isEmpty()) {
            throw ProofError.other(new ScError(Kind.DECODE, what + " response missing `author.username`"));
        }
        String avatar = a.get("avatar_url") instanceof String s && !s.isEmpty()
                ? s
                : null;
        return new Created(id, username, Long.toUnsignedString(aid), avatar);
    }

    private static String forbiddenDetail(Resp r) {
        try {
            if (Json.parse(r.body) instanceof Map<?, ?> m) {
                Object v = m.get("error");
                if (v == null) {
                    v = m.get("message");
                }
                if (v instanceof String s) {
                    return s;
                }
            }
        } catch (RuntimeException ignored) {
            // Not JSON.
        }
        return "forbidden";
    }

    /** {@code create_proof_snippet}. */
    static Created createSnippet(Host h, String token, String nonce,
            String label) {
        var file = new LinkedHashMap<String, Object>();
        file.put("file_path", PROOF_FILE_NAME);
        file.put("content", nonce + "\nProof of GitLab identity for Intent host " + label + "; safe to delete.\n");
        var body = new LinkedHashMap<String, Object>();
        body.put("title", "Intent identity proof for " + label + " (safe to delete)");
        body.put("visibility", "public");
        body.put("files", List.of(file));
        Resp r = send("POST", h.apiBase() + "/snippets", token, body, "application/json",
                false);
        switch (r.status) {
            case 401 -> throw new ProofError(ProofError.Type.UNAUTHORIZED, "gitlab rejected the token for "
                    + h.host()
                    + " ("
                    + GitLabAuth.reason(r.status)
                    + ")",
                            null);
            case 403 -> throw new ProofError(ProofError.Type.SCOPE_MISSING, forbiddenDetail(r), null);
            case 429 ->
                    throw ProofError.other(new ScError(Kind.RATE_LIMITED, "gitlab rate limited the snippet create on " + h.host()));
            default -> {
                if (r.status < 200 || r.status >= 300) {
                    throw ProofError.other(new ScError(Kind.API, "gitlab snippet create on "
                            + h.host()
                            + " failed ("
                            + GitLabAuth.reason(r.status)
                            + ")"));
                }
            }
        }
        Object snippet;
        try {
            snippet = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw ProofError.other(new ScError(Kind.DECODE, "unrecognized gitlab snippet response: " + e.getMessage()));
        }
        if (!(snippet instanceof Map<?, ?> m) || !(m.get("id") instanceof Long id) || id < 0) {
            throw ProofError.other(new ScError(Kind.DECODE, "POST /snippets response missing `id`"));
        }
        return author(snippet, "POST /snippets", Long.toUnsignedString(id));
    }

    /** {@code delete_proof_snippet}. */
    static void deleteSnippet(Host h, String token, String id) {
        if (!validSnippetId(id)) {
            return;
        }
        String url = h.apiBase() + "/snippets/" + id;
        Resp r = send("GET", url, token, null, "application/json", false);
        switch (r.status) {
            case 401, 403 ->
                    throw new ProofError(ProofError.Type.UNAUTHORIZED, "gitlab rejected the token for " + h.host(), null);
            case 404 -> {
                return;
            }
            case 429 ->
                    throw ProofError.other(new ScError(Kind.RATE_LIMITED, "gitlab rate limited the snippet read on " + h.host()));
            default -> {
                if (r.status < 200 || r.status >= 300) {
                    throw ProofError.other(new ScError(Kind.API, "gitlab snippet read on "
                            + h.host()
                            + " failed ("
                            + GitLabAuth.reason(r.status)
                            + ")"));
                }
            }
        }
        Object snippet;
        try {
            snippet = Json.parse(r.body);
        } catch (RuntimeException e) {
            throw ProofError.other(new ScError(Kind.DECODE, "unrecognized gitlab snippet response: " + e.getMessage()));
        }
        if (!isProofSnippet(snippet)) {
            throw new ProofError(ProofError.Type.NOT_PROOF_SNIPPET, id, null);
        }
        Resp d = send("DELETE", url, token, null, "application/json", false);
        switch (d.status) {
            case 404 -> {}
            case 401 -> throw new ProofError(ProofError.Type.UNAUTHORIZED, "gitlab rejected the token for "
                    + h.host()
                    + " ("
                    + GitLabAuth.reason(d.status)
                    + ")",
                            null);
            case 403 -> throw new ProofError(ProofError.Type.SCOPE_MISSING, forbiddenDetail(d), null);
            default -> {
                if (d.status < 200 || d.status >= 300) {
                    throw ProofError.other(new ScError(Kind.API, "gitlab snippet delete on "
                            + h.host()
                            + " failed ("
                            + GitLabAuth.reason(d.status)
                            + ")"));
                }
            }
        }
    }

    // --------------------------------------------------------- provider

    /** {@code ProofProvider}: GitHub when {@code host} is null. */
    static Created create(Host host, String token, String nonce,
                          String label) {
        return host == null ? createGist(token, nonce, label) : createSnippet(host, token, nonce, label);
    }

    static void delete(Host host, String token, String id) {
        if (host == null) {
            deleteGist(token, id);
        } else {
            deleteSnippet(host, token, id);
        }
    }

    static boolean validProofId(Host host, String id) {
        return host == null
                ? !id.isEmpty() && id.chars().allMatch(c -> c < 0x80 && Character.isLetterOrDigit(c))
                : validSnippetId(id);
    }

    // ---------------------------------------------------------- methods

    void register(Router router) {
        router.register(
                "sourceControl.identityProof.create",
                (p, c) -> {
                    String provider = requireStr(p, "provider");
                    String host = optStrStrict(p, "host");
                    String nonce = requireStr(p, "nonce");
                    String label = requireStr(p, "hostLabel");
                    String purpose = optStrStrict(p, "purpose");
                    Map<String, Object> expected = expectedIdentity(p);
                    Created created;
                    Host target;
                    switch (purpose == null ? "repository" : purpose) {
                        case "repository" -> {
                            nonce = proofLine("nonce", nonce);
                            label = proofLine("hostLabel", label);
                            target = repositoryTarget(provider, host);
                            String n = nonce;
                            String l = label;
                            created = withProof(target == null, () -> create(target, storedToken(target), n, l));
                        }
                        case "collaboration" -> {
                            if (expected == null) {
                                throw RpcException.invalidParams("invalid params: expectedIdentity is required");
                            }
                            var r = collaboration.proofCreate(provider, host, nonce, label, expected);
                            target = r.host();
                            created = r.created();
                        }
                        default -> throw RpcException.invalidParams("invalid params: unknown proof purpose");
                    }
                    var out = new LinkedHashMap<String, Object>();
                    out.put("proofId", created.proofId());
                    out.put("provider", target == null ? "github" : "gitlab");
                    out.put("host", target == null ? "github.com" : target.host());
                    out.put("login", created.login());
                    out.put("externalUserId", created.externalUserId());
                    out.put("avatarUrl", created.avatarUrl());
                    if (target == null) {
                        out.put("gistId", created.proofId());
                    }
                    return out;
                });
        router.register(
                "sourceControl.identityProof.delete",
                (p, c) -> {
                    String provider = requireStr(p, "provider");
                    String host = optStrStrict(p, "host");
                    String proofId = requireStr(p, "proofId");
                    String purpose = optStrStrict(p, "purpose");
                    switch (purpose == null ? "repository" : purpose) {
                        case "repository" -> deleteRepository(provider, host, "proofId", proofId);
                        case "collaboration" -> collaboration.proofDelete(provider, host, proofId);
                        default -> throw RpcException.invalidParams("invalid params: unknown proof purpose");
                    }
                    return Map.of("ok", true);
                });
        router.register(
                "github.identityProof.create",
                (p, c) -> {
                    String nonce = proofLine("nonce", requireStr(p, "nonce"));
                    String label = proofLine("hostLabel", requireStr(p, "hostLabel"));
                    Created created = withProof(true, () -> createGist(storedToken(null), nonce, label));
                    var out = new LinkedHashMap<String, Object>();
                    out.put("gistId", created.proofId());
                    out.put("login", created.login());
                    return out;
                });
        router.register("github.identityProof.delete",
                (p, c) -> {
                    deleteRepository("github", null, "gistId", requireStr(p, "gistId"));
                    return Map.of("ok", true);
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

    @SuppressWarnings("unchecked")
    private static Map<String, Object> expectedIdentity(Params p) {
        Object v = p.raw().get("expectedIdentity");
        if (v == null) {
            return null;
        }
        if (v instanceof Map<?, ?> m
                && m.get("provider") instanceof String
                && m.get("host") instanceof String
                && m.get("externalUserId") instanceof String) {
            var out = new LinkedHashMap<String, Object>();
            out.put("provider", m.get("provider"));
            out.put("host", m.get("host"));
            out.put("externalUserId", m.get("externalUserId"));
            return out;
        }
        throw RpcException.invalidParams("invalid expectedIdentity");
    }

    interface ProofCall<T> {
        T run();
    }

    static <T> T withProof(boolean github, ProofCall<T> call) {
        try {
            return call.run();
        } catch (ProofError e) {
            throw map(github, e);
        }
    }

    /** {@code resolve_source_control_target}: null for GitHub. */
    private Host repositoryTarget(String provider, String host) {
        boolean isGitlab = switch (SkillService.rustTrim(provider)) {
            case "github" -> false;
            case "gitlab" -> true;
            default ->
                    throw RpcException.invalidParams("invalid params: provider must be \"github\" or \"gitlab\" (got " + GitLabAuth.debug(SkillService.rustTrim(provider)) + ")");
        };
        if (!isGitlab) {
            String h = host == null ? null : SkillService.rustTrim(host);
            if (h != null && !h.isEmpty()) {
                throw RpcException.invalidParams("invalid params: host is only accepted for provider \"gitlab\" (got " + GitLabAuth.debug(h) + ")");
            }
            return null;
        }
        return gitlab.resolve(host, null);
    }

    /** {@code stored_proof_token}: only the stored credential counts. */
    private String storedToken(Host target) {
        if (target == null) {
            String t = secrets.load(GitHub.SECRET_ACCOUNT);
            if (t == null || SkillService.rustTrim(t).isEmpty()) {
                throw notConnected(true);
            }
            return t;
        }
        return gitlab.proofToken(target);
    }

    private void deleteRepository(String provider, String host, String idParam,
            String proofId) {
        Host target = repositoryTarget(provider, host);
        String id = SkillService.rustTrim(proofId);
        if (!validProofId(target, id)) {
            throw RpcException.invalidParams("invalid params: "
                    + (target == null ? idParam + " must be a non-empty alphanumeric gist id" : idParam + " must be a numeric snippet id"));
        }
        String token = storedToken(target);
        withProof(target == null, () -> {
            delete(target, token, id);
            return null;
        });
    }
}
