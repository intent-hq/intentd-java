package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Issue;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.Pull;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHub.User;
import dev.intentapp.intentd.service.GitRemoteUrl.RepoRef;

/**
 * The repo-addressed {@code github.*} surface (PROTOCOL §5.27; {@code
 * github_methods} in the router, the {@code github_*} service functions and
 * {@code github_ops.rs} / {@code github_browse_ops.rs} wire maps).
 */
final class GitHubMethods {
    static final long DEFAULT_LIMIT = 50;
    static final long MAX_LIMIT = 200;
    static final long DEFAULT_USER_SEARCH_LIMIT = 8;
    static final long MAX_USER_SEARCH_LIMIT = 10;
    static final int OWNER_ORG_PAGE_SIZE = 100;
    static final int OWNER_ORG_MAX_PAGES = 10;

    /**
     * Java-port test seam: the base of the cold-cache {@code git ls-remote}
     * (intentd's builder field).
     */
    static final String LS_REMOTE_BASE_ENV = "INTENTD_TEST_BRANCHES_LS_REMOTE_BASE";

    private final SecretStore secrets;
    private final SettingsService settings;
    private final Supplier<Path> cacheParent;

    private final GitHubAuth auth;

    GitHubMethods(SecretStore secrets, SettingsService settings, Supplier<Path> cacheParent,
                  EventBus events) {
        this.secrets = secrets;
        this.settings = settings;
        this.cacheParent = cacheParent;
        this.auth = new GitHubAuth(secrets, settings, events);
    }

    GitHubAuth auth() {
        return auth;
    }

    private <T> T call(Function<GitHub, T> body) {
        try {
            return body.apply(GitHub.open(secrets));
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
    }

    void register(Router router) {
        router.register("github.authStatus", (p, c) -> authStatus());
        router.register("github.connect", (p, c) -> auth.connect());
        router.register("github.cancelAuth",
                (p, c) -> {
                    // Only an omitted flowId is the unscoped cancel.
                    Object id = p.raw().get("flowId");
                    if (p.raw().containsKey("flowId") && !(id instanceof String)) {
                        throw RpcException.invalidParams("flowId must be a string");
                    }
                    return auth.cancel((String) id);
                });
        router.register("github.revoke", (p, c) -> auth.revoke());
        router.register("github.getUser",
                (p, c) ->
                        call(gh -> Map.of("user", userWire(gh.user()))));
        router.register("github.users.search", (p, c) -> usersSearch(p));
        router.register("github.repos.list", (p, c) -> reposPage(p, null));
        router.register("github.repos.search", (p, c) -> reposPage(p, requireStr(p, "query")));
        router.register("github.repos.get", (p, c) -> reposGet(p));
        router.register("github.repos.owners",
                (p, c) ->
                        call(gh -> Map.of("owners", owners(gh))));
        router.register("github.repos.create", (p, c) -> reposCreate(p));
        router.register("github.branches.list", (p, c) -> branchesList(p));
        router.register("github.pulls.create", (p, c) -> pullsCreate(p));
        router.register("github.pulls.get", (p, c) -> pullsGet(p));
        router.register("github.pulls.list", (p, c) -> pullsList(p));
        router.register("github.pulls.merge", (p, c) -> pullsMerge(p));
        router.register("github.pulls.updateBranch", (p, c) -> pullsUpdateBranch(p));
        router.register("github.issues.get", (p, c) -> issuesGet(p));
        router.register("github.issues.list", (p, c) -> issuesList(p));
        router.register("github.pulls.search", (p, c) -> pullsSearch(p));
        router.register("github.repoConfig.get", (p, c) -> repoConfigGet(p));
        router.register("github.relatedRepos.list", (p, c) -> relatedReposList(p));
        router.register("github.branches.listCached", (p, c) -> branchesListCached(p));
        router.register("github.issues.search", (p, c) -> issuesSearch(p));
        router.register("github.pulls.checks", (p, c) -> pullsChecks(p));
        router.register("github.pulls.reviews", (p, c) -> pullsReviews(p));
        router.register("github.pulls.files", (p, c) -> pullsFiles(p));
        router.register("github.listReviewComments", (p, c) -> listReviewComments(p));
        router.register("github.replyReviewComment", (p, c) -> replyReviewComment(p));
        router.register("github.getReviewThreads", (p, c) -> getReviewThreads(p));
        router.register("github.resolveThread", (p, c) -> setThreadResolution(p, true));
        router.register("github.unresolveThread", (p, c) -> setThreadResolution(p, false));
    }

    // ---- params ----------------------------------------------------------------------------

    static String requireStr(Params p, String name) {
        return GitService.requireStr(p, name);
    }

    static long requireU64(Params p, String name) {
        return FileService.requireU64(p, name);
    }

    /** {@code opt_str}: a string, else absent (lax). */
    static String optStr(Params p, String name) {
        return p.raw().get(name) instanceof String s ? s : null;
    }

    /** {@code opt_int(limit)}, else {@code perPage}. */
    static Long limitParam(Params p) {
        Long l = CatalogPage.optInt(p.raw(), "limit");
        return l != null ? l : CatalogPage.optInt(p.raw(), "perPage");
    }

    /** {@code validate_repo_slug_part}. */
    static void validateSlugPart(String label, String value, boolean owner) {
        String what = owner ? "GitHub owner" : "GitHub repository name";
        int max = owner ? 39 : 100;
        boolean valid = !value.isEmpty()
                && value.length() <= max
                && !value.equals(".")
                && !value.equals("..");
        for (int i = 0;
             valid && i < value.length();
             i++) {
            char c = value.charAt(i);
            valid = c < 0x80
                    && (Character.isLetterOrDigit(c)
                    || c == '-'
                    || (!owner && (c == '_' || c == '.')));
        }
        if (!valid) {
            throw RpcException.invalidParams(label + " is not a valid " + what + ": " + Toml.rustDebug(value));
        }
    }

    /** {@code github_ops::clamp_limit} (1..=200, default 50). */
    static int clampLimit(Long limit) {
        return (int) Math.clamp(limit == null ? DEFAULT_LIMIT : limit, 1, MAX_LIMIT);
    }

    // ---- wire ------------------------------------------------------------------------------

    static Map<String, Object> userJson(String login) {
        var u = new LinkedHashMap<String, Object>();
        u.put("login", login);
        u.put("avatarUrl", "");
        u.put("htmlUrl", "");
        return u;
    }

    /** {@code pull_to_json}. */
    static Map<String, Object> pullJson(Pull pr) {
        var m = new LinkedHashMap<String, Object>();
        m.put("number", pr.number());
        m.put("title", pr.title());
        m.put("body", GitHub.orEmpty(pr.body()));
        m.put("state", pr.state().equals("open") ? "open" : "closed");
        m.put("htmlUrl", pr.url());
        m.put("createdAt", pr.createdAt());
        m.put("updatedAt", pr.updatedAt());
        m.put("user", userJson(pr.author()));
        m.put("headRef", pr.sourceBranch());
        m.put("baseRef", pr.targetBranch());
        m.put("headSha", GitHub.orEmpty(pr.headSha()));
        m.put("baseSha", "");
        m.put("merged", pr.state().equals("merged"));
        m.put("draft", pr.draft());
        m.put("mergeable", pr.mergeable());
        m.put("mergeableState", pr.mergeableState());
        m.put("labels", List.of());
        m.put("comments", 0L);
        m.put("reviewComments", 0L);
        m.put("commits", 0L);
        m.put("additions", 0L);
        m.put("deletions", 0L);
        m.put("changedFiles", 0L);
        return m;
    }

    /** {@code issue_to_json}. */
    static Map<String, Object> issueJson(Issue issue, String owner, String repo) {
        var m = new LinkedHashMap<String, Object>();
        m.put("number", issue.number());
        m.put("title", issue.title());
        m.put("body", issue.body());
        m.put("state", issue.state());
        m.put("htmlUrl", issue.url());
        m.put("createdAt", issue.createdAt());
        m.put("updatedAt", issue.updatedAt());
        m.put("user", userJson(issue.author()));
        m.put("labels", List.of());
        m.put("comments", 0L);
        m.put("owner", owner);
        m.put("repo", repo);
        return m;
    }

    /** {@code user_to_wire}. */
    static Map<String, Object> userWire(User user) {
        var m = new LinkedHashMap<String, Object>();
        m.put("login", user.login());
        m.put("avatarUrl", GitHub.orEmpty(user.avatarUrl()));
        m.put("htmlUrl", GitHub.orEmpty(user.htmlUrl()));
        return m;
    }

    static Map<String, Object> page(String key, List<?> items, String nextToken) {
        var out = new LinkedHashMap<String, Object>();
        out.put(key, items);
        out.put("nextToken", nextToken);
        return out;
    }

    // ---- auth and identity -----------------------------------------------------------------

    /**
     * {@code github_auth_status}: a missing or rejected token is {@code
     * isConfigured: false}; the resident device flow rides along.
     */
    Map<String, Object> authStatus() {
        boolean configured;
        try {
            configured = GitHub.open(secrets).checkAuth();
        } catch (ScError e) {
            configured = false;
        }
        return auth.statusWire(configured);
    }

    /** {@code build_user_search_query}. */
    static String userSearchQuery(String input) {
        String t = SkillService.rustTrim(input);
        if (t.startsWith("@")) {
            t = SkillService.rustTrim(t.substring(1));
        }
        int end = 0;
        while (end < t.length()) {
            char c = t.charAt(end);
            if (!(c < 0x80 && (Character.isLetterOrDigit(c) || c == '-'))) {
                break;
            }
            end++;
        }
        String prefix = t.substring(0, end);
        return prefix.isEmpty() ? "" : prefix + " in:login type:user";
    }

    Map<String, Object> usersSearch(Params p) {
        String query = SkillService.rustTrim(requireStr(p, "query"));
        if (query.isEmpty()) {
            return Map.of("users", List.of());
        }
        Long raw = CatalogPage.optInt(p.raw(), "limit");
        int limit = (int) Math.clamp(raw == null ? DEFAULT_USER_SEARCH_LIMIT : raw, 1, MAX_USER_SEARCH_LIMIT);
        return call(gh -> {
            String q = userSearchQuery(query);
            var users = new ArrayList<Object>();
            if (!q.isEmpty()) {
                var params = new ArrayList<String[]>();
                params.add(new String[] {"q", q});
                params.add(new String[] {"per_page", Integer.toString(Math.max(1, limit))});
                for (Object item : GitHub.items(gh.get("/search/users", params))) {
                    var u = GitHub.mapUser(item);
                    if (u.id() == null) {
                        continue;
                    }
                    var m = new LinkedHashMap<String, Object>();
                    m.put("id", u.id());
                    m.put("login", u.login());
                    m.put("avatarUrl", GitHub.orEmpty(u.avatarUrl()));
                    m.put("htmlUrl", GitHub.orEmpty(u.htmlUrl()));
                    users.add(m);
                }
            }
            return Map.of("users", users);
        });
    }

    // ---- repositories ----------------------------------------------------------------------

    /** {@code build_repo_search_query}. */
    static String repoSearchQuery(String input) {
        String t = SkillService.rustTrim(input);
        if (t.isEmpty()) {
            return "";
        }
        int idx = t.indexOf('/');
        if (idx < 0) {
            return t;
        }
        String owner = SkillService.rustTrim(t.substring(0, idx));
        String name = SkillService.rustTrim(t.substring(idx + 1));
        if (!owner.isEmpty() && !name.isEmpty()) {
            return name + " user:" + owner;
        }
        if (!owner.isEmpty()) {
            return "user:" + owner;
        }
        return name;
    }

    /** {@code github_repos_list} / {@code github_repos_search}. */
    Map<String, Object> reposPage(Params p, String query) {
        int limit = clampLimit(limitParam(p));
        Long rawLimit = query == null ? null : CatalogPage.optInt(p.raw(), "limit");
        if (query != null) {
            limit = clampLimit(rawLimit);
        }
        String cursor = ProxyPage.decodeCursor(optStr(p, "nextToken"));
        int perPage = GitHub.restPerPage(limit);
        long pageNo = GitHub.restPage(cursor);
        return call(gh -> {
            List<Object> items;
            if (query == null) {
                var params = new ArrayList<String[]>();
                params.add(new String[] {"per_page", Integer.toString(perPage)});
                params.add(new String[] {"page", Long.toString(pageNo)});
                params.add(new String[] {"sort", "updated"});
                items = GitHub.array(gh.get("/user/repos", params));
            } else {
                String q = repoSearchQuery(query);
                if (q.isEmpty()) {
                    return page("repos", List.of(), null);
                }
                var params = new ArrayList<String[]>();
                params.add(new String[] {"q", q});
                params.add(new String[] {"sort", "stars"});
                params.add(new String[] {"order", "desc"});
                params.add(new String[] {"per_page", Integer.toString(perPage)});
                params.add(new String[] {"page", Long.toString(pageNo)});
                items = GitHub.items(gh.get("/search/repositories", params));
            }
            var repos = items.stream()
                             .map(GitHub::repoWire)
                             .toList();
            return page("repos", repos, ProxyPage.nextToken(GitHub.restNextCursor(pageNo, items.size(), perPage)));
        });
    }

    Map<String, Object> reposGet(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        return call(gh -> {
            var out = new LinkedHashMap<String, Object>();
            try {
                out.put("repo", GitHub.repoWire(gh.get(GitHub.repoPath(owner, repo, ""), null)));
            } catch (ScError e) {
                if (e.kind != Kind.NOT_FOUND) {
                    throw e;
                }
                out.put("repo", null);
            }
            return out;
        });
    }

    /** {@code list_repo_owners}: the user, then up to 1,000 organizations. */
    static List<Object> owners(GitHub gh) {
        var user = gh.user();
        var owners = new ArrayList<Object>();
        owners.add(owner(user.login(), "user", user.avatarUrl()));
        for (int pageNo = 1; pageNo <= OWNER_ORG_MAX_PAGES; pageNo++) {
            var params = new ArrayList<String[]>();
            params.add(new String[] {"per_page", Integer.toString(OWNER_ORG_PAGE_SIZE)});
            params.add(new String[] {"page", Integer.toString(pageNo)});
            var items = GitHub.array(gh.get("/user/orgs", params));
            for (Object item : items) {
                var org = GitHub.mapUser(item);
                if (!org.login().isEmpty()) {
                    owners.add(owner(org.login(), "organization", org.avatarUrl()));
                }
            }
            if (items.size() < OWNER_ORG_PAGE_SIZE) {
                break;
            }
        }
        return owners;
    }

    private static Map<String, Object> owner(String login, String kind, String avatar) {
        var m = new LinkedHashMap<String, Object>();
        m.put("login", login);
        m.put("kind", kind);
        if (avatar != null) {
            m.put("avatarUrl", avatar);
        }
        return m;
    }

    Map<String, Object> reposCreate(Params p) {
        String owner = requireStr(p, "owner");
        String name = requireStr(p, "name");
        validateSlugPart("owner", owner, true);
        validateSlugPart("name", name, false);
        Object priv = p.raw().get("private");
        if (priv != null && !(priv instanceof Boolean)) {
            throw RpcException.invalidParams("private must be a boolean");
        }
        boolean isPrivate = priv == null || (Boolean) priv;
        Object desc = p.raw().get("description");
        if (desc != null && !(desc instanceof String)) {
            throw RpcException.invalidParams("description must be a string");
        }
        return call(
                gh -> {
                    var body = new LinkedHashMap<String, Object>();
                    body.put("name", name);
                    body.put("private", isPrivate);
                    body.put("auto_init", true);
                    if (desc instanceof String d && !SkillService.rustTrim(d).isEmpty()) {
                        body.put("description", SkillService.rustTrim(d));
                    }
                    String login = gh.user().login();
                    String route = ModelNames.asciiLower(owner).equals(ModelNames.asciiLower(login)) ? "/user/repos" : "/orgs/" + owner + "/repos";
                    try {
                        return Map.of("repo", GitHub.repoWire(gh.post(route, body)));
                    } catch (ScError e) {
                        if (e.kind == Kind.CONFLICT && e.getMessage() != null && repoExists(gh, owner, name)) {
                            throw new RpcException(RpcException.INVALID_PARAMS, "repository name already exists: " + owner + "/" + name, Map.of("code", "repo-name-taken"));
                        }
                        throw e;
                    }
                });
    }

    private static boolean repoExists(GitHub gh, String owner, String name) {
        try {
            gh.get(GitHub.repoPath(owner, name, ""), null);
            return true;
        } catch (ScError e) {
            return false;
        }
    }

    // ---- branches --------------------------------------------------------------------------

    Map<String, Object> branchesList(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        String rawPrefix = optStr(p, "prefix");
        int limit = clampLimit(limitParam(p));
        String cursor = ProxyPage.decodeCursor(optStr(p, "nextToken"));
        String prefix = rawPrefix == null ? null : SkillService.rustTrim(rawPrefix);
        if (prefix != null && prefix.isEmpty()) {
            prefix = null;
        }
        String fPrefix = prefix;
        int perPage = GitHub.restPerPage(limit);
        long pageNo = GitHub.restPage(cursor);
        return call(
                gh -> {
                    if (fPrefix != null) {
                        var names = new ArrayList<String>();
                        for (Object item : GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/git/matching-refs/heads/" + encodePathSegments(fPrefix)), null))) {
                            String full = GitHub.orEmpty(GitHub.str(GitHub.obj(item), "ref"));
                            if (full.startsWith("refs/heads/")) {
                                names.add(full.substring("refs/heads/".length()));
                            }
                        }
                        long offset = (pageNo - 1) * perPage;
                        boolean more = names.size() > pageNo * perPage;
                        var window = names.stream()
                                          .skip(offset)
                                          .limit(perPage)
                                          .toList();
                        return page("branches", window, ProxyPage.nextToken(more ? Long.toString(pageNo + 1) : null));
                    }
                    var params = new ArrayList<String[]>();
                    params.add(new String[] {"per_page", Integer.toString(perPage)});
                    params.add(new String[] {"page", Long.toString(pageNo)});
                    var items = GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/branches"), params));
                    var names = items.stream()
                                     .map(i -> GitHub.orEmpty(GitHub.str(GitHub.obj(i), "name")))
                                     .toList();
                    return page("branches", names, ProxyPage.nextToken(GitHub.restNextCursor(pageNo, items.size(), perPage)));
                });
    }

    /** {@code encode_path_segments}: percent-encode each segment, keep slashes. */
    static String encodePathSegments(String path) {
        var out = new StringBuilder();
        for (byte b : path.getBytes(StandardCharsets.UTF_8)) {
            int c = b & 0xff;
            if ((c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '-'
                    || c == '.'
                    || c == '_'
                    || c == '~'
                    || c == '/') {
                out.append((char) c);
            } else {
                out.append('%').append(String.format("%02X", c));
            }
        }
        return out.toString();
    }

    // ---- pull requests ---------------------------------------------------------------------

    Map<String, Object> pullsCreate(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        String title = requireStr(p, "title");
        String body = requireStr(p, "body");
        String head = requireStr(p, "head");
        String base = requireStr(p, "base");
        boolean draft = switch (p.raw().get("draft")) {
            case Boolean b -> b;
            case String s -> s.equals("true");
            case null, default -> false;
        };
        return call(gh -> Map.of("pull", pullJson(gh.createPr(owner, repo, title, body, head, base,
                draft))));
    }

    /**
     * {@code github_pulls_get}. The original serves this from its PR cache and
     * may add merge-queue fields; this port reads the pull directly.
     */
    Map<String, Object> pullsGet(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        return call(gh -> Map.of("pull", pullJson(gh.getPr(owner, repo, number))));
    }

    /** {@code parse_pr_state}. */
    static String parsePrState(String state) {
        if (state == null || state.equals("all")) {
            return null;
        }
        if (state.equals("open") || state.equals("closed") || state.equals("merged")) {
            return state;
        }
        throw RpcException.internal("state must be one of: open, closed, all");
    }

    Map<String, Object> pullsList(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        String state = optStr(p, "state");
        String head = optStr(p, "head");
        String base = optStr(p, "base");
        Long limit = limitParam(p);
        String nextToken = optStr(p, "nextToken");
        String prState = parsePrState(state);
        var req = ProxyPage.request(limit, nextToken);
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var params = new ArrayList<String[]>();
                    params.add(new String[] {"state",
                            "open".equals(prState)
                            ? "open"
                            : "closed".equals(prState) ? "closed" : "all"});
                    if (base != null) {
                        params.add(new String[] {"base", base});
                    }
                    if (head != null) {
                        params.add(new String[] {"head", head});
                    }
                    params.add(new String[] {"per_page", Integer.toString(perPage)});
                    params.add(new String[] {"page", Long.toString(pageNo)});
                    var resp = gh.getPage(GitHub.repoPath(owner, repo, "/pulls"), params);
                    var raw = GitHub.array(resp.body());
                    String next = linkNextCursor(resp.headers(), pageNo, raw.size(), perPage);
                    var pulls = raw.stream()
                                   .map(v -> (Object) pullJson(GitHub.mapPull(v)))
                                   .toList();
                    var page = req.finish(pulls, next);
                    return page("pulls", page.items(), page.nextToken());
                });
    }

    /**
     * {@code list_pulls_rest} paging: a Link {@code next} must name exactly the
     * following page; a Link without {@code next} ends the listing; no Link
     * falls back to the full-page rule.
     */
    static String linkNextCursor(Map<String, List<String>> headers, long pageNo, int fetched,
            int perPage) {
        List<String> links = null;
        for (var e : headers.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase("link")) {
                links = e.getValue();
            }
        }
        if (links == null || links.isEmpty()) {
            return GitHub.restNextCursor(pageNo, fetched, perPage);
        }
        String next = null;
        boolean other = false;
        for (String header : links) {
            for (String part : header.split(",")) {
                int lt = part.indexOf('<');
                int gt = part.indexOf('>');
                if (lt < 0 || gt < lt) {
                    continue;
                }
                String url = part.substring(lt + 1, gt);
                String rest = part.substring(gt + 1);
                if (rest.contains("rel=\"next\"")) {
                    next = url;
                } else if (rest.contains("rel=\"prev\"") || rest.contains("rel=\"first\"") || rest.contains("rel=\"last\"")) {
                    other = true;
                }
            }
        }
        if (next == null) {
            return other ? null : GitHub.restNextCursor(pageNo, fetched, perPage);
        }
        String query;
        try {
            query = URI.create(next).getRawQuery();
        } catch (IllegalArgumentException e) {
            throw new ScError(Kind.DECODE, "invalid PR pagination link");
        }
        var pages = new ArrayList<String>();
        if (query != null) {
            for (String kv : query.split("&")) {
                int eq = kv.indexOf('=');
                String k = eq < 0 ? kv : kv.substring(0, eq);
                if (k.equals("page")) {
                    pages.add(eq < 0 ? "" : kv.substring(eq + 1));
                }
            }
        }
        if (pages.size() == 1) {
            try {
                if (Long.parseUnsignedLong(pages.getFirst()) == pageNo + 1) {
                    return Long.toString(pageNo + 1);
                }
            } catch (NumberFormatException e) {
                // fall through
            }
        }
        throw new ScError(Kind.DECODE, "non-advancing PR pagination link");
    }

    Map<String, Object> pullsMerge(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        String method = optStr(p, "mergeMethod");
        String title = optStr(p, "commitTitle");
        String message = optStr(p, "commitMessage");
        String m = method == null ? "merge" : method;
        if (!m.equals("merge") && !m.equals("squash") && !m.equals("rebase")) {
            throw RpcException.internal("mergeMethod must be one of: merge, squash, rebase");
        }
        return call(
                gh -> {
                    var body = new LinkedHashMap<String, Object>();
                    body.put("merge_method", m);
                    if (title != null) {
                        body.put("commit_title", title);
                    }
                    if (message != null) {
                        body.put("commit_message", message);
                    }
                    var v = gh.put(GitHub.repoPath(owner, repo, "/pulls/" + number + "/merge"), body);
                    var r = v instanceof Map<?, ?> mm ? mm : Map.of();
                    var out = new LinkedHashMap<String, Object>();
                    out.put("merged", Boolean.TRUE.equals(r.get("merged")));
                    out.put("message", r.get("message") instanceof String s ? s : "");
                    out.put("sha", r.get("sha") instanceof String s ? s : null);
                    return out;
                });
    }

    Map<String, Object> pullsUpdateBranch(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        return call(
                gh -> {
                    gh.put(GitHub.repoPath(owner, repo, "/pulls/" + number + "/update-branch"), null);
                    var out = new LinkedHashMap<String, Object>();
                    out.put("message", "PR branch updated from the base branch.");
                    out.put("url", null);
                    return out;
                });
    }

    // ---- issues ----------------------------------------------------------------------------

    Map<String, Object> issuesGet(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        return call(gh -> {
            var v = gh.get(GitHub.repoPath(owner, repo, "/issues/" + number), null);
            if (v instanceof Map<?, ?> m && m.containsKey("pull_request")) {
                throw new ScError(Kind.NOT_FOUND, "#" + number + " is a pull request, not an issue");
            }
            return Map.of("issue", issueJson(GitHub.mapIssue(v), owner, repo));
        });
    }

    /** {@code parse_issue_state}. */
    static String parseIssueState(String state) {
        if (state == null) {
            return "open";
        }
        if (state.equals("open") || state.equals("closed") || state.equals("all")) {
            return state;
        }
        throw RpcException.internal("state must be one of: open, closed, all");
    }

    Map<String, Object> issuesList(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        String state = parseIssueState(optStr(p, "state"));
        String labels = optStr(p, "labels");
        var req = ProxyPage.request(limitParam(p), optStr(p, "nextToken"));
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var params = new ArrayList<String[]>();
                    params.add(new String[] {"state", state});
                    if (labels != null) {
                        params.add(new String[] {"labels", labels});
                    }
                    params.add(new String[] {"per_page", Integer.toString(perPage)});
                    params.add(new String[] {"page", Long.toString(pageNo)});
                    var raw = GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/issues"), params));
                    String next = GitHub.restNextCursor(pageNo, raw.size(), perPage);
                    var issues = new ArrayList<Object>();
                    for (Object i : raw) {
                        if (i instanceof Map<?, ?> m && m.containsKey("pull_request")) {
                            continue;
                        }
                        issues.add(issueJson(GitHub.mapIssue(i), owner, repo));
                    }
                    var page = req.finish(issues, next);
                    return page("issues", page.items(), page.nextToken());
                });
    }

    // ---- checks, reviews, files ------------------------------------------------------------

    /** {@code require_repo_slug}: both halves present and valid. */
    static String[] requireRepoSlug(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        validateSlugPart("owner", owner, true);
        validateSlugPart("repo", repo, false);
        return new String[] {owner, repo};
    }

    private static String headSha(GitHub gh, String owner, String repo,
            long number) {
        String sha = gh.getPr(owner, repo, number).headSha();
        if (sha == null || sha.isEmpty()) {
            throw RpcException.internal("Pull request head SHA unavailable");
        }
        return sha;
    }

    /** {@code derive_check_state}. */
    static String checkState(String status, String conclusion) {
        if (!"completed".equals(status)) {
            return "pending";
        }
        if (conclusion == null) {
            return "failure";
        }
        return switch (conclusion) {
            case "success", "neutral", "skipped", "cancelled" -> conclusion;
            default -> "failure";
        };
    }

    /**
     * {@code check_runs} ({@code rest_collect_all} with a required complete
     * read): up to 10 pages of 100.
     */
    static List<Object> checkRuns(GitHub gh, String owner, String repo,
            String ref) {
        var out = new ArrayList<Object>();
        for (int page = 1; ; page++) {
            var params = new ArrayList<String[]>();
            params.add(new String[] {"per_page", "100"});
            params.add(new String[] {"page", Integer.toString(page)});
            Object v = gh.get(GitHub.repoPath(owner, repo, "/commits/" + ref + "/check-runs"), params);
            var items = GitHub.array(GitHub.at(v, "check_runs"));
            for (Object item : items) {
                var c = GitHub.obj(item);
                var m = new LinkedHashMap<String, Object>();
                m.put("name", GitHub.orEmpty(GitHub.str(c, "name")));
                m.put("state",
                        checkState(GitHub.orEmpty(GitHub.str(c, "status")), GitHub.str(c, "conclusion")));
                String url = GitHub.str(c, "html_url");
                m.put("url", url != null ? url : GitHub.str(c, "details_url"));
                out.add(m);
            }
            boolean full = items.size() == 100;
            if (!(page < 10 && full)) {
                if (full) {
                    throw new ScError(Kind.DECODE, "incomplete check-runs observation: page limit exceeded");
                }
                return out;
            }
        }
    }

    Map<String, Object> pullsChecks(Params p) {
        String[] slug = requireRepoSlug(p);
        long number = requireU64(p, "number");
        return call(
                gh -> {
                    String sha = headSha(gh, slug[0], slug[1], number);
                    var out = new LinkedHashMap<String, Object>();
                    out.put("headSha", sha);
                    out.put("checks", checkRuns(gh, slug[0], slug[1], sha));
                    return out;
                });
    }

    private static List<String[]> pageParams(int perPage, long pageNo) {
        var params = new ArrayList<String[]>();
        params.add(new String[] {"per_page", Integer.toString(perPage)});
        params.add(new String[] {"page", Long.toString(pageNo)});
        return params;
    }

    private static Object required(Map<?, ?> m, String key) {
        Object v = m.get(key);
        if (v == null) {
            throw new ScError(Kind.DECODE, (m.containsKey(key) ? "invalid type: null, expected " : "missing field `")
                    + key
                    + (m.containsKey(key) ? "" : "`"));
        }
        return v;
    }

    Map<String, Object> pullsReviews(Params p) {
        String[] slug = requireRepoSlug(p);
        long number = requireU64(p, "number");
        var req = ProxyPage.request(limitParam(p), optStr(p, "nextToken"));
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var rows = GitHub.array(gh.get(GitHub.repoPath(slug[0], slug[1], "/pulls/" + number + "/reviews"), pageParams(perPage, pageNo)));
                    var items = new ArrayList<Object>();
                    for (Object row : rows) {
                        var r = GitHub.obj(row);
                        var m = new LinkedHashMap<String, Object>();
                        if (!(required(r, "id") instanceof Long id) || id < 0) {
                            throw new ScError(Kind.DECODE, "invalid type: expected u64");
                        }
                        m.put("id", r.get("id"));
                        m.put("author", GitHub.at(r, "user", "login") instanceof String s ? s : "");
                        if (!(required(r, "state") instanceof String state)) {
                            throw new ScError(Kind.DECODE, "invalid type: expected a string");
                        }
                        m.put("state", state);
                        m.put("body", GitHub.str(r, "body"));
                        m.put("submittedAt", GitHub.str(r, "submitted_at"));
                        m.put("url", GitHub.str(r, "html_url"));
                        items.add(m);
                    }
                    var page = req.finish(items, GitHub.restNextCursor(pageNo, rows.size(), perPage));
                    return page("reviews", page.items(), page.nextToken());
                });
    }

    /** {@code PullRequestFile} from a REST file row. */
    static Map<String, Object> fileRow(Object row) {
        var f = GitHub.obj(row);
        var m = new LinkedHashMap<String, Object>();
        if (!(required(f, "filename") instanceof String name)) {
            throw new ScError(Kind.DECODE, "invalid type: expected a string");
        }
        m.put("filename", name);
        Object prev = f.containsKey("previousFilename") ? f.get("previousFilename") : f.get("previous_filename");
        m.put("previousFilename", prev instanceof String s ? s : null);
        if (!(required(f, "status") instanceof String status)) {
            throw new ScError(Kind.DECODE, "invalid type: expected a string");
        }
        m.put("status", status);
        for (String k : List.of("additions", "deletions", "changes")) {
            if (!(required(f, k) instanceof Long n) || n < 0) {
                throw new ScError(Kind.DECODE, "invalid type: expected u64");
            }
            m.put(k, f.get(k));
        }
        m.put("patch", GitHub.str(f, "patch"));
        Object url = f.containsKey("url") ? f.get("url") : f.get("blob_url");
        m.put("url", url instanceof String s ? s : null);
        return m;
    }

    Map<String, Object> pullsFiles(Params p) {
        String[] slug = requireRepoSlug(p);
        long number = requireU64(p, "number");
        Long limit = limitParam(p);
        String nextToken = optStr(p, "nextToken");
        String expected = optStr(p, "expectedHeadSha");
        return call(
                gh -> {
                    String sha = headSha(gh, slug[0], slug[1], number);
                    if (expected != null && !expected.equals(sha)) {
                        var cur = new LinkedHashMap<String, Object>();
                        cur.put("headSha", sha);
                        throw RpcException.conflict(cur);
                    }
                    var req = ProxyPage.request(limit, nextToken);
                    int perPage = GitHub.restPerPage(req.limit);
                    long pageNo = GitHub.restPage(req.cursor);
                    var rows = GitHub.array(gh.get(GitHub.repoPath(slug[0], slug[1], "/pulls/" + number + "/files"), pageParams(perPage, pageNo)));
                    var files = rows.stream()
                                    .map(r -> (Object) fileRow(r))
                                    .toList();
                    boolean truncated = (pageNo - 1) * perPage + rows.size() >= 3_000;
                    String next = truncated ? null : GitHub.restNextCursor(pageNo, rows.size(), perPage);
                    String after = gh.getPr(slug[0], slug[1], number).headSha();
                    if (!sha.equals(after)) {
                        var cur = new LinkedHashMap<String, Object>();
                        cur.put("headSha", after);
                        throw RpcException.conflict(cur);
                    }
                    var page = req.finish(files, next);
                    var out = new LinkedHashMap<String, Object>();
                    out.put("headSha", sha);
                    out.put("truncated", truncated);
                    out.put("files", page.items());
                    out.put("nextToken", page.nextToken());
                    return out;
                });
    }

    // ---- review comments and threads -------------------------------------------------------

    /** {@code map_review_comment} rendered by {@code review_comment_to_json}. */
    static Map<String, Object> reviewCommentJson(Object value) {
        var c = GitHub.obj(value);
        if (!(required(c, "id") instanceof Long id) || id < 0) {
            throw new ScError(Kind.DECODE, "invalid type: expected u64");
        }
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("body", GitHub.orEmpty(GitHub.str(c, "body")));
        m.put("path", GitHub.orEmpty(GitHub.str(c, "path")));
        m.put("line",
                c.get("line") instanceof Long l && l >= 0
                        ? l
                        : null);
        var user = new LinkedHashMap<String, Object>();
        user.put("login", GitHub.loginOf(c.get("user")));
        m.put("user", user);
        m.put("createdAt", GitHub.orEmpty(GitHub.str(c, "created_at")));
        m.put("updatedAt", GitHub.orEmpty(GitHub.str(c, "updated_at")));
        m.put("inReplyToId",
                c.get("in_reply_to_id") instanceof Long l && l >= 0
                        ? l
                        : null);
        m.put("htmlUrl", GitHub.orEmpty(GitHub.str(c, "html_url")));
        return m;
    }

    Map<String, Object> listReviewComments(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        var req = ProxyPage.request(limitParam(p), optStr(p, "nextToken"));
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var params = pageParams(perPage, pageNo);
                    params.add(new String[] {"sort", "created"});
                    params.add(new String[] {"direction", "desc"});
                    var rows = GitHub.array(gh.get(GitHub.repoPath(owner, repo, "/pulls/" + number + "/comments"), params));
                    var items = rows.stream()
                                    .map(r -> (Object) reviewCommentJson(r))
                                    .toList();
                    var page = req.finish(items, GitHub.restNextCursor(pageNo, rows.size(), perPage));
                    return page("comments", page.items(), page.nextToken());
                });
    }

    Map<String, Object> replyReviewComment(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        long commentId = requireU64(p, "commentId");
        String body = requireStr(p, "body");
        return call(gh -> {
            var payload = new LinkedHashMap<String, Object>();
            payload.put("body", body);
            payload.put("in_reply_to", commentId);
            return Map.of("comment", reviewCommentJson(gh.post(GitHub.repoPath(owner, repo, "/pulls/" + number + "/comments"), payload)));
        });
    }

    static final String REVIEW_THREADS_QUERY =
            """

            query GetReviewThreads($owner: String!, $repo: String!, $prNumber: Int!, $first: Int!, $after: String) {
              repository(owner: $owner, name: $repo) {
                pullRequest(number: $prNumber) {
                  reviewThreads(first: $first, after: $after) {
                    pageInfo { hasNextPage endCursor }
                    nodes {
                      id
                      isResolved
                      comments(first: 100) {
                        nodes { id body author { login } path line createdAt }
                      }
                    }
                  }
                }
              }
            }
            """;

    /** {@code map_review_thread} rendered by {@code review_thread_to_json}. */
    static Map<String, Object> threadJson(Object value) {
        var t = GitHub.obj(value);
        var comments = new ArrayList<Object>();
        if (GitHub.at(t, "comments", "nodes") instanceof List<?> nodes) {
            for (Object n : nodes) {
                var c = GitHub.obj(n);
                var m = new LinkedHashMap<String, Object>();
                m.put("id", GitHub.orEmpty(GitHub.str(c, "id")));
                m.put("body", GitHub.orEmpty(GitHub.str(c, "body")));
                var author = new LinkedHashMap<String, Object>();
                author.put("login", GitHub.loginOf(c.get("author")));
                m.put("author", author);
                m.put("path", GitHub.orEmpty(GitHub.str(c, "path")));
                m.put("line",
                        c.get("line") instanceof Long l && l >= 0
                                ? l
                                : null);
                m.put("createdAt", GitHub.orEmpty(GitHub.str(c, "createdAt")));
                comments.add(m);
            }
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("id", GitHub.orEmpty(GitHub.str(t, "id")));
        out.put("isResolved", Boolean.TRUE.equals(t.get("isResolved")));
        out.put("comments", comments);
        return out;
    }

    Map<String, Object> getReviewThreads(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        long number = requireU64(p, "number");
        var req = ProxyPage.request(limitParam(p), optStr(p, "nextToken"));
        return call(
                gh -> {
                    var vars = new LinkedHashMap<String, Object>();
                    vars.put("owner", owner);
                    vars.put("repo", repo);
                    vars.put("prNumber", number);
                    vars.put("first", (long) Math.clamp(req.limit, 1, 100));
                    vars.put("after", req.cursor);
                    Object threads = GitHub.at(gh.graphql(REVIEW_THREADS_QUERY, vars), "repository", "pullRequest", "reviewThreads");
                    Object nodes = GitHub.at(threads, "nodes");
                    var items = nodes == null ? List.of() : GitHub.array(nodes);
                    boolean hasNext = Boolean.TRUE.equals(GitHub.at(threads, "pageInfo", "hasNextPage"));
                    String end = GitHub.at(threads, "pageInfo", "endCursor") instanceof String s ? s : null;
                    var mapped = items.stream()
                                      .map(t -> (Object) threadJson(t))
                                      .toList();
                    var page = req.finish(mapped, hasNext ? end : null);
                    return page("threads", page.items(), page.nextToken());
                });
    }

    /** {@code set_thread_resolution}. */
    Map<String, Object> setThreadResolution(Params p, boolean resolve) {
        String threadId = requireStr(p, "threadId");
        String field = resolve ? "resolveReviewThread" : "unresolveReviewThread";
        String mutation = "mutation($id: ID!) { " + field + "(input: { threadId: $id }) { thread { id isResolved } } }";
        return call(
                gh -> {
                    var vars = new LinkedHashMap<String, Object>();
                    vars.put("id", threadId);
                    Object data = gh.graphql(mutation, vars);
                    var out = new LinkedHashMap<String, Object>();
                    out.put("isResolved", Boolean.TRUE.equals(GitHub.at(data, field, "thread", "isResolved")));
                    return out;
                });
    }

    // ---- search ----------------------------------------------------------------------------

    static final int MAX_SEARCH_REPOS = 6;

    /** {@code opt_repo_refs}: the {@code repos} extras. */
    static List<String[]> optRepoRefs(Params p, String name) {
        Object v = p.raw().get(name);
        if (v == null) {
            return List.of();
        }
        if (!(v instanceof List<?> entries)) {
            throw RpcException.invalidParams(name + " must be an array of { owner, repo } objects");
        }
        var out = new ArrayList<String[]>();
        for (int idx = 0; idx < entries.size(); idx++) {
            Object entry = entries.get(idx);
            String[] pair = new String[2];
            String[] keys = {"owner", "repo"};
            for (int k = 0; k < 2; k++) {
                String label = name + "[" + idx + "]." + keys[k];
                Object f = entry instanceof Map<?, ?> m ? m.get(keys[k]) : null;
                if (!(f instanceof String fs) || SkillService.rustTrim(fs).isEmpty()) {
                    throw RpcException.invalidParams(label + " must be a non-empty string");
                }
                validateSlugPart(label, fs, k == 0);
                pair[k] = fs;
            }
            out.add(pair);
        }
        return out;
    }

    static boolean sameRepo(String[] a, String[] b) {
        return a[0].equalsIgnoreCase(b[0]) && a[1].equalsIgnoreCase(b[1]);
    }

    /**
     * {@code normalize_extra_repos}: drop the primary and duplicates; at most 6
     * in all.
     */
    static List<String[]> normalizeExtraRepos(String[] primary, List<String[]> repos) {
        var extras = new ArrayList<String[]>();
        for (String[] r : repos) {
            if (sameRepo(r, primary) || extras.stream().anyMatch(e -> sameRepo(e, r))) {
                continue;
            }
            extras.add(r);
        }
        if (1 + extras.size() > MAX_SEARCH_REPOS) {
            // Error::InvalidParams from the service layer: -32602 without data.
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: repos: a search may span at most "
                    + MAX_SEARCH_REPOS
                    + " repositories (the addressed repo plus "
                    + (MAX_SEARCH_REPOS - 1)
                    + " extras); got "
                    + (1 + extras.size()),
                    null);
        }
        return extras;
    }

    /** {@code repo_from_html_url}. */
    static String[] repoFromHtmlUrl(String url) {
        int scheme = url.indexOf("://");
        String rest = scheme < 0 ? url : url.substring(scheme + 3);
        var segs = new ArrayList<String>();
        String[] parts = rest.split("/", -1);
        for (int i = 1; i < parts.length; i++) {
            if (!parts[i].isEmpty()) {
                segs.add(parts[i]);
            }
        }
        return segs.size() < 2 ? null : new String[] {segs.get(0), segs.get(1)};
    }

    /** {@code hit_repo}: the scope entry a search hit belongs to. */
    static String[] hitRepo(List<String[]> scope, String url) {
        String[] primary = scope.getFirst();
        if (scope.size() <= 1) {
            return primary;
        }
        String[] parsed = repoFromHtmlUrl(url);
        if (parsed == null) {
            return primary;
        }
        return scope.stream()
                    .filter(r -> sameRepo(r, parsed))
                    .findFirst()
                    .orElse(parsed);
    }

    /** {@code parse_pr_involvement}. */
    static String involvement(String filter) {
        if (filter == null || filter.equals("all")) {
            return null;
        }
        return switch (filter) {
            case "assigned" -> "assignee:@me";
            case "created" -> "author:@me";
            case "review-requested" -> "review-requested:@me";
            case "involves" -> "involves:@me";
            default -> throw RpcException.internal("filter must be one of: all, assigned, created, review-requested, involves");
        };
    }

    /** {@code normalize_search_query}. */
    static String normalizeQuery(String q) {
        if (q == null) {
            return null;
        }
        String t = SkillService.rustTrim(q);
        return t.isEmpty() ? null : t;
    }

    /** {@code sanitize_search_text}. */
    static String sanitize(String text) {
        var out = new ArrayList<String>();
        for (String token : text.split("[\\s\\u0085\\u2028\\u2029\\u00a0\\u1680\\u2000-\\u200a\\u202f\\u205f\\u3000]+")) {
            if (token.isEmpty()) {
                continue;
            }
            String t = token.replace("\"", "");
            if (t.contains(":")
                    || t.equals("OR")
                    || t.equals("AND")
                    || t.equals("NOT")) {
                t = "\"" + t + "\"";
            }
            if (!t.isEmpty() && !t.equals("\"\"")) {
                out.add(t);
            }
        }
        return String.join(" ", out);
    }

    static String repoQualifiers(List<String[]> repos) {
        return String.join(" ",
                repos.stream()
                     .map(r -> "repo:" + r[0] + "/" + r[1])
                     .toList());
    }

    /** {@code build_pr_search_with_scope}. */
    static String prSearchQuery(String scope, String state, String involve,
            String search) {
        var q = new StringBuilder("is:pr ").append(scope);
        if (!state.equals("all")) {
            q.append(" is:").append(state);
        }
        if (involve != null) {
            q.append(' ').append(involve);
        }
        String term = normalizeQuery(search);
        if (term != null) {
            String text = sanitize(term);
            if (!text.isEmpty()) {
                q.append(' ').append(text);
            }
        }
        return q.toString();
    }

    /** {@code build_issue_search_query}. */
    static String issueSearchQuery(List<String[]> repos, String state, String labels,
            String search) {
        var q = new StringBuilder("is:issue ").append(repoQualifiers(repos));
        if (state.equals("open") || state.equals("closed")) {
            q.append(" state:").append(state);
        }
        if (labels != null) {
            for (String l : labels.split(",")) {
                String label = SkillService.rustTrim(l);
                if (!label.isEmpty()) {
                    q.append(" label:\"")
                     .append(label.replace("\"", ""))
                     .append('"');
                }
            }
        }
        String text = sanitize(search);
        if (!text.isEmpty()) {
            q.append(' ').append(text);
        }
        return q.toString();
    }

    private static Object searchPage(GitHub gh, String q, int perPage,
            long pageNo) {
        var params = new ArrayList<String[]>();
        params.add(new String[] {"q", q});
        params.add(new String[] {"sort", "updated"});
        params.add(new String[] {"order", "desc"});
        params.add(new String[] {"per_page", Integer.toString(perPage)});
        params.add(new String[] {"page", Long.toString(pageNo)});
        return gh.get("/search/issues", params);
    }

    /**
     * {@code search_issues_scoped}: when GitHub refuses a multi-repo scope as
     * unsearchable, retry without the repos this token cannot read.
     */
    static List<Object> searchScoped(GitHub gh, List<String[]> scope, Function<List<String[]>, String> build,
            int perPage, long pageNo) {
        ScError err;
        try {
            return GitHub.items(searchPage(gh, build.apply(scope), perPage, pageNo));
        } catch (ScError e) {
            if (!(e.kind == Kind.CONFLICT && scope.size() > 1 && e.detail.contains("cannot be searched"))) {
                throw e;
            }
            err = e;
        }
        var readable = new ArrayList<String[]>();
        for (String[] r : scope) {
            try {
                gh.get(GitHub.repoPath(r[0], r[1], ""), null);
                readable.add(r);
            } catch (ScError e) {
                if (e.kind != Kind.NOT_FOUND && e.kind != Kind.AUTH) {
                    readable.add(r);
                }
            }
        }
        if (readable.isEmpty() || readable.size() == scope.size()) {
            throw err;
        }
        return GitHub.items(searchPage(gh, build.apply(readable), perPage, pageNo));
    }

    static Map<String, Object> pullJsonWithRepo(Pull pr, String[] repo) {
        var m = pullJson(pr);
        m.put("owner", repo[0]);
        m.put("repo", repo[1]);
        return m;
    }

    Map<String, Object> pullsSearch(Params p) {
        String filter = optStr(p, "filter");
        String state = optStr(p, "state");
        String query = optStr(p, "query");
        Long limit = limitParam(p);
        String nextToken = optStr(p, "nextToken");
        if (p.raw().containsKey("org")) {
            String org = requireStr(p, "org");
            validateSlugPart("org", org, true);
            if (List.of("owner", "repo", "repos")
                    .stream()
                    .anyMatch(k -> p.raw().containsKey(k))) {
                throw RpcException.invalidParams("org cannot be combined with owner, repo, or repos");
            }
            return orgPullsSearch(org, filter, state, query, limit, nextToken);
        }
        String[] slug = requireRepoSlug(p);
        List<String[]> repos = optRepoRefs(p, "repos");
        String involve = involvement(filter);
        String search = normalizeQuery(query);
        String prState = state == null ? "open" : parsePrState(state);
        var req = ProxyPage.request(limit, nextToken);
        var extras = normalizeExtraRepos(slug, repos);
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var scope = new ArrayList<String[]>();
                    scope.add(slug);
                    scope.addAll(extras);
                    List<Object> pulls;
                    String next;
                    if (involve != null || search != null || !extras.isEmpty()) {
                        // The original searches open PRs for state "all" here (bugs note #43).
                        String searchState = prState == null ? "all" : prState;
                        var items = searchScoped(gh, scope, r -> prSearchQuery(repoQualifiers(r), searchState, involve, search),
                                perPage, pageNo);
                        next = GitHub.restNextCursor(pageNo, items.size(), perPage);
                        pulls = items.stream()
                                     .map(GitHub::mapPull)
                                     .map(pr -> (Object) pullJsonWithRepo(pr, hitRepo(scope, pr.url())))
                                     .toList();
                    } else {
                        var params = new ArrayList<String[]>();
                        params.add(new String[] {"state",
                                "open".equals(prState)
                                ? "open"
                                : "closed".equals(prState) ? "closed" : "all"});
                        params.add(new String[] {"per_page", Integer.toString(perPage)});
                        params.add(new String[] {"page", Long.toString(pageNo)});
                        var resp = gh.getPage(GitHub.repoPath(slug[0], slug[1], "/pulls"), params);
                        var raw = GitHub.array(resp.body());
                        next = linkNextCursor(resp.headers(), pageNo, raw.size(), perPage);
                        pulls = raw.stream()
                                   .map(GitHub::mapPull)
                                   .map(pr -> (Object) pullJsonWithRepo(pr, slug))
                                   .toList();
                    }
                    var page = req.finish(pulls, next);
                    return page("pulls", page.items(), page.nextToken());
                });
    }

    Map<String, Object> orgPullsSearch(String org, String filter, String state,
            String query, Long limit, String nextToken) {
        String involve = involvement(filter);
        String prState = parsePrState(state == null ? "open" : state);
        var req = ProxyPage.request(limit, nextToken);
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    String q = prSearchQuery("user:" + org, prState == null ? "all" : prState,
                            involve, normalizeQuery(query));
                    Object resp = searchPage(gh, q, perPage, pageNo);
                    if (Boolean.TRUE.equals(GitHub.at(resp, "incomplete_results"))) {
                        throw new ScError(Kind.API, "GitHub organization search returned incomplete results; retry or narrow the query");
                    }
                    var items = GitHub.items(resp);
                    String next = GitHub.restNextCursor(pageNo, items.size(), perPage);
                    var pulls = new ArrayList<Object>();
                    for (Object item : items) {
                        var pr = GitHub.mapPull(item);
                        String[] repo = repoFromHtmlUrl(pr.url());
                        if (repo == null || !repo[0].equalsIgnoreCase(org)) {
                            throw RpcException.internal("organization PR search returned an invalid repository URL");
                        }
                        pulls.add(pullJsonWithRepo(pr, repo));
                    }
                    var page = req.finish(pulls, next);
                    return page("pulls", page.items(), page.nextToken());
                });
    }

    /** {@code parse_issue_filter}. */
    static void issueFilter(String filter) {
        if (filter != null && !List.of("all", "assigned", "created", "involves").contains(filter)) {
            throw RpcException.internal("filter must be one of: all, assigned, created, involves");
        }
    }

    Map<String, Object> issuesSearch(Params p) {
        String[] slug = requireRepoSlug(p);
        String filter = optStr(p, "filter");
        String state = optStr(p, "state");
        String query = optStr(p, "query");
        List<String[]> repos = optRepoRefs(p, "repos");
        Long limit = limitParam(p);
        String nextToken = optStr(p, "nextToken");
        issueFilter(filter);
        String search = normalizeQuery(query);
        String issueState = state == null ? "open" : parseIssueState(state);
        var req = ProxyPage.request(limit, nextToken);
        var extras = normalizeExtraRepos(slug, repos);
        int perPage = GitHub.restPerPage(req.limit);
        long pageNo = GitHub.restPage(req.cursor);
        return call(
                gh -> {
                    var scope = new ArrayList<String[]>();
                    scope.add(slug);
                    scope.addAll(extras);
                    List<Object> raw;
                    if (search != null || !extras.isEmpty()) {
                        raw = searchScoped(
                                gh,
                                scope,
                                r -> issueSearchQuery(r, issueState, null,
                                        search == null ? "" : search),
                                perPage,
                                pageNo);
                    } else {
                        var params = new ArrayList<String[]>();
                        params.add(new String[] {"state", issueState});
                        params.add(new String[] {"per_page", Integer.toString(perPage)});
                        params.add(new String[] {"page", Long.toString(pageNo)});
                        raw = GitHub.array(gh.get(GitHub.repoPath(slug[0], slug[1], "/issues"), params));
                    }
                    String next = GitHub.restNextCursor(pageNo, raw.size(), perPage);
                    var issues = new ArrayList<Object>();
                    for (Object i : raw) {
                        if (i instanceof Map<?, ?> m && m.containsKey("pull_request")) {
                            continue;
                        }
                        var issue = GitHub.mapIssue(i);
                        String[] hit = hitRepo(scope, issue.url());
                        issues.add(issueJson(issue, hit[0], hit[1]));
                    }
                    var page = req.finish(issues, next);
                    return page("issues", page.items(), page.nextToken());
                });
    }

    // ---- repository files ------------------------------------------------------------------

    /**
     * {@code get_file_content}: the UTF-8 text of one file, null when GitHub
     * answers 404; directory or mis-encoded payloads are decode errors.
     */
    static String fileContent(GitHub gh, String owner, String repo,
            String path, String ref) {
        List<String[]> params = null;
        if (ref != null) {
            params = new ArrayList<>();
            params.add(new String[] {"ref", ref});
        }
        Object v;
        try {
            v = gh.get(GitHub.repoPath(owner, repo, "/contents/" + encodePathSegments(path)), params);
        } catch (ScError e) {
            if (e.kind == Kind.NOT_FOUND) {
                return null;
            }
            throw e;
        }
        if (v instanceof List<?>) {
            throw new ScError(Kind.DECODE, "contents path is a directory, not a file");
        }
        if (!(GitHub.at(v, "content") instanceof String content)) {
            throw new ScError(Kind.DECODE, "contents payload missing string `content`");
        }
        String encoding = GitHub.at(v, "encoding") instanceof String e ? e : "base64";
        if (!encoding.equals("base64")) {
            throw new ScError(Kind.DECODE, "unsupported contents encoding " + Toml.rustDebug(encoding));
        }
        var compact = new StringBuilder();
        content.codePoints()
               .filter(c -> !Plugins.rustWhitespace(c))
               .forEach(compact::appendCodePoint);
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(compact.toString());
        } catch (IllegalArgumentException e) {
            throw new ScError(Kind.DECODE, "invalid base64 in contents payload: " + e.getMessage());
        }
        var decoder = StandardCharsets.UTF_8.newDecoder();
        try {
            return decoder.decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new ScError(Kind.DECODE, "contents payload is not UTF-8");
        }
    }

    /**
     * {@code github_repo_config_get}: the remote {@code .intent/config.json},
     * read tolerantly.
     */
    Map<String, Object> repoConfigGet(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        String ref = optStr(p, "ref");
        return call(
                gh -> {
                    var out = new LinkedHashMap<String, Object>();
                    String text;
                    try {
                        text = fileContent(gh, owner, repo, ".intent/config.json", ref);
                    } catch (ScError e) {
                        if (e.kind != Kind.DECODE) {
                            throw e;
                        }
                        out.put("config", RepoConfigFile.normalize(new LinkedHashMap<>()));
                        out.put("exists", true);
                        return out;
                    }
                    if (text == null) {
                        out.put("config", null);
                        out.put("exists", false);
                        return out;
                    }
                    out.put("config", tolerantConfig(text));
                    out.put("exists", true);
                    return out;
                });
    }

    /** {@code parse_repo_config_tolerant}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> tolerantConfig(String text) {
        try {
            if (Json.parse(text) instanceof Map<?, ?> m) {
                return RepoConfigFile.normalize((Map<String, Object>) m);
            }
        } catch (RuntimeException e) {
            // Tolerant: invalid JSON or a schema mismatch is the empty config.
        }
        return RepoConfigFile.normalize(new LinkedHashMap<>());
    }

    /**
     * {@code github_related_repos_list}: GitHub submodules from {@code
     * .gitmodules}.
     */
    Map<String, Object> relatedReposList(Params p) {
        String[] slug = requireRepoSlug(p);
        String ref = optStr(p, "ref");
        return call(gh -> {
            String text;
            try {
                text = fileContent(gh, slug[0], slug[1], ".gitmodules", ref);
            } catch (ScError e) {
                if (e.kind != Kind.DECODE) {
                    throw e;
                }
                text = null;
            }
            var repos = new ArrayList<Object>();
            if (text != null) {
                for (String[] r : relatedRepos(text, slug)) {
                    var m = new LinkedHashMap<String, Object>();
                    m.put("owner", r[0]);
                    m.put("repo", r[1]);
                    m.put("path", r[2]);
                    repos.add(m);
                }
            }
            return Map.of("repos", repos);
        });
    }

    static final int RELATED_REPOS_CAP = 5;

    /** {@code github_repo_from_gitmodules_url}. */
    static RepoRef gitmodulesRepo(String url) {
        String u = SkillService.rustTrim(url);
        if (u.startsWith("./") || u.startsWith("../")) {
            return null;
        }
        GitRemoteUrl parsed = GitRemoteUrl.parse(u);
        if (parsed == null && !u.contains("://")) {
            parsed = GitRemoteUrl.parse("https://" + u);
        }
        return parsed == null ? null : parsed.githubRepo();
    }

    /**
     * {@code related_repos_from_gitmodules}: [owner, repo, path] rows, at most
     * five.
     */
    static List<String[]> relatedRepos(String content, String[] parent) {
        var out = new ArrayList<String[]>();
        String[] section = null;
        for (String raw : content.split("\\r?\\n", -1)) {
            String line = SkillService.rustTrim(raw);
            if (line.startsWith("#") || line.startsWith(";")) {
                continue;
            }
            if (line.startsWith("[")) {
                flushSection(section, parent, out);
                section = isSubmoduleHeader(line) ? new String[2] : null;
                continue;
            }
            if (section == null) {
                continue;
            }
            int eq = line.indexOf('=');
            if (eq < 0) {
                continue;
            }
            String value = gitConfigValue(line.substring(eq + 1));
            if (value == null) {
                continue;
            }
            String key = SkillService.rustTrim(line.substring(0, eq));
            if (key.equalsIgnoreCase("path")) {
                section[0] = value;
            } else if (key.equalsIgnoreCase("url")) {
                section[1] = value;
            }
        }
        flushSection(section, parent, out);
        return out.size() > RELATED_REPOS_CAP ? new ArrayList<>(out.subList(0, RELATED_REPOS_CAP)) : out;
    }

    private static void flushSection(String[] section, String[] parent, List<String[]> out) {
        if (section == null || section[0] == null || section[1] == null) {
            return;
        }
        var repo = gitmodulesRepo(section[1]);
        if (repo == null) {
            return;
        }
        String[] r = {repo.owner(), repo.name()};
        if (sameRepo(r, parent) || out.stream().anyMatch(e -> sameRepo(e, r))) {
            return;
        }
        out.add(new String[] {repo.owner(), repo.name(), section[0]});
    }

    private static boolean isSubmoduleHeader(String line) {
        String rest = line.substring(1);
        int end = 0;
        while (end < rest.length()) {
            int c = rest.codePointAt(end);
            if (Plugins.rustWhitespace(c) || c == ']') {
                break;
            }
            end += Character.charCount(c);
        }
        return rest.substring(0, end).equalsIgnoreCase("submodule");
    }

    /** {@code git_config_value}: quotes, escapes and inline comments. */
    static String gitConfigValue(String raw) {
        var out = new StringBuilder();
        String t = SkillService.rustTrim(raw);
        boolean inQuotes = false;
        for (int i = 0; i < t.length(); i++) {
            char c = t.charAt(i);
            if (c == '\\') {
                if (i + 1 >= t.length()) {
                    return null;
                }
                char esc = t.charAt(++i);
                out.append(switch (esc) {
                    case 'n' -> '\n';
                    case 't' -> '\t';
                    case 'b' -> '\b';
                    default -> esc;
                });
            } else if (c == '"') {
                inQuotes = !inQuotes;
            } else if ((c == '#' || c == ';') && !inQuotes) {
                break;
            } else {
                out.append(c);
            }
        }
        if (inQuotes) {
            return null;
        }
        String value = SkillService.rustTrim(out.toString());
        return value.isEmpty() ? null : value;
    }

    // ---- cached branches -------------------------------------------------------------------

    /**
     * {@code github_branches_list_cached}: the repo cache's remote branches,
     * else one {@code git ls-remote}; never an error past the params.
     */
    Map<String, Object> branchesListCached(Params p) {
        String owner = requireStr(p, "owner");
        String repo = requireStr(p, "repo");
        RepoCache.validateSegment("owner", owner);
        RepoCache.validateSegment("repo", repo);
        var cached = cachedBranches(RepoCache.cachePath(RepoCache.cacheRoot(cacheParent.get()), owner, repo), owner, repo);
        if (cached != null) {
            var out = new LinkedHashMap<String, Object>();
            out.put("cached", true);
            out.put("source", "cache");
            out.put("branches", cached.getKey());
            if (cached.getValue() != null) {
                out.put("defaultBranch", cached.getValue());
            }
            return out;
        }
        String override = System.getenv(LS_REMOTE_BASE_ENV);
        String base = override != null && !override.isEmpty()
                ? override
                : "https://github.com";
        String url = base + "/" + owner + "/" + repo + ".git";
        String token = null;
        if (GitHub.isHttpsGithubUrl(url)) {
            String source = settings == null
                    ? null
                    : settings.effective("sourceControl.github.tokenSource") instanceof String s ? s : null;
            token = GitHub.usableToken(GitHub.resolve(source == null ? "auto" : source, secrets,
                    new ArrayList<>()));
        }
        var remote = lsRemote(url, token);
        var out = new LinkedHashMap<String, Object>();
        out.put("cached", false);
        if (remote == null) {
            out.put("branches", List.of());
            return out;
        }
        out.put("source", "ls-remote");
        out.put("branches", remote.getKey());
        if (remote.getValue() != null) {
            out.put("defaultBranch", remote.getValue());
        }
        return out;
    }

    /**
     * {@code list_cached_branches}: null unless the cache is a clone of this
     * GitHub repo and its lock is free.
     */
    static Entry<List<String>, String> cachedBranches(Path cache, String owner, String repo) {
        if (!Files.isDirectory(cache)) {
            return null;
        }
        var lock = RepoCache.lockFor(cache);
        if (!lock.tryLock()) {
            return null;
        }
        try {
            var origin = GitCli.run(cache, "config", "--get", "remote.origin.url");
            if (!origin.ok()) {
                return null;
            }
            var slug = GitRemoteUrl.github(origin.out().strip());
            if (slug == null || !sameRepo(new String[] {slug.owner(), slug.name()},
                    new String[] {owner, repo})) {
                return null;
            }
            var refs = GitCli.run(cache, "for-each-ref", "--format=%(refname)", "refs/remotes/origin/");
            if (!refs.ok()) {
                return null;
            }
            var branches = new ArrayList<String>();
            for (String l : refs.out().split("\n")) {
                if (l.startsWith("refs/remotes/origin/")) {
                    String name = l.substring("refs/remotes/origin/".length());
                    if (!name.equals("HEAD") && !name.isEmpty()) {
                        branches.add(name);
                    }
                }
            }
            Collections.sort(branches);
            String def = null;
            var head = GitCli.run(cache, "symbolic-ref", "-q", "refs/remotes/origin/HEAD");
            if (head.ok() && head.out()
                                 .strip()
                                 .startsWith("refs/remotes/origin/")) {
                def = head.out()
                          .strip()
                          .substring("refs/remotes/origin/".length());
            }
            return new SimpleEntry<>(branches, def);
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@code ls_remote_branches}: branches and the default from one {@code git
     * ls-remote}, or null.
     */
    static Entry<List<String>, String> lsRemote(String url, String token) {
        String out = runLsRemote(token, "--symref", "--", url, "HEAD", "refs/heads/*");
        return out == null ? null : parseLsRemote(out);
    }

    /**
     * {@code ls_remote_objects_blocking}: the objects {@code url}'s branches
     * and tags name (annotated tags with their peeled {@code ^{}} commits), or
     * null when the read fails.
     */
    static List<String> lsRemoteObjects(String url, String token) {
        String out = runLsRemote(token, "--", url, "refs/heads/*", "refs/tags/*");
        if (out == null) {
            return null;
        }
        var oids = new ArrayList<String>();
        for (String line : out.split("\n")) {
            int tab = line.indexOf('\t');
            String oid = tab < 0 ? line : line.substring(0, tab);
            if (oid.matches("[0-9a-f]{40}|[0-9a-f]{64}")) {
                oids.add(oid);
            }
        }
        return oids;
    }

    /**
     * {@code run_ls_remote}: {@code git ls-remote <args>}'s stdout (both pipes
     * drained, a 10 s deadline kill), or null.
     */
    private static String runLsRemote(String token, String... args) {
        var cmd = new ArrayList<String>();
        cmd.add("git");
        if (token != null) {
            cmd.add("-c");
            cmd.add(GitHub.TOKEN_HELPER_CONFIG);
        }
        cmd.add("ls-remote");
        cmd.addAll(List.of(args));
        try {
            var pb = new ProcessBuilder(cmd);
            pb.environment().put("GIT_TERMINAL_PROMPT", "0");
            if (token != null) {
                pb.environment().put(GitHub.TOKEN_ENV, token);
            }
            pb.redirectInput(Redirect.from(new File("/dev/null")));
            pb.redirectError(Redirect.DISCARD);
            var proc = pb.start();
            var stdout = new CompletableFuture<String>();
            Thread.ofVirtual().start(() -> {
                try {
                    stdout.complete(new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
                } catch (IOException e) {
                    stdout.complete("");
                }
            });
            if (!proc.waitFor(10, TimeUnit.SECONDS)) {
                proc.destroyForcibly();
                return null;
            }
            if (proc.exitValue() != 0) {
                return null;
            }
            return stdout.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return null;
        }
    }

    /** {@code parse_ls_remote}. */
    static Entry<List<String>, String> parseLsRemote(String stdout) {
        var branches = new TreeSet<String>();
        String def = null;
        for (String line : stdout.split("\n")) {
            if (line.startsWith("ref: ")) {
                String rest = line.substring(5);
                if (rest.endsWith("\tHEAD")) {
                    String target = rest.substring(0, rest.length() - 5);
                    if (target.startsWith("refs/heads/")) {
                        def = target.substring("refs/heads/".length());
                    }
                }
                continue;
            }
            int tab = line.indexOf('\t');
            if (tab < 0) {
                continue;
            }
            String ref = line.substring(tab + 1);
            if (ref.startsWith("refs/heads/")) {
                branches.add(ref.substring("refs/heads/".length()));
            }
        }
        return new SimpleEntry<>(new ArrayList<>(branches), def);
    }
}
