package dev.intentapp.intentd.service;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.config.Toml;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Issue;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.Pull;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.service.GitHub.User;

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

    private final SecretStore secrets;

    GitHubMethods(SecretStore secrets) {
        this.secrets = secrets;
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
     * isConfigured: false}. No device flow runs in this port, so {@code
     * oauthUrl} is empty and {@code deviceFlow} null.
     */
    Map<String, Object> authStatus() {
        boolean configured;
        try {
            configured = GitHub.open(secrets).checkAuth();
        } catch (ScError e) {
            configured = false;
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("isConfigured", configured);
        out.put("oauthUrl", "");
        out.put("configuredButNeedsUpdate", false);
        out.put("updatedScopes", "");
        out.put("deviceFlow", null);
        return out;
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
}
