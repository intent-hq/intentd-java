package dev.intentapp.intentd.service;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Params;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.GitHub.Kind;
import dev.intentapp.intentd.service.GitHub.Pull;
import dev.intentapp.intentd.service.GitHub.ScError;
import dev.intentapp.intentd.store.Store;
import dev.intentapp.intentd.store.Store.GitRootRow;
import dev.intentapp.intentd.store.Store.WorkspaceRow;

/**
 * {@code pr.refresh} ({@code refresh_workspace_pr}): re-read the linked PR and
 * update, unlink (its head no longer matches the workspace) or relink (it
 * closed and another open PR matches), or discover an open PR for an unlinked
 * workspace. Discovery reads a shared open-PR index per repository (three
 * minutes; an explicit refresh reads it fresh, an automatic one reuses it
 * within its interval). {@code automatic: true} is the same read, gated by the
 * global forge rate-limit pause ({@link ForgeRateLimit}).
 */
final class PrRefresh {
    static final int MAX_PAGES = 10;

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;

    PrRefresh(Store store, EventBus events, SecretStore secrets) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
    }

    /**
     * #4219: run one keyed {@code pr.refresh} job for {@code workspaceId};
     * returns the next delay in ms (3 minutes), or null to stop if the
     * workspace is archived or deleted.
     */
    Long runPrRefreshJob(String workspaceId) {
        var wsOpt = store.tx(db -> store.findWorkspace(db, workspaceId));
        if (wsOpt.isEmpty() || wsOpt.get().archived() || wsOpt.get().flag("plain_folder")) {
            return null;
        }
        try {
            refreshAutomatically(workspaceId);
        } catch (RuntimeException ignored) {
            // Rate-limited or transient failure retries on next tick.
        }
        return Duration.ofMinutes(3).toMillis();
    }

    /** #4219: seed keyed {@code pr.refresh} jobs for active git workspaces. */
    void seedActiveWorkspaces(Jobs jobs) {
        var rows = store.tx(db -> store.rows(db, "SELECT id FROM workspace WHERE archived = 0 AND COALESCE(plain_folder, 0) = 0"));
        long periodMs = Duration.ofMinutes(3).toMillis();
        long stagger = 15_000L;
        for (var r : rows) {
            if (r.get("id") instanceof String id) {
                jobs.upsertKeyedJob("pr.refresh", id, periodMs, stagger, null);
                stagger = Math.min(stagger + 5_000L, periodMs);
            }
        }
    }

    void register(Router router) {
        router.register("workspace.findByPullRequest", (p, c) -> findByPullRequest(p));
        router.register("pr.refresh",
                (p, c) -> {
                    if (!(p.raw().get("workspaceId") instanceof String ws) || ws.isEmpty()) {
                        throw RpcException.invalidParams("workspaceId is required");
                    }
                    Object automatic = p.raw().get("automatic");
                    if (automatic != null && !(automatic instanceof Boolean)) {
                        throw RpcException.invalidParams("automatic must be a boolean");
                    }
                    return Boolean.TRUE.equals(automatic) ? refreshAutomatically(ws) : refresh(ws);
                });
    }

    /**
     * {@code pull_request_key}: {@code host/owner/repo/pull/n} of a PR URL,
     * lowercased without scheme, query, fragment or {@code www.}; else null.
     */
    static String pullRequestKey(String url) {
        String lower = ModelNames.asciiLower(SkillService.rustTrim(url));
        String rest;
        if (lower.startsWith("https://")) {
            rest = lower.substring(8);
        } else if (lower.startsWith("http://")) {
            rest = lower.substring(7);
        } else {
            return null;
        }
        int cut = rest.length();
        for (char c : new char[] {'?', '#'}) {
            int i = rest.indexOf(c);
            if (i >= 0 && i < cut) {
                cut = i;
            }
        }
        String[] seg = rest.substring(0, cut).split("/", -1);
        if (seg.length < 5) {
            return null;
        }
        String host = seg[0].startsWith("www.") ? seg[0].substring(4) : seg[0];
        String owner = seg[1];
        String repo = seg[2];
        for (String x : new String[] {host, owner, repo}) {
            if (x.isEmpty() || x.contains("@")) {
                return null;
            }
        }
        if (!seg[3].equals("pull")) {
            return null;
        }
        String number = seg[4];
        if (number.isEmpty() || number.startsWith("0") || !number.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return null;
        }
        return host
                + "/"
                + owner
                + "/"
                + repo
                + "/pull/"
                + number;
    }

    /**
     * {@code workspace.findByPullRequest}: the local workspaces linked to a PR,
     * newest link first.
     */
    Map<String, Object> findByPullRequest(Params p) {
        if (!(p.raw().get("url") instanceof String url)) {
            throw RpcException.invalidParams("Missing required parameter: url");
        }
        Object inc = p.raw().get("includeRetired");
        if (p.raw().containsKey("includeRetired") && !(inc instanceof Boolean)) {
            throw RpcException.invalidParams("includeRetired must be a boolean");
        }
        boolean includeRetired = Boolean.TRUE.equals(inc);
        String key = pullRequestKey(url);
        if (key == null) {
            throw new RpcException(RpcException.INVALID_PARAMS, "invalid params: url is not a pull-request URL", null);
        }
        var rows = store.tx(db -> store.rows(db, "SELECT w.id, w.title, w.archived, p.linked_at FROM pull_request_workspace AS p " + "JOIN workspace AS w ON w.id = p.workspace_id WHERE p.pr_key = ? AND w.id <> '__chief__' " + "AND substr(w.id, 1, 9) <> '__home__:' AND w.is_remote = 0 AND (? OR w.status <> 'Retired') " + "ORDER BY p.linked_at DESC, w.id ASC",
                key, includeRetired ? 1 : 0));
        var out = new ArrayList<Object>();
        for (var r : rows) {
            var m = new LinkedHashMap<String, Object>();
            m.put("id", r.get("id"));
            m.put("title", r.get("title"));
            m.put("archived", ((Number) r.get("archived")).longValue() != 0);
            m.put("linkedAt", r.get("linked_at"));
            out.add(m);
        }
        return Map.of("workspaces", out);
    }

    private WorkspaceRow workspace(String id) {
        return store.tx(db -> store.findWorkspace(db, id)).orElseThrow(() -> RpcException.notFound("Workspace not found"));
    }

    Map<String, Object> refresh(String wsId) {
        String outcome;
        try {
            outcome = ScopedValue.where(FORCE, true).call(() -> refreshOutcome(wsId));
        } catch (ScError e) {
            throw GitHub.toRpc(e);
        }
        return result(wsId, outcome);
    }

    /**
     * {@code refresh_workspace_pr_automatically}: the app's periodic refresh
     * shares the global forge rate-limit pause with the PR monitor sweep —
     * {@code skipped} while it holds (unless the shared quota probe lifts it),
     * and a rate-limited read opens it. An explicit refresh is not gated.
     */
    Map<String, Object> refreshAutomatically(String wsId) {
        workspace(wsId);
        if (ForgeRateLimit.GATE.paused()) {
            boolean lifted;
            try {
                lifted = ForgeRateLimit.GATE.maybeLift(GitHub.open(secrets));
            } catch (RuntimeException e) {
                lifted = false;
            }
            if (!lifted) {
                return result(wsId, "skipped");
            }
        }
        String outcome;
        try {
            outcome = refreshOutcome(wsId);
        } catch (ScError e) {
            if (e.kind == Kind.RATE_LIMITED) {
                try {
                    ForgeRateLimit.GATE.pauseFor(GitHub.open(secrets), e.getMessage());
                } catch (RuntimeException ignored) {
                    // no token: nothing to probe or pause
                }
            }
            throw GitHub.toRpc(e);
        }
        return result(wsId, outcome);
    }

    /**
     * {@code refresh_git_root_pr_accounted} (without the stale-pool heal): a
     * registered root's PR linkage by the root's current branch against its
     * detected repository. A linked PR on another branch unlinks (an unreadable
     * HEAD never does), a merged or closed one relinks to the open PR of the
     * branch when there is one, and an unlinked root discovers one. A change
     * publishes {@code gitRoot:updated}. A rate limit propagates as {@code
     * ScError}.
     */
    String refreshRoot(GitRootRow root) {
        String owner = root.str("repo_owner");
        String name = root.str("repo_name");
        String path = root.str("path");
        if (owner == null || name == null || path == null) {
            return "skipped";
        }
        var head = GitCli.run(Path.of(path), "symbolic-ref", "--quiet", "--short", "HEAD");
        String branch = head.ok() ? head.out().strip() : "";
        GitHub gh = GitHub.open(secrets);
        String raw = root.str("pull_requests");
        Long number = root.cols().get("pr_number") instanceof Number n ? n.longValue() : null;
        Long newNumber = number;
        String newUrl = root.str("pr_url");
        String newStatus = root.str("pr_status");
        boolean changed = false;
        String outcome;
        String rateLimited = null;
        var fetched = new ArrayList<Long>();
        if (number != null) {
            Pull pr = gh.getPr(owner, name, number);
            fetched.add(number);
            var info = AcceptChanges.prInfo(pr);
            if (mismatch(pr, branch, null)) {
                if (pool(raw)
                        .stream()
                        .anyMatch(p ->
                                p instanceof Map<?, ?> m && Long.valueOf(number).equals(numberOf(m.get("number"))))) {
                    raw = Json.write(AcceptChanges.upsertPrInfo(raw, info));
                }
                newNumber = null;
                newUrl = null;
                newStatus = null;
                changed = true;
                outcome = "unlinked";
            } else {
                String before = raw == null ? "[]" : raw;
                raw = Json.write(AcceptChanges.upsertPrInfo(raw, info));
                changed |= !raw.equals(before);
                Pull open = null;
                String status = (String) info.get("status");
                if ((status.equals("Merged") || status.equals("Closed")) && !branch.isEmpty()) {
                    try {
                        open = discover(gh, owner, name, branch, null,
                                pr.state().equals("merged") ? number : null);
                    } catch (ScError e) {
                        if (e.kind == Kind.RATE_LIMITED) {
                            rateLimited = e.detail;
                        }
                    }
                }
                if (open != null) {
                    fetched.add(open.number());
                    var openInfo = AcceptChanges.prInfo(open);
                    raw = Json.write(AcceptChanges.upsertPrInfo(raw, openInfo));
                    newNumber = open.number();
                    newUrl = open.url();
                    newStatus = (String) openInfo.get("status");
                    changed = true;
                    outcome = "linked";
                } else {
                    if (!status.equals(newStatus) || !pr.url().equals(newUrl)) {
                        newStatus = status;
                        newUrl = pr.url();
                        changed = true;
                    }
                    outcome = "unchanged";
                }
            }
        } else if (branch.isEmpty()) {
            outcome = "skipped";
        } else {
            Pull found = discover(gh, owner, name, branch, null, null);
            if (found != null) {
                fetched.add(found.number());
                var info = AcceptChanges.prInfo(found);
                raw = Json.write(AcceptChanges.upsertPrInfo(raw, info));
                newNumber = found.number();
                newUrl = found.url();
                newStatus = (String) info.get("status");
                changed = true;
                outcome = "linked";
            } else {
                outcome = "unchanged";
            }
        }
        if (rateLimited == null) {
            // The stale-pool heal: a few older pool entries read again, so a closed PR that reopened, or one
            // that merged since, is corrected.
            String before = raw == null ? "[]" : raw;
            String[] healed = {raw};
            rateLimited = healStalePool(gh, owner, name, healed, fetched);
            raw = healed[0];
            changed |= !(raw == null ? "[]" : raw).equals(before);
        }
        if (changed) {
            if (outcome.equals("unchanged") || outcome.equals("skipped")) {
                outcome = "updated";
            }
            String id = root.str("id");
            Long n = newNumber;
            String u = newUrl;
            String st = newStatus;
            String pool = raw;
            store.tx(db -> store.exec(db, "UPDATE workspace_git_root SET pr_number = ?, pr_url = ?, pr_status = ?, pull_requests = ?, updated_at = ? WHERE id = ?",
                    n, u, st, pool, Ids.now(), id));
            var stored = store.tx(db -> store.findGitRoot(db, id)).orElse(null);
            if (stored != null) {
                var data = new LinkedHashMap<String, Object>();
                data.put("workspaceId", stored.str("workspace_id"));
                var wire = GitService.gitRootWire(stored);
                wire.remove("branch");
                data.put("gitRoot", wire);
                events.publish("gitRoot:updated", stored.str("workspace_id"), data);
            }
        }
        if (rateLimited != null) {
            throw new ScError(Kind.RATE_LIMITED, rateLimited);
        }
        return outcome;
    }

    /** {@code MAX_STALE_POOL_REFETCHES}. */
    static final int MAX_STALE_POOL_REFETCHES = 5;

    /** When each pool entry was last read again, by {@code owner/name#n}. */
    private static final Map<String, Long> HEAL_ATTEMPTS = new ConcurrentHashMap<>();

    /**
     * {@code refresh_stale_pool_entries}: up to five pool entries that are not
     * merged and were not read this pass, least recently tried (then oldest
     * {@code updatedAt}) first, read again and upserted into {@code pool[0]}.
     * Per entry fail-soft; a rate limit stops it and is returned.
     */
    @SuppressWarnings("unchecked")
    private static String healStalePool(GitHub gh, String owner, String name,
            String[] pool, List<Long> fetched) {
        var candidates = new ArrayList<Object[]>();
        for (Object o : pool(pool[0])) {
            if (o instanceof Map<?, ?> m
                    && !"Merged".equals(m.get("status"))
                    && numberOf(m.get("number")) instanceof Long n
                    && !fetched.contains(n)) {
                String key = owner.toLowerCase(Locale.ROOT)
                        + "/"
                        + name.toLowerCase(Locale.ROOT)
                        + "#"
                        + n;
                candidates.add(new Object[] {HEAL_ATTEMPTS.getOrDefault(key, 0L), m.get("updatedAt") instanceof String u ? u : "",
                        n, key});
            }
        }
        candidates.sort(Comparator.<Object[], Long>comparing(c -> (Long) c[0])
                .thenComparing(c -> (String) c[1])
                .thenComparing(c -> (Long) c[2]));
        for (int i = 0;
             i < candidates.size() && i < MAX_STALE_POOL_REFETCHES;
             i++) {
            long n = (Long) candidates.get(i)[2];
            HEAL_ATTEMPTS.put((String) candidates.get(i)[3], System.currentTimeMillis());
            try {
                Pull pr = gh.getPr(owner, name, n);
                fetched.add(n);
                pool[0] = Json.write(AcceptChanges.upsertPrInfo(pool[0], AcceptChanges.prInfo(pr)));
            } catch (ScError e) {
                if (e.kind == Kind.RATE_LIMITED) {
                    return e.detail;
                }
                // keep the persisted snapshot
            } catch (RuntimeException e) {
                // keep the persisted snapshot
            }
        }
        return null;
    }

    private static Long numberOf(Object v) {
        return v instanceof Number n ? n.longValue() : null;
    }

    private Map<String, Object> result(String wsId, String outcome) {
        var w = workspace(wsId);
        var out = new LinkedHashMap<String, Object>();
        out.put("outcome", outcome);
        out.put("prNumber", w.cols().get("pr_number"));
        out.put("prUrl", w.str("pr_url"));
        out.put("prStatus", w.str("pr_status"));
        out.put("pullRequests", pool(w.str("pull_requests")));
        return out;
    }

    static List<Object> pool(String raw) {
        if (raw != null) {
            try {
                if (Json.parse(raw) instanceof List<?> l) {
                    return new ArrayList<>(l);
                }
            } catch (RuntimeException e) {
                // An unreadable pool is empty.
            }
        }
        return new ArrayList<>();
    }

    /** {@code pr_matches_branch}. */
    static boolean matchesBranch(Pull pr, String branch) {
        return !pr.sourceBranch().isEmpty() && !branch.isEmpty() && pr.sourceBranch().equals(branch);
    }

    /** {@code base_ref_match_candidates}. */
    static List<String> baseCandidates(String baseRef) {
        var out = new ArrayList<String>();
        if (baseRef == null || baseRef.isEmpty()) {
            return out;
        }
        out.add(baseRef);
        String stripped = WorkspaceService.canonicaliseBaseRef(baseRef);
        if (!stripped.equals(baseRef)) {
            out.add(stripped);
        }
        return out;
    }

    /** {@code pr_matches_workspace}. */
    static boolean matchesWorkspace(Pull pr, String branch, String baseRef) {
        if (matchesBranch(pr, branch)) {
            return true;
        }
        String src = pr.sourceBranch();
        if (baseRef == null || baseRef.isEmpty() || src.isEmpty()) {
            return false;
        }
        if (src.equals(baseRef)) {
            return true;
        }
        String stripped = WorkspaceService.canonicaliseBaseRef(baseRef);
        return !stripped.equals(baseRef) && stripped.equals(src);
    }

    /** {@code pr_workspace_mismatch}: a positive mismatch only. */
    static boolean mismatch(Pull pr, String branch, String baseRef) {
        if (pr.sourceBranch().isEmpty()) {
            return false;
        }
        if (branch.isEmpty() && (baseRef == null || baseRef.isEmpty())) {
            return false;
        }
        return !matchesWorkspace(pr, branch, baseRef);
    }

    private String refreshOutcome(String wsId) {
        var w = workspace(wsId);
        if (w.flag("is_remote") || w.flag("archived") || w.flag("plain_folder")) {
            return "skipped";
        }
        String owner = w.str("repository_owner");
        String name = w.str("repository_name");
        if (owner == null || name == null) {
            return "skipped";
        }
        GitHub gh = GitHub.open(secrets);
        String branch = w.str("branch") == null ? "" : w.str("branch");
        String baseRef = w.str("base_ref");
        if (w.cols().get("pr_number") instanceof Long number) {
            Pull pr = gh.getPr(owner, name, number);
            if (mismatch(pr, branch, baseRef)) {
                writeLink(wsId, null, null, List.of(), "unlink");
                events.publish("pr:unlinked", wsId, new LinkedHashMap<>(Map.of("workspaceId", wsId)));
                return "unlinked";
            }
            var info = AcceptChanges.prInfo(pr);
            String status = (String) info.get("status");
            if ((status.equals("Merged") || status.equals("Closed"))
                    && (!branch.isEmpty() || baseRef != null)) {
                Pull open = null;
                String rateLimited = null;
                try {
                    open = discover(gh, owner, name, branch, baseRef,
                            pr.state().equals("merged") ? number : null);
                } catch (ScError e) {
                    if (e.kind == Kind.RATE_LIMITED) {
                        rateLimited = e.detail;
                    }
                }
                if (open != null) {
                    var openInfo = AcceptChanges.prInfo(open);
                    writeLink(wsId, info, openInfo, List.of(number, open.number()), "link");
                    publishLink("pr:linked", wsId);
                    return "linked";
                }
                String result = writeUpdate(wsId, pr, info, number);
                if (rateLimited != null) {
                    throw new ScError(Kind.RATE_LIMITED, rateLimited);
                }
                return result;
            }
            return writeUpdate(wsId, pr, info, number);
        }
        if (branch.isEmpty() && baseRef == null) {
            return "skipped";
        }
        Pull found = discover(gh, owner, name, branch, baseRef, null);
        if (found == null) {
            return "unchanged";
        }
        writeLink(wsId, null, AcceptChanges.prInfo(found), List.of(found.number()),
                "link");
        publishLink("pr:linked", wsId);
        return "linked";
    }

    /**
     * The status write of a linked PR: {@code updated} only when something
     * changed.
     */
    private String writeUpdate(String wsId, Pull pr, Map<String, Object> info,
            long number) {
        boolean changed = store.tx(
                db -> {
                    var cur = store.findWorkspace(db, wsId).orElse(null);
                    if (cur == null) {
                        return false;
                    }
                    var list = pool(cur.str("pull_requests"));
                    String before = Json.write(list);
                    var upserted = AcceptChanges.upsertPrInfo(Json.write(list), info);
                    boolean listChanged = !Json.write(upserted).equals(before);
                    Object active = cur.str("active_pull_request") == null ? null : Json.parse(cur.str("active_pull_request"));
                    boolean diff = listChanged
                            || !info.get("status").equals(cur.str("pr_status"))
                            || !Json.write(info).equals(active == null ? "" : Json.write(active))
                            || !pr.url().equals(cur.str("pr_url"));
                    if (!diff) {
                        return false;
                    }
                    store.exec(
                            db,
                            "UPDATE workspace SET pr_status = ?, pr_url = ?, active_pull_request = ?, pull_requests = ?, updated_at = ? WHERE id = ?",
                            info.get("status"),
                            pr.url(),
                            Json.write(info),
                            Json.write(upserted),
                            Ids.now(),
                            wsId);
                    return true;
                });
        if (changed) {
            publishLink("pr:updated", wsId);
            return "updated";
        }
        return "unchanged";
    }

    /**
     * Saves a link change: {@code unlink} clears the link fields and keeps
     * the pool; {@code link} upserts {@code refreshed} (the old PR's fresh
     * snapshot, when given) and points the link at {@code active}.
     */
    private void writeLink(String wsId, Map<String, Object> previous, Map<String, Object> active,
                           List<Long> refreshed, String mode) {
        store.tx(
                db -> {
                    var cur = store.findWorkspace(db, wsId).orElse(null);
                    if (cur == null) {
                        return null;
                    }
                    if (mode.equals("unlink")) {
                        store.exec(db, "UPDATE workspace SET pr_number = NULL, pr_url = NULL, pr_status = NULL, active_pull_request = NULL, updated_at = ? WHERE id = ?", Ids.now(), wsId);
                        return null;
                    }
                    String list = cur.str("pull_requests");
                    if (previous != null) {
                        list = Json.write(AcceptChanges.upsertPrInfo(list, previous));
                    }
                    var upserted = AcceptChanges.upsertPrInfo(list, active);
                    store.exec(
                            db,
                            "UPDATE workspace SET pr_number = ?, pr_url = ?, pr_status = ?, active_pull_request = ?, pull_requests = ?, updated_at = ? WHERE id = ?",
                            active.get("number"),
                            active.get("url"),
                            active.get("status"),
                            Json.write(active),
                            Json.write(upserted),
                            Ids.now(),
                            wsId);
                    return null;
                });
    }

    private void publishLink(String type, String wsId) {
        var w = workspace(wsId);
        var d = new LinkedHashMap<String, Object>();
        d.put("workspaceId", wsId);
        d.put("prNumber", w.cols().get("pr_number"));
        if (type.equals("pr:linked")) {
            d.put("prUrl", w.str("pr_url"));
        }
        d.put("prStatus", w.str("pr_status"));
        d.put("activePullRequest", w.str("active_pull_request") == null ? null : Json.parse(w.str("active_pull_request")));
        d.put("pullRequests", pool(w.str("pull_requests")));
        events.publish(type, wsId, d);
    }

    /**
     * {@code discover_shared_pr}: the newest open PR of the repository owner
     * whose head is the workspace branch, else one of its base-ref names;
     * then a detail read must still show it open and matching.
     */
    // ---- the shared discovery index (pr_discovery.rs) -------------------------------------------

    /** {@code WINDOW}: how long a listing (or its failure) is reused. */
    static final Duration WINDOW = Duration.ofSeconds(180);

    /** {@code OVERSIZED_RECHECK}. */
    static final Duration OVERSIZED_RECHECK = Duration.ofHours(1);

    /**
     * {@code AUTOMATIC_MAX_AGE}: an automatic refresh reuses listings younger
     * than its interval.
     */
    static final ScopedValue<Duration> AUTOMATIC_MAX_AGE = ScopedValue.newInstance();

    /** {@code FORCE_AFTER}: an explicit refresh never reuses a listing. */
    static final ScopedValue<Boolean> FORCE = ScopedValue.newInstance();

    /**
     * One listing: open PRs by head branch, or the oversized mark, or a
     * remembered failure.
     */
    private record Listing(Map<String, List<Pull>> byBranch, boolean oversized, RuntimeException failure,
                           long at) {}

    private static final Map<String, Listing> INDEX = new ConcurrentHashMap<>();

    static void clearIndex() {
        INDEX.clear();
    }

    private static Duration maxAge() {
        return AUTOMATIC_MAX_AGE.isBound() ? AUTOMATIC_MAX_AGE.get() : WINDOW;
    }

    /**
     * A repository-wide listing ({@code head == null}) or one head's, from the
     * index when fresh enough; a failure is remembered (not a rate limit).
     */
    private static Listing listing(GitHub gh, String owner, String name,
            String head) {
        String key = owner.toLowerCase(Locale.ROOT)
                + "/"
                + name.toLowerCase(Locale.ROOT)
                + (head == null ? "" : "#" + head);
        long now = System.nanoTime();
        Listing cached = INDEX.get(key);
        boolean forced = FORCE.isBound() && FORCE.get();
        if (cached != null && !forced) {
            long age = now - cached.at();
            boolean fresh = cached.oversized() ? age < OVERSIZED_RECHECK.toNanos() : age < maxAge().toNanos();
            if (fresh) {
                if (cached.failure() != null) {
                    throw cached.failure();
                }
                return cached;
            }
        }
        Listing fresh;
        try {
            fresh = head == null ? fetchAll(gh, owner, name, now) : fetchHead(gh, owner, name, head, now);
        } catch (ScError e) {
            if (e.kind != Kind.RATE_LIMITED) {
                INDEX.put(key, new Listing(Map.of(), false, e, now));
            }
            throw e;
        }
        INDEX.put(key, fresh);
        if (INDEX.size() > 512) {
            INDEX.entrySet().removeIf(en -> now - en.getValue().at() > OVERSIZED_RECHECK.toNanos());
        }
        return fresh;
    }

    private static Listing fetchAll(GitHub gh, String owner, String name,
            long now) {
        var byBranch = new LinkedHashMap<String, List<Pull>>();
        for (int page = 1; page <= MAX_PAGES; page++) {
            var params = new ArrayList<String[]>();
            params.add(new String[] {"state", "open"});
            params.add(new String[] {"per_page", "100"});
            params.add(new String[] {"page", Integer.toString(page)});
            var resp = gh.getPage(GitHub.repoPath(owner, name, "/pulls"), params);
            var raw = GitHub.array(resp.body());
            for (Object item : raw) {
                if (!headOwnedBy(item, owner, name)) {
                    continue;
                }
                Pull pr = GitHub.mapPull(item);
                byBranch.computeIfAbsent(pr.sourceBranch(), k -> new ArrayList<>()).add(pr);
            }
            if (GitHubMethods.linkNextCursor(resp.headers(), page, raw.size(), 100) == null) {
                return new Listing(byBranch, false, null, now);
            }
        }
        return new Listing(Map.of(), true, null, now);
    }

    private static Listing fetchHead(GitHub gh, String owner, String name,
            String head, long now) {
        var byBranch = new LinkedHashMap<String, List<Pull>>();
        var params = new ArrayList<String[]>();
        params.add(new String[] {"state", "open"});
        params.add(new String[] {"head", owner + ":" + head});
        params.add(new String[] {"per_page", "100"});
        params.add(new String[] {"page", "1"});
        for (Object item : GitHub.array(gh.get(GitHub.repoPath(owner, name, "/pulls"), params))) {
            Pull pr = GitHub.mapPull(item);
            if (pr.state().equals("open") && pr.sourceBranch().equals(head)) {
                byBranch.computeIfAbsent(head, k -> new ArrayList<>()).add(pr);
            }
        }
        return new Listing(byBranch, false, null, now);
    }

    /**
     * {@code discover_shared_pr}: the newest open PR of the repository owner
     * whose head is the workspace branch, else one of its base-ref names, from
     * the shared index (an oversized repository queries its heads); then a
     * detail read must still show it open and matching.
     */
    static Pull discover(GitHub gh, String owner, String name,
                         String branch, String baseRef, Long exclude) {
        var all = listing(gh, owner, name, null);
        var byBranch = new LinkedHashMap<String, List<Pull>>(all.byBranch());
        if (all.oversized()) {
            byBranch.clear();
            var heads = baseCandidates(baseRef);
            if (!branch.isEmpty()) {
                heads.remove(branch);
                heads.addFirst(branch);
            }
            for (String head : heads) {
                listing(gh, owner, name, head)
                        .byBranch()
                        .forEach((b, prs) -> byBranch.computeIfAbsent(b, k -> new ArrayList<>()).addAll(prs));
                if (best(byBranch, branch, exclude) != null) {
                    break;
                }
            }
        }
        Pull pick = null;
        if (!branch.isEmpty()) {
            pick = best(byBranch, branch, exclude);
        }
        if (pick == null) {
            for (String b : baseCandidates(baseRef)) {
                Pull p = best(byBranch, b, exclude);
                if (p != null && (pick == null || p.number() > pick.number())) {
                    pick = p;
                }
            }
        }
        if (pick == null) {
            return null;
        }
        Pull detail = gh.getPr(owner, name, pick.number());
        return detail.state().equals("open") && matchesWorkspace(detail, branch, baseRef)
                ? detail
                : null;
    }

    private static Pull best(Map<String, List<Pull>> byBranch, String name, Long exclude) {
        Pull best = null;
        for (Pull pr : byBranch.getOrDefault(name, List.of())) {
            if (exclude != null && pr.number() == exclude) {
                continue;
            }
            if (best == null || pr.number() > best.number()) {
                best = pr;
            }
        }
        return best;
    }

    /** {@code head_owned_by}: a deleted head repo is not; an absent one is kept. */
    static boolean headOwnedBy(Object pull, String owner, String name) {
        if (!(pull instanceof Map<?, ?> m) || !(m.get("head") instanceof Map<?, ?> head) || !head.containsKey("repo")) {
            return true;
        }
        if (!(head.get("repo") instanceof Map<?, ?> repo)) {
            return false;
        }
        Object login = repo.get("owner") instanceof Map<?, ?> o ? o.get("login") : null;
        return login instanceof String l && l.equalsIgnoreCase(owner);
    }
}
